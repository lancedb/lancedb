# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pytest

from lancedb.rerankers import AnswerdotaiRerankers, ColbertReranker


def _install_rerankers_stub(monkeypatch, get_result_by_docid):
    calls = []

    class StubReranker:
        def __init__(self, model_name, model_type, **kwargs):
            self.model_name = model_name
            self.model_type = model_type
            self.kwargs = kwargs

        def rank(self, query, docs, doc_ids):
            calls.append((query, list(docs), list(doc_ids)))
            return SimpleNamespace(get_result_by_docid=get_result_by_docid)

    monkeypatch.setitem(
        sys.modules, "rerankers", SimpleNamespace(Reranker=StubReranker)
    )
    return calls


@pytest.mark.parametrize("reranker_cls", [AnswerdotaiRerankers, ColbertReranker])
@pytest.mark.parametrize("method", ["rerank_vector", "rerank_fts"])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_answerdotai_reranker_missing_score_column(
    monkeypatch, reranker_cls, method, return_score
):
    scores = {0: 0.25, 1: 0.9}
    calls = _install_rerankers_stub(
        monkeypatch, lambda doc_id: SimpleNamespace(score=scores[doc_id])
    )
    reranker = reranker_cls(return_score=return_score)
    candidates = pa.table({"id": [1, 2], "text": ["first doc", "second doc"]})

    result = getattr(reranker, method)("query", candidates)

    assert calls == [("query", ["first doc", "second doc"], [0, 1])]
    assert result.column_names == ["id", "text", "_relevance_score"]
    assert result["id"].to_pylist() == [2, 1]
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.25])


@pytest.mark.parametrize("reranker_cls", [AnswerdotaiRerankers, ColbertReranker])
@pytest.mark.parametrize(
    "method, score_column",
    [("rerank_vector", "_distance"), ("rerank_fts", "_score")],
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_answerdotai_reranker_present_score_column(
    monkeypatch, reranker_cls, method, score_column, return_score
):
    scores = {0: 1, 1: 2}
    _install_rerankers_stub(
        monkeypatch, lambda doc_id: SimpleNamespace(score=scores[doc_id])
    )
    reranker = reranker_cls(return_score=return_score)
    candidates = pa.table(
        {
            "id": [1, 2],
            "text": ["first doc", "second doc"],
            score_column: pa.array([0.4, 0.8], type=pa.float32()),
        }
    )

    result = getattr(reranker, method)("query", candidates)

    assert result["id"].to_pylist() == [2, 1]
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert result["_relevance_score"].to_pylist() == pytest.approx([2.0, 1.0])
    assert (score_column in result.column_names) == (return_score == "all")


@pytest.mark.parametrize("reranker_cls", [AnswerdotaiRerankers, ColbertReranker])
@pytest.mark.parametrize("method", ["rerank_vector", "rerank_fts"])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_answerdotai_reranker_empty_without_score_column(
    monkeypatch, reranker_cls, method, return_score
):
    calls = _install_rerankers_stub(
        monkeypatch, lambda doc_id: pytest.fail("rank should not be called")
    )
    reranker = reranker_cls(return_score=return_score)
    candidates = pa.table(
        {"id": pa.array([], type=pa.int64()), "text": pa.array([], type=pa.string())}
    )

    result = getattr(reranker, method)("query", candidates)

    assert calls == []
    assert len(result) == 0
    assert result.column_names == ["id", "text", "_relevance_score"]
    assert result.schema.field("_relevance_score").type == pa.float32()


@pytest.mark.parametrize("reranker_cls", [AnswerdotaiRerankers, ColbertReranker])
def test_answerdotai_reranker_rejects_missing_docid_result(monkeypatch, reranker_cls):
    _install_rerankers_stub(
        monkeypatch,
        lambda doc_id: SimpleNamespace(score=0.5) if doc_id == 0 else None,
    )
    reranker = reranker_cls()
    candidates = pa.table(
        {"id": [1, 2], "text": ["first doc", "second doc"], "_distance": [0.1, 0.2]}
    )

    with pytest.raises(ValueError, match="document id 1"):
        reranker.rerank_vector("query", candidates)


@pytest.mark.parametrize("reranker_cls", [AnswerdotaiRerankers, ColbertReranker])
@pytest.mark.parametrize(
    "method, generated_col, preserved_col",
    [
        ("rerank_vector", "_distance", "_score"),
        ("rerank_fts", "_score", "_distance"),
    ],
)
def test_answerdotai_reranker_preserves_other_score_column(
    monkeypatch, reranker_cls, method, generated_col, preserved_col
):
    scores = {0: np.float32(0.25), 1: np.float64(0.75)}
    _install_rerankers_stub(
        monkeypatch, lambda doc_id: SimpleNamespace(score=scores[doc_id])
    )
    reranker = reranker_cls(return_score="relevance")
    candidates = pa.table(
        {
            "id": [1, 2],
            "text": ["first doc", "second doc"],
            generated_col: pa.array([0.4, 0.8], type=pa.float32()),
            preserved_col: pa.array([10.0, 20.0], type=pa.float32()),
        }
    )

    result = getattr(reranker, method)("query", candidates)

    assert generated_col not in result.column_names
    assert preserved_col in result.column_names
    assert result[preserved_col].to_pylist() == pytest.approx([20.0, 10.0])
    assert result["id"].to_pylist() == [2, 1]
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.75, 0.25])


@pytest.mark.parametrize("reranker_cls", [AnswerdotaiRerankers, ColbertReranker])
@pytest.mark.parametrize(
    "ranked_result",
    [
        SimpleNamespace(),
        SimpleNamespace(score=None),
        SimpleNamespace(score=True),
        SimpleNamespace(score=False),
        SimpleNamespace(score=np.bool_(True)),
        SimpleNamespace(score=float("nan")),
        SimpleNamespace(score=float("inf")),
        SimpleNamespace(score=float("-inf")),
        SimpleNamespace(score=np.float32("nan")),
        SimpleNamespace(score=np.float32("inf")),
        SimpleNamespace(score=1e40),
        SimpleNamespace(score=-1e40),
        SimpleNamespace(score=np.float64(1e40)),
        SimpleNamespace(score=10**400),
        SimpleNamespace(score="0.5"),
    ],
)
def test_answerdotai_reranker_rejects_invalid_score(
    monkeypatch, reranker_cls, ranked_result
):
    _install_rerankers_stub(monkeypatch, lambda doc_id: ranked_result)
    reranker = reranker_cls()
    candidates = pa.table({"id": [1], "text": ["only doc"], "_distance": [0.1]})

    with pytest.raises(ValueError, match="invalid score"):
        reranker.rerank_vector("query", candidates)
