# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import sys
import threading
import types
from contextvars import ContextVar
from enum import IntEnum
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pytest

from lancedb.index import FTS
from lancedb.rerankers import CohereReranker


@pytest.fixture
def mock_cohere(monkeypatch):
    """Install a mocked cohere SDK module in sys.modules."""
    client = SimpleNamespace(rerank=Mock())
    client.rerank.return_value = SimpleNamespace(
        results=[
            SimpleNamespace(index=1, relevance_score=0.9),
            SimpleNamespace(index=0, relevance_score=0.2),
        ]
    )
    created_keys = []

    def make_client(api_key=None):
        created_keys.append(api_key)
        return client

    module = types.ModuleType("cohere")
    setattr(module, "__version__", "5.0.0")
    setattr(module, "Client", make_client)
    monkeypatch.setitem(sys.modules, "cohere", module)
    return SimpleNamespace(client=client, created_keys=created_keys)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["vector", "fts", "hybrid"])
@pytest.mark.parametrize("batches", [False, True])
async def test_async_reranking_keeps_event_loop_responsive(
    mem_db_async, mock_cohere, kind, batches
):
    table = await mem_db_async.create_table(
        "docs", [{"text": "apple", "vector": [1.0, 0.0]}]
    )
    if kind != "vector":
        await table.create_index("text", config=FTS())

    loop = asyncio.get_running_loop()
    loop_thread = threading.get_ident()
    request_id = ContextVar("request_id")
    request_id.set("request")

    def rerank(**kwargs):
        assert threading.get_ident() != loop_thread
        assert request_id.get() == "request"
        # The caller's loop must still run while the provider waits for I/O.
        tick = threading.Event()
        loop.call_soon_threadsafe(tick.set)
        assert tick.wait(timeout=5)
        return SimpleNamespace(results=[SimpleNamespace(index=0, relevance_score=0.75)])

    mock_cohere.client.rerank.side_effect = rerank
    reranker = CohereReranker(api_key="test-key")
    if kind == "fts":
        query = table.query().nearest_to_text("apple").rerank(reranker)
    elif kind == "vector":
        query = table.vector_search([1.0, 0.0]).rerank(reranker, query_string="apple")
    else:
        query = (
            table.vector_search([1.0, 0.0]).nearest_to_text("apple").rerank(reranker)
        )
    if batches:
        reader = await query.to_batches()
        result = pa.Table.from_batches(await reader.read_all(), schema=reader.schema)
    else:
        result = await query.to_arrow()
    mock_cohere.client.rerank.assert_called_once()
    assert result["text"].to_pylist() == ["apple"]
    assert result["_relevance_score"].to_pylist() == [0.75]


@pytest.mark.parametrize(
    "method_name, score_col", [("rerank_vector", "_distance"), ("rerank_fts", "_score")]
)
@pytest.mark.parametrize("include_score_col", [False, True])
def test_cohere_single_mode_handles_missing_and_present_score_columns(
    monkeypatch, mock_cohere, method_name, score_col, include_score_col
):
    monkeypatch.setenv("COHERE_API_KEY", "test-key")
    data = {
        "text": pa.array(["first", "second"], type=pa.string()),
        "_rowid": pa.array([0, 1], type=pa.uint64()),
    }
    if include_score_col:
        data[score_col] = pa.array([0.1, 0.2], type=pa.float32())
    candidates = pa.table(data)

    reranker = CohereReranker(return_score="relevance")
    result = getattr(reranker, method_name)("query", candidates)

    assert result["text"].to_pylist() == ["second", "first"]
    assert result["_rowid"].to_pylist() == [1, 0]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.2])
    assert score_col not in result.column_names
    assert mock_cohere.created_keys == ["test-key"]
    mock_cohere.client.rerank.assert_called_once_with(
        query="query",
        documents=["first", "second"],
        top_n=None,
        model="rerank-english-v3.0",
    )


@pytest.mark.parametrize("explicit_key", [None, "", "   "])
@pytest.mark.parametrize("env_key", [None, "", " \t\n "])
def test_cohere_rejects_blank_api_keys(monkeypatch, mock_cohere, explicit_key, env_key):
    if env_key is None:
        monkeypatch.delenv("COHERE_API_KEY", raising=False)
    else:
        monkeypatch.setenv("COHERE_API_KEY", env_key)

    with pytest.raises(ValueError, match="COHERE_API_KEY not set"):
        CohereReranker(api_key=explicit_key)._client
    assert mock_cohere.created_keys == []


def test_cohere_blank_explicit_api_key_falls_back_to_env(monkeypatch, mock_cohere):
    monkeypatch.setenv("COHERE_API_KEY", "env-test-key")

    CohereReranker(api_key="")._client
    assert mock_cohere.created_keys == ["env-test-key"]


class _Count(IntEnum):
    NEG = -1
    ZERO = 0
    ONE = 1


@pytest.mark.parametrize("top_n", [0, -1, _Count.ZERO, _Count.NEG, True, False, 1.5])
def test_cohere_rejects_invalid_top_n(top_n):
    with pytest.raises(ValueError, match="top_n must be a positive integer or None"):
        CohereReranker(top_n=top_n)


@pytest.mark.parametrize("top_n", [None, 1, 5, _Count.ONE])
def test_cohere_accepts_valid_top_n(top_n):
    reranker = CohereReranker(top_n=top_n)
    assert reranker.top_n == top_n


def _score_candidates():
    return pa.table(
        {
            "text": ["first", "second"],
            "_rowid": pa.array([0, 1], type=pa.uint64()),
            "_distance": pa.array([0.1, 0.2], type=pa.float32()),
            "_score": pa.array([2.0, 1.0], type=pa.float32()),
        }
    )


@pytest.mark.parametrize(
    "method_name", ["rerank_vector", "rerank_fts", "rerank_hybrid"]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize(
    "score",
    [
        pytest.param(float("nan"), id="nan"),
        pytest.param(float("inf"), id="positive-infinity"),
        pytest.param(float("-inf"), id="negative-infinity"),
        pytest.param(1e39, id="float32-overflow"),
        pytest.param(-1e39, id="negative-float32-overflow"),
        pytest.param(10**1000, id="huge-integer"),
        pytest.param(True, id="boolean"),
        pytest.param(None, id="null"),
        pytest.param("0.5", id="string"),
    ],
)
def test_cohere_rejects_invalid_relevance_scores(
    mock_cohere, method_name, return_score, score
):
    mock_cohere.client.rerank.return_value.results = [
        SimpleNamespace(index=1, relevance_score=score)
    ]
    reranker = CohereReranker(api_key="test-key", return_score=return_score)
    candidates = _score_candidates()

    with pytest.raises(
        ValueError, match="Cohere relevance_score must be a finite float32"
    ):
        if method_name == "rerank_hybrid":
            reranker.rerank_hybrid("query", candidates, candidates)
        else:
            getattr(reranker, method_name)("query", candidates)


@pytest.mark.parametrize(
    "method_name", ["rerank_vector", "rerank_fts", "rerank_hybrid"]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("score", [0, 1, 0.5, -0.5, 3.4028234663852886e38])
def test_cohere_preserves_valid_relevance_scores(
    mock_cohere, method_name, return_score, score
):
    mock_cohere.client.rerank.return_value.results = [
        SimpleNamespace(index=1, relevance_score=score)
    ]
    reranker = CohereReranker(api_key="test-key", return_score=return_score)
    candidates = _score_candidates()

    if method_name == "rerank_hybrid":
        result = reranker.rerank_hybrid("query", candidates, candidates)
    else:
        result = getattr(reranker, method_name)("query", candidates)

    assert result["_rowid"].to_pylist() == [1]
    assert result["_relevance_score"].type == pa.float32()
    assert result["_relevance_score"].to_pylist() == pytest.approx([score])
    assert ("_distance" in result.column_names) == (
        return_score == "all" or method_name == "rerank_fts"
    )
    assert ("_score" in result.column_names) == (
        return_score == "all" or method_name == "rerank_vector"
    )
