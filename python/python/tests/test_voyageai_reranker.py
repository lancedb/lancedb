# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
import types
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pytest

from lancedb.rerankers import VoyageAIReranker


EXPECTED_MISSING_KEY_MSG = (
    "VOYAGE_API_KEY not set. Either set it in your environment or "
    "pass it as `api_key` argument to the VoyageAIReranker."
)


def _install_fake_voyageai(monkeypatch) -> list[str | None]:
    """Install a stub voyageai module that records Client(api_key=...) calls."""
    recorded_keys: list[str | None] = []

    def client(api_key=None):
        recorded_keys.append(api_key)
        return object()

    module = types.ModuleType("voyageai")
    module.Client = client  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "voyageai", module)
    return recorded_keys


def test_voyageai_sdk_import_checked_before_api_key(monkeypatch):
    monkeypatch.setitem(sys.modules, "voyageai", None)
    monkeypatch.delenv("VOYAGE_API_KEY", raising=False)

    reranker = VoyageAIReranker(model_name="rerank-2.5", api_key=None)
    with pytest.raises(ImportError, match="Please install voyageai"):
        reranker._client


@pytest.mark.parametrize(
    ("explicit_key", "env_key"),
    [
        (None, None),
        ("", None),
        ("   \t\n", None),
        (None, ""),
        (None, "   \t\n"),
        ("", "  "),
        ("  ", ""),
    ],
)
def test_voyageai_rejects_missing_and_blank_api_keys(
    monkeypatch, explicit_key, env_key
):
    recorded_keys = _install_fake_voyageai(monkeypatch)
    if env_key is None:
        monkeypatch.delenv("VOYAGE_API_KEY", raising=False)
    else:
        monkeypatch.setenv("VOYAGE_API_KEY", env_key)

    reranker = VoyageAIReranker(model_name="rerank-2.5", api_key=explicit_key)
    with pytest.raises(ValueError) as exc_info:
        reranker._client

    assert str(exc_info.value) == EXPECTED_MISSING_KEY_MSG
    assert recorded_keys == []


@pytest.mark.parametrize(
    ("explicit_key", "env_key", "expected_key"),
    [
        ("explicit-key", "env-key", "explicit-key"),
        ("explicit-key", None, "explicit-key"),
        ("explicit-key", "   ", "explicit-key"),
        (" explicit-key\n", None, "explicit-key"),
        (None, "env-key", "env-key"),
        (None, " env-key\n", "env-key"),
        ("", "env-key", "env-key"),
        ("  \t ", "\tenv-key\r\n", "env-key"),
    ],
)
def test_voyageai_api_key_precedence_and_blank_fallback(
    monkeypatch, explicit_key, env_key, expected_key
):
    recorded_keys = _install_fake_voyageai(monkeypatch)
    if env_key is None:
        monkeypatch.delenv("VOYAGE_API_KEY", raising=False)
    else:
        monkeypatch.setenv("VOYAGE_API_KEY", env_key)

    reranker = VoyageAIReranker(model_name="rerank-2.5", api_key=explicit_key)
    reranker._client
    assert recorded_keys == [expected_key]


def _make_mock_reranker(return_score: str) -> VoyageAIReranker:
    reranker = VoyageAIReranker(
        model_name="rerank-2.5", return_score=return_score, api_key="test-key"
    )
    client = Mock()
    client.rerank.return_value = SimpleNamespace(
        results=[
            SimpleNamespace(index=1, relevance_score=0.9),
            SimpleNamespace(index=0, relevance_score=0.2),
        ]
    )
    reranker._client = client
    return reranker


@pytest.mark.parametrize(
    "score",
    [
        float("nan"),
        float("inf"),
        -float("inf"),
        1e40,
        10**400,
        True,
        None,
        "0.5",
    ],
    ids=["nan", "inf", "-inf", "float32-overflow", "huge-int", "bool", "null", "str"],
)
def test_voyageai_rejects_invalid_relevance_score(score):
    reranker = _make_mock_reranker("relevance")
    reranker._client.rerank.return_value = SimpleNamespace(
        results=[SimpleNamespace(index=0, relevance_score=score)]
    )
    with pytest.raises(ValueError, match="relevance_score must be a finite float32"):
        reranker.rerank_vector("query", pa.table({"text": ["first"]}))


@pytest.mark.parametrize("include_distance", [True, False])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_voyageai_rerank_vector_score_column_handling(
    include_distance: bool, return_score: str
):
    data: dict[str, pa.Array] = {
        "_rowid": pa.array([1, 2], type=pa.uint64()),
        "text": pa.array(["first", "second"], type=pa.string()),
    }
    if include_distance:
        data["_distance"] = pa.array([0.1, 0.4], type=pa.float32())
    candidates = pa.table(data)

    reranker = _make_mock_reranker(return_score)
    result = reranker.rerank_vector("query", candidates)

    assert result["_rowid"].to_pylist() == [2, 1]
    assert "_relevance_score" in result.column_names
    assert ("_distance" in result.column_names) == (
        include_distance and return_score == "all"
    )


@pytest.mark.parametrize("include_score", [True, False])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_voyageai_rerank_fts_score_column_handling(
    include_score: bool, return_score: str
):
    data: dict[str, pa.Array] = {
        "_rowid": pa.array([1, 2], type=pa.uint64()),
        "text": pa.array(["first", "second"], type=pa.string()),
    }
    if include_score:
        data["_score"] = pa.array([1.5, 0.8], type=pa.float32())
    candidates = pa.table(data)

    reranker = _make_mock_reranker(return_score)
    result = reranker.rerank_fts("query", candidates)

    assert result["_rowid"].to_pylist() == [2, 1]
    assert "_relevance_score" in result.column_names
    assert ("_score" in result.column_names) == (
        include_score and return_score == "all"
    )
