# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from enum import IntEnum
import sys
import types

import pyarrow as pa
import pytest

from lancedb.rerankers import AssetFeedReranker


class _Count(IntEnum):
    NEG = -1
    ZERO = 0
    ONE = 1


class _FakeResponse:
    def __init__(self, payload, status_error: Exception | None = None):
        self._payload = payload
        self._status_error = status_error

    def raise_for_status(self):
        if self._status_error is not None:
            raise self._status_error

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


class _FakeSession:
    def __init__(self, response: _FakeResponse | None = None):
        self.headers: dict[str, str] = {}
        self.calls: list[tuple[str, dict | None]] = []
        self._response = response

    def post(self, url: str, json=None, timeout=None):
        self.calls.append((url, json))
        assert self._response is not None
        return self._response


def _install_fake_requests(monkeypatch, response: _FakeResponse | None = None):
    sessions: list[_FakeSession] = []

    def make_session():
        session = _FakeSession(response=response)
        sessions.append(session)
        return session

    module = types.ModuleType("requests")
    module.Session = make_session  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "requests", module)
    return sessions


def _candidates(score_col: str | None = "_distance") -> pa.Table:
    data: dict[str, pa.Array] = {
        "_rowid": pa.array([10, 20], type=pa.uint64()),
        "text": pa.array(["first doc", "second doc"], type=pa.string()),
    }
    if score_col == "_distance":
        data["_distance"] = pa.array([0.1, 0.4], type=pa.float32())
    elif score_col == "_score":
        data["_score"] = pa.array([1.5, 0.8], type=pa.float32())
    return pa.table(data)


@pytest.mark.parametrize(
    "top_n",
    [0, -1, _Count.ZERO, _Count.NEG, True, False, 1.5, "3"],
)
def test_assetfeed_rejects_invalid_top_n(top_n):
    with pytest.raises(ValueError, match="top_n must be a positive integer or None"):
        AssetFeedReranker(top_n=top_n)  # type: ignore[arg-type]


@pytest.mark.parametrize("top_n", [None, 1, 5, _Count.ONE])
def test_assetfeed_accepts_valid_top_n(top_n):
    reranker = AssetFeedReranker(top_n=top_n)
    assert reranker.top_n == top_n


def test_assetfeed_imports_requests_before_validating_api_key(monkeypatch):
    monkeypatch.setitem(sys.modules, "requests", None)  # type: ignore[arg-type]
    monkeypatch.delenv("ASSETFEED_API_KEY", raising=False)

    reranker = AssetFeedReranker(api_key=None)
    with pytest.raises(ImportError):
        _ = reranker._client


@pytest.mark.parametrize("bad_key", [123, True, False, b"secret", ["secret"]])
@pytest.mark.parametrize("env_key", [None, "env-valid-key"])
def test_assetfeed_rejects_non_string_api_key(monkeypatch, bad_key, env_key):
    sessions = _install_fake_requests(monkeypatch)
    if env_key is None:
        monkeypatch.delenv("ASSETFEED_API_KEY", raising=False)
    else:
        monkeypatch.setenv("ASSETFEED_API_KEY", env_key)

    reranker = AssetFeedReranker(api_key=bad_key)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        _ = reranker._client
    assert sessions == []


@pytest.mark.parametrize("explicit_key", [None, "", "   \t\n"])
@pytest.mark.parametrize("env_key", [None, "", "   \t\n"])
def test_assetfeed_rejects_missing_and_blank_api_keys(
    monkeypatch, explicit_key, env_key
):
    sessions = _install_fake_requests(monkeypatch)
    if env_key is None:
        monkeypatch.delenv("ASSETFEED_API_KEY", raising=False)
    else:
        monkeypatch.setenv("ASSETFEED_API_KEY", env_key)

    reranker = AssetFeedReranker(api_key=explicit_key)
    with pytest.raises(ValueError, match="ASSETFEED_API_KEY not set"):
        _ = reranker._client
    assert sessions == []


@pytest.mark.parametrize(
    ("explicit_key", "env_key", "expected_key"),
    [
        ("explicit-key", "env-key", "explicit-key"),
        ("  explicit-key \n", "env-key", "explicit-key"),
        ("explicit-key", None, "explicit-key"),
        ("explicit-key", "   ", "explicit-key"),
        (None, "env-key", "env-key"),
        (None, "\tenv-key  ", "env-key"),
        ("", "env-key", "env-key"),
        ("   \t", "  env-key \n", "env-key"),
    ],
)
def test_assetfeed_api_key_precedence_fallback_and_strip(
    monkeypatch, explicit_key, env_key, expected_key
):
    sessions = _install_fake_requests(monkeypatch)
    if env_key is None:
        monkeypatch.delenv("ASSETFEED_API_KEY", raising=False)
    else:
        monkeypatch.setenv("ASSETFEED_API_KEY", env_key)

    session = AssetFeedReranker(api_key=explicit_key)._client
    assert len(sessions) == 1
    assert session.headers["Authorization"] == f"Bearer {expected_key}"
    assert session.headers["Accept-Encoding"] == "identity"


@pytest.mark.parametrize(
    "bad_payload",
    [
        ValueError("invalid json"),
        None,
        [],
        "not-a-dict",
        123,
        True,
        {},
        {"results": None},
        {"results": {}},
        {"results": "bad"},
        {"results": 123},
        {"results": [None]},
        {"results": ["item"]},
        {"results": [1]},
        {"results": [[]]},
        {"results": [{"relevance_score": 0.5}]},
        {"results": [{"index": 0}]},
        {"results": [{"index": True, "relevance_score": 0.5}]},
        {"results": [{"index": False, "relevance_score": 0.5}]},
        {"results": [{"index": 0.0, "relevance_score": 0.5}]},
        {"results": [{"index": "0", "relevance_score": 0.5}]},
        {"results": [{"index": None, "relevance_score": 0.5}]},
        {"results": [{"index": -1, "relevance_score": 0.5}]},
        {"results": [{"index": 2, "relevance_score": 0.5}]},
        {
            "results": [
                {"index": 0, "relevance_score": 0.5},
                {"index": 0, "relevance_score": 0.4},
            ]
        },
        {"results": [{"index": 0, "relevance_score": True}]},
        {"results": [{"index": 0, "relevance_score": False}]},
        {"results": [{"index": 0, "relevance_score": None}]},
        {"results": [{"index": 0, "relevance_score": "0.5"}]},
        {"results": [{"index": 0, "relevance_score": float("nan")}]},
        {"results": [{"index": 0, "relevance_score": float("inf")}]},
        {"results": [{"index": 0, "relevance_score": float("-inf")}]},
        {"results": [{"index": 0, "relevance_score": 1e300}]},
        {"results": [{"index": 0, "relevance_score": 10**400}]},
    ],
)
def test_assetfeed_rejects_malformed_json_payloads(monkeypatch, bad_payload):
    _install_fake_requests(monkeypatch, response=_FakeResponse(bad_payload))
    reranker = AssetFeedReranker(api_key="test-key")

    with pytest.raises(ValueError):
        reranker.rerank_vector("query", _candidates())


def test_assetfeed_empty_results_list(monkeypatch):
    _install_fake_requests(monkeypatch, response=_FakeResponse({"results": []}))
    reranker = AssetFeedReranker(api_key="test-key", return_score="relevance")

    result = reranker.rerank_vector("query", _candidates())

    assert len(result) == 0
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert "_distance" not in result.column_names


@pytest.mark.parametrize(
    "method_name, score_col",
    [("rerank_vector", "_distance"), ("rerank_fts", "_score")],
)
@pytest.mark.parametrize("include_score_col", [False, True])
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_assetfeed_single_mode_score_column_handling(
    monkeypatch, method_name, score_col, include_score_col, return_score
):
    sessions = _install_fake_requests(
        monkeypatch,
        response=_FakeResponse(
            {
                "results": [
                    {"index": 0, "relevance_score": 0.25},
                    {"index": 1, "relevance_score": 1},
                ]
            }
        ),
    )
    candidates = _candidates(score_col if include_score_col else None)
    reranker = AssetFeedReranker(
        api_key="  test-key  ", top_n=2, return_score=return_score
    )

    result = getattr(reranker, method_name)("query", candidates)

    assert len(sessions) == 1
    assert sessions[0].headers["Authorization"] == "Bearer test-key"
    assert sessions[0].calls[0][1] == {
        "model": "assetfeed/assetfeed-rerank-v1",
        "query": "query",
        "documents": ["first doc", "second doc"],
        "top_n": 2,
    }
    assert result["_rowid"].to_pylist() == [20, 10]
    assert result["_relevance_score"].to_pylist() == pytest.approx([1.0, 0.25])
    assert result.schema.field("_relevance_score").type == pa.float32()
    assert (score_col in result.column_names) == (
        include_score_col and return_score == "all"
    )


@pytest.mark.parametrize(
    "method_name, generated_col, preserved_col",
    [
        ("rerank_vector", "_distance", "_score"),
        ("rerank_fts", "_score", "_distance"),
    ],
)
def test_assetfeed_preserves_other_score_column(
    monkeypatch, method_name, generated_col, preserved_col
):
    _install_fake_requests(
        monkeypatch,
        response=_FakeResponse(
            {
                "results": [
                    {"index": 0, "relevance_score": 0.25},
                    {"index": 1, "relevance_score": 0.9},
                ]
            }
        ),
    )
    candidates = pa.table(
        {
            "text": ["first doc", "second doc"],
            "_rowid": [10, 20],
            generated_col: pa.array([0.1, 0.2], type=pa.float32()),
            preserved_col: pa.array([10.0, 20.0], type=pa.float32()),
        }
    )
    reranker = AssetFeedReranker(api_key="test-key", return_score="relevance")

    result = getattr(reranker, method_name)("query", candidates)

    assert generated_col not in result.column_names
    assert preserved_col in result.column_names
    assert result[preserved_col].to_pylist() == pytest.approx([20.0, 10.0])
    assert result["_rowid"].to_pylist() == [20, 10]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.25])
