# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from unittest.mock import Mock

import pyarrow as pa
import pytest
import requests

from lancedb.rerankers import JinaReranker


@pytest.mark.parametrize(
    "status, body",
    [
        (401, b'{"detail": "Invalid API key"}'),
        (429, b'{"error": "Rate limit exceeded"}'),
        (502, b"<html>Bad Gateway</html>"),
    ],
)
def test_jina_reranker_preserves_http_errors(status, body):
    response = requests.Response()
    response.status_code = status
    response.url = "https://api.jina.ai/v1/rerank"
    response._content = body
    reranker = JinaReranker(api_key="test-key")
    reranker._client = Mock(spec=requests.Session)
    reranker._client.post.return_value = response
    candidates = pa.table({"text": ["a document"], "_distance": [0.1]})

    with pytest.raises(requests.HTTPError) as error:
        reranker.rerank_vector("query", candidates)

    assert error.value.response is response
    assert str(status) in str(error.value)


def test_jina_reranker_accepts_successful_response():
    response = requests.Response()
    response.status_code = 200
    response._content = b'{"results": [{"index": 1, "relevance_score": 0.9}]}'
    reranker = JinaReranker(api_key="test-key")
    reranker._client = Mock(spec=requests.Session)
    reranker._client.post.return_value = response
    candidates = pa.table(
        {"text": ["first document", "second document"], "_distance": [0.1, 0.2]}
    )

    result = reranker.rerank_vector("query", candidates)

    assert result["text"].to_pylist() == ["second document"]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9])
    assert "_distance" not in result.column_names


@pytest.mark.parametrize(
    "score",
    [
        16777218,
        -33554432,
        1208925819614629174706176,
        340282346638528859811704183484516925440,
    ],
)
def test_jina_reranker_accepts_large_integer_scores(score):
    body = f'{{"results": [{{"index": 0, "relevance_score": {score}}}]}}'.encode()
    candidates = pa.table({"text": ["a document"], "_distance": [0.1]})

    result = jina_with_body(body).rerank_vector("query", candidates)

    assert result["text"].to_pylist() == ["a document"]
    assert result["_relevance_score"].to_pylist() == [float(score)]


def jina_with_body(body: bytes, status: int = 200, **kwargs) -> JinaReranker:
    response = requests.Response()
    response.status_code = status
    response._content = body
    reranker = JinaReranker(api_key="test-key", **kwargs)
    reranker._client = Mock(spec=requests.Session)
    reranker._client.post.return_value = response
    return reranker


@pytest.mark.parametrize(
    "api_key, env_key",
    [(None, None), ("", None), (None, ""), ("", ""), (None, " \n"), ("  ", None)],
)
def test_jina_reranker_rejects_missing_or_blank_api_key(monkeypatch, api_key, env_key):
    if env_key is None:
        monkeypatch.delenv("JINA_API_KEY", raising=False)
    else:
        monkeypatch.setenv("JINA_API_KEY", env_key)

    with pytest.raises(ValueError, match="JINA_API_KEY not set"):
        JinaReranker(api_key=api_key)._client


@pytest.mark.parametrize("env_key", [None, "env-secret"])
@pytest.mark.parametrize("bad_key", [123, True, False, ["secret"]])
def test_jina_reranker_handles_non_string_api_key(monkeypatch, env_key, bad_key):
    if env_key is None:
        monkeypatch.delenv("JINA_API_KEY", raising=False)
    else:
        monkeypatch.setenv("JINA_API_KEY", env_key)
    session_ctor = Mock(side_effect=AssertionError("should not create HTTP session"))
    monkeypatch.setattr(requests, "Session", session_ctor)
    candidates = pa.table({"text": ["a document"], "_distance": [0.1]})

    with pytest.raises(ValueError, match="api_key must be a string or None"):
        JinaReranker(api_key=bad_key).rerank_vector("query", candidates)

    session_ctor.assert_not_called()


@pytest.mark.parametrize(
    "api_key, env_key, expected",
    [
        ("explicit-key", "", "explicit-key"),
        ("explicit-key", "env-key", "explicit-key"),
        (None, "env-key", "env-key"),
        ("", "env-key", "env-key"),
        ("  ", "env-key", "env-key"),
    ],
)
def test_jina_reranker_resolves_api_key(monkeypatch, api_key, env_key, expected):
    monkeypatch.setenv("JINA_API_KEY", env_key)

    client = JinaReranker(api_key=api_key)._client

    assert client.headers["Authorization"] == f"Bearer {expected}"


@pytest.mark.parametrize("api_key", [None, "", "  "])
def test_jina_reranker_does_not_persist_env_api_key(monkeypatch, api_key):
    import copy
    import pickle

    monkeypatch.setenv("JINA_API_KEY", "env-secret-1")
    reranker = JinaReranker(api_key=api_key)

    assert reranker._client.headers["Authorization"] == "Bearer env-secret-1"
    assert reranker.api_key == api_key
    raw = pickle.dumps(reranker)
    assert b"env-secret-1" not in raw

    monkeypatch.setenv("JINA_API_KEY", "env-secret-2")
    restored = pickle.loads(raw)
    copied = copy.deepcopy(reranker)
    assert restored.api_key == api_key
    assert restored._client.headers["Authorization"] == "Bearer env-secret-2"
    assert copied.api_key == api_key
    assert copied._client.headers["Authorization"] == "Bearer env-secret-2"


@pytest.mark.parametrize(
    "body",
    [
        b"null",
        b"[]",
        b"7",
        b'"results"',
        b"{}",
        b'{"error": "Something failed"}',
        b'{"results": null}',
        b'{"results": {}}',
        b'{"results": "abc"}',
        b'{"results": [null]}',
        b'{"results": [[0, 0.9]]}',
        b'{"results": [{"relevance_score": 0.9}]}',
        b'{"results": [{"index": 0}]}',
        b'{"results": [{"index": 0, "relevance_score": "high"}]}',
        b'{"results": [{"index": 0, "relevance_score": null}]}',
        b'{"results": [{"index": 0, "relevance_score": true}]}',
        b'{"results": [{"index": 0, "relevance_score": NaN}]}',
        b'{"results": [{"index": 0, "relevance_score": Infinity}]}',
        b'{"results": [{"index": 0, "relevance_score": -Infinity}]}',
        b'{"results": [{"index": 0, "relevance_score": 1e39}]}',
        b'{"results": [{"index": 0, "relevance_score": -1e39}]}',
        b'{"results": [{"index": 0, "relevance_score": ' + b"9" * 400 + b"}]}",
        b'{"detail": "   "}',
    ],
)
def test_jina_reranker_rejects_malformed_response(body):
    candidates = pa.table({"text": ["a document"], "_distance": [0.1]})

    with pytest.raises(RuntimeError, match="malformed rerank response"):
        jina_with_body(body).rerank_vector("query", candidates)


@pytest.mark.parametrize(
    "status, body",
    [
        (200, b""),
        (200, b"<html>ok</html>"),
        (204, b""),
    ],
)
def test_jina_reranker_rejects_invalid_json_on_success(status, body):
    candidates = pa.table({"text": ["a document"], "_distance": [0.1]})

    with pytest.raises(RuntimeError, match="malformed rerank response") as error:
        jina_with_body(body, status=status).rerank_vector("query", candidates)

    assert isinstance(error.value.__cause__, ValueError)


def test_jina_reranker_reports_error_detail():
    candidates = pa.table({"text": ["a document"], "_distance": [0.1]})

    with pytest.raises(RuntimeError, match="^Model not found$"):
        jina_with_body(b'{"detail": "Model not found"}').rerank_vector(
            "query", candidates
        )


@pytest.mark.parametrize(
    "method, search_score", [("rerank_vector", "_distance"), ("rerank_fts", "_score")]
)
@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_jina_reranker_return_score(method, search_score, return_score):
    reranker = jina_with_body(
        b'{"results": [{"index": 0, "relevance_score": 0.9}]}',
        return_score=return_score,
    )
    candidates = pa.table({"text": ["a document"], search_score: [0.1]})

    result = getattr(reranker, method)("query", candidates)

    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9])
    assert (search_score in result.column_names) == (return_score == "all")


@pytest.mark.parametrize("method", ["rerank_vector", "rerank_fts"])
def test_jina_reranker_accepts_results_without_search_score(method):
    reranker = jina_with_body(b'{"results": [{"index": 0, "relevance_score": 0.9}]}')

    result = getattr(reranker, method)("query", pa.table({"text": ["a document"]}))

    assert result.column_names == ["text", "_relevance_score"]
