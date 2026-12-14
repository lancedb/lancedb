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
