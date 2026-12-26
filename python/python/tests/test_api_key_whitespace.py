# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pyarrow as pa
import pytest
import requests

from lancedb.embeddings import JinaEmbeddings
from lancedb.rerankers import JinaReranker, NvidiaReranker

CANDIDATES = pa.table({"text": ["first", "second"], "_distance": [0.1, 0.2]})


@pytest.mark.parametrize("source", ["argument", "environment"])
@pytest.mark.parametrize(
    "env_var, send_request",
    [
        pytest.param(
            "JINA_API_KEY",
            lambda key: JinaEmbeddings(api_key=key).compute_query_embeddings("query"),
            id="jina-embeddings",
        ),
        pytest.param(
            "JINA_API_KEY",
            lambda key: JinaReranker(api_key=key).rerank_vector("query", CANDIDATES),
            id="jina-reranker",
        ),
        pytest.param(
            "NVIDIA_API_KEY",
            lambda key: NvidiaReranker(api_key=key).rerank_vector("query", CANDIDATES),
            id="nvidia-reranker",
        ),
    ],
)
def test_api_key_may_end_with_a_newline(monkeypatch, env_var, send_request, source):
    # As read from a file, such as a mounted secret.
    api_key = "test-key\n"
    if source == "environment":
        monkeypatch.setenv(env_var, api_key)
        api_key = None
    authorization = []

    def send(self, request, **kwargs):
        authorization.append(request.headers["Authorization"])
        raise requests.ConnectionError

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    with pytest.raises(requests.ConnectionError):
        send_request(api_key)

    assert authorization == ["Bearer test-key"]
