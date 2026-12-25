# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pyarrow as pa
import pytest
import requests

from lancedb.embeddings import JinaEmbeddings
from lancedb.rerankers import AssetFeedReranker, JinaReranker

CANDIDATES = pa.table({"text": ["first", "second"], "_distance": [0.1, 0.2]})


@pytest.mark.parametrize(
    "send_request, expected",
    [
        pytest.param(
            lambda: JinaEmbeddings(api_key="key").compute_query_embeddings("query"),
            300,
            id="jina-embeddings",
        ),
        pytest.param(
            lambda: JinaReranker(api_key="key").rerank_vector("query", CANDIDATES),
            30,
            id="jina-reranker",
        ),
        pytest.param(
            lambda: AssetFeedReranker(api_key="key").rerank_vector("query", CANDIDATES),
            30,
            id="assetfeed-reranker",
        ),
    ],
)
def test_provider_requests_have_a_timeout(monkeypatch, send_request, expected):
    timeouts = []

    def send(self, request, **kwargs):
        timeouts.append(kwargs["timeout"])
        raise requests.ReadTimeout

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    with pytest.raises(requests.ReadTimeout):
        send_request()

    assert timeouts == [expected]
