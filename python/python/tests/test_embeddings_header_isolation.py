# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pytest

from lancedb.embeddings import get_registry
from lancedb.embeddings.trustedrouter import TRUSTEDROUTER_HEADERS


@pytest.mark.parametrize(
    "provider,key",
    [
        ("trustedrouter", "TRUSTEDROUTER_API_KEY"),
        ("martllm", "MARTLLM_API_KEY"),
        ("hopscotch", "HOPSCOTCH_API_KEY"),
        ("assetfeed", "ASSETFEED_API_KEY"),
        ("nvidia", "NVIDIA_API_KEY"),
    ],
)
def test_no_foreign_headers(provider, key, monkeypatch):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("openai")
    monkeypatch.setenv(key, "provider-key")
    monkeypatch.setenv(
        "OPENAI_CUSTOM_HEADERS", "authorization: Bearer other\nX-API-Key: other"
    )
    monkeypatch.setenv("OPENAI_ORG_ID", "org-other")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj-other")
    requests = []

    def respond(request):
        requests.append(request)
        return httpx.Response(200, json={"data": []})

    func = get_registry().get(provider).create()
    func._client._client = httpx.Client(transport=httpx.MockTransport(respond))
    with func._client as client:
        client.embeddings.create(
            model=func.name, input=["probe"], encoding_format="float"
        )
    assert len(requests) == 1
    headers = requests[0].headers
    assert {
        name: headers.get_list(name)
        for name in (
            "authorization",
            "x-api-key",
            "openai-organization",
            "openai-project",
        )
    } == {
        "authorization": ["Bearer provider-key"],
        "x-api-key": [],
        "openai-organization": [],
        "openai-project": [],
    }
    if provider == "trustedrouter":
        for name, value in TRUSTEDROUTER_HEADERS.items():
            assert headers[name] == value
