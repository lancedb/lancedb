# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
import sys
from types import SimpleNamespace

import pyarrow as pa
import pytest
import requests

from lancedb.embeddings import (
    AssetFeedEmbeddings,
    CohereEmbeddingFunction,
    HopscotchEmbeddings,
    JinaEmbeddings,
    MartLLMEmbeddings,
    NvidiaEmbeddings,
    OpenAIEmbeddings,
    TrustedRouterEmbeddings,
    VoyageAIEmbeddingFunction,
    WatsonxEmbeddings,
)
from lancedb.rerankers import (
    CohereReranker,
    JinaReranker,
    NvidiaReranker,
    OpenaiReranker,
    VoyageAIReranker,
)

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


class FakeClient:
    """Stands in for a vendor SDK client, which puts the key in a header as it is."""

    def __init__(self, api_key=None, azure_ad_token=None, **kwargs):
        # Like the vendor SDKs, read the key from the environment when none is passed.
        assert api_key is None or azure_ad_token is None, "mutually exclusive"
        azure = "azure_endpoint" in kwargs
        env_var = "AZURE_OPENAI_API_KEY" if azure else "OPENAI_API_KEY"
        self.api_key = api_key if api_key is not None else os.environ.get(env_var)
        self.azure_ad_token = (
            azure_ad_token
            if azure_ad_token is not None
            else os.environ.get("AZURE_OPENAI_AD_TOKEN")
        )


def _shared_client(cls, build):
    build()
    return cls.client


@pytest.fixture
def fake_sdks(monkeypatch):
    sdk = SimpleNamespace(
        __version__="100.0.0",
        AzureOpenAI=FakeClient,
        Client=FakeClient,
        ClientV2=FakeClient,
        Credentials=FakeClient,
        Embeddings=lambda credentials, **_: credentials,
        OpenAI=FakeClient,
    )
    for name in (
        "cohere",
        "ibm_watsonx_ai",
        "ibm_watsonx_ai.foundation_models",
        "openai",
        "voyageai",
    ):
        monkeypatch.setitem(sys.modules, name, sdk)
    # These two keep one client for the whole process.
    monkeypatch.setattr(CohereEmbeddingFunction, "client", None)
    monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", None)


@pytest.mark.parametrize("source", ["argument", "environment"])
@pytest.mark.parametrize(
    "env_var, client",
    [
        pytest.param(
            "OPENAI_API_KEY",
            lambda key: OpenAIEmbeddings(api_key=key)._openai_client,
            id="openai-embeddings",
        ),
        pytest.param(
            "AZURE_OPENAI_API_KEY",
            lambda key: OpenAIEmbeddings(
                api_key=key, use_azure=True, azure_endpoint="https://example.com"
            )._openai_client,
            id="azure-openai-embeddings",
        ),
        pytest.param(
            "ASSETFEED_API_KEY",
            lambda key: AssetFeedEmbeddings(api_key=key)._client,
            id="assetfeed-embeddings",
        ),
        pytest.param(
            "HOPSCOTCH_API_KEY",
            lambda key: HopscotchEmbeddings(api_key=key)._client,
            id="hopscotch-embeddings",
        ),
        pytest.param(
            "MARTLLM_API_KEY",
            lambda key: MartLLMEmbeddings(api_key=key)._client,
            id="martllm-embeddings",
        ),
        pytest.param(
            "NVIDIA_API_KEY",
            lambda key: NvidiaEmbeddings(api_key=key)._client,
            id="nvidia-embeddings",
        ),
        pytest.param(
            "TRUSTEDROUTER_API_KEY",
            lambda key: TrustedRouterEmbeddings(api_key=key)._client,
            id="trustedrouter-embeddings",
        ),
        pytest.param(
            "WATSONX_API_KEY",
            lambda key: WatsonxEmbeddings(
                api_key=key, project_id="project"
            )._watsonx_client,
            id="watsonx-embeddings",
        ),
        pytest.param(
            "COHERE_API_KEY",
            lambda key: CohereReranker(api_key=key)._client,
            id="cohere-reranker",
        ),
        pytest.param(
            "OPENAI_API_KEY",
            lambda key: OpenaiReranker(api_key=key)._client,
            id="openai-reranker",
        ),
        pytest.param(
            "VOYAGE_API_KEY",
            lambda key: VoyageAIReranker(model_name="rerank-2", api_key=key)._client,
            id="voyageai-reranker",
        ),
    ],
)
def test_vendor_sdk_gets_key_without_newline(
    monkeypatch, fake_sdks, env_var, client, source
):
    api_key = "test-key\n"
    if source == "environment":
        monkeypatch.setenv(env_var, api_key)
        api_key = None

    assert client(api_key).api_key == "test-key"


@pytest.mark.parametrize(
    "env_var, client",
    [
        pytest.param(
            "COHERE_API_KEY",
            lambda: _shared_client(
                CohereEmbeddingFunction, CohereEmbeddingFunction()._init_client
            ),
            id="cohere-embeddings",
        ),
        pytest.param(
            "VOYAGE_API_KEY",
            VoyageAIEmbeddingFunction._get_client,
            id="voyageai-embeddings",
        ),
    ],
)
def test_vendor_sdk_gets_environment_key_without_newline(
    monkeypatch, fake_sdks, env_var, client
):
    monkeypatch.setenv(env_var, "test-key\n")

    assert client().api_key == "test-key"


def _cohere_v2(api_key):
    return CohereEmbeddingFunction(
        name="model",
        base_url="https://example.com",
        output_dimension=2,
        api_key=api_key,
    )


def test_cohere_endpoint_gets_only_its_own_key(monkeypatch, fake_sdks):
    monkeypatch.setattr("lancedb.embeddings.cohere.version", lambda _: "100.0.0")
    monkeypatch.setitem(sys.modules, "httpx", sys.modules["cohere"])
    monkeypatch.setenv("COHERE_API_KEY", "hosted-key")

    assert _cohere_v2("test-key\n")._v2_client.api_key == "test-key"
    # Not None or empty, for which the SDK would read the hosted key.
    assert _cohere_v2(" \n")._v2_client.api_key == " \n"


def test_blank_key_is_not_replaced_by_the_environment_key(monkeypatch, fake_sdks):
    monkeypatch.setenv("OPENAI_API_KEY", "env-key")
    monkeypatch.setenv("ASSETFEED_API_KEY", "env-key")

    assert OpenAIEmbeddings(api_key=" \n")._openai_client.api_key == " \n"
    assert AssetFeedEmbeddings(api_key=" \n")._client.api_key == " \n"


def test_azure_ad_token_may_end_with_a_newline(monkeypatch, fake_sdks):
    # The SDK prefers this token to a key from the environment.
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("AZURE_OPENAI_AD_TOKEN", "test-token\n")
    func = OpenAIEmbeddings(use_azure=True, azure_endpoint="https://example.com")

    assert func._openai_client.azure_ad_token == "test-token"
