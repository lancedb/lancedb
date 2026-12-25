# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
import types

import pytest

from lancedb.embeddings.assetfeed import AssetFeedEmbeddings
from lancedb.embeddings.bedrock import BedRockText
from lancedb.embeddings.cohere import CohereEmbeddingFunction
from lancedb.embeddings.hopscotch import HopscotchEmbeddings
from lancedb.embeddings.jinaai import JinaEmbeddings
from lancedb.embeddings.nvidia import NvidiaEmbeddings


def _fake_openai_module(monkeypatch):
    created = []

    class FakeOpenAI:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            created.append(self)

    module = types.ModuleType("openai")
    module.OpenAI = FakeOpenAI
    module.OpenAIError = RuntimeError
    monkeypatch.setitem(sys.modules, "openai", module)
    return created


def test_nvidia_client_invalidated_on_in_place_mutation(monkeypatch):
    created = _fake_openai_module(monkeypatch)
    monkeypatch.setenv("NVIDIA_API_KEY", "nv-host-secret")

    emb = NvidiaEmbeddings()
    first = emb._client
    assert first.kwargs["api_key"] == "nv-host-secret"

    # Unrelated execution option keeps the cached client.
    emb.batch_size = 2
    assert emb._client is first

    # Switching to a custom endpoint must drop the cached hosted client and key.
    emb.base_url = "https://custom-nim.example/v1"
    assert "_client" not in emb.__dict__
    second = emb._client
    assert second is not first
    assert second.kwargs["base_url"] == "https://custom-nim.example/v1"
    assert second.kwargs["api_key"] == "not-required"

    emb.api_key = "custom-key"
    assert "_client" not in emb.__dict__
    third = emb._client
    assert third is not second
    assert third.kwargs["api_key"] == "custom-key"
    assert len(created) == 3


def test_cohere_v2_client_invalidated_on_in_place_mutation(monkeypatch):
    created = []

    class FakeClientV2:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            created.append(self)

    cohere_mod = types.ModuleType("cohere")
    cohere_mod.ClientV2 = FakeClientV2
    httpx_mod = types.ModuleType("httpx")
    httpx_mod.Client = lambda **kwargs: types.SimpleNamespace(**kwargs)
    monkeypatch.setitem(sys.modules, "cohere", cohere_mod)
    monkeypatch.setitem(sys.modules, "httpx", httpx_mod)
    monkeypatch.setattr("lancedb.embeddings.cohere.version", lambda name: "5.20.0")

    emb = CohereEmbeddingFunction(
        name="embed-v4.0",
        base_url="https://cohere-one.example/v2",
        api_key="key-one",
        output_dimension=256,
    )
    first = emb._v2_client
    assert first.kwargs["base_url"] == "https://cohere-one.example/v2"
    assert first.kwargs["api_key"] == "key-one"

    emb.batch_size = 2
    assert emb._v2_client is first

    emb.base_url = "https://cohere-two.example/v2"
    assert "_v2_client" not in emb.__dict__
    second = emb._v2_client
    assert second is not first
    assert second.kwargs["base_url"] == "https://cohere-two.example/v2"

    emb.api_key = "key-two"
    assert "_v2_client" not in emb.__dict__
    third = emb._v2_client
    assert third is not second
    assert third.kwargs["api_key"] == "key-two"
    assert len(created) == 3


@pytest.mark.parametrize(
    ("cls", "env_var"),
    [
        (AssetFeedEmbeddings, "ASSETFEED_API_KEY"),
        (HopscotchEmbeddings, "HOPSCOTCH_API_KEY"),
    ],
    ids=["assetfeed", "hopscotch"],
)
def test_api_key_only_client_invalidated_on_in_place_mutation(
    monkeypatch, cls, env_var
):
    created = _fake_openai_module(monkeypatch)
    monkeypatch.setenv(env_var, "env-key")

    emb = cls(api_key="key-one")
    first = emb._client
    assert first.kwargs["api_key"] == "key-one"

    emb.batch_size = 2
    assert emb._client is first

    emb.api_key = "key-two"
    assert "_client" not in emb.__dict__
    second = emb._client
    assert second is not first
    assert second.kwargs["api_key"] == "key-two"
    assert len(created) == 2


def test_bedrock_client_invalidated_on_in_place_mutation(monkeypatch):
    created = []

    class FakeSession:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def client(self, service_name, **kwargs):
            record = types.SimpleNamespace(
                service_name=service_name,
                session_kwargs=self.kwargs,
                kwargs=kwargs,
            )
            created.append(record)
            return record

    class FakeConfig:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    boto3_mod = types.ModuleType("boto3")
    boto3_mod.Session = FakeSession
    botocore_mod = types.ModuleType("botocore")
    botocore_mod.config = types.SimpleNamespace(Config=FakeConfig)
    botocore_mod.session = types.SimpleNamespace(
        Session=lambda profile=None: types.SimpleNamespace(profile=profile)
    )
    botocore_mod.credentials = types.SimpleNamespace(
        DeferredRefreshableCredentials=lambda **kw: kw
    )
    monkeypatch.setitem(sys.modules, "boto3", boto3_mod)
    monkeypatch.setitem(sys.modules, "botocore", botocore_mod)

    emb = BedRockText(region="us-east-1")
    first = emb.client
    assert first.kwargs["region_name"] == "us-east-1"

    emb.batch_size = 4
    assert emb.client is first

    emb.region = "us-west-2"
    assert "client" not in emb.__dict__
    second = emb.client
    assert second is not first
    assert second.kwargs["region_name"] == "us-west-2"

    emb.profile_name = "dev-profile"
    assert "client" not in emb.__dict__
    third = emb.client
    assert third is not second
    assert third.session_kwargs["profile_name"] == "dev-profile"

    emb.assumed_role = "arn:aws:iam::123456789012:role/test"
    assert "client" not in emb.__dict__
    fourth = emb.client
    assert fourth is not third

    emb.role_session_name = "custom-session"
    assert "client" not in emb.__dict__
    fifth = emb.client
    assert fifth is not fourth
    assert (
        len([record for record in created if record.service_name == "bedrock-runtime"])
        == 5
    )


def test_jina_session_invalidated_on_in_place_mutation():
    pytest.importorskip("requests")

    emb = JinaEmbeddings(api_key="key-one")
    first = emb._session
    assert first.headers["Authorization"] == "Bearer key-one"

    # The model name is sent with each request, so the session stays valid.
    emb.name = "jina-embeddings-v3"
    emb.batch_size = 2
    assert emb._session is first

    emb.api_key = "key-two"
    assert emb._session is not first
    assert emb._session.headers["Authorization"] == "Bearer key-two"
