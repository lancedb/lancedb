# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
import types

import pytest

from lancedb.rerankers import (
    AssetFeedReranker,
    CohereReranker,
    CrossEncoderReranker,
    JinaReranker,
    OpenaiReranker,
    TypeSafeReranker,
    VoyageAIReranker,
)
from lancedb.rerankers.watsonx import WatsonxReranker


def _fake_module(monkeypatch, name, **attrs):
    module = types.ModuleType(name)
    for attr, value in attrs.items():
        setattr(module, attr, value)
    monkeypatch.setitem(sys.modules, name, module)
    return module


@pytest.mark.parametrize(
    ("cls", "sdk", "client_name", "kwargs"),
    [
        (OpenaiReranker, "openai", "OpenAI", {}),
        (CohereReranker, "cohere", "Client", {}),
        (VoyageAIReranker, "voyageai", "Client", {"model_name": "rerank-2.5"}),
        (TypeSafeReranker, "typesafe_sdk", "TypeSafeClient", {}),
    ],
    ids=["openai", "cohere", "voyageai", "typesafe"],
)
def test_sdk_client_rebuilt_when_api_key_changes(
    monkeypatch, cls, sdk, client_name, kwargs
):
    def client(api_key):
        return types.SimpleNamespace(api_key=api_key)

    _fake_module(monkeypatch, sdk, **{client_name: client})

    reranker = cls(api_key="key-one", **kwargs)
    first = reranker._client
    assert first.api_key == "key-one"

    # The model is sent with each request, so the client can be reused.
    reranker.model_name = "another-model"
    assert reranker._client is first

    reranker.api_key = "key-two"
    assert reranker._client.api_key == "key-two"


@pytest.mark.parametrize("cls", [JinaReranker, AssetFeedReranker])
def test_http_session_rebuilt_when_api_key_changes(cls):
    reranker = cls(api_key="key-one")
    first = reranker._client
    assert first.headers["Authorization"] == "Bearer key-one"

    reranker.model_name = "another-model"
    assert reranker._client is first

    reranker.api_key = "key-two"
    assert reranker._client.headers["Authorization"] == "Bearer key-two"


def test_watsonx_client_rebuilt_when_connection_settings_change(monkeypatch):
    _fake_module(monkeypatch, "ibm_watsonx_ai", Credentials=types.SimpleNamespace)
    _fake_module(
        monkeypatch,
        "ibm_watsonx_ai.foundation_models",
        Rerank=types.SimpleNamespace,
    )

    reranker = WatsonxReranker(api_key="key-one", project_id="project-one")
    first = reranker._client
    reranker.top_n = 3
    assert reranker._client is first

    reranker.model_name = "another-model"
    assert reranker._client.model_id == "another-model"

    reranker.api_key = "key-two"
    assert reranker._client.credentials.api_key == "key-two"

    reranker.url = "https://eu-de.ml.cloud.ibm.com"
    assert reranker._client.credentials.url == "https://eu-de.ml.cloud.ibm.com"

    reranker.project_id = "project-two"
    assert reranker._client.project_id == "project-two"

    reranker.project_id = None
    reranker.space_id = "space-one"
    assert reranker._client.space_id == "space-one"
    assert not hasattr(reranker._client, "project_id")


def test_cross_encoder_reloaded_when_load_settings_change(monkeypatch):
    def cross_encoder(model_name, **kwargs):
        return types.SimpleNamespace(model_name=model_name, **kwargs)

    _fake_module(monkeypatch, "torch")
    _fake_module(monkeypatch, "sentence_transformers", CrossEncoder=cross_encoder)

    reranker = CrossEncoderReranker(model_name="model-one", device="cpu")
    first = reranker.model
    reranker.batch_size = 8
    assert reranker.model is first

    reranker.model_name = "model-two"
    assert reranker.model.model_name == "model-two"

    reranker.device = "cuda"
    assert reranker.model.device == "cuda"

    reranker.trust_remote_code = False
    assert reranker.model.trust_remote_code is False

    reranker.kwargs = {"max_length": 128}
    assert reranker.model.max_length == 128
