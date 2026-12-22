# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import io
import json

from PIL import Image
import pytest

from lancedb.embeddings import get_registry


def _png_bytes() -> bytes:
    with io.BytesIO() as buf:
        Image.new("RGB", (8, 8), "red").save(buf, format="PNG")
        return buf.getvalue()


@pytest.mark.parametrize(
    "response",
    [
        {},
        {"embeddings": None},
        {"embeddings": "not-a-list"},
        {"embeddings": {0: [0.1, 0.2]}},
        {"embeddings": {"float": [[0.1, 0.2]]}},
        {"embeddings": []},
        {"embeddings": [[0.1, 0.2], [0.3, 0.4]]},
    ],
)
def test_bedrock_text_cohere_rejects_invalid_embedding_counts(monkeypatch, response):
    model = (
        get_registry()
        .get("bedrock-text")
        .create(name="cohere.embed-multilingual-v3", max_retries=0)
    )
    monkeypatch.setattr(
        type(model),
        "_invoke_model",
        lambda self, body, *, max_retries=0, stop=None: response,
    )

    with pytest.raises(ValueError, match="Bedrock Cohere"):
        model.compute_source_embeddings(["hello"])

    with pytest.raises(ValueError, match="Bedrock Cohere"):
        model.compute_query_embeddings("hello")


def test_bedrock_text_cohere_preserves_valid_and_skipped_inputs(monkeypatch):
    model = (
        get_registry()
        .get("bedrock-text")
        .create(name="cohere.embed-english-v3", max_retries=0)
    )
    calls = []

    def fake_invoke(self, body, *, max_retries=0, stop=None):
        payload = json.loads(body)
        calls.append(payload)
        return {"embeddings": [[1.0, 2.0] for _ in payload["texts"]]}

    monkeypatch.setattr(type(model), "_invoke_model", fake_invoke)

    assert model.compute_source_embeddings(["alpha", "", None, "beta"]) == [
        [1.0, 2.0],
        None,
        None,
        [1.0, 2.0],
    ]
    assert model.compute_query_embeddings("query") == [[1.0, 2.0]]
    assert [call["texts"] for call in calls] == [["alpha", "beta"], ["query"]]


@pytest.mark.parametrize(
    "response",
    [
        {},
        {"embeddings": None},
        {"embeddings": [[0.1, 0.2]]},
        {"embeddings": {}},
        {"embeddings": {"float": None}},
        {"embeddings": {"float": "not-a-list"}},
        {"embeddings": {"float": {0: [0.1, 0.2]}}},
        {"embeddings": {"float": []}},
        {"embeddings": {"float": [[0.1, 0.2], [0.3, 0.4]]}},
    ],
)
def test_bedrock_image_cohere_rejects_invalid_embedding_counts(monkeypatch, response):
    model = (
        get_registry()
        .get("bedrock-image")
        .create(name="cohere.embed-v4:0", max_retries=0)
    )
    monkeypatch.setattr(
        type(model),
        "_invoke_model",
        lambda self, body, *, max_retries=0, stop=None: response,
    )

    with pytest.raises(ValueError, match="Bedrock Cohere"):
        model.compute_source_embeddings([_png_bytes()])

    with pytest.raises(ValueError, match="Bedrock Cohere"):
        model.compute_query_embeddings("sunset")

    with pytest.raises(ValueError, match="Bedrock Cohere"):
        model.compute_query_embeddings(Image.new("RGB", (8, 8), "blue"))


def test_bedrock_image_cohere_preserves_valid_and_skipped_inputs(monkeypatch):
    model = (
        get_registry()
        .get("bedrock-image")
        .create(name="cohere.embed-v4:0", max_retries=0)
    )
    calls = []

    def fake_invoke(self, body, *, max_retries=0, stop=None):
        calls.append(body)
        return {"embeddings": {"float": [[0.5, 0.25]]}}

    monkeypatch.setattr(type(model), "_invoke_model", fake_invoke)

    assert model.compute_source_embeddings([_png_bytes(), None]) == [
        [0.5, 0.25],
        None,
    ]
    assert model.compute_query_embeddings("sunset") == [[0.5, 0.25]]
    assert model.compute_query_embeddings(Image.new("RGB", (8, 8), "blue")) == [
        [0.5, 0.25]
    ]
    assert len(calls) == 3


@pytest.mark.parametrize("provider", ["bedrock-text", "bedrock-image"])
def test_bedrock_copy_client_settings(monkeypatch, provider):
    from types import SimpleNamespace
    from lancedb.embeddings import bedrock

    sessions = []

    def session(**kwargs):
        sessions.append(kwargs)
        return object()

    monkeypatch.setattr(
        bedrock, "attempt_import_or_raise", lambda _: SimpleNamespace(Session=session)
    )
    original = get_registry().get(provider).create(region="us-east-1")
    monkeypatch.setattr(
        type(original), "_runtime_client", lambda self, session: (self.region, session)
    )
    client = original.client
    copied = original.model_copy(update={"region": "eu-west-1"})
    assert len(sessions) == 1
    assert copied.client[0] == "eu-west-1"
    assert copied.client is copied.client
    assert original.client is client
    assert original.model_copy(update={"batch_size": 2}).client is client
    if provider == "bedrock-text":
        other = original.model_copy(update={"profile_name": "second"})
        assert other.client is not client
        assert sessions[-1]["profile_name"] == "second"


def test_bedrock_copy_client_settings_deep():
    import threading

    original = get_registry().get("bedrock-text").create()
    original.__dict__["client"] = threading.Lock()
    copied = original.model_copy(deep=True, update={"region": "eu-west-1"})
    assert "client" not in copied.__dict__
    assert "client" in original.__dict__


def test_bedrock_pathlike_source(tmp_path, monkeypatch):
    path = tmp_path / "photo.png"
    path.write_bytes(_png_bytes())
    func = get_registry().get("bedrock-image").create()
    monkeypatch.setattr(type(func), "_embed", lambda *args, **kwargs: [1.0])
    assert func.compute_source_embeddings(path) == [[1.0]]
    assert func.compute_source_embeddings([None, path]) == [None, [1.0]]
