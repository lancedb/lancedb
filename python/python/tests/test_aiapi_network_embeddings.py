# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from threading import Event
from types import SimpleNamespace

import lancedb
import pyarrow as pa
import pytest

from lancedb.embeddings import AIAPINetworkEmbeddings, get_registry
from lancedb.embeddings.aiapi_network import (
    DEFAULT_BATCH_SIZE,
    AIAPI_NETWORK_BASE_URL,
)
from lancedb.pydantic import LanceModel, Vector


SIZES = {
    "text-embedding-3-small": 1536,
    "text-embedding-3-large": 3072,
    "text-embedding-ada-002": 1536,
    "qwen3-embedding-4b": 2560,
    "custom-embed": 8,
}


@pytest.fixture
def aiapi_network_api(monkeypatch):
    """Exercise the real OpenAI client against a deterministic mock endpoint."""
    httpx = pytest.importorskip("httpx")
    openai = pytest.importorskip("openai")
    requests, responses, clients = [], [], []
    original_client = openai.OpenAI
    monkeypatch.setenv("AI_API_KEY", "test-aiapi-key")

    def respond(request):
        requests.append(request)
        if responses:
            return responses.pop(0)
        body = json.loads(request.content)
        data = []
        for index, text in enumerate(body["input"]):
            size = body.get("dimensions", SIZES[body["model"]])
            vector = [0.0] * size
            vector[0 if text == "alpha" else 1] = 1.0
            data.append({"index": index, "embedding": vector, "object": "embedding"})
        return httpx.Response(
            200,
            json={
                "object": "list",
                "model": body["model"],
                # The index, not response order, determines the input row.
                "data": data[::-1],
                "usage": {"prompt_tokens": len(data), "total_tokens": len(data)},
            },
        )

    def client(**kwargs):
        assert kwargs["max_retries"] == 0
        instance = original_client(
            **kwargs,
            http_client=httpx.Client(
                transport=httpx.MockTransport(respond), trust_env=False
            ),
        )
        clients.append(instance)
        return instance

    monkeypatch.setattr(openai, "OpenAI", client)
    yield requests, responses
    for client in clients:
        client.close()


def test_request_shape(aiapi_network_api):
    requests, _ = aiapi_network_api
    func = get_registry().get("aiapi-network").create()
    assert isinstance(func, AIAPINetworkEmbeddings)
    assert func.ndims() == 1536
    assert len(func.compute_source_embeddings(["alpha"])[0]) == 1536
    assert len(func.compute_query_embeddings("alpha")[0]) == 1536
    assert len(requests) == 2
    for request in requests:
        assert str(request.url) == f"{AIAPI_NETWORK_BASE_URL}/embeddings"
        assert request.headers["authorization"] == "Bearer test-aiapi-key"
        assert json.loads(request.content) == {
            "model": "text-embedding-3-small",
            "input": ["alpha"],
            "encoding_format": "float",
        }


def test_inherited_openai_settings_are_not_sent(aiapi_network_api, monkeypatch):
    requests, _ = aiapi_network_api
    monkeypatch.setenv(
        "OPENAI_CUSTOM_HEADERS", "authorization: Bearer other\nX-API-Key: other"
    )
    monkeypatch.setenv("OPENAI_ORG_ID", "org-other")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj-other")
    AIAPINetworkEmbeddings.create().compute_query_embeddings("alpha")
    headers = requests[0].headers
    assert headers.get_list("authorization") == ["Bearer test-aiapi-key"]
    assert "x-api-key" not in headers
    assert "openai-organization" not in headers
    assert "openai-project" not in headers


@pytest.mark.parametrize(
    "name, size",
    [
        ("text-embedding-3-large", 3072),
        ("text-embedding-ada-002", 1536),
        ("qwen3-embedding-4b", 2560),
    ],
)
def test_known_model_sizes(aiapi_network_api, name, size):
    requests, _ = aiapi_network_api
    func = AIAPINetworkEmbeddings.create(name=name)
    assert func.ndims() == size
    assert len(func.compute_query_embeddings("alpha")[0]) == size
    body = json.loads(requests[0].content)
    assert body["model"] == name
    assert "dimensions" not in body


def test_dimensions_sent_only_for_flexible_models(aiapi_network_api):
    requests, _ = aiapi_network_api
    func = AIAPINetworkEmbeddings.create(name="text-embedding-3-small", dim=256)
    assert func.ndims() == 256
    assert len(func.compute_query_embeddings("alpha")[0]) == 256
    AIAPINetworkEmbeddings.create(
        name="qwen3-embedding-4b", dim=2560
    ).compute_query_embeddings("alpha")
    bodies = [json.loads(r.content) for r in requests]
    assert bodies[0]["dimensions"] == 256
    assert "dimensions" not in bodies[1]


def test_other_model_needs_dim(aiapi_network_api):
    requests, _ = aiapi_network_api
    with pytest.raises(ValueError):
        AIAPINetworkEmbeddings.create(name="custom-embed")
    func = AIAPINetworkEmbeddings.create(name="custom-embed", dim=8)
    assert len(func.compute_query_embeddings("alpha")[0]) == 8
    assert "dimensions" not in json.loads(requests[0].content)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name": "text-embedding-ada-002", "dim": 512},
        {"name": "qwen3-embedding-4b", "dim": 1536},
        {"name": "text-embedding-3-small", "dim": 1537},
        {"name": "custom-embed"},
        {"batch_size": 2049},
        {"dim": True},
    ],
)
def test_invalid_configuration(kwargs):
    with pytest.raises(ValueError):
        AIAPINetworkEmbeddings.create(**kwargs)


def test_batching_and_response_order(aiapi_network_api):
    requests, _ = aiapi_network_api
    func = AIAPINetworkEmbeddings.create(batch_size=2)
    result = func.compute_source_embeddings(["alpha", "beta", "gamma"])
    assert [vector[:2] for vector in result] == [[1, 0], [0, 1], [0, 1]]
    assert [json.loads(r.content)["input"] for r in requests] == [
        ["alpha", "beta"],
        ["gamma"],
    ]


def test_default_batch_is_256(aiapi_network_api):
    requests, _ = aiapi_network_api
    func = AIAPINetworkEmbeddings.create()
    func.compute_source_embeddings([f"text {i}" for i in range(260)])
    assert DEFAULT_BATCH_SIZE == 256
    assert [len(json.loads(r.content)["input"]) for r in requests] == [256, 4]


def test_null_and_empty_inputs(aiapi_network_api):
    requests, _ = aiapi_network_api
    func = AIAPINetworkEmbeddings.create()
    result = func.compute_source_embeddings(pa.array(["alpha", None, "", "beta"]))
    assert [vector and vector[:2] for vector in result] == [[1, 0], None, None, [0, 1]]
    assert [json.loads(r.content)["input"] for r in requests] == [["alpha", "beta"]]
    assert func.compute_source_embeddings([None, ""]) == [None, None]
    assert len(requests) == 1


def test_concurrent_batches_retry_only_failed_request(monkeypatch):
    beta_started = Event()
    requests = []

    def request(self, batch):
        text = batch[0]
        requests.append(text)
        if text == "beta":
            beta_started.set()
        elif requests.count("alpha") == 1:
            if not beta_started.wait(timeout=5):
                pytest.fail("The second batch did not start concurrently")
            raise TimeoutError("retry this batch")
        value = 1.0 if text == "alpha" else 2.0
        return [SimpleNamespace(index=0, embedding=[value] * self.ndims())]

    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", lambda *_: None)
    monkeypatch.setattr(AIAPINetworkEmbeddings, "_client", object())
    monkeypatch.setattr(AIAPINetworkEmbeddings, "_request", request)
    func = AIAPINetworkEmbeddings.create(batch_size=1, max_concurrency=2, max_retries=1)
    result = func.compute_source_embeddings_with_retry(["alpha", None, "", "beta"])
    assert result == [[1.0] * 1536, None, None, [2.0] * 1536]
    assert sorted(requests) == ["alpha", "alpha", "beta"]


def test_table_ingest_and_search(aiapi_network_api, tmp_path):
    requests, _ = aiapi_network_api
    func = AIAPINetworkEmbeddings.create()

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("documents", schema=Document)
    table.add([{"text": "alpha"}, {"text": "beta"}])
    assert table.search("alpha").limit(1).to_list()[0]["text"] == "alpha"
    assert [json.loads(r.content)["input"] for r in requests] == [
        ["alpha", "beta"],
        ["alpha"],
    ]


@pytest.mark.parametrize(
    "method",
    ["compute_query_embeddings", "compute_source_embeddings", "generate_embeddings"],
)
def test_query_paths_run_subclass_overrides(aiapi_network_api, method):
    def override(self, texts, *args, **kwargs):
        rows = getattr(AIAPINetworkEmbeddings, method)(self, texts)
        return [[-x for x in row] for row in rows]

    func = type("Negated", (AIAPINetworkEmbeddings,), {method: override}).create()
    expected = [
        [-x for x in row] for row in AIAPINetworkEmbeddings.create()._embed("a")
    ]
    assert func.compute_query_embeddings("a") == expected
    assert func.compute_query_embeddings_with_retry("a") == expected
    if method != "compute_query_embeddings":
        assert func.compute_source_embeddings_with_retry(["a"]) == expected


def test_missing_api_key(monkeypatch):
    pytest.importorskip("openai")
    monkeypatch.delenv("AI_API_KEY", raising=False)
    with pytest.raises(Exception, match="AI_API_KEY"):
        AIAPINetworkEmbeddings.create().compute_query_embeddings("alpha")


def test_api_key_is_sensitive(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {"k": "secret-value"})
    assert AIAPINetworkEmbeddings.sensitive_keys() == ["api_key"]
    func = registry.get("aiapi-network").create(api_key="$var:k")
    assert "secret-value" not in repr(func)


@pytest.mark.parametrize(
    "payload",
    [
        {"data": []},
        {"data": [{"index": 0, "embedding": [0.0, 1.0]}]},
        {"data": [{"index": 3, "embedding": [0.0] * 1536}]},
        {"data": [{"index": 0, "embedding": [float("nan")] + [0.0] * 1535}]},
    ],
)
def test_invalid_responses(aiapi_network_api, payload):
    httpx = pytest.importorskip("httpx")
    _, responses = aiapi_network_api
    responses.append(
        httpx.Response(200, content=json.dumps(payload, allow_nan=True).encode("utf-8"))
    )
    func = AIAPINetworkEmbeddings.create()
    with pytest.raises(Exception):
        func.compute_source_embeddings(["alpha"])


def test_retry_only_failed_request(aiapi_network_api, monkeypatch):
    httpx = pytest.importorskip("httpx")
    requests, responses = aiapi_network_api
    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", lambda *_: None)
    responses.append(httpx.Response(503, json={"error": {"message": "busy"}}))
    func = AIAPINetworkEmbeddings.create(max_retries=2)
    result = func.compute_source_embeddings_with_retry(["alpha"])
    assert result[0][0] == 1
    assert len(requests) == 2


def test_no_retry_on_auth_error(aiapi_network_api, monkeypatch):
    httpx = pytest.importorskip("httpx")
    requests, responses = aiapi_network_api
    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", lambda *_: None)
    responses.append(httpx.Response(401, json={"error": {"message": "bad key"}}))
    func = AIAPINetworkEmbeddings.create(max_retries=3)
    with pytest.raises(Exception):
        func.compute_source_embeddings_with_retry(["alpha"])
    assert len(requests) == 1


def test_aiapi_network_client_copy_deepcopy_pickle_with_fake_client(monkeypatch):
    import copy
    import pickle
    import threading
    from types import SimpleNamespace

    class FakeOpenAI:
        def __init__(self, *, base_url, api_key, max_retries):
            self.base_url = base_url
            self.api_key = api_key
            self.max_retries = max_retries
            self._lock = threading.Lock()

    monkeypatch.setattr(
        "lancedb.embeddings.aiapi_network.attempt_import_or_raise",
        lambda name: SimpleNamespace(OpenAI=FakeOpenAI),
    )
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {})
    registry.set_var("k1", "secret-one")
    registry.set_var("k2", "secret-two")

    provider = AIAPINetworkEmbeddings.create(api_key="$var:k1")
    orig_client = provider._client
    assert orig_client.api_key == "secret-one"

    # Unrelated copies reuse the existing client/pool.
    assert provider.model_copy()._client is orig_client
    assert provider.model_copy(update={})._client is orig_client
    assert provider.model_copy(update={"batch_size": 2})._client is orig_client

    # Changing api_key drops _client without leaking secrets into metadata.
    rekeyed = provider.model_copy(update={"api_key": "$var:k2"})
    assert "_client" not in rekeyed.__dict__
    rekeyed_client = rekeyed._client
    assert rekeyed_client is not orig_client
    assert rekeyed_client.api_key == "secret-two"
    assert provider._client is orig_client
    assert "secret-two" not in str(rekeyed.safe_model_dump())

    # deep=True strips _client before Pydantic deep-copies locks.
    deep_copied = provider.model_copy(deep=True)
    assert "_client" not in deep_copied.__dict__
    assert provider._client is orig_client
    deep_updated = provider.model_copy(deep=True, update={"batch_size": 4})
    assert "_client" not in deep_updated.__dict__
    assert deep_updated.batch_size == 4
    assert provider._client is orig_client

    # copy.deepcopy drops _client and preserves DAG memo identity.
    pair = copy.deepcopy([provider, provider])
    assert pair[0] is pair[1]
    assert "_client" not in pair[0].__dict__
    assert provider._client is orig_client
    assert pair[0]._client is not orig_client

    # pickle excludes _client without mutating provider.
    restored = pickle.loads(pickle.dumps(provider))
    assert provider._client is orig_client
    assert "_client" not in restored.__dict__
    assert restored.safe_model_dump() == provider.safe_model_dump()
    restored_client = restored._client
    assert restored_client is not orig_client
    assert restored_client.api_key == "secret-one"


def test_aiapi_network_api_client_copy_deepcopy_pickle(aiapi_network_api, monkeypatch):
    import copy
    import pickle

    requests, _ = aiapi_network_api
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {})
    registry.set_var("rotated", "rotated-aiapi-key")
    provider = AIAPINetworkEmbeddings.create()
    provider.compute_query_embeddings("alpha")
    orig_client = provider._client

    rekeyed = provider.model_copy(update={"api_key": "$var:rotated"})
    rekeyed.compute_query_embeddings("alpha")
    provider.compute_query_embeddings("alpha")

    deep_copied = copy.deepcopy(provider)
    assert "_client" not in deep_copied.__dict__
    deep_copied.compute_query_embeddings("alpha")

    model_deep_copied = provider.model_copy(deep=True)
    assert "_client" not in model_deep_copied.__dict__
    model_deep_copied.compute_query_embeddings("alpha")

    restored = pickle.loads(pickle.dumps(provider))
    assert "_client" not in restored.__dict__
    restored.compute_query_embeddings("alpha")

    assert provider._client is orig_client
    assert [r.headers["authorization"] for r in requests] == [
        "Bearer test-aiapi-key",
        "Bearer rotated-aiapi-key",
        "Bearer test-aiapi-key",
        "Bearer test-aiapi-key",
        "Bearer test-aiapi-key",
        "Bearer test-aiapi-key",
    ]
