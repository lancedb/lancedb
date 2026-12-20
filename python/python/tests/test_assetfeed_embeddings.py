# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from threading import Event
from types import SimpleNamespace

import lancedb
import pyarrow as pa
import pytest

from lancedb.embeddings import AssetFeedEmbeddings, get_registry
from lancedb.embeddings.assetfeed import ASSETFEED_BASE_URL
from lancedb.pydantic import LanceModel, Vector


@pytest.fixture
def assetfeed_api(monkeypatch):
    """Exercise the real OpenAI client against a deterministic mock endpoint."""
    httpx = pytest.importorskip("httpx")
    openai = pytest.importorskip("openai")
    requests, responses, clients = [], [], []
    original_client = openai.OpenAI
    monkeypatch.setenv("ASSETFEED_API_KEY", "test-assetfeed-key")

    def respond(request):
        requests.append(request)
        if responses:
            return responses.pop(0)
        body = json.loads(request.content)
        data = []
        for index, text in enumerate(body["input"]):
            vector = [0.0] * body["dimensions"]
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


@pytest.mark.parametrize("dim", [1024, 512, 256])
def test_request_shape(assetfeed_api, dim):
    requests, _ = assetfeed_api
    func = get_registry().get("assetfeed").create(dim=dim)
    assert isinstance(func, AssetFeedEmbeddings)
    assert func.ndims() == dim
    assert len(func.compute_source_embeddings(["alpha"])[0]) == dim
    assert len(func.compute_query_embeddings("alpha")[0]) == dim
    for request, input_type in zip(requests, ["document", "query"]):
        assert str(request.url) == f"{ASSETFEED_BASE_URL}/embeddings"
        assert request.headers["authorization"] == "Bearer test-assetfeed-key"
        assert json.loads(request.content) == {
            "model": "assetfeed/assetfeed-embed-v1",
            "input": ["alpha"],
            "dimensions": dim,
            "encoding_format": "float",
            "input_type": input_type,
        }


def test_default_dimension():
    assert AssetFeedEmbeddings.create().ndims() == 1024


def test_unsupported_dimension():
    with pytest.raises(ValueError):
        AssetFeedEmbeddings.create(dim=768)


def test_batch_size_limit():
    with pytest.raises(ValueError):
        AssetFeedEmbeddings.create(batch_size=65)


def test_batching_and_response_order(assetfeed_api):
    requests, _ = assetfeed_api
    func = AssetFeedEmbeddings.create(dim=256, batch_size=2)
    result = func.compute_source_embeddings(["alpha", "beta", "gamma"])
    assert [vector[:2] for vector in result] == [[1, 0], [0, 1], [0, 1]]
    assert [json.loads(r.content)["input"] for r in requests] == [
        ["alpha", "beta"],
        ["gamma"],
    ]


def test_default_batch_is_64(assetfeed_api):
    requests, _ = assetfeed_api
    func = AssetFeedEmbeddings.create(dim=256)
    func.compute_source_embeddings([f"text {i}" for i in range(70)])
    assert [len(json.loads(r.content)["input"]) for r in requests] == [64, 6]


def test_null_and_empty_inputs(assetfeed_api):
    requests, _ = assetfeed_api
    func = AssetFeedEmbeddings.create(dim=256)
    result = func.compute_source_embeddings(pa.array(["alpha", None, "", "beta"]))
    assert [vector and vector[:2] for vector in result] == [[1, 0], None, None, [0, 1]]
    assert [json.loads(r.content)["input"] for r in requests] == [["alpha", "beta"]]
    assert func.compute_source_embeddings([None, ""]) == [None, None]
    assert len(requests) == 1


def test_concurrent_batches_retry_only_failed_request(monkeypatch):
    beta_started = Event()
    requests = []

    def request(self, batch, input_type):
        text = batch[0]
        requests.append(text)
        if text == "beta":
            beta_started.set()
        elif requests.count("alpha") == 1:
            if not beta_started.wait(timeout=5):
                pytest.fail("The second batch did not start concurrently")
            raise TimeoutError("retry this batch")
        value = 1.0 if text == "alpha" else 2.0
        return [SimpleNamespace(index=0, embedding=[value] * self.dim)]

    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", lambda *_: None)
    monkeypatch.setattr(AssetFeedEmbeddings, "_client", object())
    monkeypatch.setattr(AssetFeedEmbeddings, "_request", request)
    func = AssetFeedEmbeddings.create(
        dim=256, batch_size=1, max_concurrency=2, max_retries=1
    )
    result = func.compute_source_embeddings_with_retry(["alpha", None, "", "beta"])
    assert result == [[1.0] * 256, None, None, [2.0] * 256]
    assert sorted(requests) == ["alpha", "alpha", "beta"]


def test_table_ingest_and_search(assetfeed_api, tmp_path):
    requests, _ = assetfeed_api
    func = AssetFeedEmbeddings.create(dim=256)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("documents", schema=Document)
    table.add([{"text": "alpha"}, {"text": "beta"}])
    assert table.search("alpha").limit(1).to_list()[0]["text"] == "alpha"
    assert [json.loads(r.content)["input_type"] for r in requests] == [
        "document",
        "query",
    ]


def test_missing_api_key(monkeypatch):
    pytest.importorskip("openai")
    monkeypatch.delenv("ASSETFEED_API_KEY", raising=False)
    with pytest.raises(Exception, match="ASSETFEED_API_KEY"):
        AssetFeedEmbeddings.create().compute_query_embeddings("alpha")


def test_api_key_is_sensitive(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {"k": "secret-value"})
    assert AssetFeedEmbeddings.sensitive_keys() == ["api_key"]
    func = registry.get("assetfeed").create(api_key="$var:k")
    assert "secret-value" not in repr(func)


@pytest.mark.parametrize(
    "payload",
    [
        {"data": []},
        {"data": [{"index": 0, "embedding": [0.0, 1.0]}]},
        {"data": [{"index": 3, "embedding": [0.0] * 256}]},
        {"data": [{"index": 0, "embedding": [float("nan")] + [0.0] * 255}]},
    ],
)
def test_invalid_responses(assetfeed_api, payload):
    httpx = pytest.importorskip("httpx")
    _, responses = assetfeed_api
    responses.append(
        httpx.Response(200, content=json.dumps(payload, allow_nan=True).encode("utf-8"))
    )
    func = AssetFeedEmbeddings.create(dim=256)
    with pytest.raises(Exception):
        func.compute_source_embeddings(["alpha"])


def test_retry_only_failed_request(assetfeed_api, monkeypatch):
    httpx = pytest.importorskip("httpx")
    requests, responses = assetfeed_api
    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", lambda *_: None)
    responses.append(httpx.Response(503, json={"error": {"message": "busy"}}))
    func = AssetFeedEmbeddings.create(dim=256, max_retries=2)
    result = func.compute_source_embeddings_with_retry(["alpha"])
    assert result[0][0] == 1
    assert len(requests) == 2


def test_no_retry_on_auth_error(assetfeed_api, monkeypatch):
    httpx = pytest.importorskip("httpx")
    requests, responses = assetfeed_api
    monkeypatch.setattr("lancedb.embeddings.utils._wait_for_retry", lambda *_: None)
    responses.append(httpx.Response(401, json={"error": {"message": "bad key"}}))
    func = AssetFeedEmbeddings.create(dim=256, max_retries=3)
    with pytest.raises(Exception):
        func.compute_source_embeddings_with_retry(["alpha"])
    assert len(requests) == 1
