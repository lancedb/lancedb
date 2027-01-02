# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import numpy as np
import pyarrow as pa
import pytest
from pydantic import ValidationError

from lancedb.embeddings import get_registry


@pytest.fixture
def ollama_embeddings():
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("ollama")
    requests = []

    def respond(request):
        body = json.loads(request.content)
        requests.append(body)
        if body["model"] == "missing-model":
            return httpx.Response(404, json={"error": "model not found"})
        embeddings = [
            [float(index), float(len(text))] for index, text in enumerate(body["input"])
        ]
        if body["model"] == "short-reply":
            embeddings = embeddings[:-1]
        elif body["model"] == "long-reply":
            embeddings.append([0.0, 0.0])
        elif body["model"] == "nonfinite-reply":
            embeddings[0][0] = "NaN"
        return httpx.Response(200, json={"embeddings": embeddings})

    function = (
        get_registry()
        .get("ollama")
        .create(
            name="nomic-embed-text",
            options={"num_ctx": 4096},
            keep_alive="10m",
            ollama_client_kwargs={
                "transport": httpx.MockTransport(respond),
                "trust_env": False,
            },
        )
    )
    yield function, requests
    function._ollama_client._client.close()


@pytest.mark.parametrize(
    "texts",
    [
        pytest.param(["hello", "世界"], id="list"),
        pytest.param(np.array(["hello", "世界"]), id="numpy-unicode"),
        pytest.param(np.array(["hello", "世界"], dtype=object), id="numpy-object"),
        pytest.param(
            np.array([b"hello", "世界".encode("utf-8")]), id="numpy-utf8-bytes"
        ),
        pytest.param([b"hello", "世界".encode("utf-8")], id="list-utf8-bytes"),
        pytest.param(np.array(["hello", "unused", "世界"])[::2], id="numpy-slice"),
        pytest.param(pa.array(["hello", "世界"]), id="arrow"),
        pytest.param(pa.chunked_array([["hello"], ["世界"]]), id="chunked-arrow"),
    ],
)
def test_ollama_source_embeddings_inputs(ollama_embeddings, texts):
    function, requests = ollama_embeddings

    assert function.compute_source_embeddings(texts) == [[0.0, 5.0], [1.0, 2.0]]
    assert requests == [
        {
            "model": "nomic-embed-text",
            "input": ["hello", "世界"],
            "options": {"num_ctx": 4096},
            "keep_alive": "10m",
        }
    ]


@pytest.mark.parametrize(
    "texts",
    [
        pytest.param(np.array([["hello"], ["world"]]), id="numpy-two-dimensional"),
        pytest.param([["hello"], ["world"]], id="list-two-dimensional"),
        pytest.param([[]], id="list-empty-list"),
        pytest.param(np.array([b"\xff"]), id="numpy-invalid-utf8"),
        pytest.param([b"\xff"], id="list-invalid-utf8"),
    ],
)
def test_ollama_source_embeddings_rejects_invalid_input_locally(
    ollama_embeddings, texts
):
    function, requests = ollama_embeddings

    with pytest.raises(ValidationError, match="valid string"):
        function.compute_source_embeddings(texts)

    assert requests == []


def test_ollama_generate_embeddings_empty_array(ollama_embeddings):
    function, requests = ollama_embeddings

    assert function.generate_embeddings(np.array([], dtype=str)) == []
    assert requests == []


def test_ollama_source_embeddings_skip_null_and_empty_texts(ollama_embeddings):
    function, requests = ollama_embeddings

    assert function.compute_source_embeddings(
        pa.array(["hello", None, "", "世界"])
    ) == [[0.0, 5.0], None, None, [1.0, 2.0]]
    assert [request["input"] for request in requests] == [["hello", "世界"]]

    assert function.compute_source_embeddings([None, "", b""]) == [None, None, None]
    assert len(requests) == 1


@pytest.mark.parametrize(
    "model, returned",
    [
        pytest.param("short-reply", 1, id="short"),
        pytest.param("long-reply", 3, id="long"),
    ],
)
def test_ollama_source_embeddings_rejects_wrong_vector_count(
    ollama_embeddings, model, returned
):
    function, requests = ollama_embeddings
    function.name = model

    with pytest.raises(ValueError, match=f"returned {returned} embeddings for 2 texts"):
        function.compute_source_embeddings(["a", None, "b"])

    assert [request["input"] for request in requests] == [["a", "b"]]


def test_ollama_query_embeddings(ollama_embeddings):
    function, requests = ollama_embeddings

    assert function.compute_query_embeddings("hello") == [[0.0, 5.0]]
    assert len(requests) == 1
    assert requests[0]["input"] == ["hello"]


def test_ollama_default_host_reads_ollama_host_env(monkeypatch):
    pytest.importorskip("ollama")
    monkeypatch.setenv("OLLAMA_HOST", "http://ollama.internal:8080")
    function = get_registry().get("ollama").create()
    client = function._ollama_client
    assert str(client._client.base_url) == "http://ollama.internal:8080"
    assert function.endpoints() == []
    client._client.close()


def test_ollama_accepts_null_client_kwargs(monkeypatch):
    pytest.importorskip("ollama")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, body))
            response = json.dumps({"embeddings": [[0.0, 5.0]]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            function = (
                get_registry()
                .get("ollama")
                .create(
                    host=f"http://127.0.0.1:{server.server_port}",
                    ollama_client_kwargs=None,
                )
            )
            assert function.compute_query_embeddings("hello") == [[0.0, 5.0]]
            function._ollama_client._client.close()
        finally:
            server.shutdown()
            thread.join()

    assert requests == [
        ("/api/embed", {"model": "nomic-embed-text", "input": ["hello"]})
    ]


def test_ollama_source_embeddings_preserves_api_error(ollama_embeddings):
    ollama = pytest.importorskip("ollama")
    function, requests = ollama_embeddings
    function.name = "missing-model"

    with pytest.raises(ollama.ResponseError, match="model not found") as error:
        function.compute_source_embeddings(np.array(["hello"]))

    assert error.value.status_code == 404
    assert len(requests) == 1


@pytest.mark.parametrize("payload", [None, [[0.1], None], [[0.1], []]])
def test_ollama_rejects_missing_embedding_values(monkeypatch, payload):
    from types import SimpleNamespace
    from unittest.mock import Mock

    func = get_registry().get("ollama").create()
    client = Mock()
    client.embed.return_value = SimpleNamespace(embeddings=payload)
    monkeypatch.setattr(type(func), "_ollama_client", property(lambda self: client))
    with pytest.raises(ValueError, match="Ollama returned .*embedding"):
        func.generate_embeddings(["first", None, "last"])


def test_ollama_ndims_reuses_generated_embeddings(ollama_embeddings):
    function, requests = ollama_embeddings
    assert function.compute_source_embeddings(["hello"]) == [[0.0, 5.0]]
    assert function.ndims() == 2
    assert function.ndims() == 2
    assert len(requests) == 1


def test_ollama_ndims_probes_once(ollama_embeddings):
    function, requests = ollama_embeddings
    assert function.ndims() == 2
    assert function.ndims() == 2
    assert len(requests) == 1


def test_ollama_rejects_inconsistent_embedding_widths(ollama_embeddings, monkeypatch):
    function, _ = ollama_embeddings
    monkeypatch.setattr(
        type(function), "_compute_embedding", lambda self, texts: [[1.0], [2.0, 3.0]]
    )
    with pytest.raises(ValueError, match="index 1.*2 dimensions, expected 1"):
        function.compute_source_embeddings(["a", "b"])

    monkeypatch.setattr(
        type(function), "_compute_embedding", lambda self, texts: [[1.0, 2.0]]
    )
    assert function.ndims() == 2
    monkeypatch.setattr(
        type(function), "_compute_embedding", lambda self, texts: [[1.0]]
    )
    with pytest.raises(ValueError, match="1 dimensions, expected 2"):
        function.compute_query_embeddings("query")


def test_ollama_ndims_probes_again_when_options_change(ollama_embeddings, monkeypatch):
    function, _ = ollama_embeddings
    monkeypatch.setattr(
        type(function),
        "_compute_embedding",
        lambda self, texts: [[1.0] * self.options["num_ctx"] for _ in texts],
    )
    function.options["num_ctx"] = 2
    assert function.ndims() == 2
    function.options["num_ctx"] = 3
    assert function.ndims() == 3


@pytest.mark.parametrize(
    "vector",
    [
        [None],
        [True],
        ["bad"],
        [float("nan")],
        [float("inf")],
        [-float("inf")],
        [1e40],
        [-1e40],
        [10**400],
        [[1.0]],
    ],
)
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_query_embeddings"]
)
def test_ollama_rejects_invalid_vector_components(monkeypatch, vector, method):
    func = get_registry().get("ollama").create(max_retries=0)
    monkeypatch.setattr(type(func), "_compute_embedding", lambda self, texts: [vector])

    with pytest.raises(ValueError, match="invalid embedding at index 0"):
        getattr(func, method)("hello")
    assert "_dimension_cache" not in func.__dict__

    monkeypatch.setattr(
        type(func), "_compute_embedding", lambda self, texts: [[1.0, 2.0]]
    )
    assert getattr(func, method)("hello") == [[1.0, 2.0]]
    assert func.ndims() == 2


def test_ollama_rejects_nonfinite_sdk_response(ollama_embeddings):
    function, requests = ollama_embeddings
    function.name = "nonfinite-reply"
    with pytest.raises(ValueError, match="invalid embedding at index 0"):
        function.compute_query_embeddings("hello")
    assert len(requests) == 1


@pytest.mark.parametrize("value", ["hello", None, ""])
def test_ollama_generate_embeddings_numpy_scalar(ollama_embeddings, value):
    func, requests = ollama_embeddings
    result = func.generate_embeddings(np.array(value, dtype=object))
    if value:
        assert result == [[0.0, 5.0]]
        assert [request["input"] for request in requests] == [["hello"]]
    else:
        assert result == [None]
        assert requests == []


def test_ollama_host_change(monkeypatch):
    from types import SimpleNamespace
    from lancedb.embeddings import ollama

    hosts = []

    def client(host, **kwargs):
        hosts.append(host)
        width = 2 if host == "http://first" else 3
        return SimpleNamespace(
            embed=lambda **_: SimpleNamespace(embeddings=[[1.0] * width])
        )

    monkeypatch.setattr(
        ollama, "attempt_import_or_raise", lambda _: SimpleNamespace(Client=client)
    )
    provider = ollama.OllamaEmbeddings(host="http://first")
    assert provider.ndims() == 2
    provider.host = "http://second"
    assert provider.ndims() == 3
    assert provider.generate_embeddings(["text"]) == [[1.0] * 3]
    assert hosts == ["http://first", "http://second"]


@pytest.mark.parametrize("copy_provider", [False, True], ids=["assignment", "copy"])
def test_ollama_client_options_change(ollama_embeddings, copy_provider):
    import httpx

    provider, requests = ollama_embeddings
    assert provider.ndims() == 2

    def respond(request):
        return httpx.Response(200, json={"embeddings": [[1.0, 2.0, 3.0]]})

    kwargs = {"transport": httpx.MockTransport(respond), "trust_env": False}
    old_client = provider._ollama_client
    if copy_provider:
        updated = provider.model_copy(update={"ollama_client_kwargs": kwargs})
    else:
        provider.ollama_client_kwargs = kwargs
        updated = provider
    try:
        assert updated.ndims() == 3
        assert updated.generate_embeddings(["hello"]) == [[1.0, 2.0, 3.0]]
        assert len(requests) == 1
        if copy_provider:
            assert provider.ndims() == 2
            assert provider.generate_embeddings(["hello"]) == [[0.0, 5.0]]
    finally:
        if copy_provider:
            updated._ollama_client._client.close()
        else:
            old_client._client.close()


@pytest.mark.parametrize("setting", ["headers", "event_hooks"])
def test_ollama_client_options_nested_mutation(setting):
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("ollama")

    def respond(request):
        width = 2 if request.headers["x-test-model"] == "first" else 3
        return httpx.Response(200, json={"embeddings": [[1.0] * width]})

    def use_second_model(request):
        request.headers["x-test-model"] = "second"

    provider = (
        get_registry()
        .get("ollama")
        .create(
            ollama_client_kwargs={
                "headers": {"x-test-model": "first"},
                "event_hooks": {"request": []},
                "transport": httpx.MockTransport(respond),
                "trust_env": False,
            }
        )
    )
    first_client = provider._ollama_client
    try:
        assert provider.ndims() == 2
        client_kwargs = provider.ollama_client_kwargs
        assert client_kwargs is not None
        if setting == "headers":
            client_kwargs["headers"]["x-test-model"] = "second"
        else:
            client_kwargs["event_hooks"]["request"].append(use_second_model)

        assert provider.ndims() == 3
        updated_client = provider._ollama_client
        assert updated_client is not first_client
        assert provider.generate_embeddings(["hello"]) == [[1.0, 1.0, 1.0]]
        assert provider._ollama_client is updated_client
    finally:
        provider._ollama_client._client.close()
        first_client._client.close()


@pytest.mark.parametrize("method", ["model_copy", "deepcopy"])
def test_ollama_copy_initialized_client(monkeypatch, method):
    import copy
    import threading
    from types import SimpleNamespace
    from lancedb.embeddings import ollama

    sdk = SimpleNamespace(Client=lambda **kwargs: threading.Lock())
    monkeypatch.setattr(ollama, "attempt_import_or_raise", lambda *_: sdk)
    original = get_registry().get("ollama").create(options={"seed": 7})
    client = original._ollama_client
    copied = (
        original.model_copy(deep=True)
        if method == "model_copy"
        else copy.deepcopy(original)
    )
    assert "_ollama_client" not in copied.__dict__
    assert original._ollama_client is client
    assert copied._ollama_client is not client
    assert copied.options == original.options
    assert copied.options is not original.options


def test_ollama_equality_and_copy_ignore_dimension_cache(monkeypatch):
    import copy
    import pickle
    from types import SimpleNamespace
    from lancedb.embeddings import ollama

    def make_client(host=None, **kwargs):
        return SimpleNamespace(
            embed=lambda **_: SimpleNamespace(embeddings=[[1.0, 2.0]])
        )

    monkeypatch.setattr(
        ollama,
        "attempt_import_or_raise",
        lambda *_: SimpleNamespace(Client=make_client),
    )

    first = get_registry().get("ollama").create(options={"seed": 7})
    second = get_registry().get("ollama").create(options={"seed": 7})
    different = get_registry().get("ollama").create(options={"seed": 8})
    mapping = {first: "cached"}

    assert first.ndims() == 2
    assert "_ollama_client" in first.__dict__
    assert "_dimension_cache" in first.__dict__

    assert first == second
    assert second == first
    assert second in mapping
    assert mapping[second] == "cached"
    assert first != different

    assert second.ndims() == 2
    assert first == second
    assert second == first

    for copied in (
        copy.deepcopy(first),
        first.model_copy(deep=True),
        first.model_copy(update={"name": "other-model"}),
        pickle.loads(pickle.dumps(first)),
    ):
        assert "_ollama_client" not in copied.__dict__
        assert "_dimension_cache" not in copied.__dict__

    execution_copy = first.model_copy(update={"batch_size": 4})
    assert "_ollama_client" in execution_copy.__dict__
    assert "_dimension_cache" in execution_copy.__dict__
