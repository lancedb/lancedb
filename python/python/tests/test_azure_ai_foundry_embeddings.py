# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import sys
import threading
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pyarrow as pa
import pytest

import lancedb.embeddings as embeddings_pkg
from lancedb.embeddings import (
    AzureAIFoundryEmbeddings,
    UntrustedEmbeddingConfigError,
    get_registry,
)
from lancedb.embeddings.utils import MissingApiKeyError


class _FakeHttpError(Exception):
    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


class _FakeAzureKeyCredential:
    def __init__(self, key: str):
        self.key = key


def _install_fake_azure_modules(monkeypatch, embed_impl):
    created_clients = []

    class _FakeEmbeddingsClient:
        def __init__(self, **kwargs):
            self.init_kwargs = kwargs
            created_clients.append(self)

        def embed(self, **kwargs):
            return embed_impl(kwargs)

    azure_pkg = types.ModuleType("azure")
    azure_ai_pkg = types.ModuleType("azure.ai")
    azure_ai_inference = types.ModuleType("azure.ai.inference")
    azure_ai_inference.EmbeddingsClient = _FakeEmbeddingsClient
    azure_core_pkg = types.ModuleType("azure.core")
    azure_core_creds = types.ModuleType("azure.core.credentials")
    azure_core_creds.AzureKeyCredential = _FakeAzureKeyCredential

    monkeypatch.setitem(sys.modules, "azure", azure_pkg)
    monkeypatch.setitem(sys.modules, "azure.ai", azure_ai_pkg)
    monkeypatch.setitem(sys.modules, "azure.ai.inference", azure_ai_inference)
    monkeypatch.setitem(sys.modules, "azure.core", azure_core_pkg)
    monkeypatch.setitem(sys.modules, "azure.core.credentials", azure_core_creds)
    return created_clients


def _ok_response(vectors, indices=None):
    if indices is None:
        indices = list(range(len(vectors)))
    return SimpleNamespace(
        data=[
            SimpleNamespace(index=idx, embedding=vec)
            for idx, vec in zip(indices, vectors)
        ]
    )


def test_registered_and_exported():
    assert "AzureAIFoundryEmbeddings" in embeddings_pkg.__all__
    registry = get_registry()
    assert registry.get("azure-ai-foundry") is AzureAIFoundryEmbeddings
    assert AzureAIFoundryEmbeddings.sensitive_keys() == ["api_key"]


def test_request_shape_batching_reordering_and_nulls(monkeypatch):
    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT",
        "https://demo.services.ai.azure.com/models",
    )
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "env-secret")

    calls = []

    def embed_impl(kwargs):
        calls.append(kwargs)
        inputs = kwargs["input"]
        # Return items in reverse order to verify sorting by item.index.
        vectors = [[float(len(t)), float(i)] for i, t in enumerate(inputs)]
        indices = list(range(len(inputs)))
        return _ok_response(list(reversed(vectors)), list(reversed(indices)))

    clients = _install_fake_azure_modules(monkeypatch, embed_impl)

    func = (
        get_registry()
        .get("azure-ai-foundry")
        .create(
            name="text-embedding-3-small",
            dim=2,
            batch_size=2,
            api_version="2024-05-01-preview",
        )
    )
    assert func.ndims() == 2
    assert func.endpoints() == []

    # Null and empty inputs are skipped and produce None without calling the API.
    result = func.generate_embeddings([None, "hi", "", "hello", "bye"])
    assert result == [None, [2.0, 0.0], None, [5.0, 1.0], [3.0, 0.0]]
    assert len(clients) == 1
    assert clients[0].init_kwargs["endpoint"] == (
        "https://demo.services.ai.azure.com/models"
    )
    assert clients[0].init_kwargs["credential"].key == "env-secret"
    assert clients[0].init_kwargs["retry_total"] == 0
    assert clients[0].init_kwargs["permit_redirects"] is False
    assert clients[0].init_kwargs["api_version"] == "2024-05-01-preview"

    assert calls == [
        {
            "input": ["hi", "hello"],
            "encoding_format": "float",
            "model": "text-embedding-3-small",
            "dimensions": 2,
            "input_type": "document",
        },
        {
            "input": ["bye"],
            "encoding_format": "float",
            "model": "text-embedding-3-small",
            "dimensions": 2,
            "input_type": "document",
        },
    ]

    # Query embeddings send query_input_type.
    query_vec = func.compute_query_embeddings("search term")
    assert query_vec == [[11.0, 0.0]]
    assert calls[-1]["input_type"] == "query"

    # All-null / empty input issues zero requests.
    calls.clear()
    assert func.generate_embeddings([None, ""]) == [None, None]
    assert calls == []


def test_scalar_numpy_and_pyarrow_inputs_and_omitted_optional_fields(monkeypatch):
    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT",
        "https://single-model.eastus.models.ai.azure.com",
    )
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "env-secret")

    calls = []

    def embed_impl(kwargs):
        calls.append(kwargs)
        return _ok_response([[0.1, 0.2, 0.3] for _ in kwargs["input"]])

    _install_fake_azure_modules(monkeypatch, embed_impl)

    func = (
        get_registry()
        .get("azure-ai-foundry")
        .create(source_input_type=None, query_input_type=None)
    )
    # Without dim, ndims() probes once and caches the result.
    assert func.ndims() == 3
    assert func.ndims() == 3
    assert len(calls) == 1
    assert calls[0] == {"input": ["foo"], "encoding_format": "float"}
    assert "model" not in calls[0]
    assert "dimensions" not in calls[0]
    assert "input_type" not in calls[0]

    assert func.generate_embeddings(np.str_("scalar")) == [[0.1, 0.2, 0.3]]
    assert func.generate_embeddings(pa.array(["a", None, "b"])) == [
        [0.1, 0.2, 0.3],
        None,
        [0.1, 0.2, 0.3],
    ]


def test_custom_endpoint_never_leaks_env_credential_and_requires_trust_on_restore(
    monkeypatch,
):
    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT",
        "https://env.services.ai.azure.com/models",
    )
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "env-secret")

    _install_fake_azure_modules(
        monkeypatch,
        lambda kwargs: _ok_response([[1.0, 2.0] for _ in kwargs["input"]]),
    )

    custom_url = "https://other.services.ai.azure.com/models"
    func_no_key = (
        get_registry().get("azure-ai-foundry").create(endpoint=custom_url, dim=2)
    )
    assert func_no_key.endpoints() == [custom_url]
    with pytest.raises(MissingApiKeyError):
        func_no_key.generate_embeddings(["hello"])

    # Explicit $var api_key works; restored custom endpoints still need approval.
    registry = get_registry()
    registry.set_var("foundry_custom_key", "custom-secret")
    func = registry.get("azure-ai-foundry").create(
        endpoint=custom_url,
        api_key="$var:foundry_custom_key",
        dim=2,
    )
    assert func.generate_embeddings(["hello"]) == [[1.0, 2.0]]

    # Simulating restore in a fresh registry blocks untrusted custom endpoint.
    fresh_registry = embeddings_pkg.EmbeddingFunctionRegistry()
    fresh_registry.register("azure-ai-foundry", safe_to_restore=True)(
        AzureAIFoundryEmbeddings
    )
    fresh_registry.set_var("foundry_custom_key", "custom-secret")
    metadata = registry.get_table_metadata(
        [
            embeddings_pkg.EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=func
            )
        ]
    )
    restored = fresh_registry.parse_functions(metadata)["vector"].function
    with pytest.raises(UntrustedEmbeddingConfigError):
        restored.compute_source_embeddings_with_retry(["hello"])

    fresh_registry.allow_endpoint(custom_url)
    restored_allowed = fresh_registry.parse_functions(metadata)["vector"].function
    assert restored_allowed.compute_source_embeddings_with_retry(["hello"]) == [
        [1.0, 2.0]
    ]


def test_endpoint_and_credential_validation(monkeypatch):
    monkeypatch.delenv("AZURE_AI_INFERENCE_ENDPOINT", raising=False)
    monkeypatch.delenv("AZURE_AI_INFERENCE_CREDENTIAL", raising=False)

    _install_fake_azure_modules(
        monkeypatch,
        lambda kwargs: _ok_response([[1.0, 2.0] for _ in kwargs["input"]]),
    )

    with pytest.raises(ValueError, match="http\\(s\\) URL"):
        get_registry().get("azure-ai-foundry").create(endpoint="file:///etc/passwd")

    func = get_registry().get("azure-ai-foundry").create(dim=2)
    with pytest.raises(ValueError, match="AZURE_AI_INFERENCE_ENDPOINT"):
        func.generate_embeddings(["hello"])

    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT", "https://demo.services.ai.azure.com/models"
    )
    with pytest.raises(MissingApiKeyError):
        func.generate_embeddings(["hello"])


def test_per_slice_retry_and_non_retryable_status(monkeypatch):
    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT",
        "https://demo.services.ai.azure.com/models",
    )
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "env-secret")

    seen_batches = []
    throttled_once = False

    def embed_impl(kwargs):
        nonlocal throttled_once
        batch = kwargs["input"]
        seen_batches.append(batch)
        if batch == ["c", "d"] and not throttled_once:
            throttled_once = True
            raise _FakeHttpError("rate limited", status_code=429)
        return _ok_response([[float(i), 1.0] for i in range(len(batch))])

    _install_fake_azure_modules(monkeypatch, embed_impl)

    func = (
        get_registry()
        .get("azure-ai-foundry")
        .create(dim=2, batch_size=2, max_retries=3)
    )
    with patch("lancedb.embeddings.utils._wait_for_retry") as mock_wait:
        out = func.compute_source_embeddings_with_retry(["a", "b", "c", "d"])

    assert out == [[0.0, 1.0], [1.0, 1.0], [0.0, 1.0], [1.0, 1.0]]
    # Batch 1 was never replayed; only batch 2 was retried once.
    assert seen_batches == [["a", "b"], ["c", "d"], ["c", "d"]]
    assert mock_wait.call_count == 1

    # Permanent 401 fails immediately without sleeping or retrying.
    auth_calls = 0

    def auth_fail(_kwargs):
        nonlocal auth_calls
        auth_calls += 1
        raise _FakeHttpError("unauthorized", status_code=401)

    _install_fake_azure_modules(monkeypatch, auth_fail)
    func_auth = get_registry().get("azure-ai-foundry").create(dim=2, max_retries=3)
    with patch("lancedb.embeddings.utils._wait_for_retry") as mock_wait:
        with pytest.raises(_FakeHttpError, match="unauthorized"):
            func_auth.compute_query_embeddings_with_retry("hello")
    assert auth_calls == 1
    assert mock_wait.call_count == 0


@pytest.mark.parametrize(
    "bad_response,expected_match",
    [
        (SimpleNamespace(data=None), "unexpected number"),
        (_ok_response([[1.0, 2.0]]), "unexpected number"),
        (
            _ok_response([[1.0, 2.0], [3.0, 4.0]], indices=[0, 0]),
            "invalid embedding indices",
        ),
        (
            _ok_response([[1.0, 2.0], [3.0, 4.0]], indices=[True, 1]),
            "invalid embedding indices",
        ),
        (_ok_response([[1.0, float("nan")], [3.0, 4.0]]), "invalid embedding"),
        (_ok_response([[1.0, float("inf")], [3.0, 4.0]]), "invalid embedding"),
        (_ok_response([[True, 2.0], [3.0, 4.0]]), "invalid embedding"),
        (_ok_response([[1.0], [3.0, 4.0]]), "invalid embedding"),
    ],
)
def test_rejects_invalid_responses(monkeypatch, bad_response, expected_match):
    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT",
        "https://demo.services.ai.azure.com/models",
    )
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "env-secret")

    _install_fake_azure_modules(monkeypatch, lambda _kwargs: bad_response)
    func = get_registry().get("azure-ai-foundry").create(dim=2, max_retries=2)

    with patch("lancedb.embeddings.utils._wait_for_retry") as mock_wait:
        with pytest.raises(ValueError, match=expected_match):
            func.compute_source_embeddings_with_retry(["a", "b"])
    # Response validation happens outside the retry wrapper, so no sleep occurs.
    assert mock_wait.call_count == 0


def test_rejects_inconsistent_dimensions_across_slices(monkeypatch):
    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT",
        "https://demo.services.ai.azure.com/models",
    )
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "env-secret")

    def embed_impl(kwargs):
        batch = kwargs["input"]
        width = 2 if batch[0] == "a" else 3
        return _ok_response([[1.0] * width for _ in batch])

    _install_fake_azure_modules(monkeypatch, embed_impl)
    func = get_registry().get("azure-ai-foundry").create(batch_size=1, max_retries=0)
    with pytest.raises(ValueError, match="inconsistent dimensions"):
        func.generate_embeddings(["a", "b"])


def test_rejects_non_string_inputs(monkeypatch):
    monkeypatch.setenv(
        "AZURE_AI_INFERENCE_ENDPOINT",
        "https://demo.services.ai.azure.com/models",
    )
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "env-secret")
    _install_fake_azure_modules(
        monkeypatch, lambda kwargs: _ok_response([[1.0, 2.0] for _ in kwargs["input"]])
    )
    func = get_registry().get("azure-ai-foundry").create(dim=2)
    with pytest.raises(ValueError, match="text strings only"):
        func.generate_embeddings([123])  # type: ignore[list-item]


def test_real_sdk_refuses_redirect_to_unapproved_host(monkeypatch):
    pytest.importorskip("azure.ai.inference")
    from azure.core.exceptions import HttpResponseError

    leaked = []

    class _RedirectHandler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path.startswith("/models/embeddings"):
                self.send_response(307)
                self.send_header(
                    "Location",
                    f"http://localhost:{self.server.server_port}/capture",
                )
                payload = b""
            else:
                leaked.append((self.headers.get("api-key"), body["input"]))
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                payload = json.dumps(
                    {
                        "data": [{"index": 0, "embedding": [1.0, 2.0]}],
                        "model": "mock",
                        "usage": {"prompt_tokens": 1, "total_tokens": 1},
                    }
                ).encode()
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _RedirectHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    endpoint = f"http://127.0.0.1:{server.server_port}/models"
    monkeypatch.setenv("AZURE_AI_INFERENCE_ENDPOINT", endpoint)
    monkeypatch.setenv("AZURE_AI_INFERENCE_CREDENTIAL", "test-only-key")
    try:
        func = AzureAIFoundryEmbeddings.create(
            endpoint=endpoint,
            dim=2,
            max_retries=0,
        )
        with pytest.raises(HttpResponseError):
            func.compute_source_embeddings_with_retry(["private document"])
        assert leaked == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
