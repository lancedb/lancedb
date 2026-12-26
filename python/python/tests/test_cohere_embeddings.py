# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import subprocess
import sys
from types import SimpleNamespace
from typing import Optional

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import CohereEmbeddingFunction, get_registry
from lancedb.pydantic import LanceModel
from utils import start_server_thread


@pytest.fixture
def foundry_cohere(monkeypatch):
    pytest.importorskip("cohere", minversion="5.15.0")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monkeypatch.setenv("COHERE_API_KEY", "test-hosted-key")
    monkeypatch.setenv("TEST_FOUNDRY_COHERE_KEY", "test-foundry-key")
    registry = get_registry()
    monkeypatch.setattr(registry, "_allowed_endpoints", set())
    monkeypatch.setattr(registry, "_variables", {})
    registry.set_var("foundry-key", os.environ["TEST_FOUNDRY_COHERE_KEY"])
    requests = []
    statuses = {}

    class EmbedHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, self.headers.get("Authorization"), body))
            status = statuses.pop(body["texts"][0], None)
            if status is not None:
                self.send_response(status)
                if status == 307:
                    self.send_header("Location", "/redirect-target/v2/embed")
                self.end_headers()
                return
            vectors = []
            for text in body["texts"]:
                matches = (body["input_type"], text) in {
                    ("search_document", "matching document"),
                    ("search_query", "matching query"),
                }
                if text == "wrong dimension":
                    vectors.append([0.0])
                else:
                    vectors.append(
                        ([1.0, 0.0] if matches else [0.0, 1.0]) + [0.0] * 254
                    )
            response = json.dumps(
                {
                    "id": "fixture",
                    "embeddings": {"float": vectors},
                    "texts": body["texts"],
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(response)

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), EmbedHandler) as server:
        thread = start_server_thread(server)
        try:
            options = {
                "name": "my-embed-v4-deployment",
                "base_url": f"http://127.0.0.1:{server.server_port}/providers/cohere",
                "output_dimension": 256,
                "api_key": "$var:foundry-key",
            }
            yield options, requests, statuses
        finally:
            server.shutdown()
            thread.join()


def test_foundry_cohere_retrieval_and_endpoint_trust(
    foundry_cohere, monkeypatch, tmp_path
):
    import httpx

    options, requests, _ = foundry_cohere
    func = get_registry().get("cohere").create(**options)
    request_timeouts = []
    handle_request = httpx.HTTPTransport.handle_request

    def record_request_timeout(transport, request):
        request_timeouts.append(request.extensions.get("timeout"))
        return handle_request(transport, request)

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", record_request_timeout)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: list[float] = func.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=Document)
    table.add([{"text": "distractor"}, {"text": "matching document"}])
    reopened = lancedb.connect(tmp_path).open_table("docs")
    assert reopened.schema.field("vector").type.list_size == 256
    metadata = reopened.schema.metadata[b"embedding_functions"]
    assert b"test-foundry-key" not in metadata
    assert json.loads(metadata) == [
        {
            "name": "cohere",
            "model": options,
            "source_column": "text",
            "vector_column": "vector",
        }
    ]
    assert reopened.search("matching query").limit(1).to_list()[0]["text"] == (
        "matching document"
    )
    assert (
        request_timeouts
        == [{"connect": 300, "read": 300, "write": 300, "pool": 300}] * 2
    )

    # A fresh interpreter has the key but must separately trust the stored URL.
    child = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys

import lancedb
from lancedb.embeddings import UntrustedEmbeddingConfigError, get_registry

registry = get_registry()
registry.set_var("foundry-key", os.environ["TEST_FOUNDRY_COHERE_KEY"])
db = lancedb.connect(sys.argv[1])
try:
    db.open_table("docs").search("matching query").limit(1).to_list()
except UntrustedEmbeddingConfigError as error:
    assert sys.argv[2] in str(error)
else:
    raise AssertionError("The stored endpoint needs explicit approval")
registry.allow_endpoint(sys.argv[2])
assert db.open_table("docs").search("matching query").limit(1).to_list()[0][
    "text"
] == "matching document"
""",
            str(tmp_path),
            options["base_url"],
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert child.returncode == 0, child.stderr
    assert requests == [
        (
            "/providers/cohere/v2/embed",
            "Bearer test-foundry-key",
            {
                "model": "my-embed-v4-deployment",
                "texts": texts,
                "input_type": input_type,
                "output_dimension": 256,
                "embedding_types": ["float"],
            },
        )
        for input_type, texts in [
            ("search_document", ["distractor", "matching document"]),
            ("search_query", ["matching query"]),
            ("search_query", ["matching query"]),
        ]
    ]


def test_foundry_cohere_add_with_null_text(foundry_cohere, mem_db):
    options, requests, _ = foundry_cohere
    func = CohereEmbeddingFunction.create(**options)

    class Document(LanceModel):
        text: Optional[str] = func.SourceField()
        vector: list[float] = func.VectorField()

    table = mem_db.create_table("docs", schema=Document)
    table.add(
        [{"text": "matching document"}, {"text": None}, {"text": "distractor"}],
        on_bad_vectors="null",
    )

    assert func.compute_source_embeddings(pa.array([None], pa.string())) == [None]
    assert [body["texts"] for _, _, body in requests] == [
        ["matching document", "distractor"]
    ]
    vectors = table.to_arrow()["vector"].to_pylist()
    assert [v and v[:2] for v in vectors] == [[1.0, 0.0], None, [0.0, 1.0]]


def test_foundry_cohere_add_with_empty_text(foundry_cohere, mem_db):
    options, requests, statuses = foundry_cohere
    statuses[""] = 400
    func = CohereEmbeddingFunction.create(**options, max_retries=0)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: list[float] = func.VectorField()

    table = mem_db.create_table("docs", schema=Document)
    table.add(
        [{"text": ""}, {"text": "matching document"}, {"text": "distractor"}],
        on_bad_vectors="null",
    )

    assert [body["texts"] for _, _, body in requests] == [
        ["matching document", "distractor"]
    ]
    vectors = table.to_arrow()["vector"].to_pylist()
    assert [v and v[:2] for v in vectors] == [None, [1.0, 0.0], [0.0, 1.0]]


def test_cohere_empty_batch_skips_client(monkeypatch):
    def unexpected_client(self):
        pytest.fail("An empty batch should not initialize the Cohere client")

    monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", unexpected_client)
    func = CohereEmbeddingFunction.create(max_retries=0)
    assert func.generate_embeddings([]) == []
    empty = pa.array([], type=pa.string())
    assert func.compute_source_embeddings_with_retry(empty) == []


def test_cohere_source_embeddings_skip_null_texts(monkeypatch):
    requests = []

    def embed(*, texts, model, input_type):
        requests.append((texts, input_type))
        return SimpleNamespace(embeddings=[[float(i)] for i in range(len(texts))])

    monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", lambda self: None)
    monkeypatch.setattr(CohereEmbeddingFunction, "client", SimpleNamespace(embed=embed))
    func = CohereEmbeddingFunction.create(source_input_type="classification")

    result = func.compute_source_embeddings(pa.array(["first", None, "last"]))
    assert result == [[0.0], None, [1.0]]
    assert func.compute_source_embeddings(pa.array([None, None])) == [None, None]
    assert func.compute_query_embeddings("query") == [[0.0]]
    assert requests == [
        (["first", "last"], "classification"),
        (["query"], "search_query"),
    ]


@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
def test_cohere_source_embeddings_skip_empty_texts(monkeypatch, method):
    requests = []

    def embed(*, texts, model, input_type):
        requests.append(texts)
        if "" in texts:
            raise ValueError("inputs contains an element that is the empty string")
        return SimpleNamespace(embeddings=[[float(len(text))] for text in texts])

    monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", lambda self: None)
    monkeypatch.setattr(CohereEmbeddingFunction, "client", SimpleNamespace(embed=embed))
    compute = getattr(CohereEmbeddingFunction.create(max_retries=0), method)

    assert compute(["first", "", None, " "]) == [[5.0], None, None, [1.0]]
    assert compute(pa.array(["", None])) == [None, None]
    assert compute("") == [None]
    assert requests == [["first", " "]]


def test_foundry_cohere_retries_only_failed_batch(foundry_cohere, monkeypatch):
    options, requests, statuses = foundry_cohere
    backoffs = []
    monkeypatch.setattr(
        "lancedb.embeddings.utils._wait_for_retry",
        lambda delay, stop: backoffs.append(delay),
    )
    func = CohereEmbeddingFunction.create(**options, max_retries=1)
    texts = [f"document {index}" for index in range(96)] + ["matching document"]
    statuses["matching document"] = 429
    vectors = func.compute_source_embeddings_with_retry(texts)
    assert [body["texts"] for _, _, body in requests] == [
        texts[:96],
        texts[96:],
        texts[96:],
    ]
    assert len(backoffs) == 1
    assert [vector[:2] for vector in vectors] == [[0.0, 1.0]] * 96 + [[1.0, 0.0]]


@pytest.mark.parametrize(
    ("batch_size", "sizes"), [(2, [2, 2, 1]), (None, [96, 4]), (200, [96, 4])]
)
def test_foundry_cohere_honors_batch_size(foundry_cohere, batch_size, sizes):
    options, requests, _ = foundry_cohere
    func = CohereEmbeddingFunction.create(**options, batch_size=batch_size)
    count = sum(sizes)
    texts = [f"document {index}" for index in range(count - 1)]
    texts.append("matching document")
    vectors = func.compute_source_embeddings_with_retry(texts)
    assert [len(body["texts"]) for _, _, body in requests] == sizes
    assert [body["texts"] for _, _, body in requests] == [
        texts[sum(sizes[:i]) : sum(sizes[: i + 1])] for i in range(len(sizes))
    ]
    assert [vector[:2] for vector in vectors] == [[0.0, 1.0]] * (count - 1) + [
        [1.0, 0.0]
    ]


def test_foundry_cohere_concurrent_batches_preserve_input_order(
    foundry_cohere, monkeypatch
):
    from threading import Barrier

    options, _, _ = foundry_cohere
    func = CohereEmbeddingFunction.create(
        **options, batch_size=1, max_concurrency=2, max_retries=0
    )
    both_requests = Barrier(2)

    def embed(*, texts, **kwargs):
        both_requests.wait(timeout=2)
        vector = [float(texts[0])] * func.ndims()
        return SimpleNamespace(embeddings=SimpleNamespace(float=[vector]))

    monkeypatch.setattr(
        CohereEmbeddingFunction,
        "_v2_client",
        property(lambda self: SimpleNamespace(embed=embed)),
    )
    result = func.compute_source_embeddings_with_retry(["2", None, "1"])
    assert [row[0] if row is not None else None for row in result] == [2.0, None, 1.0]


def test_foundry_cohere_rejects_invalid_inputs_and_vectors(foundry_cohere, monkeypatch):
    options, requests, _ = foundry_cohere
    monkeypatch.setattr(
        "lancedb.embeddings.utils._wait_for_retry",
        lambda *_: pytest.fail("unexpected retry"),
    )
    func = CohereEmbeddingFunction.create(**options)
    with pytest.raises(ValueError, match="unexpected dimension"):
        func.compute_query_embeddings_with_retry("wrong dimension")
    with pytest.raises(ValueError, match="requires string inputs"):
        func.compute_source_embeddings_with_retry([b"image"])
    assert len(requests) == 1


@pytest.mark.parametrize(
    "input_type", ["search_document", "search_query"], ids=["add", "search"]
)
def test_foundry_cohere_does_not_retry_or_follow_endpoint_redirect(
    foundry_cohere, monkeypatch, tmp_path, input_type
):
    from cohere.core.api_error import ApiError

    options, requests, statuses = foundry_cohere
    func = CohereEmbeddingFunction.create(**options, max_retries=2)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: list[float] = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("docs", schema=Document)
    table.add([{"text": "seed", "vector": [0.0] * 256}])
    backoffs = []
    monkeypatch.setattr(
        "lancedb.embeddings.utils._wait_for_retry",
        lambda delay, stop: backoffs.append(delay),
    )
    statuses["redirected text"] = 307

    if input_type == "search_document":
        with pytest.raises(RuntimeError, match=r"ApiError:.*status_code: 307"):
            table.add([{"text": "redirected text"}])
    else:
        with pytest.raises(ApiError) as error:
            table.search("redirected text").limit(1).to_list()
        assert error.value.status_code == 307

    assert backoffs == []
    assert [
        (path, body["input_type"], body["texts"]) for path, _, body in requests
    ] == [("/providers/cohere/v2/embed", input_type, ["redirected text"])]


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"name": ""}, "deployed Cohere model"),
        ({"output_dimension": None}, "requires output_dimension and api_key"),
        ({"output_dimension": 0}, "greater than 0"),
        ({"api_key": None}, "requires output_dimension and api_key"),
        ({"api_key": "test-plaintext-key"}, "cannot be set to a hardcoded value"),
        ({"api_key": "$var:foundry-key:test-plaintext-key"}, "without a default"),
        ({"query_input_type": "classification"}, "search_query for queries"),
        ({"base_url": None}, "require base_url"),
        ({"base_url": "http://user:password@127.0.0.1"}, "without credentials"),
    ],
)
def test_foundry_cohere_validates_config(monkeypatch, overrides, message):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {"foundry-key": "test-foundry-key"})
    options = {
        "name": "embed-v-4-0",
        "base_url": "http://127.0.0.1/providers/cohere",
        "output_dimension": 256,
        "api_key": "$var:foundry-key",
    }
    with pytest.raises(ValueError, match=message):
        registry.get("cohere").create(**(options | overrides))


def test_cohere_legacy_metadata_and_v1_client(monkeypatch):
    requests = []

    class LegacyClient:
        def __init__(self, key):
            assert key == "test-hosted-key"

        def embed(self, **body):
            requests.append(body)
            return SimpleNamespace(embeddings=[[1.0, 2.0]])

    monkeypatch.setitem(sys.modules, "cohere", SimpleNamespace(Client=LegacyClient))
    monkeypatch.setenv("COHERE_API_KEY", "test-hosted-key")
    monkeypatch.setattr(CohereEmbeddingFunction, "client", None)
    registry = get_registry()
    func = registry.get("cohere").create()
    assert func.ndims() == 1024
    assert func.safe_model_dump() == {}
    assert func.compute_source_embeddings(["default document"]) == [[1.0, 2.0]]

    # This schema predates the custom endpoint parameters.
    stored = {
        "name": "cohere",
        "model": {"name": "embed-multilingual-v2.0", "query_input_type": "clustering"},
        "source_column": "text",
        "vector_column": "vector",
    }
    metadata = {b"embedding_functions": json.dumps([stored]).encode()}
    old_func = registry.parse_functions(metadata)["vector"].function
    assert old_func.ndims() == 768
    assert old_func.safe_model_dump() == stored["model"]
    assert old_func.compute_query_embeddings("legacy query") == [[1.0, 2.0]]
    assert requests == [
        {
            "texts": ["default document"],
            "model": "embed-multilingual-v3.0",
            "input_type": "search_document",
        },
        {
            "texts": ["legacy query"],
            "model": "embed-multilingual-v2.0",
            "input_type": "clustering",
        },
    ]


def _mock_v1_client(monkeypatch, respond, **attributes):
    """Install a v1 client double whose responses come from ``respond``."""
    requests = []

    def embed(*, texts, model, input_type):
        requests.append(texts)
        return respond(texts)

    client = SimpleNamespace(embed=embed, **attributes)
    monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", lambda self: None)
    monkeypatch.setattr(CohereEmbeddingFunction, "client", client)
    return requests


def _v1_response(texts, extra=0):
    """One vector per text, with ``extra`` vectors added or (if negative) removed."""
    vectors = [[float(text)] for text in texts] + [[-1.0]] * extra
    return SimpleNamespace(embeddings=vectors[: len(texts) + extra])


@pytest.mark.parametrize(
    "offsets", [(-1, 1), (1, -1), (0, -1)], ids=["short-long", "long-short", "short"]
)
def test_cohere_v1_rejects_wrong_count_per_batch(monkeypatch, offsets):
    remaining = iter(offsets)
    _mock_v1_client(monkeypatch, lambda texts: _v1_response(texts, next(remaining)))
    func = CohereEmbeddingFunction.create()

    with pytest.raises(ValueError, match="v1 returned an unexpected number"):
        func.compute_source_embeddings([str(i) for i in range(97)])


@pytest.mark.parametrize(
    "response",
    [
        SimpleNamespace(),
        SimpleNamespace(embeddings=None),
        SimpleNamespace(embeddings=object()),
        SimpleNamespace(embeddings={"float": [[1.0]]}),
    ],
    ids=["no-attribute", "none", "unsized", "keyed-by-type"],
)
def test_cohere_v1_rejects_malformed_response(monkeypatch, response):
    _mock_v1_client(monkeypatch, lambda texts: response)
    func = CohereEmbeddingFunction.create()

    with pytest.raises(ValueError, match="v1 returned an unexpected number"):
        func.compute_query_embeddings("query")


@pytest.mark.parametrize(
    "response",
    [
        SimpleNamespace(),
        SimpleNamespace(embeddings=None),
        SimpleNamespace(embeddings=SimpleNamespace()),
        SimpleNamespace(embeddings=SimpleNamespace(float=None)),
        SimpleNamespace(embeddings=SimpleNamespace(float=123)),
        SimpleNamespace(embeddings=SimpleNamespace(float={"a": [1.0, 2.0]})),
    ],
    ids=[
        "no-embeddings-attr",
        "none-embeddings",
        "no-float-attr",
        "none-float",
        "unsized-float",
        "dict-float",
    ],
)
@pytest.mark.parametrize(
    "method, payload",
    [
        ("generate_embeddings", ["hello"]),
        ("compute_source_embeddings", ["hello"]),
        ("compute_query_embeddings", "hello"),
    ],
)
def test_cohere_v2_rejects_malformed_response(monkeypatch, response, method, payload):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {"cohere-v2-key": "secret"})
    func = CohereEmbeddingFunction.create(
        name="embed-v4.0",
        base_url="https://example.com",
        api_key="$var:cohere-v2-key",
        output_dimension=2,
        max_retries=0,
    )
    func.__dict__["_v2_client"] = SimpleNamespace(embed=lambda **kwargs: response)

    with pytest.raises(ValueError, match="v2 returned an unexpected number"):
        getattr(func, method)(payload)


@pytest.mark.parametrize(
    "attributes, request_sizes",
    [({}, [96, 1]), ({"batch_size": 96}, [97])],
    ids=["chunked", "sdk-batched"],
)
def test_cohere_v1_keeps_rows_aligned_across_batches(
    monkeypatch, attributes, request_sizes
):
    requests = _mock_v1_client(monkeypatch, _v1_response, **attributes)
    func = CohereEmbeddingFunction.create()
    texts = [str(i) for i in range(97)]

    result = func.compute_source_embeddings(pa.array(texts[:95] + [None] + texts[95:]))

    expected = [[float(i)] for i in range(97)]
    assert result == expected[:95] + [None] + expected[95:]
    assert [len(batch) for batch in requests] == request_sizes


def test_cohere_v1_rejects_wrong_total_from_sdk_batching(monkeypatch):
    _mock_v1_client(monkeypatch, lambda texts: _v1_response(texts, -1), batch_size=96)
    func = CohereEmbeddingFunction.create()

    with pytest.raises(ValueError, match="v1 returned an unexpected number"):
        func.compute_source_embeddings([str(i) for i in range(97)])


@pytest.mark.parametrize(
    "vector",
    [
        None,
        [],
        "bad",
        [None, 1],
        [True, 1],
        [float("nan"), 1],
        [float("inf"), 1],
        [-float("inf"), 1],
        [1e40, 1],
        [-1e40, 1],
        [10**400, 1],
        [1, "bad"],
    ],
)
@pytest.mark.parametrize("api", ["v1", "v2"])
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_query_embeddings"]
)
def test_cohere_rejects_invalid_vector_values(monkeypatch, vector, api, method):
    if api == "v1":
        _mock_v1_client(monkeypatch, lambda texts: SimpleNamespace(embeddings=[vector]))
        func = CohereEmbeddingFunction.create()
    else:
        func = CohereEmbeddingFunction.model_construct(
            base_url="https://example.com", output_dimension=2, api_key="key"
        )
        func.__dict__["_v2_client"] = SimpleNamespace(
            embed=lambda **kwargs: SimpleNamespace(
                embeddings=SimpleNamespace(float=[vector])
            )
        )
    with pytest.raises(ValueError, match=f"{api} returned an invalid vector"):
        getattr(func, method)("hello")


@pytest.mark.parametrize("texts", [["hello"], np.array("hello"), "hello"])
@pytest.mark.parametrize("input_type", [None, "search_query"])
def test_cohere_v1_direct_generation_uses_source_input_type(
    monkeypatch, texts, input_type
):
    calls = []

    def embed(*, texts, model, input_type):
        calls.append((texts, input_type))
        return SimpleNamespace(embeddings=[[1.0, 2.0] for _ in texts])

    monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", lambda self: None)
    monkeypatch.setattr(CohereEmbeddingFunction, "client", SimpleNamespace(embed=embed))
    func = get_registry().get("cohere").create(source_input_type="classification")
    kwargs = {} if input_type is None else {"input_type": input_type}
    assert func.generate_embeddings(texts, **kwargs) == [[1.0, 2.0]]
    assert calls == [(["hello"], input_type or "classification")]


@pytest.mark.parametrize("batch_size", [1, 2])
def test_cohere_v1_consistent_width(monkeypatch, batch_size):
    def respond(texts):
        return SimpleNamespace(embeddings=[[1.0] * len(t) for t in texts])

    _mock_v1_client(monkeypatch, respond)
    func = CohereEmbeddingFunction.create(batch_size=batch_size)
    with pytest.raises(ValueError, match="dimension"):
        func.compute_source_embeddings(["ab", None, "c"])
    assert func.compute_source_embeddings(["ab", None, "cd"]) == [
        [1.0, 1.0],
        None,
        [1.0, 1.0],
    ]


def test_cohere_rejects_boolean_dimension():
    settings = dict(name="deployment", base_url="https://example.com", api_key="key")
    with pytest.raises(ValueError, match="output_dimension"):
        CohereEmbeddingFunction(**settings, output_dimension=True)
    assert CohereEmbeddingFunction(**settings, output_dimension=1).ndims() == 1


def test_cohere_v2_client_copy_deepcopy_pickle(monkeypatch):
    import copy
    import pickle
    import threading
    from lancedb.embeddings import cohere as cohere_mod

    created = []

    class FakeHttpClient:
        def __init__(self, *, follow_redirects, timeout):
            self.follow_redirects = follow_redirects
            self.timeout = timeout
            self._lock = threading.Lock()

    class FakeClientV2:
        def __init__(self, *, base_url, api_key, timeout, httpx_client):
            self.base_url = base_url
            self.api_key = api_key
            self.timeout = timeout
            self.httpx_client = httpx_client
            created.append(self)

    monkeypatch.setitem(sys.modules, "cohere", SimpleNamespace(ClientV2=FakeClientV2))
    monkeypatch.setitem(sys.modules, "httpx", SimpleNamespace(Client=FakeHttpClient))
    monkeypatch.setattr(cohere_mod, "version", lambda pkg: "5.15.0")

    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {})
    registry.set_var("k1", "secret-one")
    registry.set_var("k2", "secret-two")

    first_url = "https://first.example/providers/cohere"
    second_url = "https://second.example/providers/cohere"
    provider = CohereEmbeddingFunction.create(
        name="my-embed-v4-deployment",
        base_url=first_url,
        output_dimension=128,
        api_key="$var:k1",
    )
    orig_client = provider._v2_client
    assert orig_client.base_url == first_url
    assert orig_client.api_key == "secret-one"
    assert orig_client.httpx_client.follow_redirects is False

    # Unrelated copies reuse the existing client/pool.
    assert provider.model_copy()._v2_client is orig_client
    assert provider.model_copy(update={})._v2_client is orig_client
    assert provider.model_copy(update={"batch_size": 2})._v2_client is orig_client

    # Changing base_url drops _v2_client and keeps the original intact.
    moved = provider.model_copy(update={"base_url": second_url})
    assert "_v2_client" not in moved.__dict__
    moved_client = moved._v2_client
    assert moved_client is not orig_client
    assert moved_client.base_url == second_url
    assert moved_client.api_key == "secret-one"
    assert provider._v2_client is orig_client

    # Changing api_key drops _v2_client without leaking secrets into metadata.
    rekeyed = provider.model_copy(update={"api_key": "$var:k2"})
    assert "_v2_client" not in rekeyed.__dict__
    rekeyed_client = rekeyed._v2_client
    assert rekeyed_client is not orig_client
    assert rekeyed_client.api_key == "secret-two"
    assert provider._v2_client is orig_client
    assert "secret-two" not in str(rekeyed.safe_model_dump())

    # deep=True strips _v2_client before Pydantic deep-copies locks.
    deep_copied = provider.model_copy(deep=True)
    assert "_v2_client" not in deep_copied.__dict__
    assert provider._v2_client is orig_client
    deep_updated = provider.model_copy(deep=True, update={"batch_size": 4})
    assert "_v2_client" not in deep_updated.__dict__
    assert deep_updated.batch_size == 4
    assert provider._v2_client is orig_client

    # copy.deepcopy drops _v2_client and preserves DAG memo identity.
    pair = copy.deepcopy([provider, provider])
    assert pair[0] is pair[1]
    assert "_v2_client" not in pair[0].__dict__
    assert provider._v2_client is orig_client
    assert pair[0]._v2_client is not orig_client

    # pickle excludes _v2_client without mutating provider.
    restored = pickle.loads(pickle.dumps(provider))
    assert provider._v2_client is orig_client
    assert "_v2_client" not in restored.__dict__
    assert restored.safe_model_dump() == provider.safe_model_dump()
    restored_client = restored._v2_client
    assert restored_client is not orig_client
    assert restored_client.base_url == first_url
    assert restored_client.api_key == "secret-one"


def test_foundry_cohere_client_copy_deepcopy_pickle(foundry_cohere):
    import copy
    import pickle

    options, requests, _ = foundry_cohere
    registry = get_registry()
    registry.set_var("rotated", "rotated-foundry-key")
    provider = registry.get("cohere").create(**options)
    provider.compute_query_embeddings("matching query")
    orig_client = provider._v2_client

    rekeyed = provider.model_copy(update={"api_key": "$var:rotated"})
    rekeyed.compute_query_embeddings("matching query")
    provider.compute_query_embeddings("matching query")

    deep_copied = copy.deepcopy(provider)
    assert "_v2_client" not in deep_copied.__dict__
    deep_copied.compute_query_embeddings("matching query")

    model_deep_copied = provider.model_copy(deep=True)
    assert "_v2_client" not in model_deep_copied.__dict__
    model_deep_copied.compute_query_embeddings("matching query")

    restored = pickle.loads(pickle.dumps(provider))
    assert "_v2_client" not in restored.__dict__
    restored.compute_query_embeddings("matching query")

    assert provider._v2_client is orig_client
    assert [(path, auth) for path, auth, _ in requests] == [
        ("/providers/cohere/v2/embed", "Bearer test-foundry-key"),
        ("/providers/cohere/v2/embed", "Bearer rotated-foundry-key"),
        ("/providers/cohere/v2/embed", "Bearer test-foundry-key"),
        ("/providers/cohere/v2/embed", "Bearer test-foundry-key"),
        ("/providers/cohere/v2/embed", "Bearer test-foundry-key"),
        ("/providers/cohere/v2/embed", "Bearer test-foundry-key"),
    ]
