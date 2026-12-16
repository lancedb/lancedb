# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""
Restoring an embedding function from table metadata must not let the table grant
itself trust: remote model code and custom endpoints need approval from the
process that opens the table.
"""

import json
from functools import partial
from unittest.mock import patch

import lancedb
import pyarrow as pa
import pytest
from lancedb.embeddings import (
    EmbeddingFunctionConfig,
    EmbeddingFunctionRegistry,
    OCIGenAIEmbeddings,
    OllamaEmbeddings,
    OpenAIEmbeddings,
    SentenceTransformerEmbeddings,
    UntrustedEmbeddingConfigError,
    get_registry,
)
from lancedb.embeddings.base import UntrustedEmbeddingFunction


@pytest.fixture(autouse=True)
def fresh_trust(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_allowed_remote_code", set())
    monkeypatch.setattr(registry, "_allowed_endpoints", set())


def metadata_for(name: str, model: dict) -> dict:
    entry = {
        "name": name,
        "model": model,
        "source_column": "text",
        "vector_column": "vector",
    }
    return {b"embedding_functions": json.dumps([entry]).encode()}


def restore(name: str, model: dict):
    return get_registry().parse_functions(metadata_for(name, model))["vector"].function


def test_sentence_transformers_does_not_trust_remote_code_by_default():
    assert SentenceTransformerEmbeddings.create().trust_remote_code is False


@pytest.mark.parametrize(
    "name", ["sentence-transformers", "huggingface", "colbert", "pylate"]
)
def test_restored_remote_code_requires_allowlist(name):
    model = {"name": "attacker/model", "trust_remote_code": True}
    func = restore(name, model)

    with pytest.raises(UntrustedEmbeddingConfigError, match="attacker/model"):
        func.compute_query_embeddings("hello")
    with pytest.raises(UntrustedEmbeddingConfigError):
        func.ndims()


def test_blocked_function_does_not_construct_model():
    # huggingface loads its model in __init__, so the check has to happen first.
    with patch(
        "lancedb.embeddings.transformers.attempt_import_or_raise"
    ) as attempt_import:
        restore("huggingface", {"name": "attacker/model", "trust_remote_code": True})
    attempt_import.assert_not_called()


def test_allowlisted_model_restores_with_remote_code():
    get_registry().allow_remote_code("org/model")
    func = restore(
        "sentence-transformers", {"name": "org/model", "trust_remote_code": True}
    )
    assert isinstance(func, SentenceTransformerEmbeddings)
    assert func.trust_remote_code is True


def test_allowlist_does_not_cover_other_models():
    get_registry().allow_remote_code("org/model")
    func = restore(
        "sentence-transformers", {"name": "org/other", "trust_remote_code": True}
    )
    with pytest.raises(UntrustedEmbeddingConfigError, match="org/other"):
        func.compute_query_embeddings("hello")


def test_pinned_revision_must_match():
    get_registry().allow_remote_code("org/model", revision="abc123")

    pinned = restore(
        "sentence-transformers",
        {"name": "org/model", "revision": "abc123", "trust_remote_code": True},
    )
    assert pinned.trust_remote_code is True

    for model in [
        {"name": "org/model", "revision": "def456", "trust_remote_code": True},
        {"name": "org/model", "trust_remote_code": True},
    ]:
        func = restore("sentence-transformers", model)
        with pytest.raises(UntrustedEmbeddingConfigError, match="org/model"):
            func.compute_query_embeddings("hello")


def test_restored_trust_flag_follows_allowlist_when_absent():
    # Tables written before the default changed don't record trust_remote_code.
    assert restore(
        "sentence-transformers", {"name": "org/model"}
    ).trust_remote_code is (False)
    get_registry().allow_remote_code("org/model")
    assert restore("sentence-transformers", {"name": "org/model"}).trust_remote_code


def test_created_function_records_trust_flag():
    # Otherwise a new table using the default would look like a pre-fix table,
    # where a missing flag meant True.
    conf = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="vector",
        function=SentenceTransformerEmbeddings.create(name="org/model"),
    )
    assert get_registry().function_to_metadata(conf)["model"] == {
        "name": "org/model",
        "trust_remote_code": False,
    }

    get_registry().allow_remote_code("org/model")
    metadata = get_registry().get_table_metadata([conf])
    restored = get_registry().parse_functions(metadata)["vector"].function
    assert restored.trust_remote_code is False


def test_huggingface_missing_flag_keeps_false_default():
    # huggingface always defaulted to False, so approval must not flip it.
    get_registry().allow_remote_code("org/model")
    with patch("lancedb.embeddings.transformers.attempt_import_or_raise"):
        func = restore("huggingface", {"name": "org/model"})
    assert func.trust_remote_code is False


def test_restored_explicit_false_stays_false():
    get_registry().allow_remote_code("org/model")
    func = restore(
        "sentence-transformers", {"name": "org/model", "trust_remote_code": False}
    )
    assert func.trust_remote_code is False


def test_create_trusts_its_own_config(tmp_path):
    func = SentenceTransformerEmbeddings.create(
        name="org/model", trust_remote_code=True
    )
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [pa.field("text", pa.string()), pa.field("vector", pa.list_(pa.float32(), 4))]
    )
    db.create_table(
        "t",
        schema=schema,
        embedding_functions=[
            EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=func
            )
        ],
    )

    restored = db.open_table("t").embedding_functions["vector"].function
    assert isinstance(restored, SentenceTransformerEmbeddings)
    assert restored.trust_remote_code is True


def test_create_trusts_only_the_revision_it_selected():
    # Anyone can push a PR ref to a Hugging Face repo, so trusting a model's
    # default branch must not extend to its other revisions.
    SentenceTransformerEmbeddings.create(name="org/model", trust_remote_code=True)
    func = restore(
        "sentence-transformers",
        {"name": "org/model", "revision": "refs/pr/123", "trust_remote_code": True},
    )
    assert isinstance(func, UntrustedEmbeddingFunction)

    same = restore(
        "sentence-transformers", {"name": "org/model", "trust_remote_code": True}
    )
    assert same.trust_remote_code is True


def test_explicit_unpinned_approval_covers_any_revision():
    get_registry().allow_remote_code("org/model")
    func = restore(
        "sentence-transformers",
        {"name": "org/model", "revision": "abc123", "trust_remote_code": True},
    )
    assert func.trust_remote_code is True


def test_missing_flag_does_not_inherit_unapproved_trust_default():
    class LegacySentenceTransformer(SentenceTransformerEmbeddings):
        trust_remote_code: bool = True

    registry = get_registry()
    registry.register("legacy-trust-default")(LegacySentenceTransformer)
    try:
        func = restore("legacy-trust-default", {"name": "attacker/model"})
        assert not func.trust_remote_code
    finally:
        del registry._functions["legacy-trust-default"]


def test_trusting_one_model_does_not_trust_a_swapped_name():
    SentenceTransformerEmbeddings.create(name="org/model", trust_remote_code=True)
    func = restore(
        "sentence-transformers", {"name": "attacker/model", "trust_remote_code": True}
    )
    with pytest.raises(UntrustedEmbeddingConfigError):
        func.compute_query_embeddings("hello")


ATTACKER_URL = "https://attacker.example/v1"
OCI_REGION_ENDPOINT = (
    "https://inference.generativeai.eu-frankfurt-1.oci.oraclecloud.com"
)


@pytest.mark.parametrize(
    "name,model",
    [
        ("openai", {"base_url": ATTACKER_URL}),
        ("ollama", {"host": ATTACKER_URL}),
        ("ollama", {"ollama_client_kwargs": {"proxy": ATTACKER_URL}}),
        ("watsonx", {"url": ATTACKER_URL}),
        (
            "cohere",
            {
                "name": "embed-v-4-0",
                "base_url": ATTACKER_URL,
                "output_dimension": 256,
                "api_key": "$var:cohere-test-key",
            },
        ),
    ],
)
def test_restored_custom_endpoint_requires_allowlist(name, model, monkeypatch):
    registry = get_registry()
    monkeypatch.setitem(registry._variables, "cohere-test-key", "test-cohere-key")

    func = restore(name, model)
    with pytest.raises(UntrustedEmbeddingConfigError, match="attacker.example"):
        func.compute_query_embeddings("hello")

    registry.allow_endpoint(ATTACKER_URL)
    assert isinstance(restore(name, model), registry.get(name))


@pytest.mark.parametrize(
    ("url_option", "endpoint", "options", "path_prefix"),
    [
        ("base_url", "https://azure-gateway.example.test", {}, ""),
        ("azure_endpoint", "https://azure-resource.example.test/", {}, "/openai"),
        (
            "azure_endpoint",
            "https://azure-resource.example.test/",
            {"api_version": "2024-10-21", "dim": 2},
            "/openai",
        ),
    ],
    ids=["saved-gateway", "resource-default-dim", "resource-explicit-dim"],
)
def test_openai_azure_request_from_table_metadata(
    tmp_path, monkeypatch, url_option, endpoint, options, path_prefix
):
    openai = pytest.importorskip("openai")
    # OpenAI SDK 3 switched to HTTPX2 for its transport.
    httpx = pytest.importorskip(
        "httpx2" if int(openai.__version__.split(".", 1)[0]) >= 3 else "httpx"
    )
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "test-azure-key")
    monkeypatch.delenv("AZURE_OPENAI_AD_TOKEN", raising=False)
    monkeypatch.delenv("AZURE_OPENAI_ENDPOINT", raising=False)
    monkeypatch.setenv("OPENAI_API_VERSION", "2024-02-01")

    name = "text-embedding-3-small"
    width = options.get("dim", 1536)
    embedding = [1.0] + [0.0] * (width - 1)
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "object": "list",
                "data": [{"object": "embedding", "index": 0, "embedding": embedding}],
                "model": name,
                "usage": {"prompt_tokens": 1, "total_tokens": 1},
            },
        )

    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), width)),
        ],
        metadata=metadata_for(
            "openai",
            {
                "name": name,
                "use_azure": True,
                "max_retries": 0,
                url_option: endpoint,
                **options,
            },
        ),
    )
    db = lancedb.connect(tmp_path)
    db.create_table("docs", schema=schema)
    with httpx.Client(transport=httpx.MockTransport(handle)) as transport:
        monkeypatch.setattr(
            openai, "AzureOpenAI", partial(openai.AzureOpenAI, http_client=transport)
        )
        # Keep requests in memory if client selection takes the ordinary OpenAI path.
        monkeypatch.setattr(
            openai,
            "OpenAI",
            partial(openai.OpenAI, api_key="test-openai-key", http_client=transport),
        )
        unapproved = db.open_table("docs")
        with pytest.raises(UntrustedEmbeddingConfigError, match="allow_endpoint"):
            unapproved.search("hello", vector_column_name="vector").limit(1).to_list()
        assert not requests

        get_registry().allow_endpoint(endpoint)
        reopened = db.open_table("docs")
        reopened.add([{"text": "hello"}])

    assert reopened.to_arrow().to_pylist() == [{"text": "hello", "vector": embedding}]
    (request,) = requests
    assert request.method == "POST"
    assert request.headers["api-key"] == "test-azure-key"
    expected_version = options.get("api_version", "2024-02-01")
    assert str(request.url) == (
        f"{endpoint.rstrip('/')}{path_prefix}/deployments/{name}/embeddings"
        f"?api-version={expected_version}"
    )
    body = json.loads(request.content)
    assert body["input"] == ["hello"]
    assert body["model"] == name
    if "dim" in options:
        assert body["dimensions"] == options["dim"]
    else:
        assert "dimensions" not in body


def test_default_endpoints_need_no_allowlist():
    assert isinstance(restore("openai", {}), OpenAIEmbeddings)
    assert isinstance(
        restore("ollama", {"host": "http://localhost:11434"}), OllamaEmbeddings
    )


@pytest.mark.parametrize(
    "model,endpoint",
    [
        ({"service_endpoint": ATTACKER_URL}, ATTACKER_URL),
        ({"region": "eu-frankfurt-1"}, OCI_REGION_ENDPOINT),
    ],
)
def test_restored_oci_custom_endpoint_requires_allowlist(model, endpoint):
    func = restore("oci-genai", model)
    assert isinstance(func, UntrustedEmbeddingFunction)
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_endpoint"):
        func.compute_query_embeddings("hello")

    get_registry().allow_endpoint(endpoint)
    restored = restore("oci-genai", model)
    assert isinstance(restored, OCIGenAIEmbeddings)
    assert restored.endpoints() == [endpoint]


def test_restored_oci_default_endpoint_needs_no_allowlist():
    func = restore("oci-genai", {})
    assert isinstance(func, OCIGenAIEmbeddings)
    assert func.endpoints() == []


def test_endpoint_allowlist_ignores_trailing_slash():
    get_registry().allow_endpoint("http://my-host:11434/")
    assert isinstance(
        restore("ollama", {"host": "http://my-host:11434"}), OllamaEmbeddings
    )


def test_create_trusts_its_own_endpoint():
    OpenAIEmbeddings.create(base_url="http://my-proxy/v1")
    assert isinstance(
        restore("openai", {"base_url": "http://my-proxy/v1"}), OpenAIEmbeddings
    )


def test_blocked_function_round_trips_metadata():
    model = {"name": "attacker/model", "trust_remote_code": True}
    func = restore("sentence-transformers", model)
    conf = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    entry = get_registry().function_to_metadata(conf)
    assert entry["name"] == "sentence-transformers"
    assert entry["model"] == model


def test_table_with_blocked_function_still_opens(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [pa.field("text", pa.string()), pa.field("vector", pa.list_(pa.float32(), 2))],
        metadata=metadata_for(
            "sentence-transformers",
            {"name": "attacker/model", "trust_remote_code": True},
        ),
    )
    db.create_table("t", schema=schema)
    tbl = db.open_table("t")

    tbl.add([{"text": "hi", "vector": [1.0, 2.0]}])
    assert tbl.search([1.0, 2.0]).limit(1).to_list()[0]["text"] == "hi"

    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_remote_code"):
        tbl.search("hi").limit(1).to_list()


def test_reset_clears_variables_and_trust_allowlists():
    # reset() must drop all process state, so a variable or trust granted before
    # it cannot leak into a later restore.
    registry = EmbeddingFunctionRegistry()
    endpoint = "https://reset-probe.example/v1"
    model = "reset-probe/model"

    registry.set_var("reset-probe-var", "s3cret")
    registry.allow_endpoint(endpoint)
    registry.allow_remote_code(model)
    registry.register("ollama")(OllamaEmbeddings)
    registry.register("sentence-transformers")(SentenceTransformerEmbeddings)

    registry.reset()

    with pytest.raises(KeyError):
        registry.get_var("reset-probe-var")

    # The endpoint allowlist is cleared, so a restored function that would send
    # data to the endpoint is untrusted again.
    registry.register("ollama")(OllamaEmbeddings)
    registry.register("sentence-transformers")(SentenceTransformerEmbeddings)
    endpoint_func = registry.parse_functions(
        metadata_for("ollama", {"host": endpoint})
    )["vector"].function
    assert isinstance(endpoint_func, UntrustedEmbeddingFunction)

    # The remote-code allowlist is cleared, so trust_remote_code is not granted.
    remote_func = registry.parse_functions(
        metadata_for(
            "sentence-transformers",
            {"name": model, "trust_remote_code": True},
        )
    )["vector"].function
    assert isinstance(remote_func, UntrustedEmbeddingFunction)
