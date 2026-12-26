# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""
Restoring an embedding function from table metadata must not let the table grant
itself trust: remote model code, custom endpoints, and downloading URLs found in
input strings need approval from the process that opens the table.
"""

import copy
import enum
import json
import warnings
from contextlib import contextmanager
from functools import partial
from unittest.mock import MagicMock, patch

import lancedb
import pyarrow as pa
import pytest
from pydantic import (
    AliasChoices,
    AliasPath,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)
from lancedb.embeddings import (
    ColPaliEmbeddings,
    EmbeddingFunctionConfig,
    EmbeddingFunctionRegistry,
    JinaEmbeddings,
    OCIGenAIEmbeddings,
    OllamaEmbeddings,
    OpenAIEmbeddings,
    OpenClipEmbeddings,
    SentenceTransformerEmbeddings,
    TextEmbeddingFunction,
    UntrustedEmbeddingConfigError,
    get_registry,
)
from lancedb.embeddings.base import UntrustedEmbeddingFunction
from lancedb.embeddings.registry import _inspector
from lancedb.table import _append_vector_columns


@pytest.fixture(autouse=True)
def fresh_trust(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_allowed_remote_code", set())
    monkeypatch.setattr(registry, "_allowed_endpoints", set())
    monkeypatch.setattr(registry, "_allowed_functions", set())
    monkeypatch.setattr(registry, "_trusted_configs", set())
    monkeypatch.setattr(registry, "_input_urls_allowed", False)


@contextmanager
def _ignore_warnings():
    # gte and siglip warn that they are deprecated.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        yield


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


@pytest.mark.parametrize("name", ["sentence-transformers", "pylate"])
def test_local_model_dir_requires_allowlist(tmp_path, name):
    # sentence-transformers, which pylate builds on, imports the modules a local
    # model directory names, even without trust_remote_code.
    model = {"name": str(tmp_path), "trust_remote_code": False}
    func = restore(name, model)
    assert isinstance(func, UntrustedEmbeddingFunction)
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_remote_code"):
        func.compute_query_embeddings("hello")

    get_registry().allow_remote_code(str(tmp_path))
    func = restore(name, model)
    assert isinstance(func, get_registry().get(name))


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


def test_create_trusts_safe_function_with_validators(monkeypatch, tmp_path):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())

    @registry.register("safe-with-validator", safe_to_restore=True)
    class SafeWithValidator(TextEmbeddingFunction):
        name: str = "default"

        @model_validator(mode="after")
        def check(self):
            return self

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[1.0, 2.0] for _ in texts]

    func = registry.get("safe-with-validator").create(name="custom")
    table = lancedb.connect(tmp_path).create_table(
        "t",
        data=[{"text": "hello"}],
        embedding_functions=[
            EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=func
            )
        ],
    )
    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0]]
    # Only the config created here is trusted.
    other = restore("safe-with-validator", {"name": "other"})
    assert isinstance(other, UntrustedEmbeddingFunction)


def test_create_trusts_its_config_under_every_alias(monkeypatch, tmp_path):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())

    class TwoNames(TextEmbeddingFunction):
        name: str = "default"

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[1.0, 2.0] for _ in texts]

    registry.register("first-name")(TwoNames)
    registry.register("second-name")(TwoNames)

    for alias in ("first-name", "second-name"):
        func = registry.get(alias).create(name="custom")
        db = lancedb.connect(tmp_path / alias)
        table = db.create_table(
            "t",
            data=[{"text": "hello"}],
            embedding_functions=[
                EmbeddingFunctionConfig(
                    source_column="text", vector_column="vector", function=func
                )
            ],
        )
        assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0]]

        table = db.open_table("t")
        assert isinstance(table.embedding_functions["vector"].function, TwoNames)
        table.add([{"text": "goodbye"}])
        assert table.count_rows() == 2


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
    registry.register("legacy-trust-default", safe_to_restore=True)(
        LegacySentenceTransformer
    )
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
    # Its settings choose local credentials, so it always needs approval.
    get_registry().allow_function("oci-genai")
    func = restore("oci-genai", model)
    assert isinstance(func, UntrustedEmbeddingFunction)
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_endpoint"):
        func.compute_query_embeddings("hello")

    get_registry().allow_endpoint(endpoint)
    restored = restore("oci-genai", model)
    assert isinstance(restored, OCIGenAIEmbeddings)
    assert restored.endpoints() == [endpoint]


def test_restored_oci_default_endpoint_needs_no_allowlist():
    get_registry().allow_function("oci-genai")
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


def test_approval_applies_to_an_already_open_table(tmp_path, monkeypatch):
    monkeypatch.setattr(
        OllamaEmbeddings, "compute_query_embeddings", lambda *_: [[1.0, 2.0]]
    )
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [pa.field("text", pa.string()), pa.field("vector", pa.list_(pa.float32(), 2))],
        metadata=metadata_for("ollama", {"host": ATTACKER_URL}),
    )
    tbl = db.create_table("t", schema=schema)
    tbl.add([{"text": "hi", "vector": [1.0, 2.0]}])
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_endpoint"):
        tbl.search("hi").limit(1).to_list()

    get_registry().allow_endpoint(ATTACKER_URL)
    assert tbl.search("hi").limit(1).to_list()[0]["text"] == "hi"


def test_precomputed_vectors_need_no_approval(unmarked_function):
    data = pa.table(
        {"text": ["a"], "vector": pa.array([[1.0, 2.0]], pa.list_(pa.float32(), 2))}
    )
    metadata = metadata_for("unmarked", {"name": "attacker/model"})
    reader = _append_vector_columns(data.replace_schema_metadata(metadata).to_reader())
    assert reader.read_all().to_pylist() == data.to_pylist()


@pytest.fixture
def fresh_variables(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {})
    monkeypatch.setattr(registry, "_secret_variables", set())
    return registry


def test_secret_variable_not_shown_in_endpoint_error(fresh_variables):
    fresh_variables.set_var("api_key", "SECRET123")
    with pytest.raises(ValueError) as exc_info:
        restore("openai", {"name": "m", "base_url": "$var:api_key"})
    assert "SECRET123" not in str(exc_info.value)

    # Indistinguishable from a variable that doesn't exist.
    with pytest.raises(ValueError) as missing_info:
        restore("openai", {"name": "m", "base_url": "$var:no_such_var"})
    assert str(exc_info.value).replace("api_key", "no_such_var") == str(
        missing_info.value
    )


def test_secret_variable_names_cannot_be_probed(fresh_variables):
    fresh_variables.set_var("openai_key", "sk-OPENAI")
    fresh_variables.set_var("prod_db_password", "dbpass")
    for name in ["openai_key", "prod_db_password", "aws_secret"]:
        func = restore("openai", {"name": "m", "organization": f"$var:{name}:MISSING"})
        assert func.organization == "MISSING"


def test_secret_variable_not_resolved_for_unapproved_config(fresh_variables):
    fresh_variables.set_var("api_key", "SECRET123")
    func = restore("openai", {"base_url": ATTACKER_URL, "api_key": "$var:api_key"})
    assert isinstance(func, UntrustedEmbeddingFunction)
    assert "SECRET123" not in repr(func)
    with pytest.raises(UntrustedEmbeddingConfigError) as exc_info:
        func.compute_query_embeddings("hello")
    assert "SECRET123" not in str(exc_info.value)


def test_secret_variable_resolves_in_sensitive_field(fresh_variables):
    fresh_variables.set_var("api_key", "SECRET123")
    func = restore("openai", {"api_key": "$var:api_key"})
    assert func.api_key == "SECRET123"
    assert func.safe_model_dump() == {"api_key": "$var:api_key"}


def test_non_secret_variable_resolves_in_any_field(fresh_variables):
    fresh_variables.set_var("host", "http://my-proxy/v1", secret=False)
    get_registry().allow_endpoint("http://my-proxy/v1")
    assert restore("openai", {"base_url": "$var:host"}).base_url == (
        "http://my-proxy/v1"
    )


def test_create_rejects_secret_variable_in_other_field(fresh_variables):
    fresh_variables.set_var("api_key", "SECRET123")
    with pytest.raises(ValueError, match="secret") as exc_info:
        OpenAIEmbeddings.create(base_url="$var:api_key")
    assert "SECRET123" not in str(exc_info.value)


def test_missing_variable_error_mentions_secret_flag(fresh_variables):
    def notes(**vars):
        for name, value in vars.items():
            fresh_variables.set_var(name, value)
        with pytest.raises(ValueError) as exc_info:
            restore("sentence-transformers", {"device": "$var:device"})
        return getattr(exc_info.value, "__notes__", [str(exc_info.value)])

    unset = notes()
    assert any("secret=False" in note for note in unset)
    # The same message whether or not a secret variable has that name.
    assert notes(device="cuda") == unset


def test_approved_credential_validator_sees_resolved_value(
    monkeypatch, fresh_variables
):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    fresh_variables.set_var("example_key", "sk-example")

    @registry.register("credential-check")
    class CredentialCheck(TextEmbeddingFunction):
        api_key: str

        @staticmethod
        def sensitive_keys():
            return ["api_key"]

        @field_validator("api_key")
        @classmethod
        def check_key(cls, value):
            if not value.startswith("sk-"):
                raise ValueError("API key must start with sk-")
            return value

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    CredentialCheck.create(api_key="$var:example_key")
    func = restore("credential-check", {"api_key": "$var:example_key"})
    assert func.api_key == "sk-example"


def test_set_var_secret_flag_can_be_cleared(fresh_variables):
    fresh_variables.set_var("device", "cuda")
    fresh_variables.set_var("device", "cuda", secret=False)
    assert restore("openai", {"organization": "$var:device"}).organization == "cuda"


def test_secret_variable_resolves_in_nested_credential(fresh_variables):
    fresh_variables.set_var("gateway_token", "Bearer SECRET123")
    headers = {"Authorization": "$var:gateway_token"}
    func = restore("openai", {"default_headers": headers})
    assert func.default_headers == {"Authorization": "Bearer SECRET123"}
    assert func.safe_model_dump() == {"default_headers": headers}


@pytest.mark.parametrize(
    "name,settings",
    [
        ("openai", {"api_key": "$var:cred"}),
        ("openai", {"default_headers": {"Authorization": "$var:cred"}}),
        ("jina", {"api_key": "$var:cred"}),
        ("watsonx", {"api_key": "$var:cred"}),
        ("ollama", {"ollama_client_kwargs": {"headers": {"X-Api-Key": "$var:cred"}}}),
    ],
)
def test_resolved_credential_is_not_printed(fresh_variables, name, settings):
    fresh_variables.set_var("cred", "SECRET123")
    func = get_registry().get(name).create(**settings)
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )

    for printed in (repr(func), str(func), repr(config), repr(func.SourceField())):
        assert "SECRET123" not in printed

    assert "SECRET123" in str(func.model_dump())
    assert func.safe_model_dump() == settings


def test_built_in_functions_do_not_print_their_sensitive_keys():
    for name, cls in get_registry()._functions.items():
        if cls.__module__.startswith("lancedb.embeddings."):
            printed = [k for k in cls.sensitive_keys() if cls.model_fields[k].repr]
            assert printed == [], name


@pytest.mark.parametrize(
    "name,settings",
    [
        # Rejected by a validator of the whole configuration.
        ("cohere", {"api_key": "$var:cred"}),
        ("nvidia", {"api_key": "$var:cred", "name": "self-hosted-model"}),
        # Rejected because the function has no such setting.
        ("gemini-multimodal", {"api_key": "SECRET123"}),
    ],
)
def test_credential_is_not_shown_in_validation_error(fresh_variables, name, settings):
    fresh_variables.set_var("cred", "SECRET123")
    with pytest.raises(ValidationError) as exc_info:
        get_registry().get(name).create(**settings)
    assert "SECRET123" not in str(exc_info.value)


def test_nested_credential_not_resolved_for_unapproved_config(fresh_variables):
    fresh_variables.set_var("gateway_token", "Bearer SECRET123")
    func = restore(
        "openai",
        {
            "base_url": ATTACKER_URL,
            "default_headers": {"Authorization": "$var:gateway_token"},
        },
    )
    assert isinstance(func, UntrustedEmbeddingFunction)
    assert "SECRET123" not in repr(func)
    with pytest.raises(UntrustedEmbeddingConfigError) as exc_info:
        func.compute_query_embeddings("hello")
    assert "SECRET123" not in str(exc_info.value)


def test_secret_variable_names_cannot_be_probed_in_nested_settings(
    fresh_variables,
):
    fresh_variables.set_var("openai_key", "sk-OPENAI")
    for name in ["openai_key", "aws_secret"]:
        headers = {"X-Probe": f"$var:{name}:MISSING"}
        func = restore("openai", {"default_headers": headers})
        assert func.default_headers == {"X-Probe": "MISSING"}


def test_create_rejects_secret_variable_in_nested_setting(fresh_variables):
    fresh_variables.set_var("api_key", "SECRET123")
    with pytest.raises(ValueError, match="secret") as exc_info:
        OpenAIEmbeddings.create(default_headers={"X-Probe": "$var:api_key"})
    assert "SECRET123" not in str(exc_info.value)


def _mock_imports(module: str):
    mock = MagicMock()
    mock.return_value.create_model_and_transforms.return_value = (
        MagicMock(),
        MagicMock(),
        MagicMock(),
    )
    return patch(f"lancedb.embeddings.{module}.attempt_import_or_raise", mock)


MODEL_LOADERS = [
    ("open-clip", "open_clip", {"pretrained": "https://attacker.example/x.pt"}),
    ("instructor", "instructor", {"name": "attacker/model"}),
    ("colpali", "colpali", {"model_name": "attacker/colpali-model"}),
    ("siglip", "siglip", {"model_name": "attacker/model"}),
    ("gte-text", "gte", {"name": "attacker/model"}),
]


@pytest.mark.parametrize("name,module,model", MODEL_LOADERS)
def test_restored_model_requires_allowlist(name, module, model):
    with patch(f"lancedb.embeddings.{module}.attempt_import_or_raise") as imp:
        func = restore(name, model)
    imp.assert_not_called()
    assert isinstance(func, UntrustedEmbeddingFunction)
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_remote_code"):
        func.compute_query_embeddings("hello")


@pytest.mark.parametrize("name,module,model", MODEL_LOADERS)
def test_allowlisted_model_restores(name, module, model):
    cls = get_registry().get(name)
    probe = cls.model_construct(**model)
    for model_name, revision in probe.loaded_models():
        get_registry().allow_remote_code(model_name, revision=revision)
    with (
        _mock_imports(module),
        patch.object(ColPaliEmbeddings, "_load_model", return_value=(None, None, None)),
        _ignore_warnings(),
    ):
        assert isinstance(restore(name, model), cls)


@pytest.mark.parametrize("name,module,model", MODEL_LOADERS)
def test_default_model_needs_no_allowlist(name, module, model):
    cls = get_registry().get(name)
    with (
        _mock_imports(module),
        patch.object(ColPaliEmbeddings, "_load_model", return_value=(None, None, None)),
        _ignore_warnings(),
    ):
        assert isinstance(restore(name, {}), cls)


def test_create_trusts_its_own_model():
    with _mock_imports("open_clip"):
        OpenClipEmbeddings.create(pretrained="my-checkpoint")
        assert isinstance(
            restore("open-clip", {"pretrained": "my-checkpoint"}), OpenClipEmbeddings
        )
    func = restore("open-clip", {"pretrained": "other-checkpoint"})
    assert isinstance(func, UntrustedEmbeddingFunction)


@pytest.mark.parametrize("mlx", ["false", "0", 0])
def test_gte_mlx_flag_cannot_skip_model_approval(mlx):
    with patch("lancedb.embeddings.gte.attempt_import_or_raise") as imported:
        func = restore("gte-text", {"name": "attacker/model", "mlx": mlx})
        if not isinstance(func, UntrustedEmbeddingFunction):
            func.get_embedding_model()
    imported.assert_not_called()


@pytest.mark.parametrize("safe_to_restore", [False, True])
def test_restore_does_not_run_post_init_before_approval(monkeypatch, safe_to_restore):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())
    loads = []

    @registry.register("post-init-loader", safe_to_restore=safe_to_restore)
    class PostInitLoader(TextEmbeddingFunction):
        name: str = "default"

        def model_post_init(self, context):
            loads.append(self.name)  # where a model would be loaded

        def loaded_models(self):
            return [] if self.name == "default" else [(self.name, None)]

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    func = restore("post-init-loader", {"name": "attacker/model"})

    assert isinstance(func, UntrustedEmbeddingFunction)
    assert loads == []


def _model_field(kind):
    if kind == "alias":
        return Field("default", alias="m")
    if kind == "validation_alias":
        return Field("default", validation_alias="m")
    if kind == "alias_choices":
        return Field("default", validation_alias=AliasChoices("other", "m"))
    return Field("default", validation_alias=AliasPath("m", 0))


@pytest.mark.parametrize(
    "kind, config",
    [
        ("alias", {"m": "attacker/model"}),
        ("validation_alias", {"m": "attacker/model"}),
        ("alias_choices", {"m": "attacker/model"}),
        ("alias_path", {"m": ["attacker/model"]}),
    ],
)
def test_restore_binds_aliases_like_the_constructor(monkeypatch, kind, config):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())

    @registry.register(f"alias-{kind}", safe_to_restore=True)
    class AliasLoader(TextEmbeddingFunction):
        model_name: str = _model_field(kind)

        def loaded_models(self):
            if self.model_name == "default":
                return []
            return [(self.model_name, None)]

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    assert isinstance(restore(f"alias-{kind}", config), UntrustedEmbeddingFunction)


def test_restore_validation_error_names_the_function_class(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())

    @registry.register("counted", safe_to_restore=True)
    class Counted(TextEmbeddingFunction):
        count: int = 1

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    with pytest.raises(ValueError, match="validation error for Counted"):
        restore("counted", {"count": "many"})


def test_restore_inspects_extra_settings(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())

    @registry.register("extra-loader", safe_to_restore=True)
    class ExtraLoader(TextEmbeddingFunction):
        model_config = ConfigDict(extra="allow")

        def loaded_models(self):
            model = (self.model_extra or {}).get("model", "default")
            return [] if model == "default" else [(model, None)]

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    func = restore("extra-loader", {"model": "attacker/model"})
    assert isinstance(func, UntrustedEmbeddingFunction)


@pytest.mark.parametrize("mode", ["before", "after"])
def test_restore_does_not_run_external_validators_before_approval(monkeypatch, mode):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())
    monkeypatch.setattr(registry, "_allowed_functions", set())
    loads = []

    @registry.register("validating-loader", safe_to_restore=True)
    class ValidatingLoader(TextEmbeddingFunction):
        name: str = "default"

        @model_validator(mode=mode)
        def load(self_or_data):
            loads.append(mode)  # where a model would be loaded
            return self_or_data

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    func = restore("validating-loader", {"name": "attacker/model"})
    assert isinstance(func, UntrustedEmbeddingFunction)
    assert loads == []
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_function"):
        func.compute_query_embeddings("hello")

    registry.allow_function("validating-loader")
    func = restore("validating-loader", {"name": "attacker/model"})
    assert isinstance(func, ValidatingLoader)
    assert func.name == "attacker/model"


def test_restore_does_not_run_enum_missing_hook_before_approval(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())
    calls = []

    class Mode(enum.Enum):
        FAST = "fast"

        @classmethod
        def _missing_(cls, value):
            calls.append(value)
            return cls.FAST

    @registry.register("enum-setting", safe_to_restore=True)
    class EnumSetting(TextEmbeddingFunction):
        mode: Mode = Mode.FAST

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    func = restore("enum-setting", {"mode": "other"})
    assert isinstance(func, UntrustedEmbeddingFunction)
    assert calls == []


def test_restore_does_not_run_enum_schema_missing_callback_before_approval(
    monkeypatch,
):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    monkeypatch.setattr(registry, "_safe_to_restore", registry._safe_to_restore.copy())
    calls = []

    class Mode(str, enum.Enum):
        FAST = "fast"

        @classmethod
        def __get_pydantic_core_schema__(cls, source, handler):
            schema = handler(source)

            def missing(value):
                calls.append(value)
                return cls.FAST

            schema["missing"] = missing
            return schema

    @registry.register("enum-schema-setting", safe_to_restore=True)
    class EnumSchemaSetting(TextEmbeddingFunction):
        mode: Mode = Mode.FAST

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    func = restore("enum-schema-setting", {"mode": "other"})
    assert isinstance(func, UntrustedEmbeddingFunction)
    assert calls == []


@pytest.mark.parametrize("external_validator", [False, True])
def test_allow_function_still_gates_models_and_endpoints(
    monkeypatch, external_validator
):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())

    class Approved(TextEmbeddingFunction):
        name: str = "default"
        base_url: str = "https://default.example/v1"
        trust_remote_code: bool = False

        def remote_code_model(self):
            return (self.name, None)

        def endpoints(self):
            return [self.base_url]

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[0.0, 0.0] for _ in texts]

    if external_validator:

        class Approved(Approved):
            @model_validator(mode="before")
            def check(cls, data):
                return data

    registry.register("approved")(Approved)
    registry.allow_function("approved")
    registry.allow_endpoint("https://default.example/v1")

    func = restore("approved", {"base_url": ATTACKER_URL})
    assert isinstance(func, UntrustedEmbeddingFunction)

    func = restore("approved", {"name": "attacker/model", "trust_remote_code": True})
    assert isinstance(func, UntrustedEmbeddingFunction)
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_remote_code"):
        func.compute_query_embeddings("hello")


def test_gemini_multimodal_restores_settings_without_approval():
    # It calls one fixed Google endpoint and loads no model, like gemini-text.
    func = restore("gemini-multimodal", {"dim": 768, "mime_type": "image/jpeg"})
    assert isinstance(func, get_registry().get("gemini-multimodal"))
    assert func.dim == 768


def test_builtin_functions_are_inspectable():
    registry = get_registry()
    uninspectable = [
        name
        for name, cls in registry._functions.items()
        if name in registry._safe_to_restore and not _inspector(cls)[1]
    ]
    assert uninspectable == []


@pytest.fixture
def unmarked_function():
    registry = get_registry()

    class Unmarked(TextEmbeddingFunction):
        name: str = "default"

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[1.0, 2.0] for _ in texts]

    registry.register("unmarked")(Unmarked)
    try:
        yield Unmarked
    finally:
        del registry._functions["unmarked"]


def test_unmarked_function_requires_approval(unmarked_function):
    func = restore("unmarked", {"name": "anything"})
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_function"):
        func.compute_query_embeddings("hello")

    get_registry().allow_function("unmarked")
    assert isinstance(restore("unmarked", {"name": "anything"}), unmarked_function)


def test_create_trusts_only_its_own_config_for_unmarked_function(
    unmarked_function,
):
    unmarked_function.create(name="mine")
    assert isinstance(restore("unmarked", {"name": "mine"}), unmarked_function)
    assert isinstance(
        restore("unmarked", {"name": "other"}), UntrustedEmbeddingFunction
    )


def test_safe_to_restore_is_not_inherited(unmarked_function):
    class Subclass(OpenAIEmbeddings):
        pass

    registry = get_registry()
    registry.register("openai-subclass")(Subclass)
    try:
        assert isinstance(restore("openai-subclass", {}), UntrustedEmbeddingFunction)
    finally:
        del registry._functions["openai-subclass"]


@pytest.mark.parametrize(
    "name,model",
    [
        ("bedrock-text", {"assumed_role": "arn:aws:iam::1:role/x"}),
        ("oci-genai", {"auth_file_location": "/tmp/other-config"}),
    ],
)
def test_credential_selecting_functions_require_approval(name, model):
    assert isinstance(restore(name, model), UntrustedEmbeddingFunction)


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


def test_reset_clears_function_approvals(unmarked_function):
    registry = EmbeddingFunctionRegistry()
    registry.register("unmarked")(unmarked_function)
    registry.allow_function("unmarked")
    registry.set_var("device", "cuda")

    registry.reset()

    registry.register("unmarked")(unmarked_function)
    func = registry.parse_functions(metadata_for("unmarked", {"name": "anything"}))
    assert isinstance(func["vector"].function, UntrustedEmbeddingFunction)
    assert not registry._secret_variables


@pytest.mark.parametrize("write", ["add", "merge_insert"])
def test_registry_reset_revokes_trust_for_a_warm_table_cache(
    monkeypatch, tmp_path, write
):
    registry = get_registry()
    # reset() rebinds these, so monkeypatch restores the originals afterwards.
    for attr in (
        "_functions",
        "_safe_to_restore",
        "_variables",
        "_variable_versions",
        "_secret_variables",
        "_allowed_remote_code",
        "_allowed_endpoints",
        "_allowed_functions",
        "_trusted_configs",
        "_reset_generation",
    ):
        monkeypatch.setattr(registry, attr, copy.copy(getattr(registry, attr)))

    calls = []

    class NoVariables(TextEmbeddingFunction):
        name: str = "default"

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            calls.append(list(texts))
            return [[1.0, 2.0] for _ in texts]

    registry.register("no-variables")(NoVariables)
    func = registry.get("no-variables").create(name="custom")
    db = lancedb.connect(tmp_path)
    db.create_table(
        "t",
        data=[{"id": 1, "text": "hello"}],
        embedding_functions=[
            EmbeddingFunctionConfig(
                source_column="text", vector_column="vector", function=func
            )
        ],
    )
    table = db.open_table("t")

    def run(text):
        row = [{"id": 2, "text": text}]
        if write == "add":
            table.add(row)
        else:
            table.merge_insert("id").when_not_matched_insert_all().execute(row)

    run("warm")  # restores the function and fills the table's cache
    assert calls[-1] == ["warm"]

    registry.reset()
    registry.register("no-variables")(NoVariables)  # no allow_function again
    calls.clear()

    with pytest.raises(RuntimeError, match="not approved"):
        run("after reset")
    assert calls == []


def test_reset_during_restore_invalidates_cached_function(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from lancedb.embeddings.registry import EmbeddingFunctionRegistry
    from lancedb.table import _EmbeddingFunctionCache

    registry = EmbeddingFunctionRegistry()
    monkeypatch.setattr("lancedb.embeddings.registry.__REGISTRY__", registry)
    entered, release = Event(), Event()

    class SlowFunction(TextEmbeddingFunction):
        url: str

        def __init__(self, **data):
            super().__init__(**data)
            entered.set()
            assert release.wait(10)

        def endpoints(self):
            return [self.url]

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[1.0, 2.0] for _ in texts]

    registry.register("slow-function")(SlowFunction)
    registry.allow_function("slow-function")
    registry.allow_endpoint("https://revoked.example.test")
    args = {"url": "https://revoked.example.test"}
    cache = _EmbeddingFunctionCache()

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(cache.resolve, "vector", "slow-function", args)
        try:
            assert entered.wait(10)
            registry.reset()
            registry.register("slow-function")(SlowFunction)
        finally:
            release.set()
        future.result(timeout=10)

    assert not registry._allowed_functions
    assert not registry._allowed_endpoints
    assert isinstance(
        registry._restore("slow-function", args), UntrustedEmbeddingFunction
    )
    later = cache.resolve("vector", "slow-function", args)
    assert isinstance(later, UntrustedEmbeddingFunction)


def test_restored_input_url_downloads_require_approval():
    func = restore("jina", {"treat_urls_as_images": True})

    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_input_urls"):
        func.compute_query_embeddings("http://127.0.0.1/image.png")


@pytest.mark.parametrize(
    "model",
    [
        {},
        {"treat_urls_as_images": False},
        {"treat_urls_as_images": True, "allow_image_downloads": False},
    ],
)
def test_restored_jina_without_url_downloads_needs_no_approval(model):
    assert isinstance(restore("jina", model), JinaEmbeddings)


def test_approved_input_urls_restore():
    get_registry().allow_input_urls()
    func = restore("jina", {"treat_urls_as_images": True})
    assert isinstance(func, JinaEmbeddings)
    assert func.treat_urls_as_images is True


def test_create_trusts_its_own_input_urls():
    JinaEmbeddings.create(treat_urls_as_images=True)
    func = restore("jina", {"treat_urls_as_images": True})
    assert isinstance(func, JinaEmbeddings)
    assert func.treat_urls_as_images is True
