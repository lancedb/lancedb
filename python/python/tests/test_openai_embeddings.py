# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from lancedb.embeddings import get_registry
from lancedb.embeddings.openai import OpenAIEmbeddings
from lancedb.embeddings.utils import MissingApiKeyError, MissingEmbeddingConfigError


@pytest.fixture
def mock_openai_client(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    client = MagicMock()
    client.embeddings.create.return_value.data = []
    monkeypatch.setattr(
        "lancedb.embeddings.openai.attempt_import_or_raise",
        lambda _: SimpleNamespace(
            AuthenticationError=type("AuthenticationError", (Exception,), {}),
            BadRequestError=type("BadRequestError", (Exception,), {}),
        ),
    )
    monkeypatch.setattr(OpenAIEmbeddings, "_openai_client", client)
    return client


@pytest.mark.parametrize("base_url", [None, "http://localhost:8000/v1"])
def test_openai_missing_api_key_does_not_retry(
    monkeypatch: pytest.MonkeyPatch, base_url: str | None
) -> None:
    pytest.importorskip("openai")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_ADMIN_KEY", raising=False)
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    model = get_registry().get("openai").create(base_url=base_url)

    with (
        patch("lancedb.embeddings.utils._wait_for_retry") as sleep,
        pytest.raises(MissingApiKeyError, match="OPENAI_API_KEY"),
    ):
        model.compute_source_embeddings_with_retry(["hello"])
    sleep.assert_not_called()


def test_openai_empty_admin_key_still_creates_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    openai = pytest.importorskip("openai")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_ADMIN_KEY", "")
    model = get_registry().get("openai").create()
    try:
        openai.OpenAI()
    except openai.OpenAIError:
        with pytest.raises(MissingApiKeyError):
            model._openai_client
    else:
        assert model._openai_client is not None


@pytest.mark.parametrize(
    ("missing_setting", "message"),
    [
        ("AZURE_OPENAI_API_KEY", "credentials"),
        ("OPENAI_API_VERSION", "api_version"),
        ("AZURE_OPENAI_ENDPOINT", "azure_endpoint"),
    ],
)
def test_azure_openai_missing_config_does_not_retry(
    monkeypatch: pytest.MonkeyPatch, missing_setting: str, message: str
) -> None:
    pytest.importorskip("openai")
    monkeypatch.delenv("AZURE_OPENAI_AD_TOKEN", raising=False)
    for setting, value in {
        "AZURE_OPENAI_API_KEY": "test-key",
        "OPENAI_API_VERSION": "2024-10-21",
        "AZURE_OPENAI_ENDPOINT": "https://example.invalid",
    }.items():
        if setting == missing_setting:
            monkeypatch.delenv(setting, raising=False)
        else:
            monkeypatch.setenv(setting, value)
    model = get_registry().get("openai").create(use_azure=True, max_retries=1)

    with (
        patch("lancedb.embeddings.utils._wait_for_retry") as sleep,
        pytest.raises(MissingEmbeddingConfigError, match=message),
    ):
        model.compute_source_embeddings_with_retry(["hello"])

    sleep.assert_not_called()


@pytest.mark.parametrize("dim", [0, -1, True, False])
@pytest.mark.parametrize("model_name", ["text-embedding-3-small", "custom-model"])
def test_openai_rejects_invalid_dimensions(model_name: str, dim: object) -> None:
    with pytest.raises(ValueError, match="dim"):
        get_registry().get("openai").create(name=model_name, dim=dim)


def test_openai_accepts_positive_dim_for_known_and_custom_models() -> None:
    known = get_registry().get("openai").create(name="text-embedding-3-small", dim=256)
    custom = get_registry().get("openai").create(name="custom-model", dim=128)

    assert known.ndims() == 256
    assert custom.ndims() == 128


@pytest.mark.parametrize(
    ("texts", "data", "message"),
    [
        (["alpha"], None, "missing data"),
        (["alpha"], [SimpleNamespace(index=0, embedding=None)], "missing embedding"),
    ],
)
def test_openai_rejects_null_response_data_and_embedding(
    mock_openai_client: MagicMock,
    texts: list[str],
    data: object,
    message: str,
) -> None:
    model = get_registry().get("openai").create()
    mock_openai_client.embeddings.create.return_value.data = data

    with pytest.raises(ValueError, match=message):
        model.compute_source_embeddings(texts)


@pytest.mark.parametrize(
    "vector",
    [
        [],
        "bad",
        [None],
        [True],
        [float("nan")],
        [float("inf")],
        [-float("inf")],
        [1e39],
        [-1e39],
        [10**39],
        [1, "bad"],
    ],
)
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_query_embeddings"]
)
def test_openai_rejects_invalid_vector_values(mock_openai_client, method, vector):
    model = get_registry().get("openai").create(max_retries=0)
    mock_openai_client.embeddings.create.return_value.data = [
        SimpleNamespace(index=0, embedding=vector)
    ]
    with pytest.raises(ValueError, match="invalid embedding at index 0"):
        getattr(model, method)("hello")


@pytest.mark.parametrize("value", ["hello", "", None])
def test_openai_direct_numpy_scalar_input(mock_openai_client, value):
    model = get_registry().get("openai").create(max_retries=0)
    mock_openai_client.embeddings.create.return_value.data = [
        SimpleNamespace(index=0, embedding=[1.0, 2.0])
    ]
    assert model.generate_embeddings(np.array(value)) == (
        [[1.0, 2.0]] if value else [None]
    )
    if value:
        assert mock_openai_client.embeddings.create.call_args.kwargs["input"] == [value]
    else:
        mock_openai_client.embeddings.create.assert_not_called()


@pytest.mark.parametrize(
    ("texts", "data", "expected_count"),
    [
        (["alpha"], [], 0),
        (["alpha", "beta"], [SimpleNamespace(index=0, embedding=[1.0, 2.0])], 1),
        (
            ["alpha", "", "beta"],
            [SimpleNamespace(index=0, embedding=[1.0, 2.0])],
            1,
        ),
    ],
)
def test_openai_rejects_incomplete_embedding_responses(
    mock_openai_client: MagicMock,
    texts: list[str],
    data: list[SimpleNamespace],
    expected_count: int,
) -> None:
    model = get_registry().get("openai").create(max_retries=0)
    mock_openai_client.embeddings.create.return_value.data = data
    valid_count = sum(1 for text in texts if text)

    with pytest.raises(
        ValueError,
        match=f"OpenAI returned {expected_count} embeddings for {valid_count} texts",
    ):
        model.compute_source_embeddings(texts)


def test_openai_query_rejects_empty_embedding_response(
    mock_openai_client: MagicMock,
) -> None:
    model = get_registry().get("openai").create(max_retries=0)
    mock_openai_client.embeddings.create.return_value.data = []

    with pytest.raises(ValueError, match="OpenAI returned 0 embeddings for 1 texts"):
        model.compute_query_embeddings("hello")


@pytest.mark.parametrize(
    "update, expected",
    [
        ({"dim": 256}, 256),
        ({"name": "text-embedding-3-large"}, 3072),
    ],
)
def test_openai_copied_dimensions(update, expected):
    original = get_registry().get("openai").create(name="text-embedding-3-small")
    assert original.ndims() == 1536
    copied = original.model_copy(update=update)
    assert copied.ndims() == expected
    assert original.ndims() == 1536


@pytest.mark.parametrize("update", [{"dim": 256}, {"name": "text-embedding-3-large"}])
def test_openai_schema_copy(update):
    from lancedb.pydantic import LanceModel, Vector

    original = get_registry().get("openai").create(name="text-embedding-3-small")
    copied = original.model_copy(update=update)

    class Row(LanceModel):
        text: str = copied.SourceField()
        vector: Vector(copied.ndims()) = copied.VectorField()

    schema = Row.to_arrow_schema()
    restored = get_registry().parse_functions(schema.metadata)["vector"].function
    assert restored.ndims() == schema.field("vector").type.list_size
    assert restored.name == copied.name
    assert original.safe_model_dump() == {"name": "text-embedding-3-small"}


def test_openai_copy_keeps_unrelated_fields_out_of_metadata():
    original = OpenAIEmbeddings.create(name="text-embedding-3-small")
    copied = original.model_copy(update={"dim": 256, "api_key": "test-only"})
    assert copied.safe_model_dump() == {"name": "text-embedding-3-small", "dim": 256}


def test_openai_pickle_after_client_init(monkeypatch):
    import pickle

    pytest.importorskip("openai")
    monkeypatch.setenv("OPENAI_API_KEY", "test-only")
    provider = OpenAIEmbeddings.create(name="text-embedding-3-small", dim=256)
    with provider._openai_client as client:
        restored = pickle.loads(pickle.dumps(provider))
        assert provider._openai_client is client
        assert "_openai_client" not in restored.__dict__
        assert restored.safe_model_dump() == provider.safe_model_dump()
        assert restored.ndims() == 256
        with restored._openai_client as other:
            assert other is not client


def test_copy_endpoint_after_client_init(monkeypatch):
    pytest.importorskip("openai")
    monkeypatch.setenv("OPENAI_API_KEY", "test-only")
    provider = OpenAIEmbeddings.create(base_url="https://first.example/v1")
    with provider._openai_client as client:
        copied = provider.model_copy(update={"base_url": "https://second.example/v1"})
        with copied._openai_client as other:
            assert str(other.base_url).rstrip("/") == copied.base_url
            assert provider._openai_client is client
            assert str(client.base_url).rstrip("/") == provider.base_url


def test_openai_deep_copy_after_client_init(monkeypatch):
    pytest.importorskip("openai")
    monkeypatch.setenv("OPENAI_API_KEY", "test-only")
    provider = OpenAIEmbeddings.create(default_headers={"x-test": "original"})
    with provider._openai_client as client:
        copied = provider.model_copy(deep=True)
        copied.default_headers["x-test"] = "copy"
        assert provider.default_headers["x-test"] == "original"
        assert provider._openai_client is client
        with copied._openai_client as other:
            assert other is not client
