# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from lancedb.embeddings import get_registry
from lancedb.embeddings.openai import OpenAIEmbeddings
from lancedb.embeddings.utils import MissingApiKeyError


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
        patch("time.sleep") as sleep,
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
