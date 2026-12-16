# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lancedb.embeddings import get_registry
from lancedb.embeddings.openai import OpenAIEmbeddings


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
