# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Unit tests for VoyageAI embedding function.

These tests verify model registration and configuration without requiring API calls.
"""

import io
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pytest
from unittest.mock import MagicMock, patch

from lancedb.embeddings import get_registry


@pytest.fixture(autouse=True)
def reset_voyageai_client():
    """Reset VoyageAI client before and after each test to avoid state pollution."""
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    VoyageAIEmbeddingFunction.client = None
    yield
    VoyageAIEmbeddingFunction.client = None


class TestVoyageAIModelRegistration:
    """Tests for VoyageAI model registration and configuration."""

    @pytest.fixture
    def mock_voyageai_client(self):
        """Mock VoyageAI client to avoid API calls."""
        with patch.dict("os.environ", {"VOYAGE_API_KEY": "test-key"}):
            with patch("lancedb.embeddings.voyageai.attempt_import_or_raise") as mock:
                mock_client = MagicMock()
                mock_voyageai = MagicMock()
                mock_voyageai.Client.return_value = mock_client
                mock.return_value = mock_voyageai
                yield mock_client

    def test_voyageai_registered(self):
        """Test that VoyageAI is registered in the embedding function registry."""
        registry = get_registry()
        assert registry.get("voyageai") is not None

    @pytest.mark.parametrize(
        "model_name,expected_dims",
        [
            # Voyage-4 series (all 1024 dims)
            ("voyage-4", 1024),
            ("voyage-4-lite", 1024),
            ("voyage-4-large", 1024),
            # Voyage-3 series
            ("voyage-3-large", 1024),
            ("voyage-3", 1024),
            ("voyage-3-lite", 512),
            # Domain-specific models
            ("voyage-finance-2", 1024),
            ("voyage-multilingual-2", 1024),
            ("voyage-law-2", 1024),
            ("voyage-code-2", 1536),
            ("voyage-code-3", 1024),
            # Multimodal
            ("voyage-multimodal-3", 1024),
        ],
    )
    def test_model_dimensions(self, model_name, expected_dims, mock_voyageai_client):
        """Test that each model returns the correct dimensions."""
        registry = get_registry()
        func = registry.get("voyageai").create(name=model_name)
        assert func.ndims() == expected_dims, (
            f"Model {model_name} should have {expected_dims} dimensions"
        )

    def test_unsupported_model_raises_error(self, mock_voyageai_client):
        """Test that unsupported models raise ValueError."""
        registry = get_registry()
        func = registry.get("voyageai").create(name="unsupported-model")
        with pytest.raises(ValueError, match="not supported"):
            func.ndims()

    def test_voyage3_source_embeddings_use_text_api(self, mock_voyageai_client):
        """Regression test for text table data being sent to the multimodal API."""
        mock_voyageai_client.tokenize.return_value = [["hello", "world"]]
        mock_voyageai_client.embed.return_value.embeddings = [[0.1] * 1024]

        registry = get_registry()
        func = registry.get("voyageai").create(name="voyage-3")

        embeddings = func.compute_source_embeddings("hello world")

        assert embeddings == [[0.1] * 1024]
        mock_voyageai_client.embed.assert_called_once_with(
            texts=["hello world"], model="voyage-3", input_type="document"
        )
        mock_voyageai_client.multimodal_embed.assert_not_called()

    @pytest.mark.parametrize(
        "model_name",
        [
            "voyage-4",
            "voyage-4-lite",
            "voyage-4-large",
        ],
    )
    def test_voyage4_models_are_text_models(self, model_name, mock_voyageai_client):
        """Test that voyage-4 models are classified as text models (not multimodal)."""
        registry = get_registry()
        func = registry.get("voyageai").create(name=model_name)
        assert not func._is_multimodal_model(model_name), (
            f"{model_name} should be a text model, not multimodal"
        )

    def test_voyage4_models_in_text_embedding_list(self, mock_voyageai_client):
        """Test that voyage-4 models are in the text_embedding_models list."""
        registry = get_registry()
        func = registry.get("voyageai").create(name="voyage-4")
        assert "voyage-4" in func.text_embedding_models
        assert "voyage-4-lite" in func.text_embedding_models
        assert "voyage-4-large" in func.text_embedding_models

    def test_voyage4_models_not_in_multimodal_list(self, mock_voyageai_client):
        """Test that voyage-4 models are NOT in the multimodal_embedding_models list."""
        registry = get_registry()
        func = registry.get("voyageai").create(name="voyage-4")
        assert "voyage-4" not in func.multimodal_embedding_models
        assert "voyage-4-lite" not in func.multimodal_embedding_models
        assert "voyage-4-large" not in func.multimodal_embedding_models


@pytest.mark.parametrize(
    "inputs",
    [
        ["first", "second"],
        np.array(["first", "second"]),
        pa.array(["first", "second"]),
        pa.chunked_array([["first"], ["second"]]),
    ],
    ids=["list", "numpy", "arrow", "chunked-arrow"],
)
def test_text_source_embeddings_accept_batch_containers(inputs):
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    client.tokenize.return_value = [[1], [2]]
    client.embed.return_value.embeddings = [[0.1, 0.2], [0.3, 0.4]]
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name="voyage-3")

    assert func.compute_source_embeddings(inputs) == [[0.1, 0.2], [0.3, 0.4]]
    client.embed.assert_called_once_with(
        texts=["first", "second"], model="voyage-3", input_type="document"
    )


@pytest.mark.parametrize("inputs", [[], np.array([], dtype=str)])
def test_text_source_embeddings_accept_empty_batch(inputs):
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name="voyage-3")

    assert func.compute_source_embeddings(inputs) == []
    client.tokenize.assert_not_called()
    client.embed.assert_not_called()


@pytest.mark.parametrize(
    "inputs",
    [["text", 42], np.array([["first", "second"]])],
)
def test_text_source_embeddings_reject_non_text_batch_entries(inputs):
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name="voyage-3")

    with pytest.raises(ValueError, match="Each input should be str"):
        func.compute_source_embeddings(inputs)
    client.tokenize.assert_not_called()
    client.embed.assert_not_called()


@pytest.mark.parametrize(
    "inputs",
    [
        ["first", None, "second"],
        np.array(["first", None, "second"]),
        pa.array(["first", None, "second"]),
        pa.chunked_array([["first"], [None, "second"]]),
    ],
    ids=["list", "numpy", "arrow", "chunked-arrow"],
)
def test_text_source_embeddings_skip_null_rows(inputs):
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    client.tokenize.return_value = [[1], [2]]
    client.embed.return_value.embeddings = [[0.1, 0.2], [0.3, 0.4]]
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name="voyage-3")

    assert func.compute_source_embeddings(inputs) == [[0.1, 0.2], None, [0.3, 0.4]]
    client.embed.assert_called_once_with(
        texts=["first", "second"], model="voyage-3", input_type="document"
    )


def test_source_embeddings_all_null_rows_send_no_request():
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name="voyage-3")

    embeddings = func.compute_source_embeddings(pa.array([None, None], pa.string()))

    assert embeddings == [None, None]
    client.tokenize.assert_not_called()
    client.embed.assert_not_called()


def _empty_rejecting_client():
    """A client that fails the whole request for an empty string, like the API."""
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    def embed(texts, model, input_type):
        if "" in texts:
            raise ValueError("Input cannot contain empty strings or empty lists")
        return SimpleNamespace(embeddings=[[float(len(t))] * 1024 for t in texts])

    client = MagicMock()
    client.tokenize.side_effect = lambda texts, model: [[1] for _ in texts]
    client.embed.side_effect = embed
    VoyageAIEmbeddingFunction.client = client
    return client


@pytest.mark.parametrize(
    "inputs",
    [
        ["first", "", None, " "],
        np.array(["first", "", None, " "]),
        pa.array(["first", "", None, " "]),
        pa.chunked_array([["first", ""], [None, " "]]),
    ],
    ids=["list", "numpy", "arrow", "chunked-arrow"],
)
def test_text_source_embeddings_skip_empty_strings(inputs):
    client = _empty_rejecting_client()
    func = get_registry().get("voyageai").create(name="voyage-3")

    embeddings = func.compute_source_embeddings(inputs)

    assert [e and e[0] for e in embeddings] == [5.0, None, None, 1.0]
    client.embed.assert_called_once_with(
        texts=["first", " "], model="voyage-3", input_type="document"
    )


@pytest.mark.parametrize(
    "model", ["voyage-3", "voyage-context-3", "voyage-multimodal-3"]
)
@pytest.mark.parametrize("inputs", ["", [""]], ids=["str", "list"])
def test_source_embeddings_all_empty_strings_send_no_request(model, inputs):
    client = _empty_rejecting_client()
    func = get_registry().get("voyageai").create(name=model)

    assert func.compute_source_embeddings(inputs) == [None]
    assert not client.mock_calls


def test_voyageai_add_with_empty_text(mem_db):
    from lancedb.pydantic import LanceModel, Vector

    _empty_rejecting_client()
    func = get_registry().get("voyageai").create(name="voyage-3", max_retries=0)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table = mem_db.create_table("docs", schema=Document)
    table.add(
        [{"text": "first"}, {"text": ""}, {"text": "last one"}],
        on_bad_vectors="null",
    )

    vectors = table.to_arrow()["vector"].to_pylist()
    assert [v and v[0] for v in vectors] == [5.0, None, 8.0]


def test_multimodal_source_embeddings_skip_null_rows():
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    client.tokenize.return_value = [[1]]
    client.multimodal_embed.return_value.embeddings = [[0.5, 0.5]]
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name="voyage-multimodal-3")

    embeddings = func.compute_source_embeddings(pa.array(["first", None]))

    assert embeddings == [[0.5, 0.5], None]
    client.multimodal_embed.assert_called_once()


def test_contextual_source_embeddings_send_each_row_as_its_own_document():
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    client.tokenize.return_value = [[1], [2]]
    client.contextualized_embed.return_value.results = [
        MagicMock(embeddings=[[0.1, 0.2]]),
        MagicMock(embeddings=[[0.3, 0.4]]),
    ]
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name="voyage-context-3")

    embeddings = func.compute_source_embeddings(["first", "second"])

    assert embeddings == [[0.1, 0.2], [0.3, 0.4]]
    client.contextualized_embed.assert_called_once_with(
        inputs=[["first"], ["second"]], model="voyage-context-3", input_type="document"
    )


def _multimodal_client():
    """A client that returns each input's text length or position as its embedding."""
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    sent = []

    def multimodal_embed(inputs, **kwargs):
        start = len(sent)
        sent.extend(inputs)
        return MagicMock(embeddings=[[float(start + i)] for i in range(len(inputs))])

    client.multimodal_embed.side_effect = multimodal_embed
    VoyageAIEmbeddingFunction.client = client
    return client


def _png(width, height):
    image_module = pytest.importorskip("PIL.Image")
    buffer = io.BytesIO()
    image_module.new("RGB", (width, height)).save(buffer, format="PNG")
    return buffer.getvalue()


def _batch_sizes(client):
    return [len(c.kwargs["inputs"]) for c in client.multimodal_embed.call_args_list]


@pytest.mark.parametrize(
    "inputs,expected_batch_sizes",
    [
        # At most 1,000 inputs per request. A 10x10 image counts as 89 tokens.
        pytest.param([(10, 10)] * 2001, [1000, 1000, 1], id="input-limit"),
        # 2,000,000 pixels or more count as 3,571 tokens, so 89 fit in 320,000
        pytest.param([(2000, 1000)] * 100, [89, 11], id="token-limit"),
    ],
)
def test_image_source_embeddings_are_batched(inputs, expected_batch_sizes):
    client = _multimodal_client()
    func = get_registry().get("voyageai").create(name="voyage-multimodal-3")
    images = {size: _png(*size) for size in set(inputs)}

    embeddings = func.compute_source_embeddings([images[size] for size in inputs])

    assert _batch_sizes(client) == expected_batch_sizes
    assert embeddings == [[float(i)] for i in range(len(inputs))]


@pytest.mark.parametrize(
    "url,expected_batch_sizes",
    [
        # The size of a linked image is unknown, so it counts as the largest one
        ("https://example.com/cat.jpg", [89, 11]),
        # A video counts as the most one input can cost, so 10 fit
        ("https://example.com/cat.mp4", [10] * 10),
    ],
    ids=["image-url", "video-url"],
)
def test_linked_media_source_embeddings_are_batched(url, expected_batch_sizes):
    pytest.importorskip("PIL.Image")
    client = _multimodal_client()
    func = get_registry().get("voyageai").create(name="voyage-multimodal-3.5")

    embeddings = func.compute_source_embeddings([url] * 100)

    assert _batch_sizes(client) == expected_batch_sizes
    assert len(embeddings) == 100


def test_multimodal_source_embeddings_accept_ndarray():
    pytest.importorskip("PIL.Image")
    client = _multimodal_client()
    client.tokenize.side_effect = lambda texts, model: [[1] for _ in texts]
    func = get_registry().get("voyageai").create(name="voyage-multimodal-3")

    text_embeddings = func.compute_source_embeddings(np.array(["first", "second"]))
    assert text_embeddings == [[0.0], [1.0]]

    image_bytes = np.array([_png(16, 16), _png(16, 16)])
    image_embeddings = func.compute_source_embeddings(image_bytes)
    assert image_embeddings == [[2.0], [3.0]]

    with pytest.raises(ValueError, match="str, bytes, Path or Image"):
        func.compute_source_embeddings(np.array([["first"], ["second"]]))


@pytest.mark.parametrize(
    "model", ["voyage-3", "voyage-context-3", "voyage-multimodal-3"]
)
@pytest.mark.parametrize(
    "inputs",
    [[], np.array([], dtype=str), pa.array([], type=pa.string())],
    ids=["list", "numpy", "arrow"],
)
def test_empty_voyageai_batches_do_not_initialize_client(model, inputs):
    func = get_registry().get("voyageai").create(name=model)
    with patch.object(
        type(func), "_get_client", side_effect=AssertionError("client initialized")
    ):
        assert func.compute_source_embeddings(inputs) == []


@pytest.mark.parametrize("count", [1, 3])
@pytest.mark.parametrize("multimodal", [False, True])
def test_voyageai_checks_each_response_before_combining_batches(
    monkeypatch, count, multimodal
):
    from lancedb.embeddings import voyageai

    monkeypatch.setattr(voyageai, "BATCH_SIZE", 2)
    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    if multimodal:
        pytest.importorskip("PIL.Image")
        model = "voyage-multimodal-3"
        inputs = ["https://example.com/image.jpg"] * 3
        request = client.multimodal_embed
    else:
        model = "voyage-3"
        inputs = ["one", "two", "three"]
        client.tokenize.return_value = [[1], [2], [3]]
        request = client.embed
    request.return_value.embeddings = [[0.5]] * count
    func = get_registry().get("voyageai").create(name=model)
    with pytest.raises(
        ValueError, match=f"VoyageAI returned {count} embeddings for 2 inputs"
    ):
        func.compute_source_embeddings(inputs)
    request.assert_called_once()


@pytest.mark.parametrize(
    "name,method",
    [
        ("voyage-3", "embed"),
        ("voyage-multimodal-3", "multimodal_embed"),
    ],
)
@pytest.mark.parametrize("count", [0, 1, 2])
def test_voyage_query_checks_response_count(monkeypatch, name, method, count):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    getattr(client, method).return_value = SimpleNamespace(embeddings=[[0.5]] * count)
    func = get_registry().get("voyageai").create(name=name)
    if count == 1:
        assert func.compute_query_embeddings("query") == [[0.5]]
    else:
        with pytest.raises(ValueError, match=f"VoyageAI returned {count} embeddings"):
            func.compute_query_embeddings("query")


@pytest.mark.parametrize("query", [False, True])
@pytest.mark.parametrize("count", [0, 2])
def test_voyage_contextual_checks_each_document_count(monkeypatch, query, count):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    client.tokenize.return_value = [[1]]
    client.contextualized_embed.return_value = SimpleNamespace(
        results=[SimpleNamespace(embeddings=[[0.5]] * count)]
    )
    func = get_registry().get("voyageai").create(name="voyage-context-3")
    with pytest.raises(ValueError, match=f"VoyageAI returned {count} embeddings"):
        if query:
            func.compute_query_embeddings("query")
        else:
            func.compute_source_embeddings(["document"])


@pytest.mark.parametrize("count", [0, 2])
def test_voyage_contextual_query_checks_document_count(monkeypatch, count):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    client.contextualized_embed.return_value = SimpleNamespace(
        results=[SimpleNamespace(embeddings=[[0.5]])] * count
    )
    func = get_registry().get("voyageai").create(name="voyage-context-3")
    with pytest.raises(ValueError, match=f"VoyageAI returned {count} embeddings"):
        func.compute_query_embeddings("query")


@pytest.mark.parametrize("model_name", ["voyage-3", "voyage-multimodal-3.5"])
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
@pytest.mark.parametrize("value", ["hello", None])
def test_voyageai_numpy_scalar_source(model_name, method, value):
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    client = MagicMock()
    client.tokenize.return_value = [[1]]
    client.embed.return_value.embeddings = [[0.1, 0.2]]
    client.multimodal_embed.return_value.embeddings = [[0.1, 0.2]]
    VoyageAIEmbeddingFunction.client = client
    func = get_registry().get("voyageai").create(name=model_name, max_retries=0)

    result = getattr(func, method)(np.array(value, dtype=object))
    if value is None:
        assert result == [None]
        client.tokenize.assert_not_called()
        client.embed.assert_not_called()
        client.multimodal_embed.assert_not_called()
    else:
        assert result == [[0.1, 0.2]]
        if model_name == "voyage-3":
            client.embed.assert_called_once_with(
                texts=["hello"], model=model_name, input_type="document"
            )
        else:
            client.multimodal_embed.assert_called_once_with(
                inputs=[{"content": [{"type": "text", "text": "hello"}]}],
                model=model_name,
                input_type="document",
            )


@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
def test_voyageai_scalar_image_source(method):
    client = _multimodal_client()
    func = (
        get_registry().get("voyageai").create(name="voyage-multimodal-3", max_retries=0)
    )
    image = np.array(_png(2, 2), dtype=object)
    assert getattr(func, method)(image) == [[0.0]]
    assert _batch_sizes(client) == [1]


@pytest.mark.parametrize(
    "name", ["voyage-3", "voyage-multimodal-3", "voyage-context-3"]
)
@pytest.mark.parametrize("query", [False, True])
@pytest.mark.parametrize(
    "vector",
    [
        [],
        [float("nan")],
        [float("inf")],
        [-float("inf")],
        [1e40],
        [-1e40],
        [10**400],
        [True],
        [None],
        ["0.5"],
        0.5,
    ],
)
def test_voyageai_rejects_invalid_embedding_vectors(monkeypatch, name, query, vector):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    client.tokenize.return_value = [[1]]
    response = SimpleNamespace(embeddings=[vector])
    client.embed.return_value = response
    client.multimodal_embed.return_value = response
    client.contextualized_embed.return_value = SimpleNamespace(results=[response])
    func = get_registry().get("voyageai").create(name=name)
    with pytest.raises(ValueError, match="VoyageAI returned an invalid embedding"):
        if query:
            func.compute_query_embeddings("text")
        else:
            func.compute_source_embeddings(["text"])


@pytest.mark.parametrize(
    "vector",
    [
        [1, -2],
        [0.5, 0.0],
        [float(np.finfo(np.float32).max), -float(np.finfo(np.float32).max)],
    ],
)
def test_voyageai_accepts_valid_numeric_vectors(monkeypatch, vector):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    client.tokenize.return_value = [[1]]
    client.embed.return_value = SimpleNamespace(embeddings=[vector])
    model = get_registry().get("voyageai").create(name="voyage-3")
    assert model.compute_source_embeddings(["text"]) == [vector]
    assert model.compute_query_embeddings("text") == [vector]


def test_voyageai_generated_vector_overflow_rejects_write(monkeypatch):
    import lancedb
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction
    from lancedb.pydantic import LanceModel, Vector

    client = MagicMock()
    client.tokenize.return_value = [[1]]
    client.embed.return_value.embeddings = [[1e40] + [1.0] * 1023]
    monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", client)
    function = VoyageAIEmbeddingFunction.create(name="voyage-3", max_retries=0)

    class Row(LanceModel):
        text: str = function.SourceField()
        vector: Vector(1024) = function.VectorField()

    table = lancedb.connect("memory://").create_table("voyageai", schema=Row)
    with pytest.raises(
        (ValueError, RuntimeError), match="VoyageAI returned an invalid embedding"
    ):
        table.add([{"text": "example"}])
    assert table.count_rows() == 0


@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
@pytest.mark.parametrize("model", ["voyage-3", "voyage-multimodal-3"])
def test_voyage_masked_inputs(monkeypatch, method, model):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    client.tokenize.return_value = [[1]]
    client.embed.return_value.embeddings = [[1.0]]
    client.multimodal_embed.return_value.embeddings = [[1.0]]
    func = get_registry().get("voyageai").create(name=model, max_retries=0)
    compute = getattr(func, method)
    assert compute(np.ma.array("hidden", mask=True)) == [None]
    assert not client.mock_calls
    texts = np.ma.array(["visible", "hidden"], mask=[False, True])
    assert compute(texts) == [[1.0], None]
    assert client.tokenize.call_args.args[0] == ["visible"]


@pytest.mark.parametrize("batch_size", [1, 2])
@pytest.mark.parametrize("media", [False, True])
def test_voyage_consistent_width(monkeypatch, batch_size, media):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    client.tokenize.return_value = [[1], [2]]
    model = "voyage-multimodal-3" if media else "voyage-3"
    request = client.multimodal_embed if media else client.embed
    if media:
        pytest.importorskip("PIL.Image")
    inputs = ["https://example.com/image.jpg" if media else "text", None, "other"]
    vectors = [[1.0, 2.0], [3.0]]
    request.side_effect = [
        SimpleNamespace(embeddings=vectors[i : i + batch_size])
        for i in range(0, 2, batch_size)
    ]
    func = get_registry().get("voyageai").create(name=model, batch_size=batch_size)
    with pytest.raises(ValueError, match="dimension"):
        func.compute_source_embeddings(inputs)


def test_voyageai_missing_api_key_names_voyage_api_key(monkeypatch):
    from lancedb.embeddings.utils import MissingApiKeyError
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    monkeypatch.delenv("VOYAGE_API_KEY", raising=False)
    with patch("lancedb.embeddings.voyageai.attempt_import_or_raise"):
        with pytest.raises(MissingApiKeyError, match=r"\bVOYAGE_API_KEY\b") as exc_info:
            VoyageAIEmbeddingFunction._get_client()

    assert "VOYAGEAI_API_KEY" not in str(exc_info.value)


@pytest.mark.parametrize("query", [True, False])
def test_voyage_configured_width(query):
    pytest.importorskip("PIL.Image")
    client = _multimodal_client()
    client.tokenize.side_effect = lambda texts, model: [[1] for _ in texts]
    func = (
        get_registry()
        .get("voyageai")
        .create(name="voyage-multimodal-3.5", output_dimension=256)
    )
    encode = func.compute_query_embeddings if query else func.compute_source_embeddings
    values = "text" if query else ["text"]
    with pytest.raises(ValueError, match="expected 256"):
        encode(values)
    assert client.multimodal_embed.call_args.kwargs["output_dimension"] == 256
    client.multimodal_embed.side_effect = None
    client.multimodal_embed.return_value = SimpleNamespace(embeddings=[[0.5] * 256])
    assert encode(values) == [[0.5] * 256]


def test_voyage_tokenize_chunks_and_retries(monkeypatch):
    from lancedb.embeddings import voyageai

    client = MagicMock()
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    monkeypatch.setattr("time.sleep", lambda *_args, **_kwargs: None)

    tokenize_calls = []

    def flaky_tokenize(chunk, model):
        tokenize_calls.append(len(chunk))
        if len(tokenize_calls) == 1:
            raise RuntimeError("transient tokenize error")
        return [[1] for _ in chunk]

    client.tokenize.side_effect = flaky_tokenize
    client.embed.side_effect = lambda texts, model, input_type: SimpleNamespace(
        embeddings=[[0.1] * 1024 for _ in texts]
    )

    func = get_registry().get("voyageai").create(name="voyage-3")
    texts = [f"doc {i}" for i in range(voyageai.BATCH_SIZE + 5)]
    embeddings = func._embed_with_batching(client, texts, max_retries=1)

    assert len(embeddings) == len(texts)
    assert tokenize_calls == [voyageai.BATCH_SIZE, voyageai.BATCH_SIZE, 5]


def _client_with_width(width):
    """A client that returns `width` values per input from every endpoint."""
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    def embeddings(inputs):
        return [[0.5] * width for _ in inputs]

    client = MagicMock()
    client.tokenize.side_effect = lambda texts, model: [[1] for _ in texts]
    client.embed.side_effect = lambda texts, **_: SimpleNamespace(
        embeddings=embeddings(texts)
    )
    client.multimodal_embed.side_effect = lambda inputs, **_: SimpleNamespace(
        embeddings=embeddings(inputs)
    )
    client.contextualized_embed.side_effect = lambda inputs, **_: SimpleNamespace(
        results=[SimpleNamespace(embeddings=embeddings(doc)) for doc in inputs]
    )
    VoyageAIEmbeddingFunction.client = client
    return client


ENCODE_METHODS = [
    "compute_query_embeddings",
    "compute_query_embeddings_with_retry",
    "compute_source_embeddings",
    "compute_source_embeddings_with_retry",
]


@pytest.mark.parametrize("dimension", [None, 256, 512, 1024, 2048])
@pytest.mark.parametrize(
    "model",
    [
        "voyage-4",
        "voyage-4-lite",
        "voyage-4-large",
        "voyage-context-3",
        "voyage-3.5",
        "voyage-3.5-lite",
        "voyage-3-large",
        "voyage-code-3",
        "voyage-multimodal-3.5",
    ],
)
def test_flexible_model_dimensions(model, dimension):
    func = get_registry().get("voyageai").create(name=model, output_dimension=dimension)
    assert func.ndims() == (dimension or 1024)


@pytest.mark.parametrize("dimension", [None, 256])
@pytest.mark.parametrize("method", ENCODE_METHODS)
@pytest.mark.parametrize(
    "model,endpoint",
    [("voyage-4", "embed"), ("voyage-context-3", "contextualized_embed")],
)
def test_output_dimension_is_sent(model, endpoint, method, dimension):
    client = _client_with_width(dimension or 1024)
    func = get_registry().get("voyageai").create(name=model, output_dimension=dimension)

    vectors = getattr(func, method)("text")

    assert [len(vector) for vector in vectors] == [func.ndims()]
    sent = getattr(client, endpoint).call_args.kwargs
    assert ("output_dimension" in sent) == (dimension is not None)
    assert sent.get("output_dimension") == dimension


@pytest.mark.parametrize("method", ["ndims", *ENCODE_METHODS])
@pytest.mark.parametrize(
    "model,dimension",
    [
        ("voyage-4", 999),
        ("voyage-context-3", 0),
        ("voyage-multimodal-3.5", 999),
        ("voyage-3", 256),
        ("voyage-code-2", 1024),
        ("voyage-multimodal-3", 256),
    ],
)
def test_unsupported_output_dimension_is_rejected(
    monkeypatch, model, dimension, method
):
    if "multimodal" in model:
        pytest.importorskip("PIL.Image")
    client = _client_with_width(1024)
    sleep = MagicMock()
    monkeypatch.setattr("time.sleep", sleep)
    func = get_registry().get("voyageai").create(name=model, output_dimension=dimension)

    args = [] if method == "ndims" else ["text"]
    with pytest.raises(ValueError, match=f"Invalid output_dimension {dimension}"):
        getattr(func, method)(*args)

    client.embed.assert_not_called()
    client.contextualized_embed.assert_not_called()
    client.multimodal_embed.assert_not_called()
    sleep.assert_not_called()


@pytest.mark.parametrize("method", ENCODE_METHODS)
def test_fixed_model_accepts_its_own_dimension(method):
    client = _client_with_width(512)
    func = (
        get_registry()
        .get("voyageai")
        .create(name="voyage-3-lite", output_dimension=512)
    )

    assert func.ndims() == 512
    assert getattr(func, method)("text") == [[0.5] * 512]
    assert "output_dimension" not in client.embed.call_args.kwargs


def test_output_dimension_table_round_trip(mem_db):
    from lancedb.pydantic import LanceModel, Vector

    client = _client_with_width(256)
    func = get_registry().get("voyageai").create(name="voyage-4", output_dimension=256)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    mem_db.create_table("docs", schema=Document).add([{"text": "first"}])
    table = mem_db.open_table("docs")

    assert table.schema.field("vector").type.list_size == 256
    assert table.search("first").limit(1).to_list()[0]["text"] == "first"
    assert client.embed.call_args.kwargs["output_dimension"] == 256
