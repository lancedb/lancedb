# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
import types
from typing import Any, cast

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import get_registry
from lancedb.embeddings.sentence_transformers import SentenceTransformerEmbeddings
from lancedb.pydantic import LanceModel, Vector

# The retrieval prompts in config_sentence_transformers.json of
# google/embeddinggemma-300m
QUERY_PROMPT = "task: search result | query: "
DOCUMENT_PROMPT = "title: none | text: "


class FakeSentenceTransformer:
    """Behaves like sentence-transformers 5, where encode_query and
    encode_document add the model's own prompts."""

    prompts = {"query": QUERY_PROMPT, "document": DOCUMENT_PROMPT}

    def __init__(self):
        self.encoded = []

    def encode(self, texts, prompt=None, **kwargs):
        texts = [(prompt or "") + text for text in texts]
        self.encoded.extend(texts)
        return np.array([[float(len(text)), 1.0] for text in texts])

    def encode_query(self, texts, **kwargs):
        return self.encode(texts, prompt=self.prompts["query"], **kwargs)

    def encode_document(self, texts, **kwargs):
        return self.encode(texts, prompt=self.prompts["document"], **kwargs)


class LegacySentenceTransformer:
    """sentence-transformers before 5 has no encode_query or encode_document."""

    def __init__(self):
        self.encoded = []

    def encode(self, texts, **kwargs):
        self.encoded.extend(texts)
        return np.ones((len(texts), 2))


def use_model(monkeypatch, model):
    monkeypatch.setattr(
        SentenceTransformerEmbeddings, "get_embedding_model", lambda self: model
    )


def test_queries_and_rows_use_the_model_prompts(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    func.compute_query_embeddings("how much protein should a female eat")
    func.compute_source_embeddings(["Protein needs depend on body weight."])

    assert model.encoded == [
        QUERY_PROMPT + "how much protein should a female eat",
        DOCUMENT_PROMPT + "Protein needs depend on body weight.",
    ]


def test_table_embeds_rows_and_queries_with_the_model_prompts(monkeypatch, tmp_path):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    class Passage(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("passages", schema=Passage)
    table.add([{"text": "Protein needs depend on body weight."}])
    table.search("how much protein should a female eat").limit(1).to_list()

    assert DOCUMENT_PROMPT + "Protein needs depend on body weight." in model.encoded
    assert model.encoded[-1] == QUERY_PROMPT + "how much protein should a female eat"


def test_older_sentence_transformers_encode_as_before(monkeypatch):
    model = LegacySentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    func.compute_query_embeddings("a question")
    func.compute_source_embeddings(["a passage"])

    assert model.encoded == ["a question", "a passage"]


def test_ndims_encodes_single_string_not_characters(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    assert func.ndims() == 2
    assert model.encoded == [DOCUMENT_PROMPT + "foo"]


def test_generate_embeddings_single_string_and_empty_string(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")
    assert isinstance(func, SentenceTransformerEmbeddings)
    embedder = cast(Any, func)

    hello_embeddings = embedder.generate_embeddings("hello")
    assert hello_embeddings == [[float(len(DOCUMENT_PROMPT + "hello")), 1.0]]

    empty_embeddings = embedder.generate_embeddings("")
    assert empty_embeddings == [[float(len(DOCUMENT_PROMPT)), 1.0]]

    assert model.encoded == [DOCUMENT_PROMPT + "hello", DOCUMENT_PROMPT]


@pytest.mark.parametrize(
    "texts",
    [
        ["alpha", "beta"],
        np.array(["alpha", "beta"]),
        pa.array(["alpha", "beta"]),
        pa.chunked_array([["alpha"], ["beta"]]),
    ],
)
def test_generate_embeddings_list_and_array_inputs(monkeypatch, texts):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")
    assert isinstance(func, SentenceTransformerEmbeddings)
    embedder = cast(Any, func)

    embeddings = embedder.generate_embeddings(texts)

    assert embeddings == [
        [float(len(DOCUMENT_PROMPT + "alpha")), 1.0],
        [float(len(DOCUMENT_PROMPT + "beta")), 1.0],
    ]
    assert model.encoded == [
        DOCUMENT_PROMPT + "alpha",
        DOCUMENT_PROMPT + "beta",
    ]


@pytest.mark.parametrize(
    "texts",
    [
        [],
        np.array([], dtype=str),
        pa.array([], type=pa.string()),
        pa.chunked_array([], type=pa.string()),
    ],
)
def test_generate_embeddings_empty_collections(monkeypatch, texts):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")
    assert isinstance(func, SentenceTransformerEmbeddings)
    embedder = cast(Any, func)

    assert embedder.generate_embeddings(texts) == []
    assert model.encoded == []


@pytest.mark.parametrize("mlx", [False, True])
@pytest.mark.parametrize(
    "as_input", [lambda x: x, lambda x: [x], lambda x: pa.array([x])]
)
def test_gte_encodes_single_text_as_one_input(monkeypatch, mlx, as_input):
    from unittest.mock import Mock
    from lancedb.embeddings.gte import GteEmbeddings

    embedder = GteEmbeddings.model_construct(mlx=mlx)
    model = Mock()
    encode = model.run if mlx else model.encode
    encode.side_effect = lambda inputs, **kwargs: np.zeros((len(inputs), 2))
    monkeypatch.setattr(GteEmbeddings, "embedding_model", property(lambda self: model))
    inputs = as_input("hello")
    assert embedder.generate_embeddings(inputs) == [[0.0, 0.0]]
    assert encode.call_args.args[0] == ["hello"]


def test_each_model_is_loaded_once_across_columns(monkeypatch):
    loaded = []

    class CountingSentenceTransformer(FakeSentenceTransformer):
        def __init__(self, name, **kwargs):
            super().__init__()
            loaded.append(name)

    fake_module = types.ModuleType("sentence_transformers")
    fake_module.SentenceTransformer = CountingSentenceTransformer
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_module)

    registry = get_registry().get("sentence-transformers")
    first = registry.create(name="org/model-a")
    second = registry.create(name="org/model-b")

    for _ in range(3):
        first.generate_embeddings(["hello"])
        second.generate_embeddings(["hello"])

    assert sorted(loaded) == ["org/model-a", "org/model-b"]
