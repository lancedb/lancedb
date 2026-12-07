# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import lancedb
import numpy as np
from lancedb.embeddings import get_registry
from lancedb.embeddings.sentence_transformers import SentenceTransformerEmbeddings
from lancedb.pydantic import LanceModel, Vector

# The "query" prompt in config_sentence_transformers.json of Qwen/Qwen3-Embedding-0.6B
QUERY_PROMPT = (
    "Instruct: Given a web search query, retrieve relevant passages that answer "
    "the query\nQuery:"
)


class FakeSentenceTransformer:
    """Behaves like sentence-transformers 5, where encode_query and
    encode_document add the model's own prompts."""

    prompts = {"query": QUERY_PROMPT, "document": ""}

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


def test_query_uses_the_model_query_prompt(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    func.compute_query_embeddings("how much protein should a female eat")
    func.compute_source_embeddings(["Protein needs depend on body weight."])

    assert model.encoded == [
        QUERY_PROMPT + "how much protein should a female eat",
        "Protein needs depend on body weight.",
    ]


def test_table_search_embeds_the_query_with_the_query_prompt(monkeypatch, tmp_path):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    class Passage(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("passages", schema=Passage)
    table.add([{"text": "Protein needs depend on body weight."}])
    table.search("how much protein should a female eat").limit(1).to_list()

    assert "Protein needs depend on body weight." in model.encoded
    assert model.encoded[-1] == QUERY_PROMPT + "how much protein should a female eat"


def test_older_sentence_transformers_encode_as_before(monkeypatch):
    model = LegacySentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    func.compute_query_embeddings("a question")
    func.compute_source_embeddings(["a passage"])

    assert model.encoded == ["a question", "a passage"]
