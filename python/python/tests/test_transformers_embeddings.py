# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import EmbeddingFunctionConfig
from lancedb.embeddings import transformers as transformers_module
from lancedb.embeddings.registry import get_registry

NDIMS = 4


class _FakeEncoding(dict):
    def to(self, device):
        return self


class _FakeTokenizer:
    def __call__(self, text, **kwargs):
        if text is None:
            raise ValueError("You need to specify either `text` or `text_target`.")
        return _FakeEncoding(length=len(text))


class _FakeTensor:
    def __init__(self, array):
        self.array = np.asarray(array, dtype=float)

    def mean(self, dim):
        return _FakeTensor(self.array.mean(axis=dim))

    def squeeze(self):
        return _FakeTensor(self.array.squeeze())

    def tolist(self):
        return self.array.tolist()


class _FakeModel:
    config = SimpleNamespace(hidden_size=NDIMS)

    def to(self, device):
        return self

    def __call__(self, length):
        hidden = np.full((1, 2, NDIMS), float(length))
        return SimpleNamespace(last_hidden_state=_FakeTensor(hidden))


@pytest.fixture
def fake_transformers(monkeypatch):
    fake = SimpleNamespace(
        AutoTokenizer=SimpleNamespace(from_pretrained=lambda *a, **k: _FakeTokenizer()),
        AutoModel=SimpleNamespace(from_pretrained=lambda *a, **k: _FakeModel()),
    )
    monkeypatch.setattr(
        transformers_module, "attempt_import_or_raise", lambda *a, **k: fake
    )


@pytest.mark.parametrize("alias", ["huggingface", "colbert"])
@pytest.mark.parametrize(
    "texts",
    [
        ["hello", None, "world!"],
        pa.array(["hello", None, "world!"], type=pa.string()),
        pa.chunked_array([["hello"], [None, "world!"]], type=pa.string()),
    ],
)
def test_transformers_source_embeddings_skip_null_rows(fake_transformers, alias, texts):
    func = get_registry().get(alias).create(name="fake-model")

    embeddings = func.compute_source_embeddings(texts)

    assert embeddings == [[5.0] * NDIMS, None, [6.0] * NDIMS]


def test_transformers_source_embeddings_all_null(fake_transformers):
    func = get_registry().get("huggingface").create(name="fake-model")

    assert func.compute_source_embeddings([None, None]) == [None, None]


def test_colbert_deprecated_alias_preserves_pooled_vectors(fake_transformers):
    with pytest.warns(DeprecationWarning, match="mean-pooled.*pylate"):
        legacy = get_registry().get("colbert").create()
    generic = get_registry().get("huggingface").create()

    assert legacy.ndims() == generic.ndims() == NDIMS
    for compute in ["compute_source_embeddings", "compute_query_embeddings"]:
        assert getattr(legacy, compute)("hello") == getattr(generic, compute)("hello")
        assert getattr(legacy, compute)("hello") == [[5.0] * NDIMS]


def test_transformers_add_with_null_text(tmp_path, fake_transformers):
    func = get_registry().get("huggingface").create(name="fake-model", max_retries=0)
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), NDIMS)),
        ]
    )
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=schema, embedding_functions=[config])

    table.add(
        [{"text": "hello"}, {"text": None}, {"text": "world!"}],
        on_bad_vectors="null",
    )

    vectors = table.to_arrow().sort_by("text")["vector"].to_pylist()
    assert table.count_rows() == 3
    assert vectors == [[5.0] * NDIMS, [6.0] * NDIMS, None]
