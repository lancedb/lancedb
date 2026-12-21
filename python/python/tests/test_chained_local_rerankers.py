# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace

import pyarrow as pa
import pytest

from lancedb.rerankers import (
    CrossEncoderReranker,
    LinearCombinationReranker,
    RRFReranker,
    cross_encoder,
)


@pytest.mark.parametrize("empty_side", ["vector", "fts", None])
def test_linear_combination_replaces_previous_relevance_scores(empty_side):
    vector_input = pa.table({"_rowid": [1, 2], "_distance": [0.1, 0.8]})
    fts_input = pa.table({"_rowid": [1, 3], "_score": [0.9, 0.2]})
    rrf = RRFReranker(return_score="all")
    vector = rrf.rerank_vector("query", vector_input)
    fts = rrf.rerank_fts("query", fts_input)
    if empty_side == "vector":
        vector = vector.slice(0, 0)
    elif empty_side == "fts":
        fts = fts.slice(0, 0)

    reranker = LinearCombinationReranker(return_score="all")
    expected = reranker.rerank_hybrid(
        "query",
        vector.drop_columns(["_relevance_score"]),
        fts.drop_columns(["_relevance_score"]),
    )
    result = reranker.rerank_hybrid("query", vector, fts)

    assert result.column_names.count("_relevance_score") == 1
    assert result.to_pylist() == expected.to_pylist()


def test_cross_encoder_replaces_previous_relevance_scores(monkeypatch):
    incoming = pa.table(
        {"_rowid": [1, 2], "text": ["one", "two"], "_distance": [0.1, 0.8]}
    )
    incoming = RRFReranker(return_score="all").rerank_vector("query", incoming)
    monkeypatch.setattr(cross_encoder, "attempt_import_or_raise", lambda *_: object())
    reranker = CrossEncoderReranker(device="cpu", return_score="all")
    reranker.model = SimpleNamespace(predict=lambda pairs, **kwargs: [0.25, 0.75])

    result = reranker.rerank_vector("query", incoming)

    assert result.column_names.count("_relevance_score") == 1
    assert result["_rowid"].to_pylist() == [2, 1]
    assert result["_relevance_score"].to_pylist() == [0.75, 0.25]


def test_dictionary_null_documents(monkeypatch):
    from unittest.mock import MagicMock

    monkeypatch.setattr(cross_encoder, "attempt_import_or_raise", lambda *_: object())
    reranker = CrossEncoderReranker(device="cpu")
    model = MagicMock()
    model.predict.side_effect = lambda pairs, **kwargs: list(range(len(pairs)))
    reranker.__dict__["model"] = model

    def chunk(indices, dictionary):
        return pa.DictionaryArray.from_arrays(
            pa.array(indices, type=pa.int32()), dictionary
        )

    text = pa.chunked_array([chunk([0, 1], ["a", None]), chunk([None, 0], ["b"])])
    table = pa.table({"text": text, "id": [1, 2, 3, 4]})
    result = reranker.rerank_vector("q", table)
    assert model.predict.call_args.args[0] == [["q", "a"], ["q", "b"]]
    assert result["id"].to_pylist() == [4, 1]
    assert result["text"].type == text.type
    model.predict.reset_mock()
    assert not reranker.rerank_vector("q", table.slice(1, 1))
    model.predict.assert_not_called()
