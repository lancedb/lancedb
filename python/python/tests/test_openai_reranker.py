# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from types import SimpleNamespace

import lancedb
import pyarrow as pa
import pytest

from lancedb.index import FTS
from lancedb.query import MatchQuery
from lancedb.rerankers import OpenaiReranker


def reranker_replying(documents):
    """Return an OpenaiReranker whose chat client replies with these documents."""
    reply = json.dumps({"documents": documents})

    def create(**kwargs):
        message = SimpleNamespace(content=reply)
        return SimpleNamespace(choices=[SimpleNamespace(message=message)])

    return reranker_with_completion(create)


def reranker_with_completion(create):
    reranker = OpenaiReranker(api_key="test-key")
    reranker.__dict__["_client"] = SimpleNamespace(
        chat=SimpleNamespace(completions=SimpleNamespace(create=create))
    )
    return reranker


def vector_results():
    return pa.table(
        {
            "id": [1, 2, 3],
            "text": ["dogs bark", "cats purr", "birds sing"],
            "_distance": [0.1, 0.2, 0.3],
        }
    )


def test_scores_stay_with_their_rows_when_the_model_reorders():
    reranker = reranker_replying(
        [
            {"index": 1, "relevance_score": 0.9},
            {"index": 2, "relevance_score": 0.5},
            {"index": 0, "relevance_score": 0.1},
        ]
    )

    result = reranker.rerank_vector("which animal purrs?", vector_results())

    assert result.select(["id", "text"]).to_pylist() == [
        {"id": 2, "text": "cats purr"},
        {"id": 3, "text": "birds sing"},
        {"id": 1, "text": "dogs bark"},
    ]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.5, 0.1])


def test_null_text_is_skipped_before_numbering_documents():
    rows = vector_results().set_column(
        1, "text", pa.array(["dogs bark", None, "birds sing"])
    )

    def create(**kwargs):
        payload = json.loads(kwargs["messages"][1]["content"])
        assert payload["documents"] == [
            {"index": 0, "content": "dogs bark"},
            {"index": 1, "content": "birds sing"},
        ]
        reply = {
            "documents": [
                {"index": 1, "relevance_score": 0.9},
                {"index": 0, "relevance_score": 0.1},
            ]
        }
        message = SimpleNamespace(content=json.dumps(reply))
        return SimpleNamespace(choices=[SimpleNamespace(message=message)])

    result = reranker_with_completion(create).rerank_vector("which animal sings?", rows)
    assert result["id"].to_pylist() == [3, 1]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.1])


def test_all_null_text_skips_request():
    rows = pa.table({"text": pa.array([None, None], pa.string()), "_score": [2.0, 1.0]})

    def create(**kwargs):
        pytest.fail("No documents to score")

    result = reranker_with_completion(create).rerank_fts("question", rows)
    assert result.num_rows == 0
    assert result["_relevance_score"].type == pa.float32()


@pytest.mark.parametrize("choices", [[], "choice", b"choice", bytearray(b"abc")])
def test_invalid_completion_choices_are_rejected(choices):
    reranker = reranker_with_completion(lambda **_: SimpleNamespace(choices=choices))

    with pytest.raises(ValueError, match="non-empty sequence of choices"):
        reranker.rerank_vector("question", vector_results())


@pytest.mark.parametrize(
    "content, error",
    [
        pytest.param(None, "text content", id="no-content"),
        pytest.param("{", "invalid JSON", id="invalid-json"),
        pytest.param("[]", "JSON object", id="non-object"),
        pytest.param("{}", "documents.*array", id="no-documents"),
        pytest.param('{"documents": {}}', "documents.*array", id="non-array"),
        pytest.param(
            '{"documents": [null]}', "documents.*array", id="non-object-entry"
        ),
    ],
)
def test_invalid_completion_content_is_rejected(content, error):
    def create(**kwargs):
        message = SimpleNamespace(content=content)
        return SimpleNamespace(choices=[SimpleNamespace(message=message)])

    with pytest.raises(ValueError, match=error):
        reranker_with_completion(create).rerank_vector("question", vector_results())


@pytest.mark.parametrize(
    "method, score_column", [("rerank_vector", "_distance"), ("rerank_fts", "_score")]
)
@pytest.mark.parametrize("include_score", [False, True])
def test_rerank_keeps_relevance_with_optional_search_score(
    method, score_column, include_score
):
    rows = pa.table({"text": ["dogs bark"]})
    if include_score:
        rows = rows.append_column(score_column, pa.array([0.5]))
    reranker = reranker_replying([{"index": 0, "relevance_score": 1.0}])

    result = getattr(reranker, method)("question", rows)

    assert result.to_pydict() == {"text": ["dogs bark"], "_relevance_score": [1.0]}


def test_a_row_the_model_leaves_out_raises():
    reranker = reranker_replying(
        [
            {"index": 1, "relevance_score": 0.9},
            {"index": 0, "relevance_score": 0.1},
        ]
    )

    with pytest.raises(ValueError, match="1 of 3"):
        reranker.rerank_vector("which animal purrs?", vector_results())


@pytest.mark.parametrize("query_type", ["fts", "hybrid"])
def test_structured_fts_query_keeps_openai_reranking_scores(tmp_path, query_type):
    table = lancedb.connect(tmp_path).create_table(
        "dogs",
        [
            {"id": 1, "text": "dog plays", "vector": [1.0, 0.0]},
            {"id": 2, "text": "dog sleeps", "vector": [0.0, 1.0]},
        ],
    )
    table.create_index("text", config=FTS())
    query = MatchQuery("dog", "text")
    scores = {"dog plays": 0.2, "dog sleeps": 0.9}

    def create(**kwargs):
        payload = json.loads(kwargs["messages"][1]["content"])
        assert payload["query"] == "dog"
        documents = payload["documents"]
        assert {doc["content"] for doc in documents} == set(scores)
        assert [doc["index"] for doc in documents] == [0, 1]
        response = {
            "documents": [
                {
                    "index": doc["index"],
                    "relevance_score": scores[doc["content"]],
                }
                for doc in reversed(documents)
            ]
        }
        message = SimpleNamespace(content=json.dumps(response))
        return SimpleNamespace(choices=[SimpleNamespace(message=message)])

    if query_type == "fts":
        search = table.search(query, query_type="fts")
    else:
        search = table.search(query_type="hybrid").vector([1.0, 0.0]).text(query)
    result = search.rerank(reranker_with_completion(create)).to_arrow()

    assert result["id"].to_pylist() == [2, 1]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.2])


@pytest.mark.parametrize("score", [None, True, "0.5", -0.1, 1.1, float("nan")])
def test_invalid_relevance_score_is_rejected(score):
    reranker = reranker_replying([{"index": 0, "relevance_score": score}])
    with pytest.raises(ValueError, match="invalid relevance_score"):
        reranker.rerank_vector("question", vector_results().slice(0, 1))


def test_missing_relevance_score_is_rejected():
    reranker = reranker_replying([{"index": 0}])
    with pytest.raises(ValueError, match="invalid relevance_score"):
        reranker.rerank_vector("question", vector_results().slice(0, 1))


def test_integer_relevance_score_boundaries():
    reranker = reranker_replying(
        [{"index": 0, "relevance_score": 0}, {"index": 1, "relevance_score": 1}]
    )
    result = reranker.rerank_vector("question", vector_results().slice(0, 2))
    assert result["id"].to_pylist() == [2, 1]
    assert result["_relevance_score"].to_pylist() == [1.0, 0.0]
