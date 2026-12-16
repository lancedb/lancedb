# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pytest
from lancedb.index import FTS
from lancedb.rerankers import BedrockReranker

MODEL = "bedrock/arn:aws:bedrock:us-west-2::foundation-model/amazon.rerank-v1:0"


@pytest.fixture
def client(monkeypatch):
    client = SimpleNamespace(rerank=Mock())
    monkeypatch.setitem(sys.modules, "litellm", client)
    client.rerank.return_value = SimpleNamespace(
        results=[
            {"index": 1, "relevance_score": 0.9},
            {"index": 0, "relevance_score": 0.2},
        ]
    )
    return client


def candidates(texts=("first", "second"), score="_distance"):
    return pa.table(
        {
            "text": pa.array(texts, type=pa.string()),
            "_rowid": pa.array(range(len(texts)), type=pa.uint64()),
            score: pa.array(range(len(texts)), type=pa.float32()),
        }
    )


@pytest.mark.parametrize("model", [None, "", "amazon.rerank-v1:0", "cohere/rerank"])
def test_invalid_model(model):
    with pytest.raises(ValueError, match="Bedrock model ARN"):
        BedrockReranker(model)


@pytest.mark.parametrize("top_n", [0, -1, 1.5, True, "2"])
def test_invalid_top_n(top_n):
    with pytest.raises(ValueError, match="top_n must be a positive integer"):
        BedrockReranker(MODEL, top_n=top_n)


@pytest.mark.parametrize("score", ["_distance", "_score"])
@pytest.mark.parametrize("return_score", ["all", "relevance"])
def test_single_search_modes(client, score, return_score):
    reranker = BedrockReranker(MODEL, return_score=return_score)
    method = reranker.rerank_vector if score == "_distance" else reranker.rerank_fts
    result = method("query", candidates(score=score))
    assert result["text"].to_pylist() == ["second", "first"]
    assert result["_rowid"].to_pylist() == [1, 0]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.2])
    assert result.schema.field("_relevance_score").type == pa.float32()
    if return_score == "all":
        assert result[score].to_pylist() == [1.0, 0.0]
    else:
        assert score not in result.column_names
    client.rerank.assert_called_once_with(
        model=MODEL, query="query", documents=["first", "second"], top_n=2
    )


@pytest.mark.parametrize("top_n,expected", [(1, 1), (10, 2)])
def test_options_and_custom_column(client, top_n, expected):
    reranker = BedrockReranker(
        MODEL, column="body", region_name="us-west-2", top_n=top_n
    )
    client.rerank.return_value.results = [{"index": 1, "relevance_score": 0.9}]
    result = reranker.rerank_vector(
        "query", candidates().rename_columns(["body", "_rowid", "_distance"])
    )
    assert result["body"].to_pylist() == ["second"]
    client.rerank.assert_called_once_with(
        model=MODEL,
        query="query",
        documents=["first", "second"],
        top_n=expected,
        aws_region_name="us-west-2",
    )


def test_null_documents_keep_response_indices_aligned(client):
    result = BedrockReranker(MODEL).rerank_vector(
        "query", candidates((None, "first", None, "second"))
    )
    assert result["_rowid"].to_pylist() == [3, 1]
    assert client.rerank.call_args.kwargs["documents"] == ["first", "second"]


@pytest.mark.parametrize("texts", [(), (None, None)])
@pytest.mark.parametrize("mode", ["vector", "fts", "hybrid"])
def test_empty_input_needs_no_optional_dependency(monkeypatch, texts, mode):
    monkeypatch.setitem(sys.modules, "litellm", None)
    reranker = BedrockReranker(MODEL)
    vector = candidates(texts)
    fts = candidates(texts, score="_score")
    if mode == "hybrid":
        result = reranker.rerank_hybrid("query", vector, fts)
    elif mode == "vector":
        result = reranker.rerank_vector("query", vector)
    else:
        result = reranker.rerank_fts("query", fts)
    assert len(result) == 0
    assert result.schema.field("_relevance_score").type == pa.float32()


def test_missing_dependency(monkeypatch):
    monkeypatch.setitem(sys.modules, "litellm", None)
    with pytest.raises(ImportError, match="Please install litellm"):
        BedrockReranker(MODEL).rerank_vector("query", candidates())


def test_empty_response(client):
    client.rerank.return_value.results = []
    result = BedrockReranker(MODEL).rerank_vector("query", candidates())
    assert len(result) == 0
    assert result.schema.field("_relevance_score").type == pa.float32()


@pytest.mark.parametrize("indices", [[-1], [2], [True], [0.5], [0, 0]])
def test_invalid_response_indices(client, indices):
    client.rerank.return_value.results = [
        {"index": i, "relevance_score": 0.5} for i in indices
    ]
    with pytest.raises(ValueError, match="document index"):
        BedrockReranker(MODEL).rerank_vector("query", candidates())


@pytest.mark.parametrize("return_score", ["all", "relevance"])
def test_hybrid_deduplicates_before_reranking(client, return_score):
    vector = candidates()
    fts = pa.table(
        {
            "text": ["second", "third"],
            "_rowid": pa.array([1, 2], type=pa.uint64()),
            "_score": pa.array([5.0, 3.0], type=pa.float32()),
        }
    )
    client.rerank.return_value.results = [
        {"index": 2, "relevance_score": 0.7},
        {"index": 1, "relevance_score": 0.9},
        {"index": 0, "relevance_score": 0.1},
    ]
    result = BedrockReranker(MODEL, return_score=return_score).rerank_hybrid(
        "query", vector, fts
    )
    assert result["_rowid"].to_pylist() == [1, 2, 0]
    assert client.rerank.call_args.kwargs["documents"] == ["first", "second", "third"]
    assert client.rerank.call_args.kwargs["top_n"] == 3
    if return_score == "all":
        assert result["_distance"].to_pylist() == [1.0, None, 0.0]
        assert result["_score"].to_pylist() == [5.0, 3.0, None]
    else:
        assert "_distance" not in result.column_names
        assert "_score" not in result.column_names


def test_provider_error_is_preserved(client):
    client.rerank.side_effect = error = RuntimeError("access denied")
    with pytest.raises(RuntimeError) as exc:
        BedrockReranker(MODEL).rerank_vector("query", candidates())
    assert exc.value is error


@pytest.mark.parametrize("mode", ["vector", "fts", "hybrid"])
def test_search_integration(tmp_db, client, mode):
    table = tmp_db.create_table(
        "documents",
        [
            {"text": "first document", "vector": [0.0, 0.0]},
            {"text": "second document", "vector": [1.0, 1.0]},
        ],
    )
    table.create_fts_index("text", use_tantivy=False)
    reranker = BedrockReranker(MODEL)
    if mode == "vector":
        query = table.search([0.0, 0.0]).rerank(reranker, query_string="document")
    elif mode == "fts":
        query = table.search("document", query_type="fts").rerank(reranker)
    else:
        query = (
            table.search(query_type="hybrid")
            .vector([0.0, 0.0])
            .text("document")
            .rerank(reranker)
        )
    result = query.limit(2).to_arrow()
    sent_documents = client.rerank.call_args.kwargs["documents"]
    assert result["text"].to_pylist() == [sent_documents[1], sent_documents[0]]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.2])


@pytest.mark.asyncio
async def test_async_hybrid_search_integration(tmp_db_async, client):
    table = await tmp_db_async.create_table(
        "documents",
        [
            {"text": "first document", "vector": [0.0, 0.0]},
            {"text": "second document", "vector": [1.0, 1.0]},
        ],
    )
    await table.create_index("text", config=FTS())
    result = await (
        table.query()
        .nearest_to([0.0, 0.0])
        .nearest_to_text("document", columns=["text"])
        .rerank(BedrockReranker(MODEL))
        .limit(2)
        .to_arrow()
    )
    sent_documents = client.rerank.call_args.kwargs["documents"]
    assert result["text"].to_pylist() == [sent_documents[1], sent_documents[0]]


@pytest.mark.parametrize("model_id", ["amazon.rerank-v1:0", "cohere.rerank-v3-5:0"])
def test_litellm_bedrock_request(monkeypatch, model_id):
    monkeypatch.setenv("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    pytest.importorskip("litellm")
    import httpx
    from litellm.llms.custom_httpx.http_handler import HTTPHandler

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.delenv("AWS_BEARER_TOKEN_BEDROCK", raising=False)
    requests = []

    def post(self, url, data, headers, **kwargs):
        requests.append((url, json.loads(data)))
        assert "Authorization" in headers
        return httpx.Response(
            200,
            json={
                "results": [
                    {"index": 1, "relevanceScore": 0.9},
                    {"index": 0, "relevanceScore": 0.2},
                ]
            },
            request=httpx.Request("POST", url),
        )

    monkeypatch.setattr(HTTPHandler, "post", post)
    arn = f"arn:aws:bedrock:us-west-2::foundation-model/{model_id}"
    reranker = BedrockReranker(f"bedrock/{arn}", region_name="us-west-2")
    result = reranker.rerank_vector("query", candidates())
    assert result["text"].to_pylist() == ["second", "first"]
    assert result["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.2])
    assert requests == [
        (
            "https://bedrock-agent-runtime.us-west-2.amazonaws.com/rerank",
            {
                "queries": [{"textQuery": {"text": "query"}, "type": "TEXT"}],
                "sources": [
                    {
                        "inlineDocumentSource": {
                            "textDocument": {"text": text},
                            "type": "TEXT",
                        },
                        "type": "INLINE",
                    }
                    for text in ["first", "second"]
                ],
                "rerankingConfiguration": {
                    "bedrockRerankingConfiguration": {
                        "modelConfiguration": {"modelArn": arn},
                        "numberOfResults": 2,
                    },
                    "type": "BEDROCK_RERANKING_MODEL",
                },
            },
        )
    ]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("side", ["vector", "fts"])
def test_hybrid_rejects_null_row_ids_before_scoring(client, return_score, side):
    vector = candidates()
    fts = candidates(score="_score")
    target = vector if side == "vector" else fts
    invalid = target.set_column(1, "_rowid", pa.array([None, None], pa.uint64()))
    reranker = BedrockReranker(MODEL, return_score=return_score)

    with pytest.raises(ValueError, match="_rowid.*null"):
        reranker.rerank_hybrid(
            "query",
            invalid if side == "vector" else vector,
            invalid if side == "fts" else fts,
        )
    client.rerank.assert_not_called()


@pytest.mark.parametrize(
    "score", [None, True, "0.5", float("nan"), float("inf"), 1e100]
)
def test_bedrock_rejects_invalid_scores(client, score):
    client.rerank.return_value.results = [{"index": 0, "relevance_score": score}]
    with pytest.raises(ValueError, match="relevance score"):
        BedrockReranker(MODEL).rerank_vector("query", candidates())


@pytest.mark.parametrize("results", [None, {}, [None], [{"index": 0}]])
def test_bedrock_rejects_malformed_results(client, results):
    client.rerank.return_value.results = results
    with pytest.raises(ValueError, match="Bedrock"):
        BedrockReranker(MODEL).rerank_vector("query", candidates())
