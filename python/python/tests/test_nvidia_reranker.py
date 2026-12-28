# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from unittest.mock import MagicMock

import lancedb
import pyarrow as pa
import pytest
import requests

from lancedb.rerankers import NvidiaReranker


def _response(rankings):
    response = MagicMock()
    response.json.return_value = {"rankings": rankings}
    return response


def _session(mocker):
    session = MagicMock()
    mocker.patch("requests.Session", return_value=session)
    return session


def _score_every_passage(url, *, headers, json, timeout):
    del url, headers, timeout
    return _response(
        [
            {"index": index, "logit": float(index)}
            for index in reversed(range(len(json["passages"])))
        ]
    )


def test_nvidia_hosted_url_auth_and_request(mocker, monkeypatch):
    monkeypatch.setenv("NVIDIA_API_KEY", "environment-key")
    session = _session(mocker)
    session.post.return_value = _response(
        [{"index": 1, "logit": 0.75}, {"index": 0, "logit": 0.25}]
    )
    reranker = NvidiaReranker(api_key="explicit-key", truncate="NONE")

    result = reranker.rerank_vector(
        "query", pa.table({"text": ["first", "second"], "_distance": [0.1, 0.2]})
    )

    assert session.post.call_args.kwargs["headers"] == {
        "Authorization": "Bearer explicit-key"
    }
    session.post.assert_called_once_with(
        "https://ai.api.nvidia.com/v1/retrieval/nvidia/"
        "nemotron-3.5-rerank-8b/reranking",
        headers={"Authorization": "Bearer explicit-key"},
        json={
            "model": "nvidia/nemotron-3.5-rerank-8b",
            "query": {"text": "query"},
            "passages": [{"text": "first"}, {"text": "second"}],
            "truncate": "NONE",
        },
        timeout=30,
    )
    assert result["text"].to_pylist() == ["second", "first"]
    assert result["_relevance_score"].type == pa.float32()
    assert "_distance" not in result.column_names


@pytest.mark.parametrize(
    ("base_url", "expected"),
    [
        ("http://nim:8000", "http://nim:8000/v1/ranking"),
        ("http://nim:8000/", "http://nim:8000/v1/ranking"),
        ("http://nim:8000/v1", "http://nim:8000/v1/ranking"),
        ("http://nim:8000/v1/", "http://nim:8000/v1/ranking"),
    ],
)
def test_nvidia_self_hosted_url_never_uses_environment_key(
    mocker, monkeypatch, base_url, expected
):
    monkeypatch.setenv("NVIDIA_API_KEY", "must-not-leak")
    session = _session(mocker)
    session.post.return_value = _response([{"index": 0, "logit": 1.0}])

    NvidiaReranker(base_url=base_url).rerank_vector(
        "query", pa.table({"text": ["document"]})
    )

    assert session.post.call_args.args[0] == expected
    assert session.post.call_args.kwargs["headers"] == {}


def test_nvidia_self_hosted_sends_explicit_key(mocker, monkeypatch):
    monkeypatch.setenv("NVIDIA_API_KEY", "environment-key")
    session = _session(mocker)
    session.post.return_value = _response([{"index": 0, "logit": 1.0}])

    NvidiaReranker(base_url="http://nim", api_key="explicit-key").rerank_vector(
        "query", pa.table({"text": ["document"]})
    )

    assert session.post.call_args.kwargs["headers"] == {
        "Authorization": "Bearer explicit-key"
    }


def test_nvidia_batches_513_and_sorts_out_of_order_results(mocker):
    session = _session(mocker)
    session.post.side_effect = _score_every_passage
    table = pa.table(
        {"text": [f"document-{index}" for index in range(513)], "id": range(513)}
    )

    result = NvidiaReranker(base_url="http://nim").rerank_vector("query", table)

    assert [
        len(call.kwargs["json"]["passages"]) for call in session.post.call_args_list
    ] == [512, 1]
    assert result["id"].to_pylist()[:3] == [511, 510, 509]
    assert set(result["id"].to_pylist()[-2:]) == {0, 512}
    assert result["_relevance_score"].to_pylist() == sorted(
        result["_relevance_score"].to_pylist(), reverse=True
    )


@pytest.mark.parametrize(
    ("rankings", "message"),
    [
        ([{"index": 2, "logit": 1.0}, {"index": 0, "logit": 0.0}], "invalid"),
        (
            [{"index": 0, "logit": 1.0}, {"index": 0, "logit": 0.0}],
            "duplicate",
        ),
        ([{"index": 0}], "finite float32"),
        ([{"index": 0, "logit": float("nan")}], "finite float32"),
        ([{"index": 0, "logit": 1.0}], "every passage"),
        ([], "every passage"),
    ],
)
def test_nvidia_rejects_invalid_rankings(mocker, rankings, message):
    session = _session(mocker)
    session.post.return_value = _response(rankings)
    reranker = NvidiaReranker(base_url="http://nim")

    with pytest.raises(ValueError, match=message):
        reranker.rerank_vector("query", pa.table({"text": ["one", "two"]}))


@pytest.mark.parametrize("body", [{}, {"rankings": None}, [], None])
def test_nvidia_rejects_missing_rankings(mocker, body):
    session = _session(mocker)
    response = MagicMock()
    response.json.return_value = body
    session.post.return_value = response

    with pytest.raises(RuntimeError, match="malformed rerank response"):
        NvidiaReranker(base_url="http://nim").rerank_vector(
            "query", pa.table({"text": ["document"]})
        )


def test_nvidia_propagates_http_errors(mocker):
    session = _session(mocker)
    session.post.return_value.raise_for_status.side_effect = requests.HTTPError("bad")

    with pytest.raises(requests.HTTPError, match="bad"):
        NvidiaReranker(base_url="http://nim").rerank_vector(
            "query", pa.table({"text": ["document"]})
        )


def test_nvidia_rejects_non_json_response(mocker):
    session = _session(mocker)
    session.post.return_value.json.side_effect = requests.JSONDecodeError("bad", "", 0)

    with pytest.raises(RuntimeError, match="malformed rerank response"):
        NvidiaReranker(base_url="http://nim").rerank_vector(
            "query", pa.table({"text": ["document"]})
        )


def test_nvidia_skips_null_text_and_all_null_without_http(mocker):
    session = _session(mocker)
    session.post.return_value = _response(
        [{"index": 1, "logit": 2.0}, {"index": 0, "logit": 1.0}]
    )
    reranker = NvidiaReranker(base_url="http://nim")

    result = reranker.rerank_vector(
        "query", pa.table({"text": ["one", None, "two"], "id": [1, 2, 3]})
    )
    assert result["id"].to_pylist() == [3, 1]
    assert session.post.call_args.kwargs["json"]["passages"] == [
        {"text": "one"},
        {"text": "two"},
    ]

    session.reset_mock()
    empty = reranker.rerank_vector(
        "query", pa.table({"text": pa.array([None, None], type=pa.string())})
    )
    assert len(empty) == 0
    assert empty["_relevance_score"].type == pa.float32()
    session.post.assert_not_called()

    empty_input = reranker.rerank_vector(
        "query", pa.table({"text": pa.array([], type=pa.string())})
    )
    assert len(empty_input) == 0
    session.post.assert_not_called()


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_nvidia_public_search_paths(tmp_path, mocker, return_score):
    session = _session(mocker)
    session.post.side_effect = _score_every_passage
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "documents",
        data=[
            {"text": "red apple", "vector": [1.0, 0.0]},
            {"text": "green pear", "vector": [0.0, 1.0]},
            {"text": "apple pie", "vector": [0.8, 0.2]},
        ],
    )
    table.create_fts_index("text", replace=True)
    reranker = NvidiaReranker(base_url="http://nim", return_score=return_score)

    vector = (
        table.search([1.0, 0.0])
        .limit(3)
        .rerank(reranker, query_string="apple")
        .to_arrow()
    )
    fts = table.search("apple", query_type="fts").limit(3).rerank(reranker).to_arrow()
    hybrid = (
        table.search(query_type="hybrid")
        .vector([1.0, 0.0])
        .text("apple")
        .limit(3)
        .rerank(reranker)
        .to_arrow()
    )

    for result in (vector, fts, hybrid):
        assert "_relevance_score" in result.column_names
        scores = result["_relevance_score"].to_pylist()
        assert scores == sorted(scores, reverse=True)
    if return_score == "all":
        assert "_distance" in vector.column_names
        assert "_score" in fts.column_names
        assert {"_distance", "_score"} <= set(hybrid.column_names)
    else:
        assert "_distance" not in vector.column_names
        assert "_score" not in fts.column_names
        assert not {"_distance", "_score"} & set(hybrid.column_names)
    assert session.post.call_count == 3


def test_nvidia_top_n_applies_after_global_sort(mocker):
    def score_by_document_number(url, *, headers, json, timeout):
        del url, headers, timeout
        # Scores keep rising across batches, so document-512 (alone in the second
        # request) has the highest logit and must win after the global sort.
        return _response(
            [
                {"index": index, "logit": float(passage["text"].split("-")[1])}
                for index, passage in reversed(list(enumerate(json["passages"])))
            ]
        )

    session = _session(mocker)
    session.post.side_effect = score_by_document_number
    table = pa.table({"text": [f"document-{index}" for index in range(513)]})

    result = NvidiaReranker(base_url="http://nim", top_n=2).rerank_vector(
        "query", table
    )

    assert len(result) == 2
    assert [
        len(call.kwargs["json"]["passages"]) for call in session.post.call_args_list
    ] == [512, 1]
    assert result["text"].to_pylist() == ["document-512", "document-511"]


def test_nvidia_missing_hosted_key_message(mocker, monkeypatch):
    monkeypatch.delenv("NVIDIA_API_KEY", raising=False)
    _session(mocker)

    with pytest.raises(ValueError) as exc_info:
        NvidiaReranker()._headers()

    assert str(exc_info.value) == (
        "NVIDIA_API_KEY not set. Either set it in your environment or "
        "pass it as `api_key` argument to the NvidiaReranker."
    )


@pytest.mark.parametrize(
    ("model_name", "path"),
    [
        ("nvidia/nemotron-3.5-rerank-1b", "nvidia/nemotron-3.5-rerank-1b"),
        ("nemotron-3.5-rerank-1b", "nvidia/nemotron-3.5-rerank-1b"),
        ("example/other-rerank", "example/other-rerank"),
    ],
)
def test_nvidia_hosted_url_uses_the_model_publisher(model_name, path):
    reranker = NvidiaReranker(model_name=model_name, api_key="test")

    assert reranker._url == (f"https://ai.api.nvidia.com/v1/retrieval/{path}/reranking")


@pytest.mark.parametrize("truncate", ["end", "START", ""])
def test_nvidia_rejects_invalid_truncate(truncate):
    with pytest.raises(ValueError, match="truncate must be"):
        NvidiaReranker(truncate=truncate)


def test_nvidia_hosted_uses_environment_key(mocker, monkeypatch):
    monkeypatch.setenv("NVIDIA_API_KEY", "environment-key")
    session = _session(mocker)
    session.post.return_value = _response([{"index": 0, "logit": 1.0}])

    NvidiaReranker().rerank_vector("query", pa.table({"text": ["document"]}))

    assert session.post.call_args.kwargs["headers"] == {
        "Authorization": "Bearer environment-key"
    }


@pytest.mark.parametrize("api_key", ["", "   "])
def test_nvidia_blank_explicit_key(mocker, monkeypatch, api_key):
    monkeypatch.setenv("NVIDIA_API_KEY", "environment-key")
    session = _session(mocker)
    session.post.return_value = _response([{"index": 0, "logit": 1.0}])
    table = pa.table({"text": ["document"]})

    # Hosted: a blank explicit key falls back to NVIDIA_API_KEY.
    NvidiaReranker(api_key=api_key).rerank_vector("query", table)
    assert session.post.call_args.kwargs["headers"] == {
        "Authorization": "Bearer environment-key"
    }

    # Self-hosted: a blank explicit key sends no credential at all.
    NvidiaReranker(base_url="http://nim", api_key=api_key).rerank_vector("query", table)
    assert session.post.call_args.kwargs["headers"] == {}


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"top_n": 0}, "top_n must be"),
        ({"top_n": -1}, "top_n must be"),
        ({"top_n": True}, "top_n must be"),
        ({"top_n": 1.5}, "top_n must be"),
        ({"model_name": ""}, "model_name must be"),
        ({"model_name": "  "}, "model_name must be"),
        ({"model_name": None}, "model_name must be"),
        ({"base_url": ""}, "base_url must be"),
        ({"base_url": "  "}, "base_url must be"),
        ({"base_url": 8000}, "base_url must be"),
    ],
)
def test_nvidia_rejects_invalid_arguments(kwargs, message):
    with pytest.raises(ValueError, match=message):
        NvidiaReranker(**kwargs)


def test_nvidia_changing_base_url_after_a_hosted_call_drops_the_key(
    mocker, monkeypatch
):
    monkeypatch.setenv("NVIDIA_API_KEY", "environment-key")
    session = _session(mocker)
    session.post.return_value = _response([{"index": 0, "logit": 1.0}])
    table = pa.table({"text": ["document"]})
    reranker = NvidiaReranker()

    reranker.rerank_vector("query", table)
    assert session.post.call_args.kwargs["headers"] == {
        "Authorization": "Bearer environment-key"
    }

    reranker.base_url = "http://nim"
    reranker.rerank_vector("query", table)
    assert session.post.call_args.args[0] == "http://nim/v1/ranking"
    assert session.post.call_args.kwargs["headers"] == {}
