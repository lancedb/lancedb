# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Offline validation tests for WatsonxReranker."""

from enum import IntEnum
import math
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from lancedb.rerankers.watsonx import DEFAULT_WATSONX_URL, WatsonxReranker


class _Count(IntEnum):
    TWO = 2


def _mock_watsonx_sdk():
    mock_ibm = MagicMock()
    mock_foundation = MagicMock()
    mock_client = MagicMock()
    mock_foundation.Rerank.return_value = mock_client

    def _fake_import(name):
        if name == "ibm_watsonx_ai":
            return mock_ibm
        if name == "ibm_watsonx_ai.foundation_models":
            return mock_foundation
        raise ImportError(name)

    return mock_ibm, mock_foundation, mock_client, _fake_import


def _make_reranker_with_response(response, **init_kwargs):
    reranker = WatsonxReranker(**init_kwargs)
    mock_client = MagicMock()
    mock_client.generate.return_value = response
    setattr(reranker, "_client", mock_client)
    return reranker, mock_client


@pytest.mark.parametrize("param_name", ["top_n", "truncate_input_tokens"])
@pytest.mark.parametrize(
    "bad_value",
    [0, -1, True, False, 1.5, "2", float("nan"), float("inf")],
)
def test_invalid_positive_int_params_raise(param_name, bad_value):
    with pytest.raises(ValueError, match=param_name):
        WatsonxReranker(**{param_name: bad_value})


def test_valid_positive_int_params_and_int_enum():
    reranker = WatsonxReranker(top_n=_Count.TWO, truncate_input_tokens=64)
    assert reranker._build_params() == {
        "return_options": {"inputs": True, "top_n": _Count.TWO},
        "truncate_input_tokens": 64,
    }


@pytest.mark.parametrize(
    "missing_module",
    ["ibm_watsonx_ai", "ibm_watsonx_ai.foundation_models"],
)
def test_missing_sdk_raises_import_error_before_credential_checks(missing_module):
    reranker = WatsonxReranker()

    def _fake_import(name):
        if name == missing_module:
            raise ImportError(f"No module named {name!r}")
        return MagicMock()

    with patch.dict("os.environ", {}, clear=True):
        with patch(
            "lancedb.rerankers.watsonx.attempt_import_or_raise",
            side_effect=_fake_import,
        ):
            with pytest.raises(ImportError, match=missing_module):
                _ = reranker._client


@pytest.mark.parametrize(
    "env,init_kwargs",
    [
        ({"WATSONX_API_KEY": "env-key"}, {"api_key": "", "project_id": "proj"}),
        ({"WATSONX_API_KEY": "env-key"}, {"api_key": "   ", "project_id": "proj"}),
        ({"WATSONX_API_KEY": "env-key"}, {"api_key": 123, "project_id": "proj"}),
        ({"WATSONX_API_KEY": "env-key"}, {"api_key": True, "project_id": "proj"}),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "env-proj"},
            {"project_id": ""},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "env-proj"},
            {"project_id": "   "},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "env-proj"},
            {"project_id": 123},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_SPACE_ID": "env-space"},
            {"space_id": ""},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_SPACE_ID": "env-space"},
            {"space_id": "   "},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_SPACE_ID": "env-space"},
            {"space_id": 456},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"},
            {"url": ""},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"},
            {"url": "   "},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "proj"},
            {"url": 789},
        ),
        (
            {"WATSONX_API_KEY": "   ", "WATSONX_PROJECT_ID": "proj"},
            {},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_PROJECT_ID": "   "},
            {},
        ),
        (
            {"WATSONX_API_KEY": "key", "WATSONX_SPACE_ID": "   "},
            {},
        ),
    ],
)
def test_invalid_or_blank_credentials_scope_or_url_raises(env, init_kwargs):
    mock_ibm, mock_foundation, _, fake_import = _mock_watsonx_sdk()
    reranker = WatsonxReranker(**init_kwargs)

    with patch.dict("os.environ", env, clear=True):
        with patch(
            "lancedb.rerankers.watsonx.attempt_import_or_raise",
            side_effect=fake_import,
        ):
            with pytest.raises(ValueError):
                _ = reranker._client

    mock_ibm.Credentials.assert_not_called()
    mock_foundation.Rerank.assert_not_called()


def test_credential_and_url_stripping_and_blank_env_fallback():
    mock_ibm, mock_foundation, _, fake_import = _mock_watsonx_sdk()
    reranker = WatsonxReranker(
        api_key="  my-key  ",
        project_id="  my-proj  ",
        url="  https://eu-de.ml.cloud.ibm.com  ",
    )

    with patch.dict("os.environ", {}, clear=True):
        with patch(
            "lancedb.rerankers.watsonx.attempt_import_or_raise",
            side_effect=fake_import,
        ):
            _ = reranker._client

    mock_ibm.Credentials.assert_called_once_with(
        api_key="my-key",
        url="https://eu-de.ml.cloud.ibm.com",
    )
    mock_foundation.Rerank.assert_called_once_with(
        model_id=reranker.model_name,
        credentials=mock_ibm.Credentials.return_value,
        project_id="my-proj",
    )


def test_blank_env_project_falls_back_to_valid_env_space_and_default_url():
    mock_ibm, mock_foundation, _, fake_import = _mock_watsonx_sdk()
    reranker = WatsonxReranker()

    with patch.dict(
        "os.environ",
        {
            "WATSONX_API_KEY": "  env-key ",
            "WATSONX_PROJECT_ID": "   ",
            "WATSONX_SPACE_ID": " env-space ",
        },
        clear=True,
    ):
        with patch(
            "lancedb.rerankers.watsonx.attempt_import_or_raise",
            side_effect=fake_import,
        ):
            _ = reranker._client

    mock_ibm.Credentials.assert_called_once_with(
        api_key="env-key",
        url=DEFAULT_WATSONX_URL,
    )
    mock_foundation.Rerank.assert_called_once_with(
        model_id=reranker.model_name,
        credentials=mock_ibm.Credentials.return_value,
        space_id="env-space",
    )


@pytest.mark.parametrize(
    "bad_response",
    [
        None,
        [],
        "not-a-dict",
        42,
        {},
        {"results": None},
        {"results": "not-a-list"},
        {"results": {}},
        {"results": ["not-a-dict"]},
        {"results": [None]},
        {"results": [{"score": 0.5}]},
        {"results": [{"index": None, "score": 0.5}]},
        {"results": [{"index": True, "score": 0.5}]},
        {"results": [{"index": False, "score": 0.5}]},
        {"results": [{"index": 0.0, "score": 0.5}]},
        {"results": [{"index": "0", "score": 0.5}]},
        {"results": [{"index": -1, "score": 0.5}]},
        {"results": [{"index": 2, "score": 0.5}]},
        {"results": [{"index": 0, "score": 0.5}, {"index": 0, "score": 0.4}]},
        {"results": [{"index": 0}]},
        {"results": [{"index": 0, "score": None}]},
        {"results": [{"index": 0, "score": True}]},
        {"results": [{"index": 0, "score": False}]},
        {"results": [{"index": 0, "score": "0.5"}]},
        {"results": [{"index": 0, "score": math.nan}]},
        {"results": [{"index": 0, "score": math.inf}]},
        {"results": [{"index": 0, "score": -math.inf}]},
        {"results": [{"index": 0, "score": 1e40}]},
        {"results": [{"index": 0, "score": 10**400}]},
    ],
)
def test_malformed_rerank_response_raises_value_error(bad_response):
    reranker, _ = _make_reranker_with_response(bad_response)
    candidates = pa.table(
        {
            "_rowid": pa.array([0, 1], type=pa.uint64()),
            "text": ["first", "second"],
            "_distance": pa.array([0.1, 0.2], type=pa.float32()),
        }
    )

    with pytest.raises(ValueError):
        reranker.rerank_vector("query", candidates)


def test_valid_int_and_float_scores_sorted_descending():
    reranker, _ = _make_reranker_with_response(
        {"results": [{"index": 0, "score": 0}, {"index": 1, "score": 1.5}]}
    )
    candidates = pa.table(
        {
            "_rowid": pa.array([0, 1], type=pa.uint64()),
            "text": ["first", "second"],
            "_distance": pa.array([0.1, 0.2], type=pa.float32()),
        }
    )

    result = reranker.rerank_vector("query", candidates)
    assert result["text"].to_pylist() == ["second", "first"]
    assert result["_relevance_score"].to_pylist() == pytest.approx([1.5, 0.0])


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_rerank_vector_and_fts_handle_missing_score_columns(return_score):
    candidates = pa.table(
        {
            "_rowid": pa.array([1, 2], type=pa.uint64()),
            "text": ["alpha", "beta"],
        }
    )

    reranker_vec, _ = _make_reranker_with_response(
        {"results": [{"index": 1, "score": 0.9}, {"index": 0, "score": 0.4}]},
        return_score=return_score,
    )
    vec_out = reranker_vec.rerank_vector("query", candidates)
    assert vec_out["text"].to_pylist() == ["beta", "alpha"]
    assert vec_out.schema.field("_relevance_score").type == pa.float32()

    reranker_fts, _ = _make_reranker_with_response(
        {"results": [{"index": 1, "score": 0.9}, {"index": 0, "score": 0.4}]},
        return_score=return_score,
    )
    fts_out = reranker_fts.rerank_fts("query", candidates)
    assert fts_out["text"].to_pylist() == ["beta", "alpha"]
    assert fts_out.schema.field("_relevance_score").type == pa.float32()


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_rerank_vector_and_fts_empty_without_score_columns(return_score):
    empty = pa.table(
        {
            "_rowid": pa.array([], type=pa.uint64()),
            "text": pa.array([], type=pa.string()),
        }
    )

    reranker, mock_client = _make_reranker_with_response(
        {"results": []}, return_score=return_score
    )
    vec_out = reranker.rerank_vector("query", empty)
    fts_out = reranker.rerank_fts("query", empty)

    assert len(vec_out) == 0
    assert len(fts_out) == 0
    assert vec_out.schema.field("_relevance_score").type == pa.float32()
    assert fts_out.schema.field("_relevance_score").type == pa.float32()
    mock_client.generate.assert_not_called()
