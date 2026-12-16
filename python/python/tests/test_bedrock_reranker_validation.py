# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pytest

from lancedb.rerankers import BedrockReranker

MODEL = "bedrock/arn:aws:bedrock:us-west-2::foundation-model/amazon.rerank-v1:0"


def test_init_keeps_litellm_import_lazy(monkeypatch):
    monkeypatch.setitem(sys.modules, "litellm", None)
    reranker = BedrockReranker(MODEL, region_name="us-west-2")
    assert reranker.region_name == "us-west-2"


@pytest.mark.parametrize(
    "model_name", ["bedrock/arn:", "bedrock/arn: ", "bedrock/arn:\t\n"]
)
def test_blank_arn_suffix_raises_value_error(model_name):
    with pytest.raises(ValueError, match="Bedrock model ARN"):
        BedrockReranker(model_name)


@pytest.mark.parametrize("region_name", ["", " ", "   \t\n", 123, True])
def test_invalid_region_name_raises_value_error(region_name):
    with pytest.raises(ValueError, match="region_name"):
        BedrockReranker(MODEL, region_name=region_name)


@pytest.mark.parametrize("score", [10**400, -(10**400)])
def test_huge_integer_score_raises_value_error(monkeypatch, score):
    client = SimpleNamespace(
        rerank=Mock(
            return_value=SimpleNamespace(
                results=[{"index": 0, "relevance_score": score}]
            )
        )
    )
    monkeypatch.setitem(sys.modules, "litellm", client)
    reranker = BedrockReranker(MODEL)
    candidates = pa.table(
        {
            "text": pa.array(["first"], type=pa.string()),
            "_rowid": pa.array([0], type=pa.uint64()),
            "_distance": pa.array([0.1], type=pa.float32()),
        }
    )

    with pytest.raises(ValueError, match="non-finite relevance score"):
        reranker.rerank_vector("query", candidates)
