# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from unittest.mock import Mock

import pyarrow as pa
import pytest

from lancedb.rerankers import JinaReranker


@pytest.mark.parametrize("with_text", [True, False])
def test_jina_rerank_vector_with_nullable_text(with_text):
    candidates = pa.table(
        {
            "_rowid": pa.array([10, 11, 12], type=pa.uint64()),
            "text": pa.array(
                [None, "first", "second"] if with_text else [None, None, None],
                type=pa.string(),
            ),
            "_distance": [0.1, 0.2, 0.3],
        }
    )
    reranker = JinaReranker(return_score="all")
    client = Mock()
    client.post.return_value.json.return_value = {
        "results": [
            {"index": 1, "relevance_score": 0.9},
            {"index": 0, "relevance_score": 0.4},
        ]
    }
    reranker._client = client

    results = reranker.rerank_vector("query", candidates)

    if with_text:
        assert client.post.call_args.kwargs["json"]["documents"] == ["first", "second"]
        assert results["_rowid"].to_pylist() == [12, 11]
        assert results["_distance"].to_pylist() == [0.3, 0.2]
        assert results["_relevance_score"].to_pylist() == pytest.approx([0.9, 0.4])
    else:
        client.post.assert_not_called()
        assert len(results) == 0
    assert results.select(candidates.column_names).schema == candidates.schema
    assert results.schema.field("_relevance_score").type == pa.float32()
