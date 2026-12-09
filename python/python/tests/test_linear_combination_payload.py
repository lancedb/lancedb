# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import numpy as np
import pyarrow as pa
import pytest

from lancedb.rerankers import LinearCombinationReranker


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize(
    "payload",
    [
        pa.array([1001, 2002, 3003], type=pa.time64("ns")),
        pa.FixedShapeTensorArray.from_numpy_ndarray(
            np.arange(6, dtype=np.float32).reshape(3, 2)
        ),
    ],
    ids=["nanosecond-time", "fixed-shape-tensor"],
)
def test_linear_combination_preserves_arrow_payload(return_score, payload):
    vector_results = pa.table(
        {"_rowid": [0, 1], "_distance": [0.0, 0.25], "payload": payload.slice(0, 2)}
    )
    fts_results = pa.table(
        {"_rowid": [1, 2], "_score": [1.0, 0.25], "payload": payload.slice(1, 2)}
    )

    reranker = LinearCombinationReranker(weight=0.5, return_score=return_score)
    result = reranker.rerank_hybrid("query", vector_results, fts_results)

    assert result["_rowid"].to_pylist() == [1, 0, 2]
    assert result["_relevance_score"].to_pylist() == [0.875, 0.5, 0.125]
    if return_score == "all":
        assert result["_distance"].to_pylist() == [0.25, 0.0, None]
        assert result["_score"].to_pylist() == [1.0, None, 0.25]
    else:
        assert result.column_names == ["_rowid", "payload", "_relevance_score"]
    assert result["payload"].combine_chunks().equals(payload.take([1, 0, 2]))
