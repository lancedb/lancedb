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


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_linear_combination_keeps_first_duplicate_rowid(return_score):
    vector_results = pa.table(
        {
            "_rowid": pa.array([10, 10, 20, 40, 40], pa.uint64()),
            "_distance": pa.array([0.25, 0.75, 0.5, None, 0.25], pa.float32()),
            "payload": [
                "vec10-first",
                "vec10-second",
                "vec20",
                "vec40-first",
                "vec40-second",
            ],
        }
    )
    fts_results = pa.table(
        {
            "_rowid": pa.array([10, 10, 30, 30, 50, 50], pa.uint64()),
            "_score": pa.array([0.75, 0.25, 0.875, 0.125, None, 0.5], pa.float32()),
            "payload": [
                "fts10-first",
                "fts10-second",
                "fts30-first",
                "fts30-second",
                "fts50-first",
                "fts50-second",
            ],
        }
    )

    reranker = LinearCombinationReranker(
        weight=0.5, fill=1.0, return_score=return_score
    )
    result = reranker.rerank_hybrid("query", vector_results, fts_results)

    assert result["_rowid"].to_pylist() == [10, 30, 20, 40, 50]
    assert result["_relevance_score"].to_pylist() == [0.75, 0.4375, 0.25, None, None]
    assert result["payload"].to_pylist() == [
        "vec10-first",
        "fts30-first",
        "vec20",
        "vec40-first",
        "fts50-first",
    ]
    if return_score == "all":
        assert result["_distance"].to_pylist() == [0.25, None, 0.5, None, None]
        assert result["_score"].to_pylist() == [0.75, 0.875, None, None, None]
    else:
        assert result.column_names == ["_rowid", "payload", "_relevance_score"]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("stale_type", [pa.float32(), pa.float64()])
def test_linear_combination_ignores_nullable_opposite_side_columns(
    return_score, stale_type
):
    vector_results = pa.table(
        {
            "_rowid": pa.array([1, 2, 3], pa.uint64()),
            "_distance": pa.array([0.25, 0.5, None], pa.float32()),
            "_score": pa.array([None, 99.0, 77.0], stale_type),
        }
    )
    fts_results = pa.table(
        {
            "_rowid": pa.array([2, 4, 5], pa.uint64()),
            "_distance": pa.array([66.0, None, 88.0], stale_type),
            "_score": pa.array([0.5, 0.75, None], pa.float32()),
        }
    )

    reranker = LinearCombinationReranker(
        weight=0.5, fill=0.5, return_score=return_score
    )
    result = reranker.rerank_hybrid("query", vector_results, fts_results)

    assert result["_rowid"].to_pylist() == [1, 4, 2, 3, 5]
    assert result["_relevance_score"].to_pylist() == [0.625, 0.625, 0.5, None, None]
    if return_score == "all":
        assert result["_distance"].type == pa.float32()
        assert result["_score"].type == pa.float32()
        assert result["_distance"].to_pylist() == [0.25, None, 0.5, None, None]
        assert result["_score"].to_pylist() == [None, 0.75, 0.5, None, None]
    else:
        assert result.column_names == ["_rowid", "_relevance_score"]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_linear_combination_single_sided_dedups_and_replaces_opposite_score(
    return_score,
):
    reranker = LinearCombinationReranker(
        weight=0.5, fill=1.0, return_score=return_score
    )

    vector_results = pa.table(
        {
            "_rowid": pa.array([10, 10, 20, 30, 30], pa.uint64()),
            "_distance": pa.array([0.25, 0.75, None, 0.5, 0.1], pa.float32()),
            "_score": pa.array([99.0, 88.0, 77.0, 66.0, 55.0], pa.float32()),
            "payload": [
                "vec10-first",
                "vec10-second",
                "vec20",
                "vec30-first",
                "vec30-second",
            ],
        }
    )
    empty_fts = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_score": pa.array([], pa.float32())}
    )

    vec_only = reranker.rerank_hybrid("query", vector_results, empty_fts)
    assert vec_only["_rowid"].to_pylist() == [10, 30, 20]
    assert vec_only["payload"].to_pylist() == ["vec10-first", "vec30-first", "vec20"]
    assert vec_only["_relevance_score"].to_pylist() == [0.375, 0.25, None]
    if return_score == "all":
        assert vec_only.column_names.count("_score") == 1
        assert vec_only["_distance"].to_pylist() == [0.25, 0.5, None]
        assert vec_only["_score"].to_pylist() == [None, None, None]
    else:
        assert vec_only.column_names == ["_rowid", "payload", "_relevance_score"]

    empty_vec = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_distance": pa.array([], pa.float32())}
    )
    fts_results = pa.table(
        {
            "_rowid": pa.array([10, 10, 20, 30, 30], pa.uint64()),
            "_score": pa.array([0.75, 0.25, None, 0.5, 0.9], pa.float32()),
            "_distance": pa.array([99.0, 88.0, 77.0, 66.0, 55.0], pa.float32()),
            "payload": [
                "fts10-first",
                "fts10-second",
                "fts20",
                "fts30-first",
                "fts30-second",
            ],
        }
    )

    fts_only = reranker.rerank_hybrid("query", empty_vec, fts_results)
    assert fts_only["_rowid"].to_pylist() == [10, 30, 20]
    assert fts_only["payload"].to_pylist() == ["fts10-first", "fts30-first", "fts20"]
    assert fts_only["_relevance_score"].to_pylist() == [0.375, 0.25, None]
    if return_score == "all":
        assert fts_only.column_names.count("_distance") == 1
        assert fts_only["_score"].to_pylist() == [0.75, 0.5, None]
        assert fts_only["_distance"].to_pylist() == [None, None, None]
    else:
        assert fts_only.column_names == ["_rowid", "payload", "_relevance_score"]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_linear_combination_single_sided_rejects_null_rowid(return_score):
    reranker = LinearCombinationReranker(return_score=return_score)
    empty_vec = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_distance": pa.array([], pa.float32())}
    )
    empty_fts = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_score": pa.array([], pa.float32())}
    )
    null_vec = pa.table(
        {
            "_rowid": pa.array([1, None], pa.uint64()),
            "_distance": pa.array([0.1, 0.2], pa.float32()),
        }
    )
    null_fts = pa.table(
        {
            "_rowid": pa.array([1, None], pa.uint64()),
            "_score": pa.array([0.5, 0.4], pa.float32()),
        }
    )

    with pytest.raises(ValueError, match="'_rowid' must not contain nulls"):
        reranker.rerank_hybrid("query", null_vec, empty_fts)

    with pytest.raises(ValueError, match="'_rowid' must not contain nulls"):
        reranker.rerank_hybrid("query", empty_vec, null_fts)


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_empty_fts_preserves_each_query(return_score):
    vector = pa.table(
        {
            "_rowid": pa.array([1, 0, 0, 1, 1], pa.uint64()),
            "query_index": pa.array([0, 0, 1, 1, 1], pa.uint32()),
            "_distance": pa.array([0.64, 1.0, 0.0, 0.36, 0.99], pa.float32()),
            "payload": ["q0-r1", "q0-r0", "q1-r0", "q1-r1-first", "q1-r1-dup"],
        }
    )
    fts = pa.table(
        {
            "_rowid": pa.array([], pa.uint64()),
            "_score": pa.array([], pa.float32()),
        }
    )

    result = LinearCombinationReranker(return_score=return_score).rerank_hybrid(
        "banana", vector, fts
    )

    assert len(result) == 4
    assert {
        (row["query_index"], row["_rowid"]): row["payload"]
        for row in result.to_pylist()
    } == {
        (0, 1): "q0-r1",
        (0, 0): "q0-r0",
        (1, 0): "q1-r0",
        (1, 1): "q1-r1-first",
    }


@pytest.mark.parametrize("return_score", ["relevance", "all"])
@pytest.mark.parametrize("side", ["vector", "fts"])
@pytest.mark.parametrize(
    "payload",
    [[7], {"part": 7}, None, 7, "user-value"],
    ids=["list", "struct", "null", "int", "string"],
)
def test_single_sided_user_query_index_payload(return_score, side, payload):
    hits = pa.table(
        {
            "_rowid": pa.array([1], pa.uint64()),
            "query_index": [payload],
            "_distance" if side == "vector" else "_score": pa.array(
                [0.25], pa.float32()
            ),
        }
    )
    empty = pa.table(
        {
            "_rowid": pa.array([], pa.uint64()),
            "_score" if side == "vector" else "_distance": pa.array([], pa.float32()),
        }
    )

    vector, fts = (hits, empty) if side == "vector" else (empty, hits)
    result = LinearCombinationReranker(return_score=return_score).rerank_hybrid(
        "banana", vector, fts
    )

    assert result["query_index"].to_pylist() == [payload]
    assert result["_rowid"].to_pylist() == [1]


def test_single_sided_shared_user_int_query_index_dedups_by_rowid():
    vector = pa.table(
        {
            "_rowid": pa.array([1, 1], pa.uint64()),
            "query_index": pa.array([0, 1], pa.int64()),
            "_distance": pa.array([0.2, 0.8], pa.float32()),
        }
    )
    empty_fts = pa.table(
        {
            "_rowid": pa.array([], pa.uint64()),
            "query_index": pa.array([], pa.int64()),
            "_score": pa.array([], pa.float32()),
        }
    )

    result = LinearCombinationReranker().rerank_hybrid("banana", vector, empty_fts)

    assert result["_rowid"].to_pylist() == [1]
    assert result["query_index"].to_pylist() == [0]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_linear_combination_single_sided_preserves_empty_side_non_score_columns(
    return_score,
):
    reranker = LinearCombinationReranker(return_score=return_score)

    vector = pa.table(
        {
            "_rowid": pa.array([1, 2], pa.uint64()),
            "_distance": pa.array([0.1, 0.4], pa.float32()),
            "text": ["a", "b"],
        }
    )
    empty_fts = pa.Table.from_arrays(
        [
            pa.array([], pa.uint64()),
            pa.array([], pa.float32()),
            pa.array([], pa.list_(pa.uint32())),
        ],
        schema=pa.schema(
            [
                pa.field("_rowid", pa.uint64()),
                pa.field("_score", pa.float32()),
                pa.field("_doc_index", pa.list_(pa.uint32()), nullable=False),
            ]
        ),
    )

    vec_only = reranker.rerank_hybrid("query", vector, empty_fts)
    assert "_doc_index" in vec_only.column_names
    assert vec_only.schema.field("_doc_index").nullable
    assert vec_only.schema.field("_doc_index").type == pa.list_(pa.uint32())
    assert vec_only["_doc_index"].to_pylist() == [None, None]

    empty_vec = pa.Table.from_arrays(
        [
            pa.array([], pa.uint64()),
            pa.array([], pa.float32()),
            pa.array([], pa.string()),
        ],
        schema=pa.schema(
            [
                pa.field("_rowid", pa.uint64()),
                pa.field("_distance", pa.float32()),
                pa.field("vector_tag", pa.string(), nullable=False),
            ]
        ),
    )
    fts = pa.table(
        {
            "_rowid": pa.array([3], pa.uint64()),
            "_score": pa.array([0.8], pa.float32()),
            "text": ["c"],
        }
    )

    fts_only = reranker.rerank_hybrid("query", empty_vec, fts)
    assert "vector_tag" in fts_only.column_names
    assert fts_only.schema.field("vector_tag").nullable
    assert fts_only.schema.field("vector_tag").type == pa.string()
    assert fts_only["vector_tag"].to_pylist() == [None]


@pytest.mark.parametrize("return_score", ["relevance", "all"])
def test_linear_combination_collapses_duplicate_score_columns(return_score):
    reranker = LinearCombinationReranker(
        weight=0.5, fill=1.0, return_score=return_score
    )

    vec_dup = pa.Table.from_arrays(
        [
            pa.array([1, 2], pa.uint64()),
            pa.array([9.0, 8.0], pa.float32()),
            pa.array([0.25, 0.5], pa.float32()),
            pa.array([99.0, 88.0], pa.float32()),
            pa.array([77.0, 66.0], pa.float32()),
        ],
        names=["_rowid", "_distance", "_distance", "_score", "_score"],
    )
    empty_fts = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_score": pa.array([], pa.float32())}
    )
    vec_only = reranker.rerank_hybrid("query", vec_dup, empty_fts)
    assert vec_only["_rowid"].to_pylist() == [1, 2]
    assert vec_only["_relevance_score"].to_pylist() == pytest.approx([0.375, 0.25])
    if return_score == "all":
        assert vec_only.column_names.count("_distance") == 1
        assert vec_only.column_names.count("_score") == 1
        assert vec_only["_distance"].to_pylist() == pytest.approx([0.25, 0.5])
        assert vec_only["_score"].to_pylist() == [None, None]
    else:
        assert vec_only.column_names == ["_rowid", "_relevance_score"]

    empty_vec = pa.table(
        {"_rowid": pa.array([], pa.uint64()), "_distance": pa.array([], pa.float32())}
    )
    fts_dup = pa.Table.from_arrays(
        [
            pa.array([1, 2], pa.uint64()),
            pa.array([99.0, 88.0], pa.float32()),
            pa.array([0.75, 0.5], pa.float32()),
            pa.array([9.0, 8.0], pa.float32()),
            pa.array([7.0, 6.0], pa.float32()),
        ],
        names=["_rowid", "_score", "_score", "_distance", "_distance"],
    )
    fts_only = reranker.rerank_hybrid("query", empty_vec, fts_dup)
    assert fts_only["_rowid"].to_pylist() == [1, 2]
    assert fts_only["_relevance_score"].to_pylist() == pytest.approx([0.375, 0.25])
    if return_score == "all":
        assert fts_only.column_names.count("_score") == 1
        assert fts_only.column_names.count("_distance") == 1
        assert fts_only["_score"].to_pylist() == pytest.approx([0.75, 0.5])
        assert fts_only["_distance"].to_pylist() == [None, None]
    else:
        assert fts_only.column_names == ["_rowid", "_relevance_score"]

    both = reranker.rerank_hybrid("query", vec_dup, fts_dup)
    assert both["_rowid"].to_pylist() == [1, 2]
    assert both["_relevance_score"].to_pylist() == pytest.approx([0.75, 0.5])
    if return_score == "all":
        assert both.column_names.count("_distance") == 1
        assert both.column_names.count("_score") == 1
        assert both["_distance"].to_pylist() == pytest.approx([0.25, 0.5])
        assert both["_score"].to_pylist() == pytest.approx([0.75, 0.5])
    else:
        assert both.column_names == ["_rowid", "_relevance_score"]
