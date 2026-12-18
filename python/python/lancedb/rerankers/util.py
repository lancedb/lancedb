# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import math
import struct

import pyarrow as pa


def check_reranker_result(result):
    if not isinstance(result, pa.Table):  # Enforce type
        raise TypeError(
            f"rerank_hybrid must return a pyarrow.Table, got {type(result)}"
        )

    # Enforce that `_relevance_score` column is present in the result of every
    # rerank_hybrid method
    if "_relevance_score" not in result.column_names:
        raise ValueError(
            "rerank_hybrid must return a pyarrow.Table with a column"
            "named `_relevance_score`"
        )


def validate_document_indices(indices, num_documents: int) -> None:
    """Check returned positions against the documents sent to the reranker."""
    if any(type(i) is not int or not 0 <= i < num_documents for i in indices):
        raise ValueError("Reranker returned an invalid document index")
    if len(set(indices)) != len(indices):
        raise ValueError("Reranker returned a duplicate document index")


def is_valid_relevance_score(value: object) -> bool:
    """Check that a reranker score is a number that fits in a finite float32."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(struct.unpack("!f", struct.pack("!f", float(value)))[0])
    except OverflowError:
        return False
