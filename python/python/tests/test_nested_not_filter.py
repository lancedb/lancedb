# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import os
from pathlib import Path
import subprocess
import sys

import numpy as np
import pyarrow as pa
import pytest


# Keep the redundant parentheses from #7671: removing them hid the planner error.
FILTER_SQL = (
    "((is_verified = 1) AND ((NOT (((in_stock = 1) OR (((is_public = 1) AND ((NOT"
    " (((((amount >= 0 AND amount < 1) OR ((weight_g >= 999 AND weight_g < "
    "1001)))) OR (((((is_priority = 1) AND (is_featured = 1))) AND ((NOT "
    "((((((listed_day >= 30 AND listed_day < 60)) OR (is_active = 1))) OR "
    "(((((array_contains(tags, 'alpha')) AND (is_recent = 1))) AND ((NOT "
    "(((((is_express = 1) OR (is_local = 1))) OR (((region = 'south') AND "
    "(((((optional_text IS NULL) AND (amount >= 0 AND amount < 1))) OR "
    "(((((array_contains(tags, 'alpha')) OR (array_contains(tags, 'beta')))) AND "
    "(amount < 0))))))))))))))))))))))))))))))"
)


def _matches_filter(row):
    """Evaluate the reported predicate in Python without parsing SQL."""
    amount_in_range = 0 <= row["amount"] < 1
    weight_in_range = 999 <= row["weight_g"] < 1001
    has_alpha = "alpha" in row["tags"]
    has_beta = "beta" in row["tags"]
    regional = row["region"] == "south" and (
        (row["optional_text"] is None and amount_in_range)
        or ((has_alpha or has_beta) and row["amount"] < 0)
    )
    delivery = row["is_express"] == 1 or row["is_local"] == 1 or regional
    recent = has_alpha and row["is_recent"] == 1 and not delivery
    active = 30 <= row["listed_day"] < 60 or row["is_active"] == 1 or recent
    priority = row["is_priority"] == 1 and row["is_featured"] == 1 and not active
    public = row["is_public"] == 1 and not (
        amount_in_range or weight_in_range or priority
    )
    return row["is_verified"] == 1 and not (row["in_stock"] == 1 or public)


def _nested_not_data():
    n, dim = 128, 64
    ids = np.arange(n, dtype=np.int64)
    vectors = np.zeros((n, dim), dtype=np.float32)
    vectors[:, 0] = 1
    data = pa.table(
        {
            "id": ids,
            "vector": pa.FixedSizeListArray.from_arrays(
                pa.array(vectors.reshape(-1)), dim
            ),
            "is_verified": (ids % 2 == 0).astype(np.int64),
            "in_stock": (ids % 3 == 0).astype(np.int64),
            "is_public": (ids % 4 == 0).astype(np.int64),
            "amount": (ids % 11 - 5).astype(np.float64),
            "weight_g": 999 + ids % 3,
            "is_priority": (ids % 5 == 0).astype(np.int64),
            "is_featured": (ids % 7 == 0).astype(np.int64),
            "listed_day": ids % 90,
            "is_active": (ids % 2 == 0).astype(np.int64),
            "tags": pa.array(
                [["alpha"] if i % 2 else ["beta"] for i in ids],
                type=pa.list_(pa.string()),
            ),
            "is_recent": (ids % 3 == 0).astype(np.int64),
            "is_express": (ids % 4 == 0).astype(np.int64),
            "is_local": (ids % 5 == 0).astype(np.int64),
            "region": ["south" if i % 2 else "north" for i in ids],
            "optional_text": pa.array(
                [None if i % 3 == 0 else "x" for i in ids], type=pa.string()
            ),
        }
    )
    expected = [row["id"] for row in data.to_pylist() if _matches_filter(row)]
    assert 0 < len(expected) < n
    return data, vectors[0], expected


def _check_sync(operation):
    import lancedb

    data, vector, expected = _nested_not_data()
    table = lancedb.connect("memory://").create_table("nested_not", data)
    if operation == "count":
        assert table.count_rows(FILTER_SQL) == len(expected)
        return
    query = table.search()
    if operation == "vector":
        query = (
            table.search(vector, vector_column_name="vector")
            .distance_type("l2")
            .bypass_vector_index()
        )
    result = query.where(FILTER_SQL, prefilter=True).limit(len(data)).to_arrow()
    assert sorted(result["id"].to_pylist()) == expected
    if operation == "vector":
        assert result["_distance"].to_pylist() == [0.0] * len(expected)


async def _check_async(operation):
    import lancedb

    data, vector, expected = _nested_not_data()
    db = await lancedb.connect_async("memory://")
    table = await db.create_table("nested_not", data)
    if operation == "count":
        assert await table.count_rows(FILTER_SQL) == len(expected)
        return
    query = table.query()
    if operation == "vector":
        query = query.nearest_to(vector).distance_type("l2").bypass_vector_index()
    result = await query.where(FILTER_SQL).limit(len(data)).to_arrow()
    assert sorted(result["id"].to_pylist()) == expected
    if operation == "vector":
        assert result["_distance"].to_pylist() == [0.0] * len(expected)


@pytest.mark.parametrize("api", ["sync", "async"])
@pytest.mark.parametrize("operation", ["count", "scan", "vector"])
def test_deeply_parenthesized_not_filter(operation, api):
    # Unoptimized Rust builds need more stack for this deeply nested predicate.
    # Start a fresh process so the stack is set before the shared runtime starts.
    env = os.environ.copy()
    env["RUST_MIN_STACK"] = str(16 * 1024 * 1024)
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), operation, api],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr


if __name__ == "__main__":
    operation, api = sys.argv[1:]
    if api == "async":
        asyncio.run(_check_async(operation))
    else:
        _check_sync(operation)
