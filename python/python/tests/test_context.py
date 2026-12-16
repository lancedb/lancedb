# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import pandas as pd
import pytest
from lancedb.context import contextualize


@pytest.fixture
def raw_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "token": [
                "The",
                "quick",
                "brown",
                "fox",
                "jumped",
                "over",
                "the",
                "lazy",
                "dog",
                "I",
                "love",
                "sandwiches",
            ],
            "document_id": [1, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 2],
        }
    )


def test_contextualizer(raw_df: pd.DataFrame):
    result = (
        contextualize(raw_df)
        .window(6)
        .stride(3)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()["token"]
        .to_list()
    )

    assert result == [
        "The quick brown fox jumped over",
        "fox jumped over the lazy dog",
        "the lazy dog",
        "I love sandwiches",
    ]


def test_contextualizer_with_threshold(raw_df: pd.DataFrame):
    result = (
        contextualize(raw_df)
        .window(6)
        .stride(3)
        .text_col("token")
        .groupby("document_id")
        .min_window_size(4)
        .to_pandas()["token"]
        .to_list()
    )

    assert result == [
        "The quick brown fox jumped over",
        "fox jumped over the lazy dog",
    ]


def test_contextualizer_groupby_preserves_input_group_order():
    raw_df = pd.DataFrame(
        {
            "token": ["first", "group", "second", "group"],
            "document_id": [2, 2, 1, 1],
        }
    )

    result = (
        contextualize(raw_df)
        .window(2)
        .stride(2)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()
    )

    assert result.index.to_list() == [0, 2]
    assert result["token"].to_list() == ["first group", "second group"]


def test_contextualizer_empty_dataframe_groupby():
    raw_df = pd.DataFrame(
        {
            "token": pd.Series(dtype="object"),
            "document_id": pd.Series(dtype="int64"),
        }
    )
    ungrouped = contextualize(raw_df).window(6).stride(3).text_col("token").to_pandas()
    grouped = (
        contextualize(raw_df)
        .window(6)
        .stride(3)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()
    )

    pd.testing.assert_frame_equal(grouped, ungrouped)


def test_contextualizer_all_nan_group_keys():
    raw_df = pd.DataFrame(
        {
            "token": ["The", "quick", "brown"],
            "document_id": [None, None, None],
        }
    )
    result = (
        contextualize(raw_df)
        .window(2)
        .stride(1)
        .text_col("token")
        .groupby("document_id")
        .to_pandas()
    )

    # pandas drops null group keys, so no rows are left to window
    empty = (
        contextualize(raw_df.iloc[0:0])
        .window(2)
        .stride(1)
        .text_col("token")
        .to_pandas()
    )
    pd.testing.assert_frame_equal(result, empty)
