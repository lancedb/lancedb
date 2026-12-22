# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import numpy as np
import pandas as pd
import pytest
from lancedb.context import contextualize
from lancedb.exceptions import MissingColumnError, MissingValueError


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
        .window(np.int64(6))
        .stride(np.uint32(3))
        .text_col("token")
        .groupby("document_id")
        .min_window_size(np.int32(4))
        .to_pandas()["token"]
        .to_list()
    )

    assert result == [
        "The quick brown fox jumped over",
        "fox jumped over the lazy dog",
    ]


@pytest.mark.parametrize("option", ["window", "stride", "min_window_size"])
@pytest.mark.parametrize(
    "value", [None, 0, -1, True, False, 1.5, np.timedelta64(1, "D")]
)
def test_contextualizer_rejects_invalid_window_sizes(
    raw_df: pd.DataFrame, option, value
):
    context = contextualize(raw_df).window(1).stride(1).min_window_size(1)
    context.text_col("token")
    getattr(context, option)(value)

    with pytest.raises(
        MissingValueError, match=rf"^{option} must be a positive integer"
    ):
        context.to_pandas()


@pytest.mark.parametrize("groupby", ["missing", ["document_id", "missing"]])
def test_contextualizer_rejects_missing_groupby_column(raw_df: pd.DataFrame, groupby):
    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(groupby)
    )

    with pytest.raises(MissingColumnError) as exc_info:
        context.to_pandas()

    assert isinstance(exc_info.value, KeyError)
    assert exc_info.value.column_name == "missing"


@pytest.mark.parametrize(
    "groupby",
    [
        "document_id",
        ["document_id", "section"],
        ("document", "id"),
        "chapter",
        ["first", "second", "first"],
    ],
)
def test_contextualizer_accepts_unit_window_sizes_and_valid_groupby(groupby):
    raw_df = pd.DataFrame(
        {
            "token": ["alpha", "beta", "gamma"],
            "document_id": [2, 1, 2],
            "section": [1, 1, 1],
            ("document", "id"): [2, 1, 2],
        },
        index=pd.Index([2, 1, 2], name="chapter"),
    )
    result = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .min_window_size(1)
        .text_col("token")
        .groupby(groupby)
        .to_pandas()
    )

    pd.testing.assert_frame_equal(result, raw_df.iloc[[0, 2, 1]])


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


@pytest.mark.parametrize("error_args", [(), ("inner",)])
def test_contextualizer_callable_groupby_preserves_key_error(
    raw_df: pd.DataFrame, error_args
):
    def bad_key(_idx):
        raise KeyError(*error_args)

    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(bad_key)
    )

    with pytest.raises(KeyError) as exc_info:
        context.to_pandas()

    assert not isinstance(exc_info.value, MissingColumnError)
    assert exc_info.value.args == error_args


def test_contextualizer_grouper_validation():
    raw_df = pd.DataFrame(
        {
            "token": ["alpha", "beta", "gamma"],
            "document_id": [2, 1, 2],
        },
        index=pd.Index([2, 1, 2], name="chapter"),
    )

    by_col = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .text_col("token")
        .groupby(pd.Grouper(key="document_id"))
        .to_pandas()
    )
    by_level = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .text_col("token")
        .groupby(pd.Grouper(level="chapter"))
        .to_pandas()
    )
    pd.testing.assert_frame_equal(by_col, raw_df.iloc[[0, 2, 1]])
    pd.testing.assert_frame_equal(by_level, raw_df.iloc[[0, 2, 1]])

    for bad_grouper, expected_col in [
        (pd.Grouper(key="missing"), "missing"),
        ([pd.Grouper(key="missing")], "missing"),
        (pd.Grouper(key="chapter"), "chapter"),
    ]:
        with pytest.raises(MissingColumnError) as exc_info:
            (
                contextualize(raw_df)
                .window(1)
                .stride(1)
                .text_col("token")
                .groupby(bad_grouper)
                .to_pandas()
            )
        assert exc_info.value.column_name == expected_col


def test_contextualizer_row_aligned_list_preserves_element_key_error():
    class BadHash:
        def __hash__(self):
            raise KeyError("bad_hash")

    raw_df = pd.DataFrame({"token": ["a", "b"], "document_id": [1, 2]})
    context = (
        contextualize(raw_df)
        .window(1)
        .stride(1)
        .text_col("token")
        .groupby([BadHash(), "x"])
    )

    with pytest.raises(KeyError) as exc_info:
        context.to_pandas()

    assert not isinstance(exc_info.value, MissingColumnError)
    assert exc_info.value.args == ("bad_hash",)


@pytest.mark.parametrize("missing_key", [99, ("missing", "col")])
def test_contextualizer_rejects_missing_non_string_groupby_keys(missing_key):
    raw_df = pd.DataFrame({"token": ["a", "b"], "document_id": [1, 2]})
    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(missing_key)
    )

    with pytest.raises(MissingColumnError) as exc_info:
        context.to_pandas()

    assert exc_info.value.column_name == missing_key


def test_contextualizer_unhashable_tuple_groupby_raises_type_error(
    raw_df: pd.DataFrame,
):
    context = (
        contextualize(raw_df).window(1).stride(1).text_col("token").groupby(([1],))
    )

    with pytest.raises(TypeError):
        context.to_pandas()


@pytest.mark.parametrize("window,min_window_size", [(3, 5), (1, 2)])
def test_contextualizer_rejects_min_window_size_gt_window(window, min_window_size):
    df = pd.DataFrame({"text": ["a", "b", "c", "d", "e"]})
    context = (
        contextualize(df)
        .window(window)
        .stride(1)
        .min_window_size(min_window_size)
        .text_col("text")
    )

    with pytest.raises(
        ValueError, match=r"^min_window_size must be less than or equal to window$"
    ):
        context.to_pandas()


def test_contextualizer_min_window_size_bounds_and_defaults():
    df = pd.DataFrame({"text": ["a", "b", "c", "d", "e"]})
    assert contextualize(df).window(3).stride(1).text_col("text").to_pandas()[
        "text"
    ].to_list() == ["a b c", "b c d", "c d e", "d e"]
    assert contextualize(df).window(3).stride(1).min_window_size(3).text_col(
        "text"
    ).to_pandas()["text"].to_list() == ["a b c", "b c d", "c d e"]
    assert contextualize(df).window(1).stride(1).text_col("text").to_pandas()[
        "text"
    ].to_list() == ["a", "b", "c", "d", "e"]
