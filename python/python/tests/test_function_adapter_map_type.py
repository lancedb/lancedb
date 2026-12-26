# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from collections.abc import Mapping
from types import SimpleNamespace
from typing import Annotated, List, Optional
from unittest.mock import Mock

import pyarrow as pa
import pytest

from lancedb._function_adapter import (
    ExecutionError,
    InvalidOutputError,
    NullOutputError,
    Udf,
    _normalize_arrow_output,
)

MAP_TYPE = pa.map_(pa.string(), pa.int64())
REQUIRED_ITEM_MAP = pa.map_(pa.string(), pa.field("value", pa.int64(), nullable=False))


@pytest.mark.parametrize(
    ("actual_type", "expected_type", "values"),
    [
        (MAP_TYPE, REQUIRED_ITEM_MAP, [[("a", 1)], None, []]),
        (
            pa.list_(MAP_TYPE),
            pa.list_(REQUIRED_ITEM_MAP),
            [[[("a", 1)], None], None, []],
        ),
        (
            pa.map_(pa.string(), pa.list_(pa.int64())),
            pa.map_(
                pa.string(), pa.list_(pa.field("element", pa.int64(), nullable=False))
            ),
            [[("a", [1, 2])], None, []],
        ),
    ],
    ids=["map", "list-of-maps", "map-of-lists"],
)
def test_normalize_map_child_nullability(actual_type, expected_type, values):
    array = pa.array(values, type=actual_type)
    field = pa.field("result", expected_type)

    result = _normalize_arrow_output(array, field)

    assert result.type.equals(field.type, check_metadata=True)
    assert result.to_pylist() == array.to_pylist()


def test_normalize_sliced_map_checks_only_visible_items():
    array = pa.array([[("outside", None)], [("inside", 1)]], type=MAP_TYPE).slice(1)
    field = pa.field("result", REQUIRED_ITEM_MAP)

    result = _normalize_arrow_output(array, field)

    assert result.type.equals(field.type, check_metadata=True)
    assert result.to_pylist() == [[("inside", 1)]]


def test_normalize_map_rejects_null_required_item():
    array = pa.array([[("a", None)]], type=MAP_TYPE)

    with pytest.raises(NullOutputError, match=r"non-nullable field 'result\.value'"):
        _normalize_arrow_output(array, pa.field("result", REQUIRED_ITEM_MAP))


@pytest.mark.parametrize(
    "actual_type",
    [
        pa.map_(pa.string(), pa.int64(), keys_sorted=True),
        pa.map_(
            pa.field("key", pa.string(), nullable=False, metadata={"tag": "key"}),
            pa.int64(),
        ),
        pa.map_(pa.string(), pa.field("value", pa.int64(), metadata={"tag": "item"})),
        pa.map_(pa.int64(), pa.int64()),
        pa.map_(pa.string(), pa.int32()),
    ],
    ids=["keys-sorted", "key-metadata", "item-metadata", "key-type", "item-type"],
)
def test_normalize_map_rejects_incompatible_types(actual_type):
    array = pa.MapArray.from_arrays(
        [0, 0],
        pa.array([], type=actual_type.key_type),
        pa.array([], type=actual_type.item_type),
        type=actual_type,
    )

    with pytest.raises(InvalidOutputError, match="does not match declared type"):
        _normalize_arrow_output(array, pa.field("result", MAP_TYPE))


def test_normalize_map_rejects_entry_metadata():
    # PyArrow's map constructor exposes the key and item fields, but not entries.
    actual_type = Mock(wraps=MAP_TYPE, spec=pa.MapType)
    actual_type.equals.return_value = False
    actual_type.id = MAP_TYPE.id
    actual_type.keys_sorted = MAP_TYPE.keys_sorted
    actual_type.field.return_value = MAP_TYPE.field(0).with_metadata({"tag": "entry"})
    array = SimpleNamespace(type=actual_type)

    with pytest.raises(InvalidOutputError, match="does not match declared type"):
        _normalize_arrow_output(array, pa.field("result", MAP_TYPE))


def _describe(value: dict[str, int]) -> str:
    return repr(value)


def _describe_optional(value: Optional[dict[str, int]]) -> str:
    return repr(value)


def _describe_annotated(value: Annotated[dict, MAP_TYPE]) -> str:
    return repr(value)


def _describe_mapping(value: Mapping[str, int]) -> str:
    return repr(value)


def _describe_string(value: "dict[str, int] | None") -> str:
    return repr(value)


def _describe_list(value: list[dict[str, int]]) -> str:
    return repr(value)


def _describe_nested(value: dict[str, dict[str, int]]) -> str:
    return repr(value)


def _describe_pairs(value: list[tuple[str, int]]) -> str:
    return repr(value)


def _describe_bare_list(value: List) -> str:
    return repr(value)


def _describe_unannotated(value):
    return repr(value)


def _describe_struct(value: Annotated[dict, pa.struct([("a", pa.int64())])]) -> str:
    return repr(value)


class _Describe:
    def __call__(self, value: dict[str, int]) -> str:
        return repr(value)


async def _describe_async(value: dict[str, int]) -> str:
    return repr(value)


def _udf(entry, data_type):
    return Udf(
        entry,
        pa.schema([pa.field("value", data_type)]),
        pa.schema([pa.field("result", pa.string())]),
    )


@pytest.mark.parametrize(
    ("entry", "data_type", "value", "expected"),
    [
        (_describe, MAP_TYPE, [("a", 1), ("b", None)], {"a": 1, "b": None}),
        (_describe, MAP_TYPE, [], {}),
        (_describe_optional, MAP_TYPE, [("a", 1)], {"a": 1}),
        (_describe_optional, MAP_TYPE, None, None),
        (_describe_annotated, MAP_TYPE, [("a", 1)], {"a": 1}),
        (_describe_mapping, MAP_TYPE, [("a", 1)], {"a": 1}),
        (_describe_string, MAP_TYPE, [("a", 1)], {"a": 1}),
        (_Describe, MAP_TYPE, [("a", 1)], {"a": 1}),
        (_describe_async, MAP_TYPE, [("a", 1)], {"a": 1}),
        (_describe_list, pa.list_(MAP_TYPE), [[("a", 1)], None], [{"a": 1}, None]),
        (
            _describe_nested,
            pa.map_(pa.string(), MAP_TYPE),
            [("a", [("b", 1)])],
            {"a": {"b": 1}},
        ),
        # Arrow's own representation, unless the annotation asks for a dict.
        (_describe_pairs, MAP_TYPE, [("a", 1)], [("a", 1)]),
        (_describe_bare_list, pa.list_(MAP_TYPE), [[("a", 1)]], [[("a", 1)]]),
        (_describe_unannotated, MAP_TYPE, [("a", 1)], [("a", 1)]),
        (_describe_struct, pa.struct([("a", pa.int64())]), {"a": 1}, {"a": 1}),
    ],
)
def test_map_argument_matches_its_annotation(entry, data_type, value, expected):
    udf = _udf(entry, data_type)
    batch = pa.record_batch([pa.array([value], data_type)], schema=udf.input_schema)
    assert udf.apply(batch).column(0).to_pylist() == [repr(expected)]
    udf.close()


def test_table_function_receives_map_as_dict():
    def names(value: dict[str, int]):
        yield from value.keys()

    udf = _udf(names, MAP_TYPE)
    batch = pa.record_batch(
        [pa.array([[("a", 1), ("b", 2)]], MAP_TYPE)], schema=udf.input_schema
    )
    (chunk,) = udf.apply_table(batch)
    assert chunk.column("result").to_pylist() == ["a", "b"]


def test_map_argument_with_duplicate_keys_fails_its_row():
    udf = _udf(_describe, MAP_TYPE)
    values = pa.array([[("a", 1)], [("a", 1), ("a", 2)]], MAP_TYPE)
    batch = pa.record_batch([values], schema=udf.input_schema)
    with pytest.raises(ExecutionError, match="duplicate key 'a'") as error:
        udf.apply(batch)
    assert error.value.row == 1
