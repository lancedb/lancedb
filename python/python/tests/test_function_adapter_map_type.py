# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pytest

from lancedb._function_adapter import (
    InvalidOutputError,
    NullOutputError,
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
