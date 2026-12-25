# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from datetime import datetime, timedelta

import numpy as np
import pyarrow as pa
import pytest

from lancedb import function
from lancedb._function_adapter import (
    InvalidOutputError,
    _python_value_to_array,
    _python_values_to_array,
)

TIMESTAMP = pa.timestamp("us")
DAY = datetime(2024, 1, 1)


@pytest.mark.parametrize("unit", ["D", "h", "s", "ms", "us", "ns"])
@pytest.mark.parametrize(
    ("data_type", "make", "expected"),
    [
        (TIMESTAMP, lambda days: days[0], DAY),
        (pa.list_(TIMESTAMP), lambda days: days, [DAY, None]),
        (pa.list_(TIMESTAMP), lambda days: [DAY, days[0]], [DAY, DAY]),
        (pa.list_(TIMESTAMP, 2), lambda days: days, [DAY, None]),
        (pa.list_(pa.large_list(TIMESTAMP)), lambda days: [days], [[DAY, None]]),
        (
            pa.struct([("days", pa.list_(TIMESTAMP))]),
            lambda days: {"days": days},
            {"days": [DAY, None]},
        ),
        (
            pa.map_(pa.string(), TIMESTAMP),
            lambda days: {"first": days[0]},
            [("first", DAY)],
        ),
    ],
    ids=["value", "list", "mixed", "fixed-size", "nested", "struct", "map"],
)
def test_numpy_datetimes_use_the_declared_unit(unit, data_type, make, expected):
    value = make(np.array(["2024-01-01", "NaT"], dtype=f"datetime64[{unit}]"))
    field = pa.field("result", data_type)

    batch = _python_values_to_array([value, None], field, field.name)
    row = _python_value_to_array(value, field, field.name)

    assert batch.to_pylist() == [expected, None]
    assert row.to_pylist() == [expected]


@pytest.mark.parametrize("unit", ["D", "s", "us", "ns"])
def test_numpy_timedeltas_use_the_declared_unit(unit):
    day = np.array([1], dtype="timedelta64[D]").astype(f"timedelta64[{unit}]")
    field = pa.field("result", pa.list_(pa.duration("us")))

    array = _python_values_to_array([day], field, field.name)

    assert array.to_pylist() == [[timedelta(days=1)]]


@pytest.mark.parametrize(
    ("value", "data_type"),
    [
        (np.array(["2024-01-01T00:00:00.000000001"], "datetime64[ns]"), TIMESTAMP),
        (np.array(["5000-01-01"], "datetime64[s]"), pa.timestamp("ns")),
        (np.array([1], "timedelta64[Y]"), pa.duration("us")),
    ],
    ids=["precision", "range", "years"],
)
def test_numpy_datetimes_that_do_not_fit_are_rejected(value, data_type):
    field = pa.field("result", pa.list_(data_type))

    with pytest.raises(InvalidOutputError, match="without losing data"):
        _python_values_to_array([value], field, field.name)


def test_function_returns_numpy_datetimes():
    @function(output_schema=pa.list_(pa.timestamp("us")))
    def days(value: int) -> list:
        import numpy as np

        if value == 0:
            raise ValueError("no days")
        return np.array(["2024-01-01"], dtype="datetime64[s]")

    schema = pa.schema([pa.field("value", pa.int64(), nullable=False)])
    batch = pa.record_batch([[1, 0]], schema=schema)
    result = days.dry_run(batch, error_policy="skip")

    assert result.values.to_pylist() == [[DAY], None]
    assert result.failed_rows == (1,)
