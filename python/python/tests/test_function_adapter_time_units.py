# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from datetime import date, datetime, timedelta
from typing import Optional

import numpy as np
import pyarrow as pa
import pytest

from lancedb import function
from lancedb._function_adapter import (
    InvalidOutputError,
    NullOutputError,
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


@pytest.mark.parametrize(
    "data_type",
    [
        pa.date32(),
        pa.date64(),
        TIMESTAMP,
        pa.timestamp("ns", "UTC"),
        pa.duration("us"),
    ],
    ids=str,
)
@pytest.mark.parametrize(
    ("wrap_type", "wrap"),
    [
        (lambda child: child, lambda value: value),
        (pa.list_, lambda value: [value]),
        (pa.list_, lambda value: np.array([value], dtype=object)),
        (lambda child: pa.struct([("at", child)]), lambda value: {"at": value}),
        (lambda child: pa.map_(pa.string(), child), lambda value: {"at": value}),
    ],
    ids=["value", "list", "array", "struct", "map"],
)
def test_pandas_nat_is_null(data_type, wrap_type, wrap):
    pd = pytest.importorskip("pandas")
    field = pa.field("result", wrap_type(data_type))
    expected = pa.array([wrap(None)], type=field.type)

    batch = _python_values_to_array([wrap(pd.NaT)], field, field.name)
    row = _python_value_to_array(wrap(pd.NaT), field, field.name)

    assert batch.to_pylist() == expected.to_pylist()
    assert row.to_pylist() == expected.to_pylist()


def test_pandas_nat_is_rejected_for_non_nullable_outputs():
    pd = pytest.importorskip("pandas")
    field = pa.field("result", pa.date32(), nullable=False)
    with pytest.raises(NullOutputError):
        _python_values_to_array([date(2024, 1, 1), pd.NaT], field, field.name)
    with pytest.raises(NullOutputError):
        _python_value_to_array(pd.NaT, field, field.name)


def test_function_returns_pandas_nat():
    pytest.importorskip("pandas")

    @function
    def parse_day(text: str) -> Optional[date]:
        import pandas as pd

        return pd.to_datetime(text, errors="coerce")

    batch = pa.record_batch(
        [pa.array(["2024-01-01", "unknown"])],
        schema=pa.schema([pa.field("text", pa.string(), nullable=False)]),
    )
    result = parse_day.dry_run(batch)

    assert result.batch_error is None
    assert result.values.to_pylist() == [date(2024, 1, 1), None]
