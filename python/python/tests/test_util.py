# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import math
import os
import pathlib
import subprocess
import sys
from datetime import time, timedelta, timezone
from decimal import Decimal, localcontext
from textwrap import dedent
from typing import List, Optional

from lancedb.conftest import MockTextEmbeddingFunction
from lancedb.embeddings.base import EmbeddingFunctionConfig
from lancedb.embeddings.registry import EmbeddingFunctionRegistry
from lancedb.index import FTS
from lancedb.scannable import _table_from_batches
from lancedb.table import (
    _append_vector_columns,
    _cast_to_target_schema,
    _fill_bad_vector_values,
    _handle_bad_vectors,
    _into_pyarrow_reader,
    _infer_target_schema,
    _merge_metadata,
    _sanitize_data,
    has_nan_values,
    sanitize_create_table,
)
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import polars as pl
import pytest
import lancedb
from lancedb.util import (
    flatten_columns,
    get_uri_location,
    get_uri_scheme,
    inf_vector_column_query,
    infer_vector_column_dim,
    infer_vector_column_name,
    join_uri,
    value_to_sql,
)
from utils import exception_output


def _struct_table() -> pa.Table:
    return pa.table(
        {
            "id": [1, 2],
            "nested": pa.array([{"a": 1, "b": 2}, {"a": 3, "b": 4}]),
        }
    )


def test_flatten_columns():
    tbl = _struct_table()

    # None / False mean "do not flatten": the struct column is preserved.
    # `False` is a regression guard: because bool is a subclass of int it used
    # to fall into the integer branch and raise ValueError (see issue).
    for no_flatten in (None, False):
        result = flatten_columns(tbl, no_flatten)
        assert result.column_names == ["id", "nested"]

    # True flattens all nested levels.
    flattened = flatten_columns(tbl, True)
    assert flattened.column_names == ["id", "nested.a", "nested.b"]

    # A positive integer flattens up to that depth.
    flattened = flatten_columns(tbl, 1)
    assert flattened.column_names == ["id", "nested.a", "nested.b"]

    # Non-positive integers are still rejected.
    with pytest.raises(ValueError):
        flatten_columns(tbl, 0)


def test_normalize_uri():
    uris = [
        "relative/path",
        "/absolute/path",
        "file:///absolute/path",
        "s3://bucket/path",
        "gs://bucket/path",
        "c:\\windows\\path",
    ]
    schemes = ["file", "file", "file", "s3", "gs", "file"]

    for uri, expected_scheme in zip(uris, schemes):
        parsed_scheme = get_uri_scheme(uri)
        assert parsed_scheme == expected_scheme


def test_get_uri_scheme_and_location_pathlib():
    # Test pathlib.Path instances
    abs_path = pathlib.Path("/tmp/data")
    rel_path = pathlib.Path("relative/data")

    assert get_uri_scheme(abs_path) == "file"
    assert get_uri_scheme(rel_path) == "file"

    assert get_uri_location(abs_path) == str(abs_path)
    assert get_uri_location(rel_path) == str(rel_path)

    # String URIs still behave identically
    assert get_uri_scheme("s3://bucket/data") == "s3"
    assert get_uri_location("s3://bucket/data") == "bucket/data"


def test_join_uri_remote():
    schemes = ["s3", "az", "gs"]
    for scheme in schemes:
        expected = f"{scheme}://bucket/path/to/table.lance"
        base_uri = f"{scheme}://bucket/path/to/"
        parts = ["table.lance"]
        assert join_uri(base_uri, *parts) == expected

        base_uri = f"{scheme}://bucket"
        parts = ["path", "to", "table.lance"]
        assert join_uri(base_uri, *parts) == expected


# skip this test if on windows
@pytest.mark.skipif(os.name == "nt", reason="Windows paths are not POSIX")
def test_join_uri_posix():
    for base in [
        # relative path
        "relative/path",
        "relative/path/",
        # an absolute path
        "/absolute/path",
        "/absolute/path/",
        # a file URI
        "file:///absolute/path",
        "file:///absolute/path/",
    ]:
        joined = join_uri(base, "table.lance")
        assert joined == str(pathlib.Path(base) / "table.lance")
        joined = join_uri(pathlib.Path(base), "table.lance")
        assert joined == pathlib.Path(base) / "table.lance"


# skip this test if not on windows
@pytest.mark.skipif(os.name != "nt", reason="Windows paths are not POSIX")
def test_local_join_uri_windows():
    # https://learn.microsoft.com/en-us/dotnet/standard/io/file-path-formats
    for base in [
        # windows relative path
        "relative\\path",
        "relative\\path\\",
        # windows absolute path from current drive
        "c:\\absolute\\path",
        # relative path from root of current drive
        "\\relative\\path",
    ]:
        joined = join_uri(base, "table.lance")
        assert joined == str(pathlib.Path(base) / "table.lance")
        joined = join_uri(pathlib.Path(base), "table.lance")
        assert joined == pathlib.Path(base) / "table.lance"


def test_value_to_sql_string(tmp_path):
    # Make sure we can convert Python string literals to SQL strings, even if
    # they contain characters meaningful in SQL, such as ' and \.
    values = ["anthony's", 'a "test" string', "anthony's \"favorite color\" wasn't red"]
    expected_values = [
        "'anthony''s'",
        "'a \"test\" string'",
        "'anthony''s \"favorite color\" wasn''t red'",
    ]

    for value, expected in zip(values, expected_values):
        assert value_to_sql(value) == expected

    # Also test we can roundtrip those strings through update.
    # This validates the query parser understands the strings we
    # are creating.
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        [{"search": value, "replace": "something"} for value in values],
    )
    for value in values:
        table.update(where=f"search = {value_to_sql(value)}", values={"replace": value})
        rows = table.to_arrow().to_pylist()
        assert next(row["replace"] for row in rows if row["search"] == value) == value


@pytest.mark.parametrize(
    "value, expected",
    [
        (bytearray(), "X''"),
        (bytearray(b"\x00\x80\xff"), "X'0080ff'"),
        (memoryview(b"\x00\x80\xff"), "X'0080ff'"),
        (memoryview(bytearray(b"x\x00\x80\xffy"))[1:4], "X'0080ff'"),
        (memoryview(bytearray(b"\x00x\x80y\xff"))[::2], "X'0080ff'"),
        (memoryview(bytearray(b"\x00\x01\x80\xff")).cast("H"), "X'000180ff'"),
    ],
)
def test_value_to_sql_bytes_like(value, expected):
    assert value_to_sql(value) == expected


@pytest.mark.parametrize(
    "value, expected",
    [
        ("9.99", "CAST('9.99' AS DECIMAL(3, 2))"),
        ("-9.99", "CAST('-9.99' AS DECIMAL(3, 2))"),
        ("0", "CAST('0' AS DECIMAL(1, 0))"),
        ("-0.00", "CAST('-0.00' AS DECIMAL(2, 2))"),
        ("1.23E+5", "CAST('123000' AS DECIMAL(6, 0))"),
        ("1E-18", "CAST('0.000000000000000001' AS DECIMAL(18, 18))"),
        (
            "12345678901234567890.123456789012345678",
            "CAST('12345678901234567890.123456789012345678' AS DECIMAL(38, 18))",
        ),
        (
            "12345678901234567890123456789012345678."
            "12345678901234567890123456789012345678",
            "CAST('12345678901234567890123456789012345678."
            "12345678901234567890123456789012345678' AS DECIMAL(76, 38))",
        ),
        ("1E-76", "CAST('0." + "0" * 75 + "1' AS DECIMAL(76, 76))"),
        # No decimal type holds more than 76 digits.
        ("1E-77", "'0." + "0" * 76 + "1'"),
        ("1" * 77, "'" + "1" * 77 + "'"),
    ],
)
def test_value_to_sql_decimal(value, expected):
    with localcontext() as context:
        context.prec = 6
        assert value_to_sql(Decimal(value)) == expected


def test_value_to_sql_decimals_in_lists_and_structs_stay_text():
    import enum

    class Price(Decimal, enum.Enum):
        LOW = "0.5"

    small = pa.scalar(Decimal("1E-38"), pa.decimal128(38, 38))
    encoded = pa.array([Decimal("2.5")], pa.decimal128(3, 1)).dictionary_encode()[0]
    elements = [Decimal("1"), Price.LOW, small, encoded, None]
    texts = ["'1'", "'0.5'", "'0." + "0" * 37 + "1'", "'2.5'", "NULL"]
    assert value_to_sql(elements) == "[" + ", ".join(texts) + "]"
    fields = dict(zip("abcde", elements))
    assert (
        value_to_sql(fields)
        == "named_struct("
        + ", ".join(f"'{k}', {t}" for k, t in zip("abcde", texts))
        + ")"
    )
    with pytest.raises(ValueError, match="^Non-finite Decimal"):
        value_to_sql([Decimal("NaN")])


@pytest.mark.parametrize("value", ["NaN", "sNaN", "NaN123456", "Infinity", "-Infinity"])
def test_value_to_sql_decimal_non_finite(value):
    with pytest.raises(
        ValueError, match="^Non-finite Decimal values cannot be converted to SQL$"
    ):
        value_to_sql(Decimal(value))


def test_value_to_sql_time_and_timedelta(tmp_path):
    assert (
        value_to_sql(time(9, 30, 0, 250))
        == "arrow_cast('09:30:00.000250', 'Time64(Microsecond)')"
    )
    assert (
        value_to_sql(timedelta(days=1, microseconds=5))
        == "arrow_cast(86400000005, 'Duration(Microsecond)')"
    )
    assert (
        value_to_sql(timedelta(seconds=-1))
        == "arrow_cast(-1000000, 'Duration(Microsecond)')"
    )

    # Round trip through update and a filter, including columns whose unit is not
    # microseconds.
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        pa.table(
            {
                "id": [1, 2],
                "starts": pa.array([time(1, 2, 3), time(4, 5, 6)], pa.time64("us")),
                "starts_ns": pa.array([time(1, 2, 3), time(4, 5, 6)], pa.time64("ns")),
                "duration": pa.array([timedelta(0), timedelta(0)], pa.duration("us")),
                "duration_s": pa.array([timedelta(0), timedelta(0)], pa.duration("s")),
            }
        ),
    )
    table.update(
        where="id = 1",
        values={
            "starts": time(9, 30, 0, 250),
            "starts_ns": time(9, 30, 0, 250),
            "duration": timedelta(minutes=45, microseconds=5),
            "duration_s": timedelta(hours=2),
        },
    )
    assert table.to_arrow().sort_by("id").slice(0, 1).to_pylist() == [
        {
            "id": 1,
            "starts": time(9, 30, 0, 250),
            "starts_ns": time(9, 30, 0, 250),
            "duration": timedelta(minutes=45, microseconds=5),
            "duration_s": timedelta(hours=2),
        }
    ]
    for where in (
        f"starts = {value_to_sql(time(9, 30, 0, 250))}",
        f"duration = {value_to_sql(timedelta(minutes=45, microseconds=5))}",
    ):
        assert table.search().where(where).to_arrow()["id"].to_pylist() == [1]


def test_value_to_sql_set(tmp_path):
    from lancedb.pydantic import LanceModel

    # Sets are written as sorted lists, like a LanceModel set field.
    assert value_to_sql({3, 1, 2}) == "[1, 2, 3]"
    assert value_to_sql(frozenset({"b", "a"})) == "['a', 'b']"
    assert value_to_sql(set()) == "[]"

    class Item(LanceModel):
        id: int
        tags: set[str]
        codes: frozenset[int]

    db = lancedb.connect(tmp_path)
    table = db.create_table("test", schema=Item)
    table.add([Item(id=1, tags={"a"}, codes=frozenset({1}))])
    table.update(where="id = 1", values={"tags": {"z", "y"}, "codes": frozenset()})
    assert table.to_arrow().to_pylist() == [{"id": 1, "tags": ["y", "z"], "codes": []}]
    assert table.search().to_pydantic(Item) == [
        Item(id=1, tags={"y", "z"}, codes=frozenset())
    ]


def test_value_to_sql_pydantic_model(tmp_path):
    from lancedb.pydantic import LanceModel
    from pydantic import BaseModel

    class Address(BaseModel):
        city: str
        zip: Optional[str] = None

    class Person(LanceModel):
        id: int
        address: Address
        past: List[Address]

    # A nested model is written as a struct, like the equivalent dict.
    assert value_to_sql(Address(city="Oslo")) == value_to_sql(
        {"city": "Oslo", "zip": None}
    )

    db = lancedb.connect(tmp_path)
    table = db.create_table("test", schema=Person)
    table.add([Person(id=1, address=Address(city="Oslo"), past=[])])
    table.update(
        where="id = 1",
        values={
            "address": Address(city="Berlin", zip="10115"),
            "past": [Address(city="Oslo"), Address(city="Rome")],
        },
    )
    assert table.search().to_pydantic(Person) == [
        Person(
            id=1,
            address=Address(city="Berlin", zip="10115"),
            past=[Address(city="Oslo"), Address(city="Rome")],
        )
    ]


@pytest.mark.parametrize(
    "value,count,unit",
    [
        (np.timedelta64(3_000_000, "ns"), 3_000_000, "Nanosecond"),
        (np.timedelta64(3, "ms"), 3, "Millisecond"),
        (np.timedelta64(-2, "s"), -2, "Second"),
        (np.timedelta64(1, "D"), 86400, "Second"),
        (np.timedelta64(-2, "W"), -1209600, "Second"),
        (np.timedelta64(2, "h"), 7200, "Second"),
        (np.timedelta64(2, "m"), 120, "Second"),
        (np.timedelta64(3, "2ms"), 6, "Millisecond"),
    ],
)
def test_value_to_sql_numpy_timedelta(value, count, unit):
    assert value_to_sql(value) == f"arrow_cast({count}, 'Duration({unit})')"


def test_value_to_sql_numpy_timedelta_special_values():
    assert value_to_sql(np.timedelta64("NaT")) == "NULL"
    with pytest.raises(ValueError, match="NumPy timedelta64 unit"):
        value_to_sql(np.timedelta64(5))


@pytest.mark.parametrize("count", [2**62, -(2**62)])
def test_value_to_sql_numpy_timedelta_overflow(count):
    with pytest.raises(ValueError, match="out of range"):
        value_to_sql(np.timedelta64(count, "D"))


def test_update_long_pandas_timedelta(tmp_path):
    pd = pytest.importorskip("pandas", minversion="2.0")
    seconds = 10_000_000_000
    table = lancedb.connect(tmp_path).create_table(
        "periods", pa.table({"elapsed": pa.array([0], pa.duration("s"))})
    )
    table.update(values={"elapsed": pd.Timedelta(np.timedelta64(seconds, "s"))})
    assert table.to_arrow()["elapsed"][0].value == seconds


@pytest.mark.parametrize(
    "unit, tz, ticks",
    [
        ("s", None, 253_402_300_800),  # 10000-01-01
        ("ms", "UTC", -62_167_219_200_000),  # 0000-01-01
        ("us", "Europe/Paris", 253_402_300_799_999_999),  # 9999-12-31 in UTC
    ],
)
def test_update_arrow_timestamp_outside_datetime_range(unit, tz, ticks):
    db = lancedb.connect("memory://")
    dtype = pa.timestamp(unit, tz)
    table = db.create_table("timestamps", pa.table({"ts": pa.array([0], dtype)}))
    table.update(values={"ts": pa.scalar(ticks, dtype)})
    assert table.to_arrow()["ts"][0].value == ticks


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
def test_update_pre_epoch_timestamp_to_seconds(unit):
    db = lancedb.connect("memory://")
    data = pa.table({"ts": pa.array([0], pa.timestamp("s"))})
    table = db.create_table("timestamps", data)
    table.update(values={"ts": pa.scalar(-1, pa.timestamp(unit))})
    assert table.to_arrow()["ts"][0].value == -1


@pytest.mark.parametrize(
    "value,unit,tz",
    [
        (np.datetime64("12000-01-02T03:04:05", "s"), "s", None),
        (np.datetime64("-0001-01-02T03:04:05.124", "2ms"), "ms", "UTC"),
        (np.datetime64("-0001-01-02T03:04:05.124", "ms"), "s", None),
        (np.datetime64("0000-02-29", "D"), "s", None),
        (np.datetime64("12000-02", "M"), "s", "America/New_York"),
    ],
)
def test_update_numpy_timestamp_outside_datetime_range(value, unit, tz):
    dtype = pa.timestamp(unit, tz)
    table = lancedb.connect("memory://").create_table(
        "timestamps", pa.table({"ts": pa.array([0], dtype)})
    )
    table.update(values={"ts": value})
    assert table.to_arrow()["ts"][0].value == int(value.astype(f"datetime64[{unit}]"))


@pytest.mark.parametrize(
    "dtype,shape",
    [
        (pa.list_(pa.timestamp("s")), (4,)),
        (pa.large_list(pa.timestamp("ms", "America/New_York")), (4,)),
        (pa.list_(pa.timestamp("us"), 4), (4,)),
        (pa.list_(pa.list_(pa.timestamp("s"))), (2, 2)),
    ],
)
def test_update_numpy_datetime_array_with_extended_timestamp(dtype, shape):
    table = lancedb.connect("memory://").create_table(
        "timestamps", pa.table({"times": pa.array([None], dtype)})
    )
    values = np.array(
        [
            "12000-01-02T01:02:03.123456",
            "-0001-01-02T01:02:03.123456",
            "2000-01-02T01:02:03.123456",
            "NaT",
        ],
        dtype="datetime64[us]",
    )
    table.update(values={"times": values.reshape(shape)})

    stored = table.to_arrow()["times"].chunk(0).values
    if len(shape) == 2:
        stored = stored.values
    expected = values[:-1].astype(f"datetime64[{stored.type.unit}]").view(np.int64)
    assert stored.cast(pa.int64()).to_pylist() == [*expected.tolist(), None]


def test_update_masked_numpy_datetime_array_preserves_null():
    dtype = pa.list_(pa.timestamp("s"))
    table = lancedb.connect("memory://").create_table(
        "timestamps", pa.table({"times": pa.array([None], dtype)})
    )
    values = np.ma.array(
        np.array(["2000-01-01", "12000-01-02"], dtype="datetime64[D]"),
        mask=[True, False],
    )
    table.update(values={"times": values})

    stored = table.to_arrow()["times"].chunk(0).values
    assert stored.cast(pa.int64()).to_pylist() == [None, 316516291200]


@pytest.mark.parametrize(
    "dtype,shape,integer_type,ticks_per_day",
    [
        (pa.list_(pa.date32()), (4,), pa.int32(), 1),
        (pa.large_list(pa.date64()), (4,), pa.int64(), 86_400_000),
        (pa.list_(pa.date64(), 4), (4,), pa.int64(), 86_400_000),
        (pa.list_(pa.list_(pa.date32())), (2, 2), pa.int32(), 1),
    ],
)
def test_update_numpy_datetime_array_with_extended_dates(
    dtype, shape, integer_type, ticks_per_day
):
    table = lancedb.connect("memory://").create_table(
        "dates", pa.table({"days": pa.array([None], dtype)})
    )
    values = np.array(
        [
            "12000-01-02T14:02:05",
            "-0001-01-02T14:02:05",
            "1969-12-31T23:59:59",
            "NaT",
        ],
        dtype="datetime64[s]",
    )

    table.update(values={"days": values.reshape(shape)})

    stored = table.to_arrow()["days"].chunk(0).values
    if len(shape) == 2:
        stored = stored.values
    stored.validate(full=True)
    expected = values[:-1].astype("datetime64[D]").view(np.int64) * ticks_per_day
    assert stored.cast(integer_type).to_pylist() == [*expected.tolist(), None]
    if len(shape) == 1:
        date_type = f"Date{dtype.value_type.bit_width}"
        assert (
            table.count_rows(
                f"array_element(days, 3) = arrow_cast('1969-12-31', '{date_type}')"
            )
            == 1
        )


@pytest.mark.parametrize(
    "dtype,ticks_per_day,integer_type",
    [(pa.date32(), 1, pa.int32()), (pa.date64(), 86_400_000, pa.int64())],
)
@pytest.mark.parametrize(
    "value",
    [
        np.datetime64("12000-02", "M"),
        np.datetime64("-0001-01-02T14:02:05.124567", "us"),
    ],
)
def test_update_numpy_extended_calendar_date(dtype, ticks_per_day, integer_type, value):
    table = lancedb.connect("memory://").create_table(
        "dates", pa.table({"day": pa.array([None], dtype)})
    )

    table.update(values={"day": value})

    expected = int(value.astype("datetime64[D]").view(np.int64)) * ticks_per_day
    stored = table.to_arrow()["day"]
    stored.validate(full=True)
    assert stored.cast(integer_type)[0].as_py() == expected


@pytest.mark.parametrize(
    "dtype,integer_type,days",
    [
        (pa.date32(), pa.int32(), 2**31),
        (pa.date64(), pa.int64(), (2**63 - 1) // 86_400_000 + 1),
    ],
)
def test_update_numpy_calendar_date_rejects_overflow(dtype, integer_type, days):
    table = lancedb.connect("memory://").create_table(
        "dates", pa.table({"day": pa.array([0], dtype)})
    )

    with pytest.raises(ValueError, match="out of range for a SQL date"):
        table.update(values={"day": np.datetime64(days, "D")})

    assert table.to_arrow()["day"].cast(integer_type)[0].as_py() == 0


def test_update_extended_numpy_timestamp_preserves_string_column():
    table = lancedb.connect("memory://").create_table("strings", [{"ts": ""}])
    table.update(values={"ts": np.datetime64("12000-01-02T03:04:05", "s")})
    assert table.to_arrow()["ts"][0].as_py() == "12000-01-02T03:04:05.000000000Z"


def test_value_to_sql_keeps_nanoseconds(tmp_path):
    # Arrow scalars and pandas.Timedelta values can hold nanoseconds, which a
    # Python timedelta or time would round to microseconds.
    try:
        import pandas as pd
    except ImportError:
        pd = None
    if pd is not None:
        assert (
            value_to_sql(pd.Timedelta(1001, "ns"))
            == "arrow_cast(1001, 'Duration(Nanosecond)')"
        )
    assert value_to_sql(pa.scalar(None, pa.duration("ns"))) == "NULL"

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        pa.table(
            {
                "id": [1, 2],
                "duration": pa.array([0, 1001], pa.duration("ns")),
                "starts": pa.array([0, 34_200_000_000_250], pa.time64("ns")),
            }
        ),
    )
    source = table.to_arrow().sort_by("id")
    table.update(
        where="id = 1",
        values={"duration": source["duration"][1], "starts": source["starts"][1]},
    )
    updated = table.to_arrow().sort_by("id")
    assert updated["duration"].cast(pa.int64()).to_pylist() == [1001, 1001]
    assert updated["starts"].cast(pa.int64()).to_pylist() == [
        34_200_000_000_250,
        34_200_000_000_250,
    ]


@pytest.mark.parametrize(
    "time_type",
    [pa.time32("s"), pa.time32("ms"), pa.time64("us"), pa.time64("ns")],
    ids=str,
)
def test_filter_and_update_arrow_time_values_keep_their_type(tmp_path, time_type):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        pa.table(
            {
                "id": [1, 2],
                "at": pa.array([1, 2], time_type),
                "ats": pa.array([[1, 2], [3, None]], pa.list_(time_type)),
                "nested": pa.array([[[1]], [[2, None]]], pa.list_(pa.list_(time_type))),
            }
        ),
    )
    source = table.to_arrow().sort_by("id")
    for column in ["at", "ats", "nested"]:
        for row, value in enumerate(source[column]):
            assert table.count_rows(f"{column} = {value_to_sql(value)}") == 1
            assert table.search().where(f"{column} = {value_to_sql(value)}").to_arrow()[
                "id"
            ].to_pylist() == [row + 1]

    table.update(
        where="id = 1",
        values={column: source[column][1] for column in ["at", "ats", "nested"]},
    )
    updated = table.to_arrow().sort_by("id")
    for column in ["at", "ats", "nested"]:
        assert updated[column][0].equals(source[column][1])

    # In a Python list, an Arrow list is widened to nanoseconds like the
    # Python time next to it, so the two can form one array.
    table.update(where="id = 1", values={"nested": [source["ats"][0], [time(0, 0, 4)]]})
    first, second = table.to_arrow().sort_by("id")["nested"][0].values
    assert first.equals(source["ats"][0])
    assert second.equals(pa.scalar([time(0, 0, 4)], pa.list_(time_type)))


@pytest.mark.parametrize(
    "struct_type, arrow_value, python_value",
    [
        (pa.struct([("at", pa.time32("s"))]), {"at": 1}, {"at": time(0, 0, 2)}),
        (
            pa.struct([("at", pa.list_(pa.time64("us")))]),
            {"at": [1]},
            {"at": [time(0, 0, 2)]},
        ),
        (
            pa.struct([("in", pa.struct([("at", pa.time32("s"))]))]),
            {"in": {"at": 1}},
            {"in": {"at": time(0, 0, 2)}},
        ),
    ],
    ids=["time32", "time_list", "nested"],
)
def test_update_list_mixing_arrow_and_python_structs_with_times(
    tmp_path, struct_type, arrow_value, python_value
):
    table = lancedb.connect(tmp_path).create_table(
        "test", pa.table({"events": pa.array([None], pa.list_(struct_type))})
    )
    arrow_struct = pa.scalar(arrow_value, struct_type)
    table.update(values={"events": [arrow_struct, python_value]})
    assert table.to_arrow()["events"][0].as_py() == [
        arrow_struct.as_py(),
        python_value,
    ]


@pytest.mark.parametrize(
    "struct_type, arrow_value, python_value",
    [
        (pa.struct([("at", pa.time64("us"))]), {"at": 1}, {"at": time(0, 0, 2)}),
        (
            pa.struct([("in", pa.struct([("at", pa.time64("us"))]))]),
            {"in": {"at": 1}},
            {"in": {"at": time(0, 0, 2)}},
        ),
    ],
    ids=["time64_us", "nested"],
)
def test_list_of_structs_with_microsecond_times_keeps_the_unit(
    tmp_path, struct_type, arrow_value, python_value
):
    arrow_struct = pa.scalar(arrow_value, struct_type)
    table = lancedb.connect(tmp_path).create_table(
        "test", pa.table({"events": pa.array([[arrow_value]], pa.list_(struct_type))})
    )
    row_value = table.to_arrow()["events"][0]
    assert table.count_rows(f"events = {value_to_sql(row_value)}") == 1

    table.update(values={"events": [arrow_struct, python_value]})
    assert table.to_arrow()["events"][0].as_py() == [arrow_struct.as_py(), python_value]


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
def test_filter_list_struct_time_units(mem_db, unit):
    dtype = pa.time32(unit) if unit in ("s", "ms") else pa.time64(unit)
    event = pa.struct([("at", dtype), ("times", pa.list_(dtype))])
    events = pa.array([[{"at": 1, "times": [2, None]}, None]], pa.list_(event))
    table = mem_db.create_table("appointments", pa.table({"events": events}))
    stored = table.to_arrow()["events"][0]
    assert table.count_rows(f"events = {value_to_sql(stored)}") == 1


@pytest.mark.parametrize("nested", [False, True])
def test_update_mixed_struct_times(mem_db, nested):
    def event(at):
        return {"details": {"at": at}} if nested else {"at": at}

    dtype = pa.struct([("at", pa.time64("ns"))])
    if nested:
        dtype = pa.struct([("details", dtype)])
    table = mem_db.create_table(
        "appointments", pa.table({"events": pa.array([None], pa.list_(dtype))})
    )
    first = pa.scalar(event(123456789), dtype)
    table.update(values={"events": [first, event(time(0, 0, 2)), None]})
    assert table.to_arrow()["events"][0].equals(
        pa.scalar([event(123456789), event(2000000000), None], pa.list_(dtype))
    )


@pytest.mark.parametrize("unit", ["s", "ms"])
@pytest.mark.parametrize("container", ["list", "dict", "struct"])
def test_update_mixed_nested_struct_lists(mem_db, unit, container):
    events = pa.list_(pa.struct([("at", pa.time32(unit))]))
    dtype = events if container == "list" else pa.struct([("events", events)])
    table = mem_db.create_table(
        "appointments", pa.table({"days": pa.array([None], pa.list_(dtype))})
    )

    def day(second):
        values = [{"at": time(0, 0, second)}]
        return values if container == "list" else {"events": values}

    first = pa.scalar(day(1), dtype)
    if container == "dict":
        first = {"events": first["events"]}
    table.update(values={"days": [first, day(2)]})
    stored = table.to_arrow()["days"][0]
    assert stored.as_py() == [day(1), day(2)]
    assert table.count_rows(f"days = {value_to_sql(stored)}") == 1


@pytest.mark.parametrize("unit", ["s", "ms"])
@pytest.mark.parametrize("encoding", ["plain", "dictionary", "run_end"])
def test_filter_arrow_struct_in_python_dict(mem_db, unit, encoding):
    event = pa.struct([("at", pa.time32(unit))])
    dtype = pa.list_(pa.struct([("inner", event)]))
    values = pa.array([{"at": 1}], event)
    events = pa.array([[{"inner": {"at": 1}}]], dtype)
    table = mem_db.create_table("appointments", pa.table({"events": events}))
    if encoding == "dictionary":
        values = pa.DictionaryArray.from_arrays(pa.array([0], pa.int8()), values)
    elif encoding == "run_end":
        values = pa.Array.from_buffers(
            pa.run_end_encoded(pa.int32(), event),
            1,
            [None],
            children=[pa.array([1], pa.int32()), values],
        )
    literal = {"inner": values[0]}
    for sequence in ([literal], (literal,)):
        assert table.count_rows(f"events = {value_to_sql(sequence)}") == 1


def test_filter_mixed_struct_times_with_python_time(mem_db):
    first = pa.scalar({"at": 1}, pa.struct([("at", pa.time32("s"))]))
    second = {"at": time(0, 0, 2)}
    events = pa.array([[first.as_py(), second]])
    table = mem_db.create_table("appointments", pa.table({"events": events}))
    assert table.count_rows(f"events = {value_to_sql([first, second])}") == 1


@pytest.mark.parametrize("empty", [None, []])
def test_filter_struct_times_ignores_untyped_values(mem_db, empty):
    event = pa.struct([("at", pa.time32("s")), ("times", pa.list_(pa.time32("s")))])
    rows = [{"at": 1, "times": [1]}, {"at": None, "times": empty}]
    events = pa.array([rows], pa.list_(event))
    table = mem_db.create_table("appointments", pa.table({"events": events}))
    literal = [
        events[0].values[0],
        {
            "at": pa.scalar(None, pa.time64("us")),
            "times": pa.scalar(empty, pa.list_(pa.time64("us"))),
        },
    ]
    assert table.count_rows(f"events = {value_to_sql(literal)}") == 1


@pytest.mark.parametrize(
    "times",
    [
        pa.list_(pa.time64("us")),
        pa.large_list(pa.time32("s")),
        pa.list_(pa.time32("ms"), 1),
    ],
    ids=["list", "large_list", "fixed_size_list"],
)
def test_update_nested_time_list_in_struct(mem_db, times):
    event = pa.struct([("ats", pa.list_(times))])
    table = mem_db.create_table(
        "appointments", pa.table({"events": pa.array([None], pa.list_(event))})
    )
    first = pa.scalar([1], times)
    second = pa.scalar({"ats": [[2]]}, event)
    table.update(values={"events": [{"ats": [first]}, second]})
    assert table.to_arrow()["events"][0].as_py() == [
        {"ats": [first.as_py()]},
        second.as_py(),
    ]


@pytest.mark.parametrize("wrapper", ["enum", "array", "model"])
def test_filter_wrapped_microsecond_times(mem_db, wrapper):
    from enum import Enum

    from pydantic import RootModel

    class Start(Enum):
        AT = time(0, 0, 2, 123456)

    at = Start.AT.value
    wrapped = {
        "enum": Start.AT,
        "array": np.array(at, dtype=object),
        "model": RootModel[time](at),
    }[wrapper]
    times = pa.array([[at]], pa.list_(pa.time64("us")))
    table = mem_db.create_table("appointments", pa.table({"ats": times}))
    assert table.count_rows(f"ats = {value_to_sql([wrapped])}") == 1
    table.update(values={"ats": [wrapped, time(0, 0, 3)]})
    assert table.to_arrow()["ats"][0].as_py() == [at, time(0, 0, 3)]


@pytest.mark.parametrize(
    "times",
    [
        pa.list_(pa.time64("us")),
        pa.large_list(pa.time32("ms")),
        pa.list_(pa.time32("s"), 1),
    ],
    ids=["list", "large_list", "fixed_size_list"],
)
def test_wrapped_arrow_time_lists(mem_db, times):
    from enum import Enum

    from pydantic import RootModel

    class Starts(Enum):
        ATS = pa.scalar([1], times)

    array = np.empty((), dtype=object)
    array[()] = Starts.ATS.value
    nested = pa.list_(pa.list_(times.value_type))
    event = pa.struct([("ats", nested)])
    events = pa.array([[{"ats": [[2]]}, {"ats": [[1]]}]], pa.list_(event))
    table = mem_db.create_table(
        "appointments",
        pa.table(
            {"ats": pa.array([[[1]]], nested), "events": pa.array([None], events.type)}
        ),
    )
    for wrapped in (Starts.ATS, array, RootModel[object](Starts.ATS.value)):
        assert table.count_rows(f"ats = {value_to_sql([wrapped])}") == 1
        table.update(values={"events": [events[0].values[0], {"ats": [wrapped]}]})
        assert table.to_arrow()["events"][0].equals(events[0])


def test_filter_wrapped_times_with_mixed_sibling(mem_db):
    ats = pa.list_(pa.time64("us"))
    event = pa.struct([("start", pa.time64("us")), ("ats", ats)])
    events = pa.array(
        [[{"start": 1_000_000, "ats": [1]}, {"start": 2_000_000, "ats": [2]}]],
        pa.list_(event),
    )
    table = mem_db.create_table("appointments", pa.table({"events": events}))
    first = pa.scalar(
        {"start": 1, "ats": [1]}, pa.struct([("start", pa.time32("s")), ("ats", ats)])
    )
    second = {"start": time(0, 0, 2), "ats": [np.array(time(microsecond=2))]}
    assert table.count_rows(f"events = {value_to_sql([first, second])}") == 1


@pytest.mark.parametrize("wrapper", ["model", "enum", "set", "frozenset", "array"])
def test_update_struct_times_in_wrappers(mem_db, wrapper):
    from enum import Enum

    from pydantic import BaseModel

    class Event(BaseModel):
        at: time

    class Start(Enum):
        AT = time(0, 0, 2)

    at = Start.AT.value
    values = {
        "model": Event(at=at),
        "enum": {"at": Start.AT},
        "set": {"at": {at}},
        "frozenset": {"at": frozenset([at])},
        "array": {"at": np.array([at], dtype=object)},
    }
    is_list = wrapper in ("set", "frozenset", "array")
    dtype = pa.time32("s")
    event = pa.struct([("at", pa.list_(dtype) if is_list else dtype)])
    table = mem_db.create_table(
        "appointments", pa.table({"events": pa.array([None], pa.list_(event))})
    )
    first = pa.scalar({"at": [1] if is_list else 1}, event)
    table.update(values={"events": [first, values[wrapper]]})
    assert table.to_arrow()["events"][0].as_py() == [
        first.as_py(),
        {"at": [at] if is_list else at},
    ]


def test_filter_only_widens_mixed_struct_times(mem_db):
    event = pa.struct([("start", pa.time32("s")), ("end", pa.time64("ns"))])
    events = pa.array(
        [[{"start": 1, "end": 42}, {"start": 2, "end": 3000000000}]],
        pa.list_(event),
    )
    table = mem_db.create_table("appointments", pa.table({"events": events}))
    values = [
        events[0].values[0],
        {"start": pa.scalar(2, pa.time32("s")), "end": time(0, 0, 3)},
    ]
    assert table.count_rows(f"events = {value_to_sql(values)}") == 1


def test_filter_mixed_struct_times_preserves_sibling_units(mem_db):
    event = pa.struct([("start", pa.time64("us")), ("end", pa.time64("ns"))])
    events = pa.array([[{"start": 1, "end": 42}]], pa.list_(event))
    table = mem_db.create_table("appointments", pa.table({"events": events}))
    values = list(table.to_arrow()["events"][0].values)
    assert table.count_rows(f"events = {value_to_sql(values)}") == 1


def test_update_list_mixing_dictionary_encoded_arrow_struct_and_python_dict(
    tmp_path,
):
    times = pa.DictionaryArray.from_arrays(
        pa.array([0], pa.int8()), pa.array([1], pa.time32("s"))
    )
    arrow_struct = pa.StructArray.from_arrays([times], names=["at"])[0]
    table = lancedb.connect(tmp_path).create_table(
        "test",
        pa.table(
            {"events": pa.array([None], pa.list_(pa.struct([("at", pa.time32("s"))])))}
        ),
    )
    table.update(values={"events": [arrow_struct, {"at": time(0, 0, 2)}]})
    assert table.to_arrow()["events"][0].as_py() == [
        {"at": time(0, 0, 1)},
        {"at": time(0, 0, 2)},
    ]


def test_update_arrow_nanosecond_timestamps_without_pandas():
    # Arrow checks for pandas once per process.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            dedent("""
                import sys
                from importlib.abc import MetaPathFinder

                class NoPandas(MetaPathFinder):
                    def find_spec(self, fullname, path=None, target=None):
                        if fullname == "pandas":
                            raise ModuleNotFoundError(fullname)

                sys.meta_path.insert(0, NoPandas())
                import lancedb
                import pyarrow as pa

                ns = 1_700_000_000_123_456_789
                db = lancedb.connect("memory://")
                for i, zone in enumerate([None, "America/New_York"]):
                    dtype = pa.timestamp("ns", zone)
                    table = db.create_table(
                        f"timestamps_{i}",
                        pa.table({"id": [1, 2], "ts": pa.array([0, 0], type=dtype)}),
                    )
                    table.update(where="id = 1", values={"ts": pa.scalar(ns, dtype)})
                    table.update(where="id = 2", values={"ts": pa.scalar(None, dtype)})
                    values = table.to_arrow().sort_by("id")["ts"].cast(pa.int64())
                    assert values.to_pylist() == [ns, None]
                """),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_update_dictionary_time_keeps_nanoseconds(tmp_path):
    time_type = pa.time64("ns")
    nanoseconds = 34_200_000_000_250
    values = pa.DictionaryArray.from_arrays(
        [0, None], pa.array([nanoseconds], type=time_type)
    )
    table = lancedb.connect(tmp_path).create_table(
        "times",
        pa.table({"id": [1, 2], "starts": pa.array([0, 0], type=time_type)}),
    )

    table.update(where="id = 1", values={"starts": values[0]})
    table.update(where="id = 2", values={"starts": values[1]})

    updated = table.to_arrow().sort_by("id")
    assert updated["starts"].cast(pa.int64()).to_pylist() == [nanoseconds, None]


def test_update_run_end_encoded_time_keeps_nanoseconds(tmp_path):
    time_type = pa.time64("ns")
    values = pc.run_end_encode(pa.array([1001, 1001, None], type=time_type))
    assert value_to_sql(values[0]) == "arrow_cast(1001, 'Time64(Nanosecond)')"
    assert value_to_sql(values[2]) == "NULL"
    table = lancedb.connect(tmp_path).create_table(
        "times", pa.table({"id": [1, 2], "starts": pa.array([0, 0], type=time_type)})
    )

    table.update(where="id = 1", values={"starts": values[0]})
    table.update(where="id = 2", values={"starts": values[2]})

    updated = table.to_arrow().sort_by("id")
    assert updated["starts"].cast(pa.int64()).to_pylist() == [1001, None]


def test_value_to_sql_keeps_duration_units():
    for unit, sql_unit in [("s", "Second"), ("ms", "Millisecond")]:
        assert (
            value_to_sql(pa.scalar(1500, pa.duration(unit)))
            == f"arrow_cast(1500, 'Duration({sql_unit})')"
        )


def test_value_to_sql_rejects_time_with_timezone():
    with pytest.raises(ValueError, match="time values with a timezone"):
        value_to_sql(time(9, 30, tzinfo=timezone.utc))


def test_value_to_sql_dict():
    # Simple flat struct
    assert value_to_sql({"a": 1, "b": "hello"}) == "named_struct('a', 1, 'b', 'hello')"

    # Nested struct
    assert (
        value_to_sql({"outer": {"inner": 1}})
        == "named_struct('outer', named_struct('inner', 1))"
    )

    # List inside struct
    assert value_to_sql({"a": [1, 2]}) == "named_struct('a', [1, 2])"

    # Mixed types
    assert (
        value_to_sql({"name": "test", "count": 42, "rate": 3.14, "active": True})
        == "named_struct('name', 'test', 'count', 42, 'rate', 3.14, 'active', TRUE)"
    )

    # Null value inside struct
    assert value_to_sql({"a": None}) == "named_struct('a', NULL)"

    # Empty dict
    assert value_to_sql({}) == "named_struct()"


def test_value_to_sql_dict_key_escaping():
    # Struct field names that contain a single quote must be escaped (doubled)
    # the same way string values are, otherwise value_to_sql emits invalid SQL
    # such as named_struct('it's', 1).
    assert value_to_sql({"it's": 1}) == "named_struct('it''s', 1)"
    assert (
        value_to_sql({"o'brien": "d'angelo"}) == "named_struct('o''brien', 'd''angelo')"
    )
    # Escaping also applies to keys of nested structs.
    assert (
        value_to_sql({"outer": {"in'r": 1}})
        == "named_struct('outer', named_struct('in''r', 1))"
    )


def test_value_to_sql_numpy_scalars():
    # numpy scalars (e.g. pulled from an ndarray or a pandas column) must
    # convert the same way as their native Python counterparts. np.float64
    # already worked by virtue of subclassing float, but the integer / bool
    # / float32 scalars previously raised NotImplementedError.
    import numpy as np

    assert value_to_sql(np.int32(5)) == "5"
    assert value_to_sql(np.int64(5)) == "5"
    assert value_to_sql(np.float32(1.5)) == "1.5"
    assert value_to_sql(np.float64(1.5)) == "1.5"
    assert value_to_sql(np.bool_(True)) == "TRUE"
    assert value_to_sql(np.bool_(False)) == "FALSE"


def test_value_to_sql_nan_and_infinity(tmp_path):
    # str(float("nan")) is "nan", which SQL reads as a column named nan, so
    # table.update(values={"x": float("nan")}) failed with "No field named nan".
    import math

    import numpy as np

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        pa.table(
            {
                "id": [1, 2, 3, 4],
                "f64": [1.0, 2.0, 3.0, 4.0],
                "f32": pa.array([1.0, 2.0, 3.0, 4.0], pa.float32()),
            }
        ),
    )
    table.update(where="id = 1", values={"f64": float("nan"), "f32": np.nan})
    table.update(where="id = 2", values={"f64": math.inf, "f32": np.float32("inf")})
    table.update(where="id = 3", values={"f64": -math.inf, "f32": -math.inf})

    rows = {row["id"]: row for row in table.to_arrow().to_pylist()}
    assert math.isnan(rows[1]["f64"]) and math.isnan(rows[1]["f32"])
    assert rows[2]["f64"] == math.inf and rows[2]["f32"] == math.inf
    assert rows[3]["f64"] == -math.inf and rows[3]["f32"] == -math.inf
    assert rows[4]["f64"] == 4.0 and rows[4]["f32"] == 4.0


def test_value_to_sql_integer_list_above_int64_max():
    big = 2**64 - 1
    # In range of int64, the literal syntax is kept.
    assert value_to_sql([0, 2**63 - 1, None]) == "[0, 9223372036854775807, NULL]"
    assert value_to_sql([-1, 2**63]) == "[-1, 9223372036854775808]"
    assert value_to_sql([1, 2**64]) == "[1, 18446744073709551616]"
    # A value above it makes every element UInt64, so the array has one type.
    assert value_to_sql([0, big, None]) == (
        "make_array(arrow_cast(0, 'UInt64'), "
        f"arrow_cast({big}, 'UInt64'), arrow_cast(NULL, 'UInt64'))"
    )


def test_value_to_sql_list_of_non_literals(tmp_path):
    # Lists of plain literals keep the [...] array literal syntax.
    assert value_to_sql([1, -2.5, "a", None]) == "[1, -2.5, 'a', NULL]"
    assert value_to_sql([]) == "[]"
    # Lance only accepts literal values inside [...], so a list containing
    # NaN, infinity, times, durations, structs or other lists must be built
    # with make_array instead.
    assert value_to_sql([float("nan"), 1.0]) == (
        "make_array(CAST('NaN' AS DOUBLE), 1.0)"
    )
    assert value_to_sql([[1], [2, 3]]) == "make_array([1], [2, 3])"
    assert value_to_sql([{"a": 1}]) == "make_array(named_struct('a', 1))"

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test",
        pa.table(
            {
                "id": [1, 2],
                "floats": pa.array([[0.0], [0.0]], pa.list_(pa.float64())),
                "vec": pa.array([[0.0, 0.0], [0.0, 0.0]], pa.list_(pa.float32(), 2)),
                "nested": pa.array([[[0]], [[0]]], pa.list_(pa.list_(pa.int64()))),
                "structs": pa.array(
                    [[{"a": 0}], [{"a": 0}]], pa.list_(pa.struct([("a", pa.int64())]))
                ),
                "times": pa.array([[time(0)], [time(0)]], pa.list_(pa.time64("us"))),
                "durations": pa.array(
                    [[timedelta(0)], [timedelta(0)]], pa.list_(pa.duration("us"))
                ),
            }
        ),
    )
    table.update(
        where="id = 1",
        values={
            "floats": [float("nan"), math.inf, -math.inf, 1.5],
            "vec": np.array([np.nan, 2.0], dtype=np.float32),
            "nested": [[1], [2, 3]],
            "structs": [{"a": 1}, {"a": 2}],
            "times": [time(9, 30), time(10, 45, 0, 250)],
            "durations": [timedelta(seconds=1), timedelta(minutes=-2)],
        },
    )
    rows = {row["id"]: row for row in table.to_arrow().to_pylist()}
    floats = rows[1]["floats"]
    assert math.isnan(floats[0]) and floats[1:] == [math.inf, -math.inf, 1.5]
    assert math.isnan(rows[1]["vec"][0]) and rows[1]["vec"][1] == 2.0
    assert rows[1]["nested"] == [[1], [2, 3]]
    assert rows[1]["structs"] == [{"a": 1}, {"a": 2}]
    assert rows[1]["times"] == [time(9, 30), time(10, 45, 0, 250)]
    assert rows[1]["durations"] == [timedelta(seconds=1), timedelta(minutes=-2)]
    assert rows[2]["nested"] == [[0]] and rows[2]["floats"] == [0.0]


@pytest.mark.parametrize("nested", [False, True])
def test_update_list_with_mixed_time_precision(nested):
    encoded = pc.run_end_encode(pa.array([3_723_456_789_001], pa.time64("ns")))[0]
    values = [time(1, 2, 3, 456789), pa.scalar(1, pa.time32("s")), encoded, None]
    expected = [3_723_456_789_000, 1_000_000_000, 3_723_456_789_001, None]
    dtype = pa.list_(pa.time64("ns"))
    if nested:
        values = [values[:2], values[2:]]
        expected = [expected[:2], expected[2:]]
        dtype = pa.list_(dtype)

    table = lancedb.connect("memory://").create_table(
        "times", pa.table({"times": pa.array([None], dtype)})
    )
    table.update(values={"times": values})
    actual = table.to_arrow()["times"][0].values
    if nested:
        assert [row.values.cast(pa.int64()).to_pylist() for row in actual] == expected
    else:
        assert actual.cast(pa.int64()).to_pylist() == expected


def test_value_to_sql_arrow_list_keeps_nanoseconds(tmp_path):
    # Copying a stored list must not round its time64[ns] / duration[ns]
    # children to the microseconds of Python time / timedelta.
    times = pa.time64("ns")
    durations = pa.duration("ns")
    table = lancedb.connect(tmp_path).create_table(
        "t",
        pa.table(
            {
                "id": [1, 2],
                "list": pa.array([[0], [1001]], pa.list_(times)),
                "large": pa.array([[0], [1001]], pa.large_list(times)),
                "fixed": pa.array([[0], [1001]], pa.list_(times, 1)),
                "nested": pa.array([[[0]], [[1001]]], pa.list_(pa.list_(times))),
                "structs": pa.array(
                    [[{"t": 0, "d": 0}], [{"t": 1001, "d": -1001}]],
                    pa.list_(pa.struct([("t", times), ("d", durations)])),
                ),
            }
        ),
    )
    source = table.to_arrow().sort_by("id")
    columns = ["list", "large", "fixed", "nested", "structs"]
    table.update(where="id = 1", values={c: source[c][1] for c in columns})

    result = table.to_arrow().sort_by("id")
    for c in columns:
        assert result[c][0] == result[c][1], c


def test_value_to_sql_enum_members(tmp_path):
    # str() of an int- or float-valued Enum member is its name, which SQL reads
    # as a field access, and a plain Enum member raised NotImplementedError.
    import enum

    class Priority(int, enum.Enum):
        LOW = 1
        HIGH = 2

    class Weight(float, enum.Enum):
        HALF = 0.5

    class Color(enum.Enum):
        RED = "red"

    assert value_to_sql(Priority.HIGH) == "2"
    assert value_to_sql(Weight.HALF) == "0.5"
    assert value_to_sql(Color.RED) == "'red'"

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "test", pa.table({"id": [1], "p": [1], "w": [1.0], "c": ["blue"]})
    )
    table.update(values={"p": Priority.HIGH, "w": Weight.HALF, "c": Color.RED})
    assert table.to_arrow().to_pylist() == [{"id": 1, "p": 2, "w": 0.5, "c": "red"}]


def test_append_vector_columns():
    registry = EmbeddingFunctionRegistry.get_instance()
    registry.register("test")(MockTextEmbeddingFunction)
    conf = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="vector",
        function=MockTextEmbeddingFunction.create(),
    )
    metadata = registry.get_table_metadata([conf])

    schema = pa.schema(
        {
            "text": pa.string(),
            "vector": pa.list_(pa.float64(), 10),
        }
    )
    data = pa.table(
        {
            "text": ["hello"],
            "vector": [None],  # Replaces null
        },
        schema=schema,
    )
    output = _append_vector_columns(
        data.to_reader(),
        schema,  # metadata passed separate from schema
        metadata=metadata,
    ).read_all()
    assert output.schema == schema
    assert output["vector"].null_count == 0

    # Adds if missing
    data = pa.table({"text": ["hello"]})
    output = _append_vector_columns(
        data.to_reader(),
        schema.with_metadata(metadata),
    ).read_all()
    assert output.schema == schema
    assert output["vector"].null_count == 0

    # doesn't embed if already there
    data = pa.table(
        {
            "text": ["hello"],
            "vector": [[42.0] * 10],
        },
        schema=schema,
    )
    output = _append_vector_columns(
        data.to_reader(),
        schema.with_metadata(metadata),
    ).read_all()
    assert output == data  # No change

    # No provided schema
    data = pa.table(
        {
            "text": ["hello"],
        }
    )
    output = _append_vector_columns(
        data.to_reader(),
        metadata=metadata,
    ).read_all()
    expected_schema = pa.schema(
        {
            "text": pa.string(),
            "vector": pa.list_(pa.float32(), 10),
        }
    )
    assert output.schema == expected_schema
    assert output["vector"].null_count == 0


@pytest.fixture
def generated_vector_schema(monkeypatch):
    def make_schema(vector_type, embeddings):
        monkeypatch.setattr(MockTextEmbeddingFunction, "ndims", lambda self: 3)
        monkeypatch.setattr(
            MockTextEmbeddingFunction,
            "compute_source_embeddings",
            lambda self, source: embeddings,
        )
        config = EmbeddingFunctionConfig(
            source_column="text",
            vector_column="vector",
            function=MockTextEmbeddingFunction.create(),
        )
        metadata = EmbeddingFunctionRegistry.get_instance().get_table_metadata([config])
        return pa.schema(
            {"text": pa.string(), "vector": vector_type}, metadata=metadata
        )

    return make_schema


@pytest.mark.parametrize(
    "input_type", [pa.list_(pa.int64()), pa.list_(pa.uint8(), 3)], ids=str
)
@pytest.mark.parametrize("operation", ["create", "append"])
def test_generated_embeddings_keep_fractions_in_integer_batches(
    mem_db, generated_vector_schema, input_type: pa.DataType, operation: str
) -> None:
    embedding = [0.25, -0.5, 0.75]
    schema = generated_vector_schema(pa.list_(pa.float32(), 3), [embedding])
    rows = pa.table(
        {
            "text": ["manual", "new"],
            "vector": pa.array([[1, 0, 0], None], type=input_type),
        }
    )
    # The second batch has only null vectors but retains the first batch's type.
    reader = rows.to_reader(max_chunksize=1)
    if operation == "create":
        table = mem_db.create_table("docs", reader, schema=schema)
    else:
        table = mem_db.create_table("docs", schema=schema)
        table.add(reader)

    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 0.0, 0.0], embedding]


@pytest.mark.parametrize(
    ("vector_type", "input_type", "rows_data", "slice_args", "expected"),
    [
        (
            pa.list_(pa.float32(), 3),
            pa.list_(pa.int64(), 3),
            [[16777217, 0, 0], [1, 0, 0]],
            (1,),
            [[1.0, 0.0, 0.0]],
        ),
        (
            pa.list_(pa.float32(), 3),
            pa.list_(pa.int64(), 3),
            [[1, 0, 0], [16777217, 0, 0]],
            (0, 1),
            [[1.0, 0.0, 0.0]],
        ),
        (
            pa.list_(pa.float32(), 3),
            pa.list_(pa.int64()),
            [[16777217, 0, 0], [1, 0, 0]],
            (1,),
            [[1.0, 0.0, 0.0]],
        ),
        (
            pa.list_(pa.list_(pa.float32(), 3)),
            pa.list_(pa.list_(pa.int64(), 3)),
            [[[16777217, 0, 0]], [[1, 0, 0]]],
            (1,),
            [[[1.0, 0.0, 0.0]]],
        ),
    ],
    ids=["fsl_head_slice", "fsl_tail_slice", "list_head_slice", "multivector_slice"],
)
def test_append_vector_columns_casts_only_logical_slice(
    generated_vector_schema,
    vector_type: pa.DataType,
    input_type: pa.DataType,
    rows_data: list,
    slice_args: tuple[int, ...],
    expected: list,
) -> None:
    schema = generated_vector_schema(vector_type, [[0.25, -0.5, 0.75]])
    table = pa.table(
        {
            "text": ["a", "b"],
            "vector": pa.array(rows_data, type=input_type),
        }
    ).slice(*slice_args)

    output = _append_vector_columns(table.to_reader(), schema).read_all()

    assert output["vector"].to_pylist() == expected


def test_append_vector_columns_ignores_masked_null_out_of_range_ints(
    generated_vector_schema,
) -> None:
    schema = generated_vector_schema(pa.list_(pa.float32(), 3), [[0.25, -0.5, 0.75]])
    vectors = pa.FixedSizeListArray.from_arrays(
        pa.array([16777217, 0, 0, 1, 0, 0], type=pa.int64()),
        3,
        mask=pa.array([True, False]),
    )
    table = pa.table({"text": ["null_row", "valid_row"], "vector": vectors})

    output = _append_vector_columns(table.to_reader(), schema).read_all()

    assert output["vector"].to_pylist() == [[0.25, -0.5, 0.75], [1.0, 0.0, 0.0]]


@pytest.mark.parametrize(
    ("vector_type", "input_type", "rows_data"),
    [
        (
            pa.list_(pa.float32(), 3),
            pa.list_(pa.int64(), 3),
            [[1, 0, 0], [16777217, 0, 0]],
        ),
        (
            pa.list_(pa.float32(), 3),
            pa.list_(pa.int64()),
            [[1, 0, 0], [16777217, 0, 0]],
        ),
        (
            pa.list_(pa.list_(pa.float32(), 3)),
            pa.list_(pa.list_(pa.int64(), 3)),
            [[[1, 0, 0]], [[16777217, 0, 0]]],
        ),
    ],
    ids=["fsl", "list", "multivector"],
)
def test_append_vector_columns_rejects_selected_out_of_range_ints(
    generated_vector_schema,
    vector_type: pa.DataType,
    input_type: pa.DataType,
    rows_data: list,
) -> None:
    schema = generated_vector_schema(vector_type, [[0.25, -0.5, 0.75]])
    table = pa.table(
        {
            "text": ["ok", "overflow"],
            "vector": pa.array(rows_data, type=input_type),
        }
    ).slice(1)

    with pytest.raises(pa.ArrowInvalid):
        _append_vector_columns(table.to_reader(), schema).read_all()


def test_sliced_integer_vector_batches_end_to_end(
    mem_db, generated_vector_schema
) -> None:
    embedding = [0.25, -0.5, 0.75]
    schema = generated_vector_schema(pa.list_(pa.float32(), 3), [embedding])
    rows = pa.table(
        {
            "text": ["dropped", "manual", "new"],
            "vector": pa.array(
                [[16777217, 0, 0], [1, 0, 0], None], type=pa.list_(pa.int64(), 3)
            ),
        }
    ).slice(1)

    table = mem_db.create_table("docs", rows.to_reader(max_chunksize=1), schema=schema)

    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 0.0, 0.0], embedding]


@pytest.mark.parametrize("slice_offset", [0, 500], ids=["head_zero", "mid_slice"])
def test_append_vector_columns_bounds_converted_child_buffer(
    generated_vector_schema, slice_offset: int
) -> None:
    n, d, batch_size = 2000, 16, 10
    schema = generated_vector_schema(pa.list_(pa.float32(), d), [[0.5] * d])
    vectors = pa.FixedSizeListArray.from_arrays(
        pa.array(np.ones(n * d, dtype=np.int64)), d
    )
    sliced = pa.table({"text": ["provided"] * n, "vector": vectors}).slice(
        slice_offset, batch_size
    )

    output = _append_vector_columns(sliced.to_reader(), schema).read_next_batch()[
        "vector"
    ]

    assert len(output) == batch_size
    assert len(output.values) == batch_size * d
    assert output.values.buffers()[1].size == batch_size * d * 4


def test_append_vector_columns_bounds_multivector_child_buffer(
    generated_vector_schema,
) -> None:
    n, tokens_per_row, d, batch_size = 1000, 2, 8, 10
    schema = generated_vector_schema(pa.list_(pa.list_(pa.float32(), d)), [[[0.5] * d]])
    inner = pa.FixedSizeListArray.from_arrays(
        pa.array(np.ones(n * tokens_per_row * d, dtype=np.int64)), d
    )
    offsets = pa.array(
        np.arange(0, n * tokens_per_row + 1, tokens_per_row, dtype=np.int32)
    )
    vectors = pa.ListArray.from_arrays(offsets, inner)
    sliced = pa.table({"text": ["provided"] * n, "vector": vectors}).slice(
        250, batch_size
    )

    output = _append_vector_columns(sliced.to_reader(), schema).read_next_batch()[
        "vector"
    ]

    assert len(output) == batch_size
    assert len(output.values) == batch_size * tokens_per_row
    assert output.values.values.buffers()[1].size == batch_size * tokens_per_row * d * 4


@pytest.mark.parametrize("outer_list", [pa.list_, pa.large_list])
@pytest.mark.parametrize("existing_column", [False, True])
def test_append_generated_multivectors(
    generated_vector_schema, outer_list, existing_column
):
    tokens = [[1.0, 2.0, 3.0], [4.0, 5.0, 6.0], [7.0, 8.0, 9.0], [10.0, 11.0, 12.0]]
    embeddings = [
        tokens[:1],
        tokens[:3],
        None,
        [],
        [np.array(token, dtype=np.float32) for token in tokens],
        np.array(tokens[2:], dtype=np.float32),
        np.empty((0, 3), dtype=np.float32),
    ]
    vector_type = outer_list(pa.list_(pa.float32(), 3))
    schema = generated_vector_schema(vector_type, embeddings)
    data = pa.table({"text": [str(i) for i in range(len(embeddings))]})
    if existing_column:
        data = data.append_column("vector", pa.nulls(len(embeddings), type=vector_type))

    output = _sanitize_data(
        data, target_schema=schema, on_bad_vectors="error"
    ).read_all()

    assert output.schema.field("vector").type == vector_type
    assert output["text"].equals(data["text"])
    assert output["vector"].to_pylist() == [
        tokens[:1],
        tokens[:3],
        None,
        [],
        tokens,
        tokens[2:],
        [],
    ]


@pytest.mark.parametrize("outer_list", [pa.list_, pa.large_list])
def test_append_generated_multivectors_with_bad_shapes(
    generated_vector_schema, outer_list
):
    token = [1.0, 2.0, 3.0]
    embeddings = [
        [token, [1.0], token],
        [[1.0, 2.0, 3.0, 4.0]],
        [token, None, token],
        token,
        np.array(token, dtype=np.float32),
        np.ones((2, 3, 1), dtype=np.float32),
        [np.ones((3, 1), dtype=np.float32)],
        np.empty((0, 2), dtype=np.float32),
        [token],
    ]
    schema = generated_vector_schema(outer_list(pa.list_(pa.float32(), 3)), embeddings)
    data = pa.table({"text": [str(i) for i in range(len(embeddings))]})

    output = _sanitize_data(
        data, target_schema=schema, on_bad_vectors="error"
    ).read_all()

    assert output["text"].equals(data["text"])
    assert output["vector"].to_pylist() == [None] * (len(embeddings) - 1) + [[token]]


@pytest.mark.parametrize(
    ("vector_type", "invalid_vector"),
    [
        (pa.list_(pa.float32(), 3), [None] * 3),
        (pa.list_(pa.uint8(), 3), None),
        (pa.list_(pa.int32(), 3), None),
        (pa.list_(pa.float32()), [None] * 3),
    ],
)
def test_append_generated_single_vectors(
    generated_vector_schema, vector_type, invalid_vector
):
    schema = generated_vector_schema(vector_type, [[1, 2, 3], [1, 2], None])
    data = pa.table({"text": ["valid", "wrong width", "missing"]})

    output = _append_vector_columns(data.to_reader(), schema).read_all()

    assert output.schema.field("vector").type == vector_type
    assert output["vector"].to_pylist() == [[1, 2, 3], invalid_vector, invalid_vector]


@pytest.mark.parametrize("on_bad_vectors", ["error", "drop", "fill", "null"])
def test_handle_bad_vectors_jagged(on_bad_vectors):
    vector = pa.array(
        [[1.0, 2.0], [3.0], [4.0, 5.0], [6.0, 7.0, 8.0], [None, 9.0], None]
    )
    schema = pa.schema({"vector": pa.list_(pa.float64())})
    data = pa.table({"vector": vector}, schema=schema)

    if on_bad_vectors == "error":
        with pytest.raises(ValueError) as e:
            output = _handle_bad_vectors(
                data.to_reader(),
                on_bad_vectors=on_bad_vectors,
            ).read_all()
        output = exception_output(e)
        assert output == (
            "ValueError: Vector column 'vector' has variable length vectors. Set "
            "on_bad_vectors='drop' to remove them, set on_bad_vectors='fill' "
            "and fill_value=<value> to replace them, or set on_bad_vectors='null' "
            "to replace them with null."
        )
        return
    else:
        output = _handle_bad_vectors(
            data.to_reader(),
            on_bad_vectors=on_bad_vectors,
            fill_value=42.0,
        ).read_all()

    if on_bad_vectors == "drop":
        expected = pa.array([[1.0, 2.0], [4.0, 5.0]])
    elif on_bad_vectors == "fill":
        expected = pa.array(
            [
                [1.0, 2.0],
                [3.0, 42.0],
                [4.0, 5.0],
                [6.0, 7.0],
                [42.0, 9.0],
                [42.0, 42.0],
            ]
        )
    elif on_bad_vectors == "null":
        expected = pa.array([[1.0, 2.0], None, [4.0, 5.0], None, None, None])

    assert output["vector"].combine_chunks() == expected


@pytest.mark.parametrize(
    ("vector_type", "vectors", "expected"),
    [
        (
            pa.list_(pa.float64()),
            [[1.0, float("nan")], [2.0], None, [None, 3.0], [4.0, 5.0, 6.0]],
            [[1.0, 42.0], [2.0, 42.0], [42.0, 42.0], [42.0, 3.0], [4.0, 5.0]],
        ),
        (
            pa.large_list(pa.float64()),
            [[1.0, float("nan")], [2.0], None, [None, 3.0], [4.0, 5.0, 6.0]],
            [[1.0, 42.0], [2.0, 42.0], [42.0, 42.0], [42.0, 3.0], [4.0, 5.0]],
        ),
        (
            pa.list_(pa.float64(), 2),
            [[1.0, float("nan")], None, [None, 3.0]],
            [[1.0, 42.0], [42.0, 42.0], [42.0, 3.0]],
        ),
    ],
)
def test_fill_bad_vector_values_arrow_types(vector_type, vectors, expected):
    arr = pa.array([[0.0, 0.0], *vectors, [9.0, 9.0]], type=vector_type)
    arr = arr.slice(1, len(vectors))

    actual = _fill_bad_vector_values(arr, dim=2, fill_value=42.0)

    assert actual.type == vector_type
    assert actual.to_pylist() == expected


@pytest.mark.parametrize("on_bad_vectors", ["error", "drop", "fill", "null"])
def test_handle_bad_vectors_nan(on_bad_vectors):
    vector = pa.array([[1.0, float("nan")], [3.0, 4.0]])
    data = pa.table({"vector": vector})

    if on_bad_vectors == "error":
        with pytest.raises(ValueError) as e:
            output = _handle_bad_vectors(
                data.to_reader(),
                on_bad_vectors=on_bad_vectors,
            ).read_all()
        output = exception_output(e)
        assert output == (
            "ValueError: Vector column 'vector' has NaNs or null values. Set "
            "on_bad_vectors='drop' to remove them, set on_bad_vectors='fill' "
            "and fill_value=<value> to replace them, or set on_bad_vectors='null' "
            "to replace them with null."
        )
        return
    else:
        output = _handle_bad_vectors(
            data.to_reader(),
            on_bad_vectors=on_bad_vectors,
            fill_value=42.0,
        ).read_all()

    if on_bad_vectors == "drop":
        expected = pa.array([[3.0, 4.0]])
    elif on_bad_vectors == "fill":
        expected = pa.array([[1.0, 42.0], [3.0, 4.0]])
    elif on_bad_vectors == "null":
        expected = pa.array([None, [3.0, 4.0]])

    assert output["vector"].combine_chunks() == expected


@pytest.mark.parametrize("value_type", [pa.float16(), pa.float32(), pa.float64()])
@pytest.mark.parametrize(
    "list_type", [pa.list_, pa.large_list, lambda t: pa.list_(t, 2)]
)
@pytest.mark.parametrize("chunked", [False, True])
def test_has_nan_values_with_null_elements(value_type, list_type, chunked):
    arr = pa.array(
        [[None, None], [1.0, 2.0], [None, 3.0], None, [4.0, float("nan")], [5.0, 6.0]],
        type=list_type(value_type),
    ).slice(1, 5)
    if chunked:
        arr = pa.chunked_array([arr.slice(0, 2), arr.slice(2)])
    # Whole null vectors have no components to inspect. Their handling is
    # separate from missing or NaN components in a valid vector.
    assert has_nan_values(arr).to_pylist() == [False, True, False, True, False]
    # A clean slice and an empty input still give a boolean mask with no nulls.
    for clean, expected in ((arr.slice(4), [False]), (arr.slice(0, 0), [])):
        mask = has_nan_values(clean)
        assert mask.type == pa.bool_()
        assert mask.null_count == 0
        assert mask.to_pylist() == expected


@pytest.mark.parametrize("on_bad_vectors", ["error", "drop", "fill", "null"])
def test_sanitize_vectors_with_only_null_elements(on_bad_vectors):
    data = pa.table({"vector": [[None, None]]})
    schema = pa.schema({"vector": pa.list_(pa.float32(), 2)})

    def sanitize():
        return _sanitize_data(
            data, schema, on_bad_vectors=on_bad_vectors, fill_value=42.0
        ).read_all()

    if on_bad_vectors == "error":
        with pytest.raises(ValueError, match="null"):
            sanitize()
        return

    expected = {
        "drop": [],
        "fill": [{"vector": [42.0, 42.0]}],
        "null": [{"vector": None}],
    }
    assert sanitize().to_pylist() == expected[on_bad_vectors]


@pytest.mark.parametrize("dtype", [pa.float16(), pa.float32(), pa.float64()])
@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("chunked", [False, True])
def test_has_nan_values_skips_hidden_children_of_null_lists(dtype, large, chunked):
    array_type = pa.LargeListArray if large else pa.ListArray
    values = pa.array([float("nan"), None, float("nan"), 3.0, 4.0, 5.0], type=dtype)
    arr = array_type.from_arrays(
        [0, 2, 4, 6], values, mask=pa.array([True, False, False])
    )
    if chunked:
        arr = pa.chunked_array([arr.slice(0, 2), arr.slice(2, 1)])
    assert has_nan_values(arr).to_pylist() == [False, True, False]
    # The only NaN and null children left are hidden under the null list.
    assert has_nan_values(arr.slice(0, 1)).to_pylist() == [False]


def test_handle_bad_vectors_noop():
    # ChunkedArray should be preserved as-is
    vector = pa.chunked_array(
        [[[1.0, 2.0], [3.0, 4.0]]], type=pa.list_(pa.float64(), 2)
    )
    data = pa.table({"vector": vector})
    output = _handle_bad_vectors(data.to_reader()).read_all()
    assert output["vector"] == vector


def test_handle_bad_vectors_updates_reader_schema_for_target_schema():
    data = pa.table({"vector": [[1, 2, 3, 4]]})
    target_schema = pa.schema([pa.field("vector", pa.list_(pa.float32(), 4))])

    output = _handle_bad_vectors(
        data.to_reader(),
        on_bad_vectors="drop",
        target_schema=target_schema,
    )

    assert output.schema == pa.schema([pa.field("vector", pa.list_(pa.float32()))])
    assert output.read_all()["vector"].to_pylist() == [[1.0, 2.0, 3.0, 4.0]]


def test_sanitize_data_keeps_target_field_metadata():
    source_field = pa.field(
        "vector",
        pa.list_(pa.float32(), 2),
        metadata={b"source": b"drop-me"},
    )
    target_field = pa.field(
        "vector",
        pa.list_(pa.float32(), 2),
        metadata={b"target": b"keep-me"},
    )
    data = pa.table(
        {"vector": pa.array([[1.0, 2.0]], type=pa.list_(pa.float32(), 2))},
        schema=pa.schema([source_field]),
    )

    output = _sanitize_data(
        data,
        target_schema=pa.schema([target_field]),
        on_bad_vectors="drop",
    ).read_all()

    assert output.schema.field("vector").metadata == {b"target": b"keep-me"}


def test_sanitize_data_uses_separate_embedding_metadata_for_bad_vectors():
    registry = EmbeddingFunctionRegistry.get_instance()
    conf = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="custom_vector",
        function=MockTextEmbeddingFunction.create(),
    )
    metadata = registry.get_table_metadata([conf])
    schema = pa.schema(
        {
            "text": pa.string(),
            "custom_vector": pa.list_(pa.float32(), 10),
        },
        metadata={b"note": b"keep-me"},
    )
    data = pa.table(
        {
            "text": ["bad", "good"],
            "custom_vector": [[1.0] * 9, [2.0] * 10],
        }
    )

    output = _sanitize_data(
        data,
        target_schema=schema,
        metadata=metadata,
        on_bad_vectors="drop",
    ).read_all()

    assert output["text"].to_pylist() == ["good"]
    assert output.schema.metadata[b"note"] == b"keep-me"
    assert b"embedding_functions" in output.schema.metadata


def test_sanitize_create_table_merges_and_overrides_embedding_metadata():
    registry = EmbeddingFunctionRegistry.get_instance()
    old_conf = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="old_vector",
        function=MockTextEmbeddingFunction.create(),
    )
    new_conf = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="custom_vector",
        function=MockTextEmbeddingFunction.create(),
    )
    metadata = registry.get_table_metadata([new_conf])
    schema = pa.schema(
        {
            "text": pa.string(),
            "custom_vector": pa.list_(pa.float32(), 10),
        },
        metadata=_merge_metadata(
            {b"note": b"keep-me"},
            registry.get_table_metadata([old_conf]),
        ),
    )

    data, schema = sanitize_create_table(
        pa.table({"text": ["good"]}),
        schema,
        metadata=metadata,
        on_bad_vectors="drop",
    )

    assert schema.metadata[b"note"] == b"keep-me"
    assert b"embedding_functions" in schema.metadata
    assert data.schema.metadata[b"note"] == b"keep-me"
    funcs = EmbeddingFunctionRegistry.get_instance().parse_functions(schema.metadata)
    assert set(funcs.keys()) == {"custom_vector"}


class TestModel(lancedb.pydantic.LanceModel):
    a: Optional[int]
    b: Optional[int]


# TODO: huggingface,
@pytest.mark.parametrize(
    "data",
    [
        lambda: [{"a": 1, "b": 2}],
        lambda: pa.RecordBatch.from_pylist([{"a": 1, "b": 2}]),
        lambda: pa.table({"a": [1], "b": [2]}),
        lambda: pa.table({"a": [1], "b": [2]}).to_reader(),
        lambda: iter(pa.table({"a": [1], "b": [2]}).to_batches()),
        lambda: tuple(pa.table({"a": [1], "b": [2]}).to_batches()),
        lambda: pytest.importorskip("lance").write_dataset(
            pa.table({"a": [1], "b": [2]}),
            "memory://test",
        ),
        lambda: (
            pytest.importorskip("lance")
            .write_dataset(
                pa.table({"a": [1], "b": [2]}),
                "memory://test",
            )
            .scanner()
        ),
        lambda: pytest.importorskip("pandas").DataFrame({"a": [1], "b": [2]}),
        lambda: pl.DataFrame({"a": [1], "b": [2]}),
        lambda: pl.LazyFrame({"a": [1], "b": [2]}),
        lambda: [TestModel(a=1, b=2)],
    ],
    ids=[
        "rows",
        "pa.RecordBatch",
        "pa.Table",
        "pa.RecordBatchReader",
        "batch_iter",
        "batch_tuple",
        "lance.LanceDataset",
        "lance.LanceScanner",
        "pd.DataFrame",
        "pl.DataFrame",
        "pl.LazyFrame",
        "pydantic",
    ],
)
def test_into_pyarrow_table(data):
    expected = pa.table({"a": [1], "b": [2]})
    output = _into_pyarrow_reader(data()).read_all()
    assert output == expected


@pytest.mark.parametrize(
    "batches",
    [
        [[{"id": 1, "count": 10}], [{"count": 20, "id": 2}]],
        [
            pa.record_batch({"id": [1], "count": [10]}),
            pa.record_batch({"count": [20], "id": pa.array([2], pa.int32())}),
        ],
    ],
    ids=["rows", "record_batches_with_cast"],
)
def test_iterator_reordered_columns(mem_db, batches):
    table = mem_db.create_table("items", data=iter(batches))

    assert table.to_arrow().to_pylist() == [
        {"id": 1, "count": 10},
        {"id": 2, "count": 20},
    ]


@pytest.mark.parametrize("container", [list, tuple, iter])
def test_append_reordered_arrow_columns(mem_db, container):
    first = pa.record_batch({"left": [1], "right": [2]})
    second = pa.record_batch({"right": [4], "left": [3]})
    table = mem_db.create_table("reordered_append", schema=first.schema)

    table.add(container([first, second]))

    assert sorted(table.to_arrow().to_pylist(), key=lambda row: row["left"]) == [
        {"left": 1, "right": 2},
        {"left": 3, "right": 4},
    ]


@pytest.mark.parametrize("container", [list, tuple, iter, "rows"])
@pytest.mark.parametrize("null_first", [False, True])
@pytest.mark.parametrize("reordered", [False, True])
def test_append_batch_with_only_none_in_a_column(
    mem_db, container, null_first, reordered
):
    rows = [
        {"id": 1, "text": "a", "point": {"x": 1, "tags": ["t"]}},
        {"id": 2, "text": None, "point": {"x": None, "tags": []}},
    ]
    full, empty = (pa.RecordBatch.from_pylist([row]) for row in rows)
    schema = full.schema
    assert pa.types.is_null(empty.schema.field("text").type)
    if reordered:
        empty = empty.select(["point", "text", "id"])
    batches = [empty, full] if null_first else [full, empty]

    def data():
        if container == "rows":
            return iter([batch.to_pylist() for batch in batches])
        return container(batches)

    table = mem_db.create_table("nulls", schema=schema)
    table.add(data())
    created = mem_db.create_table("created", data(), schema=schema)

    assert table.schema == schema
    for result in (table, created):
        found = result.to_arrow().to_pylist()
        assert sorted(found, key=lambda row: row["id"]) == rows


@pytest.mark.parametrize("container", [list, iter])
@pytest.mark.parametrize("reordered", [False, True])
def test_append_batch_with_nested_none_and_required_items(mem_db, container, reordered):
    tags = pa.list_(pa.field("element", pa.int64(), nullable=False))
    # PyArrow 16 and 17 have no uuid type.
    key_type = pa.uuid() if hasattr(pa, "uuid") else pa.binary(16)
    info = pa.struct([pa.field("key", key_type), pa.field("label", pa.string())])
    schema = pa.schema([("id", pa.int64()), ("tags", tags), ("info", info)])
    key = pa.array([b"0123456789abcdef"], key_type)
    info_values = pa.StructArray.from_arrays([key, pa.array(["a"])], fields=list(info))
    first = pa.record_batch([[1], pa.array([[1]], tags), info_values], schema=schema)
    second = pa.RecordBatch.from_pylist(
        [{"id": 2, "tags": [], "info": {"key": None, "label": "b"}}]
    )
    if reordered:
        second = second.select(["info", "tags", "id"])
    table = mem_db.create_table("nested_nulls", schema=schema)

    table.add(container([first, second]))

    assert table.to_arrow().sort_by("id").to_pylist() == [
        *first.to_pylist(),
        {"id": 2, "tags": [], "info": {"key": None, "label": "b"}},
    ]


@pytest.mark.parametrize("container", [list, iter])
@pytest.mark.parametrize("null_first", [False, True])
def test_append_rejects_none_for_a_required_column_in_reordered_batch(
    mem_db, container, null_first
):
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("n", pa.int64(), False)])
    first = pa.record_batch([[1], [1]], schema=schema)
    second = pa.record_batch({"n": pa.nulls(1), "id": [2]})
    table = mem_db.create_table("required", schema=schema)

    batches = [second, first] if null_first else [first, second]
    with pytest.raises(
        (ValueError, RuntimeError), match="non-nullable|contained null values"
    ):
        table.add(container(batches))

    assert table.count_rows() == 0


def test_reordered_batches_keep_the_order_of_map_keys():
    def batch(names, keys_sorted):
        map_type = pa.map_(pa.string(), pa.int64(), keys_sorted=keys_sorted)
        columns = {"id": pa.array([1]), "m": pa.array([[("b", 1)]], map_type)}
        return pa.record_batch([columns[name] for name in names], names=names)

    batches = [batch(["id", "m"], True), batch(["m", "id"], False)]
    with pytest.raises(ValueError, match="different field types"):
        _table_from_batches(batches, None)


def test_append_rejects_extra_struct_child_in_reordered_batch(mem_db):
    first = pa.table({"id": [1], "point": [{"x": 1}]})
    second = pa.table({"point": [{"x": 2, "y": 3}], "id": [2]})
    schema = second.select(first.column_names).schema
    table = mem_db.create_table("points", schema=schema)
    version = table.version

    with pytest.raises((ValueError, RuntimeError), match="different field types"):
        table.add(iter([first, second]))

    assert table.version == version
    assert table.count_rows() == 0


def test_append_rejects_duplicate_struct_children_in_reordered_batch(mem_db):
    first = pa.table({"id": [1], "point": [{"x": 1}]})
    point = pa.StructArray.from_arrays([pa.array([2]), pa.array([3])], names=["x", "x"])
    second = pa.table({"point": point, "id": [2]})
    table = mem_db.create_table("points", schema=first.schema)
    version = table.version

    with pytest.raises((ValueError, RuntimeError), match="different field types"):
        table.add(iter([first, second]))

    assert table.version == version
    assert table.count_rows() == 0


def test_append_rejects_list_view_cast_in_reordered_batch(mem_db):
    if not hasattr(pa, "large_list_view"):
        pytest.skip("PyArrow does not support large list views")
    first = pa.table({"id": [1], "values": [[1, 2]]})
    second = pa.table(
        {"values": pa.array([[3, 4]], type=pa.large_list_view(pa.int64())), "id": [2]}
    )
    table = mem_db.create_table("lists", schema=first.schema)
    version = table.version

    with pytest.raises((ValueError, RuntimeError), match="different field types"):
        table.add(iter([first, second]))

    assert table.version == version
    assert table.count_rows() == 0


def test_append_rejects_blob_layout_change_in_reordered_batch(tmp_path):
    payload = tmp_path / "payload.bin"
    payload.write_bytes(b"0123456789abcdef")
    blob = lancedb.blob("image")

    def batch(row_id, value, width):
        dtype = pa.struct(list(blob.type.storage_type)[:width])
        field = pa.field(
            "image", dtype, metadata={b"ARROW:extension:name": b"lance.blob.v2"}
        )
        return pa.Table.from_arrays(
            [pa.array([row_id]), pa.array([value], type=dtype)],
            schema=pa.schema([pa.field("id", pa.int64()), field]),
        )

    first = batch(1, {"data": b"inline"}, 2)
    second = batch(2, {"uri": payload.as_uri(), "position": 4, "size": 6}, 4)
    db = lancedb.connect(tmp_path / "db")
    table = db.create_table(
        "items", schema=pa.schema([pa.field("id", pa.int64()), blob])
    )
    version = table.version

    with pytest.raises((ValueError, RuntimeError), match="different field types"):
        table.add(
            iter([first, second.select(["image", "id"])]),
            allow_external_blob_outside_bases=True,
        )

    assert table.version == version
    assert table.count_rows() == 0


def test_iterator_reordered_struct_fields():
    first = pa.record_batch({"x": [1], "y": [10]})
    second = pa.record_batch({"y": [20], "x": [2]})
    batches = (
        pa.record_batch({"point": batch.to_struct_array()}) for batch in (first, second)
    )

    with pytest.raises(ValueError, match="does not match the schema of other batches"):
        list(_into_pyarrow_reader(batches))


@pytest.mark.parametrize("nullable", [True, False])
def test_iterator_struct_child_nullability(mem_db, nullable):
    def batch(value, nullable):
        point = pa.struct([pa.field("x", pa.int64(), nullable=nullable)])
        return pa.record_batch({"point": pa.array([{"x": value}], type=point)})

    batches = iter([batch(1, nullable), batch(2, not nullable)])
    table = mem_db.create_table("points", data=batches)

    assert table.to_arrow().to_pylist() == [{"point": {"x": 1}}, {"point": {"x": 2}}]


@pytest.mark.parametrize("data", ["score", ""])
def test_into_pyarrow_reader_rejects_text(data):
    with pytest.raises(TypeError, match="Unknown data type"):
        _into_pyarrow_reader(data)


def test_infer_target_schema():
    example = pa.schema(
        {
            "vec1": pa.list_(pa.float64(), 2),
            "vector": pa.list_(pa.float64()),
        }
    )
    data = pa.table(
        {
            "vec1": [[0.0] * 2],
            "vector": [[0.0] * 2],
        },
        schema=example,
    )
    expected = pa.schema(
        {
            "vec1": pa.list_(pa.float64(), 2),
            "vector": pa.list_(pa.float32(), 2),
        }
    )
    output, _ = _infer_target_schema(data.to_reader())
    assert output == expected

    # Handle large list and use modal size
    # Most vectors are of length 2, so we should infer that as the target dimension
    example = pa.schema(
        {
            "vector": pa.large_list(pa.float64()),
        }
    )
    data = pa.table(
        {
            "vector": [[0.0] * 2, [0.0], [0.0] * 2],
        },
        schema=example,
    )
    expected = pa.schema(
        {
            "vector": pa.list_(pa.float32(), 2),
        }
    )
    output, _ = _infer_target_schema(data.to_reader())
    assert output == expected

    # ignore if not list
    example = pa.schema(
        {
            "vector": pa.float64(),
        }
    )
    data = pa.table(
        {
            "vector": [0.0],
        },
        schema=example,
    )
    expected = example
    output, _ = _infer_target_schema(data.to_reader())
    assert output == expected


@pytest.mark.parametrize(
    ("name", "data_type"),
    [
        ("vector", pa.list_(pa.float32())),
        ("embedding", pa.large_list(pa.float64())),
        ("vector", pa.list_(pa.int32())),
    ],
)
def test_infer_target_schema_empty_reader(name, data_type):
    data = pa.table({name: pa.array([], type=data_type)})

    schema, reader = _infer_target_schema(data.to_reader())

    assert schema == data.schema
    assert sum(batch.num_rows for batch in reader) == 0


@pytest.mark.parametrize(
    ("name", "data_type", "values"),
    [
        ("vector", pa.list_(pa.float32()), [[], []]),
        ("embedding", pa.large_list(pa.float64()), [[], None]),
        ("vector", pa.list_(pa.int32()), [[], []]),
    ],
)
def test_infer_target_schema_all_empty_lists(name, data_type, values):
    data = pa.table({name: pa.array(values, type=data_type)})

    schema, reader = _infer_target_schema(data.to_reader())

    assert schema == data.schema
    assert reader.read_all().column(name).to_pylist() == values


def test_infer_target_schema_ignores_empty_lists_for_modal_dim():
    data = pa.table(
        {"vector": pa.array([[], [], [1.0, 2.0]], type=pa.list_(pa.float64()))}
    )

    schema, _ = _infer_target_schema(data.to_reader())

    assert schema == pa.schema({"vector": pa.list_(pa.float32(), 2)})


def test_infer_target_schema_with_vector_embedding_names():
    """Test that _infer_target_schema detects vector columns with 'vector'/'embedding'.

    This tests the enhanced column name detection for vector inference.
    """

    # Test float vectors with various naming patterns
    example = pa.schema(
        {
            "user_vector": pa.list_(pa.float64()),
            "text_embedding": pa.list_(pa.float64()),
            "doc_embeddings": pa.list_(pa.float64()),
            "my_vector_field": pa.list_(pa.float64()),
            "embedding_model": pa.list_(pa.float64()),
            "VECTOR_COL": pa.list_(pa.float64()),  # uppercase
            "Vector_Mixed": pa.list_(pa.float64()),  # mixed case
            "normal_list": pa.list_(pa.float64()),  # should not be converted
        }
    )
    data = pa.table(
        {
            "user_vector": [[1.0, 2.0]],
            "text_embedding": [[3.0, 4.0]],
            "doc_embeddings": [[5.0, 6.0]],
            "my_vector_field": [[7.0, 8.0]],
            "embedding_model": [[9.0, 10.0]],
            "VECTOR_COL": [[11.0, 12.0]],
            "Vector_Mixed": [[13.0, 14.0]],
            "normal_list": [[15.0, 16.0]],
        },
        schema=example,
    )

    expected = pa.schema(
        {
            "user_vector": pa.list_(pa.float32(), 2),  # converted
            "text_embedding": pa.list_(pa.float32(), 2),  # converted
            "doc_embeddings": pa.list_(pa.float32(), 2),  # converted
            "my_vector_field": pa.list_(pa.float32(), 2),  # converted
            "embedding_model": pa.list_(pa.float32(), 2),  # converted
            "VECTOR_COL": pa.list_(pa.float32(), 2),  # converted
            "Vector_Mixed": pa.list_(pa.float32(), 2),  # converted
            "normal_list": pa.list_(pa.float64()),  # not converted
        }
    )

    output, _ = _infer_target_schema(data.to_reader())
    assert output == expected

    # Test integer vectors with various naming patterns
    example_int = pa.schema(
        {
            "user_vector": pa.list_(pa.int32()),
            "text_embedding": pa.list_(pa.int64()),
            "doc_embeddings": pa.list_(pa.int16()),
            "normal_list": pa.list_(pa.int32()),  # should not be converted
        }
    )
    data_int = pa.table(
        {
            "user_vector": [[1, 2]],
            "text_embedding": [[3, 4]],
            "doc_embeddings": [[5, 6]],
            "normal_list": [[7, 8]],
        },
        schema=example_int,
    )

    expected_int = pa.schema(
        {
            "user_vector": pa.list_(pa.uint8(), 2),  # converted
            "text_embedding": pa.list_(pa.uint8(), 2),  # converted
            "doc_embeddings": pa.list_(pa.uint8(), 2),  # converted
            "normal_list": pa.list_(pa.int32()),  # not converted
        }
    )

    output_int, _ = _infer_target_schema(data_int.to_reader())
    assert output_int == expected_int


@pytest.mark.parametrize(
    "data",
    [
        lambda: [{"id": 1, "text": "hello"}],
        lambda: pa.RecordBatch.from_pylist([{"id": 1, "text": "hello"}]),
        lambda: pytest.importorskip("pandas").DataFrame({"id": [1], "text": ["hello"]}),
        lambda: pl.DataFrame({"id": [1], "text": ["hello"]}),
    ],
    ids=["rows", "pa.RecordBatch", "pd.DataFrame", "pl.DataFrame"],
)
@pytest.mark.parametrize(
    "schema",
    [
        None,
        pa.schema(
            {
                "id": pa.int32(),
                "text": pa.string(),
                "vector": pa.list_(pa.float32(), 10),
            }
        ),
        pa.schema(
            {
                "id": pa.int64(),
                "text": pa.string(),
                "vector": pa.list_(pa.float32(), 10),
                "extra": pa.int64(),
            }
        ),
    ],
    ids=["infer", "explicit", "subschema"],
)
@pytest.mark.parametrize("with_embedding", [True, False])
def test_sanitize_data(
    data,
    schema: Optional[pa.Schema],
    with_embedding: bool,
):
    data = data()
    if with_embedding:
        registry = EmbeddingFunctionRegistry.get_instance()
        registry.register("test")(MockTextEmbeddingFunction)
        conf = EmbeddingFunctionConfig(
            source_column="text",
            vector_column="vector",
            function=MockTextEmbeddingFunction.create(),
        )
        metadata = registry.get_table_metadata([conf])
    else:
        metadata = None

    if schema is not None:
        to_remove = schema.get_field_index("extra")
        if to_remove >= 0:
            expected_schema = schema.remove(to_remove)
        else:
            expected_schema = schema
    else:
        from conftest import pandas_string_type

        # polars uses large_string, pandas 3.0+ uses large_string, others use string
        if isinstance(data, pl.DataFrame):
            text_type = pa.large_utf8()
        elif (pd := sys.modules.get("pandas")) is not None and isinstance(
            data, pd.DataFrame
        ):
            text_type = pandas_string_type()
        else:
            text_type = pa.string()
        expected_schema = pa.schema(
            {
                "id": pa.int64(),
                "text": text_type,
                "vector": pa.list_(pa.float32(), 10),
            }
        )

    if not with_embedding:
        to_remove = expected_schema.get_field_index("vector")
        if to_remove >= 0:
            expected_schema = expected_schema.remove(to_remove)

    expected = pa.table(
        {
            "id": [1],
            "text": ["hello"],
            "vector": [[0.0] * 10],
        },
        schema=expected_schema,
    )

    output_data = _sanitize_data(
        data,
        target_schema=schema,
        metadata=metadata,
        allow_subschema=True,
    ).read_all()

    assert output_data == expected


def test_cast_to_target_schema():
    original_schema = pa.schema(
        {
            "id": pa.int32(),
            "struct": pa.struct(
                [
                    pa.field("a", pa.int32()),
                ]
            ),
            "vector": pa.list_(pa.float64()),
            "vec1": pa.list_(pa.float64(), 2),
            "vec2": pa.list_(pa.float32(), 2),
        }
    )
    data = pa.table(
        {
            "id": [1],
            "struct": [{"a": 1}],
            "vector": [[0.0] * 2],
            "vec1": [[0.0] * 2],
            "vec2": [[0.0] * 2],
        },
        schema=original_schema,
    )

    target = pa.schema(
        {
            "id": pa.int64(),
            "struct": pa.struct(
                [
                    pa.field("a", pa.int64()),
                ]
            ),
            "vector": pa.list_(pa.float32(), 2),
            "vec1": pa.list_(pa.float32(), 2),
            "vec2": pa.list_(pa.float32(), 2),
        }
    )
    output = _cast_to_target_schema(data.to_reader(), target)
    expected = pa.table(
        {
            "id": [1],
            "struct": [{"a": 1}],
            "vector": [[0.0] * 2],
            "vec1": [[0.0] * 2],
            "vec2": [[0.0] * 2],
        },
        schema=target,
    )

    # Data can be a subschema of the target
    target = pa.schema(
        {
            "id": pa.int64(),
            "struct": pa.struct(
                [
                    pa.field("a", pa.int64()),
                    # Additional nested field
                    pa.field("b", pa.int64()),
                ]
            ),
            "vector": pa.list_(pa.float32(), 2),
            "vec1": pa.list_(pa.float32(), 2),
            "vec2": pa.list_(pa.float32(), 2),
            # Additional field
            "extra": pa.int64(),
        }
    )
    with pytest.raises(Exception):
        _cast_to_target_schema(data.to_reader(), target)
    output = _cast_to_target_schema(
        data.to_reader(), target, allow_subschema=True
    ).read_all()
    expected_schema = pa.schema(
        {
            "id": pa.int64(),
            "struct": pa.struct(
                [
                    pa.field("a", pa.int64()),
                ]
            ),
            "vector": pa.list_(pa.float32(), 2),
            "vec1": pa.list_(pa.float32(), 2),
            "vec2": pa.list_(pa.float32(), 2),
        }
    )
    expected = pa.table(
        {
            "id": [1],
            "struct": [{"a": 1}],
            "vector": [[0.0] * 2],
            "vec1": [[0.0] * 2],
            "vec2": [[0.0] * 2],
        },
        schema=expected_schema,
    )
    assert output == expected


def test_cast_subschema_preserves_struct_metadata_when_narrowing():
    leaf = pa.field("a", pa.int64(), metadata={b"custom": b"leaf"})
    nested = pa.field(
        "nested",
        pa.struct([leaf, pa.field("b", pa.string())]),
        metadata={b"custom": b"nested"},
    )
    outer = pa.field(
        "info",
        pa.struct([nested, pa.field("other", pa.int64())]),
        metadata={b"custom": b"value"},
    )
    target = pa.schema([outer, pa.field("omitted", pa.string())])
    data = pa.table({"info": [{"nested": {"a": 1}}]})

    result = _cast_to_target_schema(
        data.to_reader(), target, allow_subschema=True
    ).read_all()

    narrowed_nested = nested.with_type(pa.struct([leaf]))
    expected = pa.schema([outer.with_type(pa.struct([narrowed_nested]))])
    assert result.schema.equals(expected, check_metadata=True)
    assert result.to_pylist() == data.to_pylist()


def test_cast_to_target_schema_coerces_binary_to_blob_v2():
    data = pa.table({"image": pa.array([b"hello", None], type=pa.binary())})
    target = pa.schema([lancedb.blob("image")])

    output = _cast_to_target_schema(data.to_reader(), target).read_all()

    image = output["image"].chunk(0)
    assert type(image.type) is lancedb.BlobType
    assert image.storage.to_pylist() == [
        {"data": b"hello", "uri": None, "position": None, "size": None},
        None,
    ]


@pytest.mark.parametrize(
    "string_type", [pa.string(), pa.large_string(), pa.string_view()]
)
def test_cast_to_target_schema_coerces_string_to_blob_v2_uri(string_type):
    data = pa.table({"image": pa.array(["file:///payload", None], type=string_type)})
    target = pa.schema([lancedb.blob("image")])

    output = _cast_to_target_schema(data.to_reader(), target).read_all()

    image = output["image"].chunk(0)
    assert type(image.type) is lancedb.BlobType
    assert image.storage.to_pylist() == [
        {"data": None, "uri": "file:///payload", "position": None, "size": None},
        None,
    ]


@pytest.mark.parametrize(
    "source_type, value",
    [
        (pa.binary(4), b"abcd"),
        (pa.list_(pa.uint8()), [1, 2]),
        (pa.int64(), 42),
    ],
)
def test_cast_to_target_schema_rejects_unsupported_blob_input(source_type, value):
    data = pa.table({"image": pa.array([value], type=source_type)})
    target = pa.schema([lancedb.blob("image")])

    with pytest.raises(ValueError, match="cannot coerce column 'image' with type"):
        _cast_to_target_schema(data.to_reader(), target)


@pytest.mark.parametrize("partial", [False, True], ids=["full", "partial"])
def test_cast_to_target_schema_coerces_binary_to_metadata_blob_struct(partial):
    storage = lancedb.blob("image").type.storage_type
    target = pa.schema(
        [
            pa.field(
                "image",
                storage,
                metadata={
                    b"ARROW:extension:name": b"lance.blob.v2",
                    b"ARROW:extension:metadata": b"",
                },
            )
        ]
    )
    data = pa.table({"image": pa.array([b"hello", None], type=pa.binary())})
    if partial:
        target = target.append(pa.field("omitted", pa.string()))

    output = _cast_to_target_schema(
        data.to_reader(), target, allow_subschema=partial
    ).read_all()

    image = output["image"].chunk(0)
    assert not isinstance(image.type, pa.ExtensionType)
    assert image.to_pylist() == [
        {"data": b"hello", "uri": None, "position": None, "size": None},
        None,
    ]


def test_cast_subschema_preserves_metadata_on_partial_blob_struct():
    storage = pa.struct(list(lancedb.blob("image").type.storage_type)[:2])
    metadata = {b"ARROW:extension:name": b"lance.blob.v2"}
    target = pa.schema(
        [pa.field("image", storage, metadata=metadata), ("omitted", pa.string())]
    )
    data = pa.table({"image": [{"data": b"hello"}]})

    output = _cast_to_target_schema(
        data.to_reader(), target, allow_subschema=True
    ).read_all()

    expected = data.schema.field("image").with_metadata(metadata)
    assert output.schema.equals(pa.schema([expected]), check_metadata=True)
    assert output.to_pylist() == data.to_pylist()


def test_cast_to_target_schema_labels_json_text_with_table_extension_metadata():
    # A table created from pa.json_() stores the empty ARROW:extension:metadata that
    # pyarrow exports next to the name. Lance keeps that key when it turns the
    # arrow.json label back into lance.json on write and then requires the field to
    # match the stored one exactly, so the label has to mirror the table's metadata.
    target = pa.schema(
        [
            pa.field(
                "payload",
                pa.large_binary(),
                metadata={
                    b"ARROW:extension:name": b"lance.json",
                    b"ARROW:extension:metadata": b"",
                },
            ),
            pa.field(
                "docs",
                pa.list_(
                    pa.field(
                        "item",
                        pa.large_binary(),
                        metadata={b"ARROW:extension:name": b"lance.json"},
                    )
                ),
            ),
        ]
    )
    data = pa.table(
        {
            "payload": pa.array(['{"a": 1}', None], type=pa.string()),
            "docs": pa.array([['{"b": 2}'], []], type=pa.list_(pa.string())),
        }
    )

    output = _cast_to_target_schema(data.to_reader(), target).read_all()

    payload = output.schema.field("payload")
    assert payload.type == pa.string()
    assert payload.metadata == {
        b"ARROW:extension:name": b"arrow.json",
        b"ARROW:extension:metadata": b"",
    }
    docs_item = output.schema.field("docs").type.value_field
    assert docs_item.type == pa.string()
    assert docs_item.metadata == {b"ARROW:extension:name": b"arrow.json"}
    assert output["payload"].to_pylist() == ['{"a": 1}', None]
    assert output["docs"].to_pylist() == [['{"b": 2}'], []]


def test_cast_to_target_schema_coerces_nested_binary_blob():
    data = pa.table(
        {
            "info": pa.array(
                [{"blob": b"hello"}, {"blob": None}],
                type=pa.struct([pa.field("blob", pa.binary())]),
            )
        }
    )
    target = pa.schema([pa.field("info", pa.struct([lancedb.blob("blob")]))])

    output = _cast_to_target_schema(data.to_reader(), target).read_all()

    blob = output["info"].chunk(0).field("blob")
    assert type(blob.type) is lancedb.BlobType
    assert blob.storage.to_pylist() == [
        {"data": b"hello", "uri": None, "position": None, "size": None},
        None,
    ]


def test_cast_to_target_schema_coerces_list_binary_blob_with_inferred_child_name():
    data = pa.table(
        {"images": pa.array([[b"a", b"b"], None], type=pa.list_(pa.binary()))}
    )
    target = pa.schema([pa.field("images", pa.list_(lancedb.blob("image")))])

    output = _cast_to_target_schema(data.to_reader(), target).read_all()

    images = output["images"].chunk(0)
    assert images.type.value_field.name == "image"
    assert type(images.type.value_type) is lancedb.BlobType
    assert images.to_pylist()[1] is None
    assert images.values.storage.to_pylist() == [
        {"data": b"a", "uri": None, "position": None, "size": None},
        {"data": b"b", "uri": None, "position": None, "size": None},
    ]


def test_list_blob_coercion_preserves_null_slots_with_nonzero_extent():
    child = pa.field("image", pa.binary())
    source = pa.ListArray.from_arrays(
        pa.array([0, 2, 4], type=pa.int32()),
        pa.array([b"a", b"b", b"dead", b"beef"], type=pa.binary()),
        mask=pa.array([False, True]),
    ).cast(pa.list_(child))
    target = pa.schema([pa.field("images", pa.list_(lancedb.blob("image")))])

    output = _cast_to_target_schema(
        pa.table({"images": source}).to_reader(), target
    ).read_all()

    images = output["images"].chunk(0)
    assert images.to_pylist()[1] is None
    assert [b["data"] for b in images.to_pylist()[0]] == [b"a", b"b"]


def test_fixed_size_list_blob_coercion_keeps_null_rows():
    child = pa.field("frame", pa.binary())
    source = (
        pa.FixedSizeListArray.from_arrays(
            pa.array([b"a", b"b", b"c", b"d"], type=pa.binary()), 2
        )
        .take(pa.array([0, None], type=pa.int32()))
        .cast(pa.list_(child, 2))
    )
    target = pa.schema([pa.field("frames", pa.list_(lancedb.blob("frame"), 2))])

    output = _cast_to_target_schema(
        pa.table({"frames": source}).to_reader(), target
    ).read_all()

    frames = output["frames"].chunk(0)
    assert frames.to_pylist()[1] is None
    assert [b["data"] for b in frames.to_pylist()[0]] == [b"a", b"b"]


def test_cast_to_target_schema_accepts_pylance_blob_v2():
    lance = pytest.importorskip("lance")
    LanceBlobType = pytest.importorskip("lance.blob").BlobType
    target_type = lancedb.BlobType()
    source = lance.blob_array([b"hello", None])
    assert type(source.type) is LanceBlobType
    assert type(source.type) is type(target_type)
    data = pa.table({"image": source})
    target = pa.schema([pa.field("image", target_type)])

    output = _cast_to_target_schema(data.to_reader(), target).read_all()

    image = output["image"].chunk(0)
    assert type(image.type) is LanceBlobType
    assert image.type == target_type
    assert image.storage.to_pylist() == [
        {"data": b"hello", "uri": None, "position": None, "size": None},
        None,
    ]


def test_cast_to_target_schema_rejects_different_blob_v2_class():
    lance = pytest.importorskip("lance")

    class OtherBlobType(pa.ExtensionType):
        def __init__(self):
            super().__init__(lancedb.BlobType().storage_type, "lance.blob.v2")

        def __arrow_ext_serialize__(self) -> bytes:
            return b""

        @classmethod
        def __arrow_ext_deserialize__(
            cls, storage_type: pa.DataType, serialized: bytes
        ) -> "OtherBlobType":
            return cls()

    storage = lance.blob_array([b"hello"]).storage
    source = pa.ExtensionArray.from_storage(OtherBlobType(), storage)
    data = pa.table({"image": source})
    target = pa.schema([lancedb.blob("image")])

    with pytest.raises(pa.ArrowTypeError, match="different extension type"):
        _cast_to_target_schema(data.to_reader(), target).read_all()


def test_sanitize_data_stream():
    # Make sure we don't collect the whole stream when running sanitize_data
    schema = pa.schema({"a": pa.int32()})

    def stream():
        yield pa.record_batch([pa.array([1, 2, 3])], schema=schema)
        raise ValueError("error")

    reader = pa.RecordBatchReader.from_batches(schema, stream())

    output = _sanitize_data(reader)

    first = next(output)
    assert first == pa.record_batch([pa.array([1, 2, 3])], schema=schema)

    with pytest.raises(ValueError):
        next(output)


def test_infer_vector_column_raises_clear_error(tmp_path):
    """Regression: querying a table with no inferable vector column should raise
    a clear ValueError, not a cryptic TypeError (issue #1653).

    Previously, inf_vector_column_query silently returned None which then caused
    a confusing TypeError deep in schema lookup. The fix adds a ValueError guard
    so the user gets a direct, actionable error message.
    """
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "no_vec",
        data=[{"id": 1, "text": "hello"}, {"id": 2, "text": "world"}],
    )

    with pytest.raises(ValueError, match="vector"):
        # Plain vector search on a table with no vector column should raise
        # a clear ValueError, not a cryptic TypeError.
        table.search([1.0, 2.0]).to_list()


def test_inf_vector_column_query_dim_mismatch_still_resolves():
    """Regression: a query dimension that matches no column must not hide an
    otherwise-unambiguous vector column behind "no vector column in the data".

    `dim` exists to disambiguate between *multiple* vector columns of
    different sizes. When the schema has exactly one vector column, that
    column is still the only sensible one to search; a dimension mismatch is
    a query-execution concern, not a missing-column one. This previously
    broke remote search (#4409 wired up client-side inference there), which
    expects the server to reject the mismatched dimension itself.
    """
    schema = pa.schema(
        [
            pa.field("id", pa.uint32(), False),
            pa.field("vector_col", pa.list_(pa.float32(), 32), False),
            pa.field("s", pa.string(), False),
        ]
    )

    assert inf_vector_column_query(schema, dim=32) == "vector_col"
    assert inf_vector_column_query(schema, dim=120) == "vector_col"
    assert inf_vector_column_query(schema) == "vector_col"


@pytest.mark.parametrize(
    "outer_list", [pa.list_, pa.large_list], ids=["list", "large-list"]
)
def test_infer_vector_column_dim_multivector_list_types(outer_list):
    multivector_type = outer_list(pa.list_(pa.float32(), 3))

    assert infer_vector_column_dim(multivector_type) == 3


def test_inf_vector_column_query_excludes_large_list_multivectors():
    multivector_type = pa.large_list(pa.list_(pa.float32(), 3))
    schema = pa.schema({"vector": multivector_type})

    with pytest.raises(ValueError, match="There is no vector column"):
        inf_vector_column_query(schema, dim=3)


def test_inf_vector_column_query_ignores_large_list_in_mixed_schema():
    schema = pa.schema(
        {
            "vector": pa.list_(pa.float32(), 3),
            "large_multivector": pa.large_list(pa.list_(pa.float32(), 3)),
        }
    )

    assert inf_vector_column_query(schema, dim=3) == "vector"
    assert inf_vector_column_query(schema) == "vector"


def test_inf_vector_column_query_int8():
    int8_vector = pa.list_(pa.int8(), 3)

    schema = pa.schema({"id": pa.int64(), "vector": int8_vector})
    assert inf_vector_column_query(schema) == "vector"
    assert inf_vector_column_query(schema, dim=3) == "vector"
    assert inf_vector_column_query(schema, dim=5) == "vector"

    nested = pa.schema({"doc": pa.struct({"vector": int8_vector})})
    assert inf_vector_column_query(nested, dim=3) == "doc.vector"

    with pytest.raises(ValueError, match="more than one vector column"):
        inf_vector_column_query(pa.schema({"a": int8_vector, "b": int8_vector}))


@pytest.mark.parametrize("value_type", [pa.float32(), pa.uint8()], ids=str)
def test_inf_vector_column_query_prefers_other_types_to_int8(value_type):
    int8_vector = pa.list_(pa.int8(), 3)

    schema = pa.schema({"small": int8_vector, "vector": pa.list_(value_type, 3)})
    for dim in (None, 3, 5):
        assert inf_vector_column_query(schema, dim=dim) == "vector"

    # The int8 column is the only one with the dimension of the query.
    schema = pa.schema({"small": int8_vector, "vector": pa.list_(value_type, 4)})
    assert inf_vector_column_query(schema, dim=3) == "small"


def test_auto_vector_query_ignores_large_list_in_mixed_schema(tmp_path):
    data = pa.table(
        {
            "id": [1, 2],
            "vector": pa.array(
                [[0.0, 0.0, 0.0], [1.0, 1.0, 1.0]],
                type=pa.list_(pa.float32(), 3),
            ),
            "large_multivector": pa.array(
                [[[0.0, 0.0, 0.0]], [[1.0, 1.0, 1.0]]],
                type=pa.large_list(pa.list_(pa.float32(), 3)),
            ),
        }
    )
    table = lancedb.connect(tmp_path).create_table("vectors", data)

    results = table.search([0.0, 0.0, 0.0]).limit(1).to_list()

    assert [result["id"] for result in results] == [1]


def test_inf_vector_column_query_dim_mismatch_with_multiple_columns():
    """With more than one vector column, a dimension that matches none of
    them is still ambiguous and must raise, not silently pick one."""
    schema = pa.schema(
        [
            pa.field("vector1", pa.list_(pa.float32(), 10), False),
            pa.field("vector2", pa.list_(pa.float32(), 20), False),
        ]
    )

    with pytest.raises(ValueError, match="more than one vector column"):
        inf_vector_column_query(schema, dim=99)


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("vector_count", [0, 1, 2])
async def test_auto_string_query_runs_fts_without_embeddings(
    tmp_path, monkeypatch, async_api, vector_count
):
    columns = {"id": [1, 2], "text": ["quick brown fox", "lazy dog"]}
    for dim in range(2, 2 + vector_count):
        columns[f"vec_{dim}"] = pa.array([[1.0] * dim] * 2, pa.list_(pa.float32(), dim))
    table = lancedb.connect(tmp_path).create_table("documents", pa.table(columns))
    table.create_index("text", config=FTS())

    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.open_table("documents")

        async def unexpected_list_indices(self):
            pytest.fail("Automatic FTS without embeddings should not list indices")

        monkeypatch.setattr(type(table), "list_indices", unexpected_list_indices)
        rows = await (await table.search("fox")).to_list()
    else:
        rows = table.search("fox").to_list()
    assert [row["id"] for row in rows] == [1]


@pytest.mark.parametrize("column", ["gone", "text"])
def test_auto_string_query_ignores_stale_embedding_metadata(column):
    config = EmbeddingFunctionConfig(
        source_column="text",
        vector_column=column,
        function=MockTextEmbeddingFunction.create(),
    )
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("va", pa.list_(pa.float32(), 2)),
            pa.field("vb", pa.list_(pa.float32(), 3)),
        ],
        metadata=EmbeddingFunctionRegistry.get_instance().get_table_metadata([config]),
    )
    assert infer_vector_column_name(schema, "auto", "fox", None) is None


def test_auto_string_query_finds_int8_embedding_column():
    config = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="vector",
        function=MockTextEmbeddingFunction.create(),
    )
    schema = pa.schema(
        [pa.field("text", pa.string()), pa.field("vector", pa.list_(pa.int8(), 2))],
        metadata=EmbeddingFunctionRegistry.get_instance().get_table_metadata([config]),
    )
    assert infer_vector_column_name(schema, "auto", "fox", None) == "vector"


@pytest.mark.asyncio
@pytest.mark.parametrize("async_api", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "vector_columns, embedded_columns",
    [
        pytest.param(["vec`1"], ["vec`1"], id="single-vector"),
        pytest.param(["vec-1", "vec-2"], ["vec-1"], id="one-configured"),
        pytest.param(["vec-1", "vec-2"], ["vec-1", "vec-2"], id="both-configured"),
    ],
)
async def test_auto_string_query_with_literal_vector_columns(
    tmp_path, async_api, vector_columns, embedded_columns
):
    func = MockTextEmbeddingFunction.create()
    configs = [
        EmbeddingFunctionConfig(source_column="text", vector_column=name, function=func)
        for name in embedded_columns
    ]
    columns = {"id": [1, 2], "text": ["puppy dogs", "kitten cat"]}
    vectors = pa.array(
        func.generate_embeddings(columns["text"]), pa.list_(pa.float32(), func.ndims())
    )
    columns[vector_columns[0]] = vectors
    for name in vector_columns[1:]:
        columns[name] = vectors.take([1, 0])
    table = lancedb.connect(tmp_path).create_table(
        "documents", pa.table(columns), embedding_functions=configs
    )

    query = "puppy dogs"
    ambiguous = len(vector_columns) > 1
    if async_api:
        db = await lancedb.connect_async(tmp_path)
        table = await db.open_table("documents")
        if ambiguous:
            with pytest.raises(ValueError, match="more than one vector column"):
                await table.search(query)
        builder = await table.search(
            query, vector_column_name="vec-1" if ambiguous else None
        )
        rows = await builder.limit(1).to_list()
    else:
        if ambiguous:
            with pytest.raises(ValueError, match="more than one vector column"):
                table.search(query)
        rows = (
            table.search(query, vector_column_name="vec-1" if ambiguous else None)
            .limit(1)
            .to_list()
        )
    assert rows[0]["id"] == 1
    assert rows[0]["_distance"] == pytest.approx(0.0)
