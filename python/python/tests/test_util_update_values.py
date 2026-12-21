# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from datetime import date, datetime, timedelta, timezone
from uuid import UUID

import lancedb
import numpy as np
import pyarrow as pa
import pytest


@pytest.mark.parametrize(
    "offset,utc_at",
    [
        (timedelta(seconds=30), "2025-01-02T03:03:35.123456+00:00"),
        (-timedelta(seconds=30, microseconds=5), "2025-01-02T03:04:35.123461+00:00"),
    ],
)
@pytest.mark.parametrize("zone", [None, "UTC", "America/New_York"])
def test_update_datetime_with_subminute_offset(mem_db, offset, utc_at, zone):
    dtype = pa.timestamp("us", tz=zone)
    value = datetime(2025, 1, 2, 3, 4, 5, 123456, tzinfo=timezone(offset))
    expected = pa.array([datetime.fromisoformat(utc_at)], type=dtype)
    table = mem_db.create_table("events", pa.table({"at": pa.array([0], type=dtype)}))

    table.update(values={"at": value})

    assert table.to_arrow()["at"].combine_chunks().equals(expected)


@pytest.mark.asyncio
async def test_update_pandas_timestamp_with_subminute_offset_async(tmp_path):
    pd = pytest.importorskip("pandas")
    value = pd.Timestamp(
        datetime(2025, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(seconds=30)))
    ) + pd.Timedelta(123, unit="ns")
    dtype = pa.timestamp("ns", tz="UTC")
    expected = pa.array([value.tz_convert("UTC").value], type=dtype)
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("events", pa.table({"at": pa.array([0], type=dtype)}))

    await table.update({"at": value})

    assert (await table.to_arrow())["at"].combine_chunks().equals(expected)


ARRAY_VALUES = [
    ((1.0, 2.0), [1.0, 2.0]),
    ([1.0, 2.0], [1.0, 2.0]),
    (np.array([1.0, 2.0]), [1.0, 2.0]),
    (None, None),
]


@pytest.mark.parametrize("value,expected", ARRAY_VALUES)
def test_update_array_values(tmp_path, value, expected):
    dtype = pa.list_(pa.float64())
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "values", pa.table({"array": pa.array([[0.0, 0.0]], type=dtype)})
    )
    table.update(values={"array": value})
    assert table.to_arrow()["array"].to_pylist() == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize("value,expected", ARRAY_VALUES)
async def test_update_array_values_async(tmp_path, value, expected):
    dtype = pa.list_(pa.float64())
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "values", pa.table({"array": pa.array([[0.0, 0.0]], type=dtype)})
    )
    await table.update({"array": value})
    assert (await table.to_arrow())["array"].to_pylist() == [expected]


@pytest.mark.parametrize(
    "value,dtype",
    [
        (
            np.array([3_000_000, "NaT", -1_000_000], dtype="timedelta64[ns]"),
            pa.duration("ms"),
        ),
        (
            np.array([3_000_000, "NaT", -1_000_000], dtype="datetime64[ns]"),
            pa.timestamp("ms"),
        ),
        (
            np.array([3, "NaT", -1], dtype="datetime64[ms]"),
            pa.timestamp("ms", tz="America/New_York"),
        ),
    ],
)
def test_update_numpy_temporal_array(mem_db, value, dtype):
    data = pa.table({"times": pa.array([[0]], type=pa.list_(dtype))})
    table = mem_db.create_table("measurements", data)
    table.update(values={"times": value})
    times = table.to_arrow()["times"][0].values
    assert times.cast(pa.int64()).to_pylist() == [3, None, -1]


@pytest.mark.parametrize(
    "value,unit,expected",
    [
        (np.timedelta64(3_000_000, "ns"), "ms", 3),
        (np.array(3_000_000, dtype="timedelta64[ns]"), "ms", 3),
        (np.timedelta64(1001, "ns"), "ns", 1001),
        (np.timedelta64(-3, "2ms"), "us", -6000),
        (np.timedelta64(2, "D"), "s", 172800),
        (np.timedelta64("NaT", "ms"), "ms", None),
    ],
)
def test_update_numpy_timedelta(mem_db, value, unit, expected):
    data = pa.table({"elapsed": pa.array([0], type=pa.duration(unit))})
    table = mem_db.create_table("measurements", data)
    table.update(values={"elapsed": value})
    assert table.to_arrow()["elapsed"].cast(pa.int64()).to_pylist() == [expected]


@pytest.mark.parametrize("unit", ["Y", "M", "ps"])
def test_update_rejects_unsupported_numpy_timedelta_unit(mem_db, unit):
    data = pa.table({"elapsed": pa.array([0], type=pa.duration("ns"))})
    table = mem_db.create_table("measurements", data)
    with pytest.raises(ValueError, match="NumPy timedelta64 unit"):
        table.update(values={"elapsed": np.timedelta64(1, unit)})
    assert table.to_arrow()["elapsed"].cast(pa.int64()).to_pylist() == [0]


TIME_VALUES = [
    np.datetime64("2025", "Y"),
    np.datetime64("2025-01", "M"),
    np.datetime64("2025-01-02", "D"),
    np.datetime64("2025-01-02T03", "h"),
    np.datetime64("2025-01-02T03:04", "m"),
    np.datetime64("2025-01-02T03:04:05", "s"),
    np.datetime64("2025-01-02T03:04:05.123", "ms"),
    np.datetime64("2025-01-02T03:04:05.123456", "us"),
    np.datetime64("2025-01-02T03:04:05.123456789", "ns"),
    np.datetime64("NaT", "ns"),
    datetime(2025, 1, 2, 3, 4, 5, 123456),
    None,
]


def expected_time(value):
    if value is None or isinstance(value, np.datetime64) and np.isnat(value):
        return None
    return int(np.datetime64(value, "ns").astype(np.int64))


@pytest.mark.parametrize("value", TIME_VALUES)
def test_update_timestamp_values(tmp_path, value):
    db = lancedb.connect(tmp_path)
    data = pa.table({"time": pa.array([datetime(2025, 1, 1)], type=pa.timestamp("ns"))})
    table = db.create_table("times", data)
    table.update(values={"time": value})
    assert table.to_arrow()["time"].cast(pa.int64()).to_pylist() == [
        expected_time(value)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("value", TIME_VALUES)
async def test_update_timestamp_values_async(tmp_path, value):
    db = await lancedb.connect_async(tmp_path)
    data = pa.table({"time": pa.array([datetime(2025, 1, 1)], type=pa.timestamp("ns"))})
    table = await db.create_table("times", data)
    await table.update({"time": value})
    assert (await table.to_arrow())["time"].cast(pa.int64()).to_pylist() == [
        expected_time(value)
    ]


@pytest.mark.parametrize("values", [[[1, 2], [3, 4]], []])
def test_nested_array_tuple_matches_list(tmp_path, values):
    db = lancedb.connect(tmp_path)
    data = pa.table(
        {"array": pa.array([[[0, 0]]], type=pa.list_(pa.list_(pa.int64())))}
    )
    control = db.create_table("list_values", data)
    candidate = db.create_table("tuple_values", data)
    tuples = tuple(tuple(value) for value in values)
    try:
        control.update(values={"array": values})
    except ValueError as error:
        reason = (
            "Expected a literal value in array" if values else "concat requires input"
        )
        assert reason in str(error)
        with pytest.raises(ValueError, match=reason):
            candidate.update(values={"array": tuples})
        assert control.to_arrow().equals(data)
        assert candidate.to_arrow().equals(data)
    else:
        candidate.update(values={"array": tuples})
        assert candidate.to_arrow().equals(control.to_arrow())


@pytest.mark.asyncio
@pytest.mark.parametrize("values", [[[1, 2], [3, 4]], []])
async def test_nested_array_tuple_matches_list_async(tmp_path, values):
    db = await lancedb.connect_async(tmp_path)
    data = pa.table(
        {"array": pa.array([[[0, 0]]], type=pa.list_(pa.list_(pa.int64())))}
    )
    control = await db.create_table("list_values", data)
    candidate = await db.create_table("tuple_values", data)
    tuples = tuple(tuple(value) for value in values)
    try:
        await control.update({"array": values})
    except ValueError as error:
        reason = (
            "Expected a literal value in array" if values else "concat requires input"
        )
        assert reason in str(error)
        with pytest.raises(ValueError, match=reason):
            await candidate.update({"array": tuples})
        assert (await control.to_arrow()).equals(data)
        assert (await candidate.to_arrow()).equals(data)
    else:
        await candidate.update({"array": tuples})
        assert (await candidate.to_arrow()).equals(await control.to_arrow())


@pytest.mark.parametrize("unit", ["ps", "fs", "as"])
def test_subnanosecond_update_does_not_round(tmp_path, unit):
    db = lancedb.connect(tmp_path)
    data = pa.table({"time": pa.array([datetime(1970, 1, 1)], type=pa.timestamp("ns"))})
    table = db.create_table("precise", data)
    with pytest.raises(ValueError, match="cannot preserve sub-nanosecond precision"):
        table.update(values={"time": np.datetime64(1, unit)})
    assert table.to_arrow()["time"].cast(pa.int64()).to_pylist() == [0]


@pytest.mark.asyncio
@pytest.mark.parametrize("unit", ["ps", "fs", "as"])
async def test_subnanosecond_update_does_not_round_async(tmp_path, unit):
    db = await lancedb.connect_async(tmp_path)
    data = pa.table({"time": pa.array([datetime(1970, 1, 1)], type=pa.timestamp("ns"))})
    table = await db.create_table("precise", data)
    with pytest.raises(ValueError, match="cannot preserve sub-nanosecond precision"):
        await table.update({"time": np.datetime64(1, unit)})
    assert (await table.to_arrow())["time"].cast(pa.int64()).to_pylist() == [0]


@pytest.mark.parametrize("unit", ["Y", "M", "W", "D"])
def test_update_numpy_date_column(tmp_path, unit):
    value = np.datetime64("2025-01-02", unit)
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "dates", pa.table({"day": pa.array([date(1970, 1, 1)], type=pa.date32())})
    )
    table.update(values={"day": value})
    assert table.to_arrow()["day"].to_pylist() == [value.astype("datetime64[D]").item()]


@pytest.mark.asyncio
@pytest.mark.parametrize("unit", ["Y", "M", "W", "D"])
async def test_update_numpy_date_column_async(tmp_path, unit):
    value = np.datetime64("2025-01-02", unit)
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table(
        "dates", pa.table({"day": pa.array([date(1970, 1, 1)], type=pa.date32())})
    )
    await table.update({"day": value})
    assert (await table.to_arrow())["day"].to_pylist() == [
        value.astype("datetime64[D]").item()
    ]


NAT_COLUMNS = [
    pa.array([datetime(2025, 1, 1)], type=pa.timestamp("ns")),
    pa.array([timedelta(seconds=1)], type=pa.duration("ns")),
    pa.array(["2025-01-01"]),
]


@pytest.mark.parametrize("column", NAT_COLUMNS, ids=lambda column: str(column.type))
def test_update_pandas_nat(tmp_path, column):
    pd = pytest.importorskip("pandas")
    db = lancedb.connect(tmp_path)
    table = db.create_table("times", pa.table({"time": column}))
    table.update(values={"time": pd.NaT})
    assert table.to_arrow()["time"].to_pylist() == [None]


@pytest.mark.asyncio
@pytest.mark.parametrize("column", NAT_COLUMNS, ids=lambda column: str(column.type))
async def test_update_pandas_nat_async(tmp_path, column):
    pd = pytest.importorskip("pandas")
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("times", pa.table({"time": column}))
    await table.update({"time": pd.NaT})
    assert (await table.to_arrow())["time"].to_pylist() == [None]


NA_COLUMNS = [
    pa.array([1], type=pa.int64()),
    pa.array([1.5], type=pa.float64()),
    pa.array([True], type=pa.bool_()),
    pa.array(["a"], type=pa.string()),
]


@pytest.mark.parametrize("column", NA_COLUMNS, ids=lambda column: str(column.type))
def test_update_pandas_na(tmp_path, column):
    pd = pytest.importorskip("pandas")
    db = lancedb.connect(tmp_path)
    table = db.create_table("values", pa.table({"value": column}))
    table.update(values={"value": pd.NA})
    assert table.to_arrow()["value"].to_pylist() == [None]


@pytest.mark.asyncio
@pytest.mark.parametrize("column", NA_COLUMNS, ids=lambda column: str(column.type))
async def test_update_pandas_na_async(tmp_path, column):
    pd = pytest.importorskip("pandas")
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("values", pa.table({"value": column}))
    await table.update({"value": pd.NA})
    assert (await table.to_arrow())["value"].to_pylist() == [None]


@pytest.mark.parametrize("timezone", [None, "UTC", "America/New_York", "Asia/Tokyo"])
@pytest.mark.parametrize(
    "value",
    [np.datetime64("2025-01-02T03:04:05.123456789", "ns"), np.datetime64("NaT", "ns")],
)
def test_update_numpy_timestamp_matches_arrow_ingestion(tmp_path, timezone, value):
    dtype = pa.timestamp("ns", tz=timezone)
    ingested = pa.array(np.array([value]), type=dtype)
    db = lancedb.connect(tmp_path)
    table = db.create_table("timestamps", pa.table({"time": ingested}))
    expected = table.to_arrow()["time"].cast(pa.int64()).to_pylist()
    table.update(values={"time": value})
    assert table.to_arrow()["time"].cast(pa.int64()).to_pylist() == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("timezone", [None, "UTC", "America/New_York", "Asia/Tokyo"])
@pytest.mark.parametrize(
    "value",
    [np.datetime64("2025-01-02T03:04:05.123456789", "ns"), np.datetime64("NaT", "ns")],
)
async def test_update_numpy_timestamp_matches_arrow_ingestion_async(
    tmp_path, timezone, value
):
    dtype = pa.timestamp("ns", tz=timezone)
    ingested = pa.array(np.array([value]), type=dtype)
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("timestamps", pa.table({"time": ingested}))
    expected = (await table.to_arrow())["time"].cast(pa.int64()).to_pylist()
    await table.update({"time": value})
    assert (await table.to_arrow())["time"].cast(pa.int64()).to_pylist() == expected


UUIDS = [UUID(int=1), UUID(int=2), UUID(int=3)]
UUID_TYPES = [pa.binary(16)]
if hasattr(pa, "uuid"):  # added in pyarrow 18
    UUID_TYPES.append(pa.uuid())


@pytest.mark.parametrize("dtype", UUID_TYPES, ids=str)
def test_update_uuid(mem_db, dtype):
    old, other, new = UUIDS
    ids = pa.array([old.bytes, other.bytes], type=dtype)
    table = mem_db.create_table("ids", pa.table({"id": ids}))
    table.update(where="id = X'" + old.hex + "'", values={"id": new})
    assert table.to_arrow()["id"].to_pylist() == (
        pa.array([other.bytes, new.bytes], type=dtype).to_pylist()
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("dtype", UUID_TYPES, ids=str)
async def test_update_uuid_async(tmp_path, dtype):
    old, _, new = UUIDS
    db = await lancedb.connect_async(tmp_path)
    ids = pa.array([old.bytes], type=dtype)
    table = await db.create_table("ids", pa.table({"id": ids}))
    await table.update({"id": new})
    assert (await table.to_arrow())["id"].to_pylist() == (
        pa.array([new.bytes], type=dtype).to_pylist()
    )


def test_update_string_column_rejects_uuid(mem_db):
    # These bytes are valid UTF-8, so a plain binary literal would be stored as text.
    table = mem_db.create_table("ids", pa.table({"id": ["a"]}))
    with pytest.raises(ValueError, match="Utf8"):
        table.update(values={"id": UUIDS[0]})
    assert table.to_arrow()["id"].to_pylist() == ["a"]


@pytest.mark.parametrize("dtype,scale", [(pa.date32(), 1), (pa.date64(), 86400000)])
@pytest.mark.parametrize("days", [-800000, 4000000])
def test_update_arrow_date_outside_python_range(mem_db, dtype, scale, days):
    table = mem_db.create_table("dates", pa.table({"d": pa.array([0], type=dtype)}))
    value = pa.scalar(days * scale, type=dtype)
    table.update(values={"d": value})
    assert table.to_arrow()["d"][0].value == value.value
    table.update(values={"d": pa.scalar(None, type=dtype)})
    assert table.to_arrow()["d"].null_count == 1
