# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from datetime import date, datetime, timedelta

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from lancedb.arrow import to_arrow
from lancedb.scannable import (
    _PA_DEFAULT_BATCH_ROWS,
    _SAMPLE_ROWS,
    _VARIABLE_WIDTH_ESTIMATE,
    _WIDE_BATCH_READAHEAD,
    _WIDE_FRAGMENT_READAHEAD,
    _bounded_scanner_kwargs,
    _estimate_bytes_per_row,
    _sample_head,
    _without_list_views,
    to_scannable,
)
from lancedb.table import _prepare_add_data


@pytest.mark.parametrize("dtype", ["float16", "float32", "uint8", "int64"])
def test_masked_vector_rows_preserve_parent_nulls(dtype):
    cells = np.empty(3, dtype=object)
    cells[0] = np.ma.array([1, 99], mask=[False, True], dtype=dtype)
    cells[1] = np.array([7, 8], dtype=dtype)
    cells[2] = np.array([2, 3, 4], dtype=dtype)
    column = np.ma.array(cells, mask=[False, True, False])
    result = to_arrow({"values": column})["values"]
    assert result.type == pa.list_(pa.from_numpy_dtype(dtype))
    assert result.to_pylist() == [[1, None], None, [2, 3, 4]]


def test_masked_vector_rows_preserve_float16_bits():
    # Negative zero, a masked coordinate, and the smallest positive subnormal.
    bits = np.array([0x8000, 0x4200, 0x0001], dtype=np.uint16)
    vector = np.ma.array(bits.view(np.float16), mask=[False, True, False])
    values = to_arrow([{"vector": vector}])["vector"].chunk(0).values
    assert values.type == pa.float16()
    assert values.view(pa.uint16()).to_pylist() == [0x8000, None, 0x0001]


def test_to_arrow_recordbatch_list():
    expected = pa.table({"id": [1, 2]})
    batches = expected.to_batches(max_chunksize=1)

    assert to_arrow(batches) == expected


@pytest.mark.parametrize(
    "batch_values", [[[]], [[1]], [[1], [2]]], ids=["zero_rows", "one", "two"]
)
def test_to_scannable_recordbatch_list(batch_values):
    batches = [
        pa.record_batch({"id": pa.array(values, type=pa.int64())})
        for values in batch_values
    ]
    expected = pa.Table.from_batches(batches)

    scannable = to_scannable(batches)

    assert scannable.schema == expected.schema
    assert scannable.num_rows == expected.num_rows
    assert scannable.rescannable
    assert scannable.reader().read_all() == expected
    assert scannable.reader().read_all() == expected


@pytest.mark.parametrize("convert", [to_arrow, to_scannable])
def test_recordbatch_list_rejects_mixed_items(convert):
    batch = pa.record_batch({"id": [1]})

    with pytest.raises(TypeError):
        convert([batch, {"id": 2}])


def test_estimate_bytes_per_row():
    # fixed-width scalars
    assert _estimate_bytes_per_row(pa.schema([("a", pa.int64())])) == 8
    assert (
        _estimate_bytes_per_row(pa.schema([("a", pa.int32()), ("b", pa.float64())]))
        == 12
    )
    assert _estimate_bytes_per_row(pa.schema([("a", pa.bool_())])) == 1
    # fixed-size list (embedding) dominates
    assert (
        _estimate_bytes_per_row(pa.schema([("v", pa.list_(pa.float32(), 768))]))
        == 768 * 4
    )
    # struct sums its children
    struct = pa.struct([("x", pa.int32()), ("y", pa.int32())])
    assert _estimate_bytes_per_row(pa.schema([("s", struct)])) == 8
    # variable-width columns get a flat estimate, not zero
    assert _estimate_bytes_per_row(pa.schema([("s", pa.string())])) > 0


def test_estimate_bytes_per_row_uses_sample_for_variable_length_lists():
    # A vector column without a fixed size (e.g. `list<float32>` instead of
    # `list<float32, 768>`) has no width the schema alone can tell us.
    schema = pa.schema([("v", pa.list_(pa.float32()))])
    assert _estimate_bytes_per_row(schema) == _VARIABLE_WIDTH_ESTIMATE

    sample = pa.table({"v": pa.array([[0.0] * 768], type=pa.list_(pa.float32()))})
    assert _estimate_bytes_per_row(schema, sample) == 768 * 4


def test_estimate_bytes_per_row_sample_ignores_missing_or_null_lists():
    schema = pa.schema([("v", pa.list_(pa.float32()))])
    # an all-null sample column can't tell us anything either
    sample = pa.table({"v": pa.array([None], type=pa.list_(pa.float32()))})
    assert _estimate_bytes_per_row(schema, sample) == _VARIABLE_WIDTH_ESTIMATE


def test_bounded_scanner_kwargs_narrow_uses_defaults():
    # Narrow rows stay on pyarrow defaults (empty kwargs) so throughput is
    # unchanged.
    for schema in [
        pa.schema([("a", pa.int64()), ("b", pa.int32()), ("c", pa.string())]),
        pa.schema([("a", pa.int64()), ("t", pa.string()), ("u", pa.string())]),
        # a 100-dim float32 vector is still under the per-row budget
        pa.schema([("id", pa.int64()), ("v", pa.list_(pa.float32(), 100))]),
    ]:
        assert _bounded_scanner_kwargs(schema) == {}, schema


def test_bounded_scanner_kwargs_wide_is_bounded():
    schema = pa.schema(
        [
            ("uid", pa.string()),
            ("img", pa.list_(pa.float32(), 768)),
            ("txt", pa.list_(pa.float32(), 768)),
        ]
    )
    kwargs = _bounded_scanner_kwargs(schema)
    assert kwargs, "wide schema should be throttled"
    assert kwargs["batch_readahead"] == _WIDE_BATCH_READAHEAD
    assert kwargs["fragment_readahead"] == _WIDE_FRAGMENT_READAHEAD
    # batch is capped well below the pyarrow default for wide rows
    assert kwargs["batch_size"] < _PA_DEFAULT_BATCH_ROWS


def test_bounded_scanner_kwargs_variable_length_list_needs_sample():
    # Without a sample, a variable-length (not fixed-size) vector column looks
    # narrow because its true width is unknown from the schema alone.
    schema = pa.schema([("uid", pa.string()), ("vec", pa.list_(pa.float32()))])
    assert _bounded_scanner_kwargs(schema) == {}

    sample = pa.table(
        {
            "uid": pa.array(["a"]),
            "vec": pa.array([[0.0] * 768], type=pa.list_(pa.float32())),
        }
    )
    kwargs = _bounded_scanner_kwargs(schema, sample)
    assert kwargs, "sample should reveal the wide vector column"
    assert kwargs["batch_size"] < _PA_DEFAULT_BATCH_ROWS


def _write_wide_dataset(
    path, *, files=2, rows_per_file=20_000, dim=768, fixed_size=True
):
    rng = np.random.default_rng(0)
    for i in range(files):
        emb = rng.standard_normal((rows_per_file, dim), dtype=np.float32)
        vec_type = pa.list_(pa.float32(), dim) if fixed_size else pa.list_(pa.float32())
        vec_array = (
            pa.FixedSizeListArray.from_arrays(pa.array(emb.reshape(-1)), dim)
            if fixed_size
            else pa.array(emb.tolist(), type=vec_type)
        )
        table = pa.table(
            {
                "uid": pa.array([f"{i}_{j}" for j in range(rows_per_file)]),
                "vec": vec_array,
            }
        )
        pq.write_table(table, f"{path}/part-{i}.parquet")


def test_dataset_reader_respects_bounded_batch_size(tmp_path):
    # The Dataset path should stream small batches for wide rows, not pyarrow's
    # 131072-row default, and still return every row.
    _write_wide_dataset(str(tmp_path))
    dataset = ds.dataset(str(tmp_path), format="parquet")

    expected = _bounded_scanner_kwargs(dataset.schema)["batch_size"]

    scannable = to_scannable(dataset)
    assert scannable.rescannable
    assert scannable.num_rows == 40_000

    total = 0
    for batch in scannable.reader():
        assert batch.num_rows <= expected
        total += batch.num_rows
    assert total == 40_000

    # factory can be called again (rescannable)
    assert sum(b.num_rows for b in scannable.reader()) == 40_000


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["arrow", "lance"])
async def test_binary_vector_append_keeps_dataset_scan_bounded(tmp_path, kind):
    dimension = 1024
    row_count = 20_000
    values = pa.array(np.zeros(row_count * dimension, dtype=np.uint8))
    vector = pa.FixedSizeListArray.from_arrays(values, dimension)
    table = pa.table({"vector": vector})
    if kind == "arrow":
        pq.write_table(table, tmp_path / "wide.parquet")
        dataset = ds.dataset(tmp_path, format="parquet")
    else:
        lance = pytest.importorskip("lance")
        dataset = lance.write_dataset(table, str(tmp_path / "wide.lance"))

    expected = _bounded_scanner_kwargs(dataset.schema)["batch_size"]
    prepared = await _prepare_add_data(dataset, table.schema, "append", "error", None)
    assert prepared.rescannable
    assert prepared.num_rows == row_count
    batch_sizes = [batch.num_rows for batch in prepared.reader()]

    assert sum(batch_sizes) == row_count
    assert 0 < max(batch_sizes) <= expected < row_count
    assert sum(batch.num_rows for batch in prepared.reader()) == row_count


@pytest.mark.asyncio
async def test_binary_vector_append_can_replay_arrow_table():
    table = pa.table({"vector": pa.array([[1, 2], [3, 4]], pa.list_(pa.uint8(), 2))})
    prepared = await _prepare_add_data(table, table.schema, "append", "error", None)
    assert prepared.rescannable
    assert prepared.num_rows == 2
    assert prepared.reader().read_all().equals(table)
    assert prepared.reader().read_all().equals(table)


def test_dataset_reader_samples_variable_length_list_width(tmp_path):
    # A vector column stored without a fixed size (e.g. produced by tools that
    # don't tag list columns with their length) is invisible to the
    # schema-only estimate, so `to_scannable` must peek a sample of rows to
    # detect that it's wide and bound the scanner accordingly.
    _write_wide_dataset(str(tmp_path), fixed_size=False)
    dataset = ds.dataset(str(tmp_path), format="parquet")

    schema_only_kwargs = _bounded_scanner_kwargs(dataset.schema)
    assert schema_only_kwargs == {}, "schema alone can't see the list width"

    scannable = to_scannable(dataset)
    assert scannable.rescannable
    assert scannable.num_rows == 40_000

    total = 0
    for batch in scannable.reader():
        assert batch.num_rows < _PA_DEFAULT_BATCH_ROWS
        total += batch.num_rows
    assert total == 40_000


def test_sample_head_is_bounded_rows(tmp_path):
    # The peek itself must not read the whole dataset.
    _write_wide_dataset(str(tmp_path), files=1, rows_per_file=1000, fixed_size=False)
    dataset = ds.dataset(str(tmp_path), format="parquet")

    sample = _sample_head(dataset.head)
    assert sample.num_rows == _SAMPLE_ROWS


def test_sample_head_returns_none_for_empty_dataset(tmp_path):
    table = pa.table({"v": pa.array([], type=pa.list_(pa.float32()))})
    pq.write_table(table, f"{tmp_path}/empty.parquet")
    dataset = ds.dataset(str(tmp_path), format="parquet")

    assert _sample_head(dataset.head) is None


def test_columnar_dict_non_native_byte_order():
    ids = np.array([1, 2], dtype=np.dtype("int32").newbyteorder())
    vectors = np.ma.array(
        [[1.5, 2.5], [3.5, 4.5]],
        dtype=np.dtype("float32").newbyteorder(),
        mask=[[False, True], [False, False]],
    )

    table = to_arrow({"id": ids, "vector": vectors})

    assert table["id"].type == pa.int32()
    assert table["id"].to_pylist() == [1, 2]
    assert table["vector"].type == pa.list_(pa.float32(), 2)
    assert table["vector"].to_pylist() == [[1.5, None], [3.5, 4.5]]


def test_columnar_dict_numpy_unit_multiplier():
    # datetime64[3ms] counts units of three milliseconds.
    stamps = np.array([2, "NaT"], dtype="datetime64[3ms]")
    durations = np.ma.array(
        np.array([2, 4], dtype="timedelta64[3ms]"), mask=[False, True]
    )
    days = np.array([2, 2], dtype="datetime64[2D]")

    table = to_arrow({"stamp": stamps, "duration": durations, "day": days})

    assert table["stamp"].type == pa.timestamp("ms")
    assert table["stamp"].to_pylist() == [datetime(1970, 1, 1, 0, 0, 0, 6000), None]
    assert table["duration"].type == pa.duration("ms")
    assert table["duration"].to_pylist() == [timedelta(milliseconds=6), None]
    assert table["day"].to_pylist() == [date(1970, 1, 5)] * 2

    pairs = to_arrow({"pair": np.array([[2, 4]], dtype="timedelta64[5us]")})
    assert pairs["pair"].to_pylist() == [
        [timedelta(microseconds=10), timedelta(microseconds=20)]
    ]


def test_columnar_dict_numpy_unit_multiplier_range():
    # The largest counts of three nanoseconds that fit in int64 nanoseconds.
    limit = np.iinfo(np.int64).max // 3
    edges = np.array([-limit, limit], dtype="timedelta64[3ns]")
    assert to_arrow({"d": edges})["d"].cast(pa.int64()).to_pylist() == [
        -limit * 3,
        limit * 3,
    ]

    for count in (limit + 1, -limit - 1):
        with pytest.raises(OverflowError, match="out of range for timedelta64"):
            to_arrow({"d": np.array([count], dtype="timedelta64[3ns]")})

    # A masked value is written as null, so its stored count is not checked.
    masked = np.ma.array(
        np.array([2, limit + 1], dtype="timedelta64[3ns]"), mask=[False, True]
    )
    assert to_arrow({"d": masked})["d"].cast(pa.int64()).to_pylist() == [6, None]


def test_to_arrow_and_to_scannable_columnar_dict():
    from types import MappingProxyType
    from lancedb.common import data_to_reader

    raw_vecs = np.arange(12, dtype=np.float32).reshape(3, 4)
    sliced_vecs = raw_vecs[:, ::2]  # shape (3, 2), non-contiguous
    assert not sliced_vecs.flags["C_CONTIGUOUS"]

    masked_vecs = np.ma.masked_array(
        np.array([[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]], dtype=np.float32),
        mask=[[False, True], [False, False], [True, False]],
    )

    data = {
        "id": np.array([1, 2, 3], dtype=np.int64),
        "vector": np.array([[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]], dtype=np.float32),
        "sliced": sliced_vecs,
        "masked_vec": masked_vecs,
        "tag": pa.array(["a", None, "c"]),
        "score": pa.chunked_array([[0.5, None], [2.5]]),
    }
    table = to_arrow(data)
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("vector").type == pa.list_(pa.float32(), 2)
    assert table.schema.field("sliced").type == pa.list_(pa.float32(), 2)
    assert table["sliced"].to_pylist() == [[0.0, 2.0], [4.0, 6.0], [8.0, 10.0]]
    assert table["masked_vec"].to_pylist() == [[1.0, None], [3.0, 4.0], [None, 6.0]]
    assert table["tag"].to_pylist() == ["a", None, "c"]
    assert table["score"].to_pylist() == [0.5, None, 2.5]

    proxy_table = to_arrow(MappingProxyType(data))
    assert proxy_table == table

    assert data_to_reader(data).read_all() == table

    scannable = to_scannable(MappingProxyType(data))
    assert scannable.rescannable
    assert scannable.num_rows == 3
    assert scannable.schema == table.schema
    assert scannable.reader().read_all() == table
    assert scannable.reader().read_all() == table

    empty = {
        "id": np.empty((0,), dtype=np.int64),
        "vector": np.empty((0, 3), dtype=np.float64),
    }
    empty_table = to_arrow(empty)
    assert empty_table.num_rows == 0
    assert empty_table.schema.field("vector").type == pa.list_(pa.float64(), 3)


@pytest.mark.parametrize(
    "bad_data, expected_exc, expected_msg",
    [
        (
            {},
            ValueError,
            "Cannot create or add rows from a single dictionary. "
            "Use a list of dictionaries instead.",
        ),
        (
            {"id": 1, "vector": [1.0, 2.0]},
            ValueError,
            "Cannot create or add rows from a single dictionary. "
            "Use a list of dictionaries instead.",
        ),
        (
            {"id": np.array([1, 2]), "label": ["a", "b"]},
            ValueError,
            "Cannot create or add rows from a single dictionary. "
            "Use a list of dictionaries instead.",
        ),
        ({"id": np.array([1, 2]), "vector": np.ones((3, 2))}, ValueError, "length"),
        ({"vector": np.ones((2, 2, 2))}, ValueError, "ndim"),
        ({"scalar": np.array(1.0)}, ValueError, "ndim"),
        (
            {"vector": np.empty((2, 0), dtype=np.float32)},
            ValueError,
            "dimension",
        ),
        ({None: np.array([1, 2])}, TypeError, "Column names must be strings"),
        ({1: np.array([1, 2])}, TypeError, "Column names must be strings"),
        ({b"id": np.array([1, 2])}, TypeError, "Column names must be strings"),
    ],
)
def test_columnar_dict_errors(bad_data, expected_exc, expected_msg):
    with pytest.raises(expected_exc, match=expected_msg):
        to_arrow(bad_data)
    with pytest.raises(expected_exc, match=expected_msg):
        to_scannable(bad_data)


def _columnar_fixture_inputs():
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("label", pa.string()),
        ]
    )
    initial = {
        "id": np.array([1, 2], dtype=np.int64),
        "vector": np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float64),
        "label": pa.array(["a", "b"]),
    }
    grid = np.arange(8, dtype=np.float32).reshape(2, 4)
    sliced = grid[:, 1::2]
    assert not sliced.flags["C_CONTIGUOUS"]
    appended = {
        "id": np.array([3, 4], dtype=np.int64),
        "vector": sliced,
        "label": pa.array(["c", "d"]),
    }
    upsert = {
        "id": np.array([2, 5], dtype=np.int64),
        "vector": np.array([[30.0, 40.0], [50.0, 60.0]], dtype=np.float32),
        "label": pa.array(["b_updated", "e"]),
    }
    batches = [
        {
            "id": np.array([6], dtype=np.int64),
            "vector": np.array([[6.0, 7.0]], dtype=np.float32),
            "label": pa.array(["f"]),
        },
        {
            "id": np.array([7], dtype=np.int64),
            "vector": np.array([[8.0, 9.0]], dtype=np.float32),
            "label": pa.array(["g"]),
        },
    ]
    return schema, initial, appended, upsert, batches


def _assert_columnar_table_contents(result: pa.Table):
    assert result["id"].to_pylist() == [1, 2, 3, 4, 5, 6, 7]
    assert result["label"].to_pylist() == [
        "a",
        "b_updated",
        "c",
        "d",
        "e",
        "f",
        "g",
    ]
    assert result["vector"].to_pylist() == [
        [1.0, 2.0],
        [30.0, 40.0],
        [1.0, 3.0],
        [5.0, 7.0],
        [50.0, 60.0],
        [6.0, 7.0],
        [8.0, 9.0],
    ]


def test_columnar_dict_sync_table_operations(tmp_db):
    from types import MappingProxyType

    schema, initial, appended, upsert, batches = _columnar_fixture_inputs()
    table = tmp_db.create_table(
        "col_sync", data=MappingProxyType(initial), schema=schema
    )
    assert table.schema.field("vector").type == pa.list_(pa.float32(), 2)

    table.add(appended)
    table.merge_insert(
        "id"
    ).when_matched_update_all().when_not_matched_insert_all().execute(upsert)
    table.add(iter(batches))
    _assert_columnar_table_contents(table.to_arrow().sort_by("id"))

    inferred_table = tmp_db.create_table(
        "col_inferred_sync",
        data={
            "id": np.array([10, 11], dtype=np.int64),
            "vector": np.array([[1.0, 2.0], [3.0, 4.0]], dtype=np.float32),
        },
    )
    inferred_table.add_columns({"score": np.array([0.25, 0.75], dtype=np.float32)})
    assert inferred_table.to_arrow().sort_by("id")["score"].to_pylist() == [0.25, 0.75]

    zero_row = {
        "id": np.empty((0,), dtype=np.int64),
        "vector": np.empty((0, 2), dtype=np.float32),
    }
    empty_table = tmp_db.create_table("col_empty_sync", data=zero_row)
    empty_table.add(zero_row)
    assert empty_table.count_rows() == 0
    assert empty_table.schema.field("vector").type == pa.list_(pa.float32(), 2)

    iter_table = tmp_db.create_table("col_iter_sync", data=iter(batches))
    assert iter_table.schema.field("vector").type == pa.list_(pa.float32(), 2)
    assert iter_table.to_arrow().sort_by("id")["id"].to_pylist() == [6, 7]


def test_columnar_dict_legacy_merge(tmp_db):
    pytest.importorskip("lance")

    schema, initial, appended, _, _ = _columnar_fixture_inputs()
    table = tmp_db.create_table("col_legacy_merge", data=initial, schema=schema)
    table.add(appended)
    table.merge(
        {
            "id": np.array([1, 2], dtype=np.int64),
            "extra": np.array([100, 200], dtype=np.int64),
        },
        left_on="id",
    )
    assert table.to_arrow().sort_by("id")["extra"].to_pylist() == [100, 200, None, None]


@pytest.mark.asyncio
async def test_columnar_dict_async_table_operations(mem_db_async):
    schema, initial, appended, upsert, batches = _columnar_fixture_inputs()
    table = await mem_db_async.create_table("col_async", data=initial, schema=schema)
    await table.add(appended)
    await (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(upsert)
    )
    await table.add(iter(batches))
    _assert_columnar_table_contents((await table.to_arrow()).sort_by("id"))

    await table.add_columns({"tag": np.array(["x"] * 7)})
    assert (await table.to_arrow())["tag"].to_pylist() == ["x"] * 7

    zero_row = {
        "id": np.empty((0,), dtype=np.int64),
        "vector": np.empty((0, 2), dtype=np.float32),
    }
    empty_table = await mem_db_async.create_table("col_empty_async", data=zero_row)
    await empty_table.add(zero_row)
    assert await empty_table.count_rows() == 0

    iter_table = await mem_db_async.create_table("col_iter_async", data=iter(batches))
    assert (await iter_table.schema()).field("vector").type == pa.list_(pa.float32(), 2)
    assert (await iter_table.to_arrow()).sort_by("id")["id"].to_pylist() == [6, 7]


@pytest.mark.parametrize("view", [pa.list_view, pa.large_list_view])
def test_without_list_views_keeps_values_at_any_depth(view):
    plain = pa.list_ if view is pa.list_view else pa.large_list
    rows = [[1, 2], None, [], [3]]
    ints = pa.array(rows, type=view(pa.int64()))
    batch = pa.record_batch(
        {
            "ints": ints,
            "nested": pa.array(
                [[[1], [2, 3]], [], None, [[4]]], type=plain(view(pa.int64()))
            ),
            "struct": pa.StructArray.from_arrays(
                [ints, pa.array([1, 2, 3, 4])], names=["items", "n"]
            ),
            "map": pa.array(
                [[("a", [5, 6])], None, [("b", None)], []],
                type=pa.map_(pa.string(), view(pa.int64()), keys_sorted=True),
            ),
            "fixed": pa.FixedSizeListArray.from_arrays(
                pa.array(
                    [[1], [2], [3], [4], None, [], [5], [6]], type=view(pa.int64())
                ),
                2,
            ),
        }
    )

    # Slices and sparse views are rebuilt too.
    batch = batch.slice(1, 3)
    result = _without_list_views(batch)

    assert result.to_pylist() == batch.to_pylist()
    assert result.schema.field("ints").type == plain(pa.int64())
    assert result.schema.field("nested").type == plain(plain(pa.int64()))
    assert result.schema.field("struct").type == pa.struct(
        [("items", plain(pa.int64())), ("n", pa.int64())]
    )
    assert result.schema.field("map").type == pa.map_(
        pa.string(), plain(pa.int64()), keys_sorted=True
    )
    assert result.schema.field("fixed").type == pa.list_(plain(pa.int64()), 2)
    assert _without_list_views(pa.Table.from_batches([batch])).to_pylist() == (
        batch.to_pylist()
    )
    plain_batch = pa.record_batch({"x": [1, 2]})
    assert _without_list_views(plain_batch) is plain_batch


@pytest.mark.parametrize(
    "view_class,list_type",
    [(pa.ListViewArray, pa.list_), (pa.LargeListViewArray, pa.large_list)],
)
def test_append_sparse_list_view_with_nonempty_null_row(mem_db, view_class, list_type):
    source = view_class.from_arrays(
        [4, 0, 2, 1],
        [2, 3, 2, 1],
        pa.array([10, 11, 12, 13, 14, 15]),
        mask=pa.array([False, True, False, False]),
    ).slice(1)
    table = mem_db.create_table(
        "sparse_views", schema=pa.schema([("items", list_type(pa.int64()))])
    )
    table.add(iter([pa.record_batch({"items": source})]))

    assert table.to_arrow()["items"].to_pylist() == [None, [12, 13], [11]]


def test_duckdb_relation_matches_arrow_table_ingest(tmp_db):
    duckdb = pytest.importorskip("duckdb")
    from lancedb.common import data_to_reader

    con = duckdb.connect()
    initial_sql = (
        "SELECT range AS id, 'row-' || range::VARCHAR AS text, "
        "[range::FLOAT, (range + 1)::FLOAT]::FLOAT[2] AS vector "
        "FROM range(25)"
    )
    append_sql = (
        "SELECT (range + 25) AS id, 'row-' || (range + 25)::VARCHAR AS text, "
        "[(range + 25)::FLOAT, (range + 26)::FLOAT]::FLOAT[2] AS vector "
        "FROM range(10)"
    )
    upsert_sql = (
        "SELECT 0::BIGINT AS id, 'updated' AS text, [9.0, 9.0]::FLOAT[2] AS vector "
        "UNION ALL "
        "SELECT 35::BIGINT AS id, 'inserted' AS text, [7.0, 8.0]::FLOAT[2] AS vector"
    )
    overwrite_sql = (
        "SELECT range AS id, 'over-' || range::VARCHAR AS text, "
        "[range::FLOAT, (range + 2)::FLOAT]::FLOAT[2] AS vector "
        "FROM range(5)"
    )

    rel_initial = con.sql(initial_sql)
    rel_append = con.sql(append_sql)
    rel_upsert = con.sql(upsert_sql)
    rel_overwrite = con.sql(overwrite_sql)

    expected_initial = rel_initial.to_arrow_table()
    expected_append = rel_append.to_arrow_table()
    expected_upsert = rel_upsert.to_arrow_table()
    expected_overwrite = rel_overwrite.to_arrow_table()

    # to_scannable and data_to_reader match pa.Table behavior (including rescannable).
    sc = to_scannable(rel_initial)
    assert sc.rescannable
    assert sc.num_rows == expected_initial.num_rows
    assert sc.schema == expected_initial.schema
    assert sc.reader().read_all() == expected_initial
    assert sc.reader().read_all() == expected_initial
    assert data_to_reader(rel_initial).read_all() == expected_initial

    # create_table, add (append), merge_insert, and add (overwrite) match pa.Table.
    duck_tbl = tmp_db.create_table("duck_parity", rel_initial)
    arrow_tbl = tmp_db.create_table("arrow_parity", expected_initial)
    assert duck_tbl.schema == arrow_tbl.schema
    assert duck_tbl.to_arrow().sort_by("id") == arrow_tbl.to_arrow().sort_by("id")

    duck_tbl.add(rel_append)
    arrow_tbl.add(expected_append)
    assert duck_tbl.to_arrow().sort_by("id") == arrow_tbl.to_arrow().sort_by("id")

    duck_tbl.merge_insert(
        "id"
    ).when_matched_update_all().when_not_matched_insert_all().execute(rel_upsert)
    arrow_tbl.merge_insert(
        "id"
    ).when_matched_update_all().when_not_matched_insert_all().execute(expected_upsert)
    assert duck_tbl.to_arrow().sort_by("id") == arrow_tbl.to_arrow().sort_by("id")

    duck_tbl.add(rel_overwrite, mode="overwrite")
    arrow_tbl.add(expected_overwrite, mode="overwrite")
    assert duck_tbl.schema == arrow_tbl.schema
    assert duck_tbl.to_arrow().sort_by("id") == arrow_tbl.to_arrow().sort_by("id")

    # Empty relation preserves schema with zero rows, matching pa.Table.
    empty_rel = con.sql(
        "SELECT range AS id, [1.0, 2.0]::FLOAT[2] AS vector FROM range(0)"
    )
    duck_empty = tmp_db.create_table("duck_empty", empty_rel)
    arrow_empty = tmp_db.create_table("arrow_empty", empty_rel.to_arrow_table())
    assert duck_empty.schema == arrow_empty.schema
    assert duck_empty.count_rows() == 0

    # Legacy DuckDB API fallbacks (fetch_arrow_table / arrow).
    from lancedb.scannable import _duckdb_relation_to_arrow

    expected_small = pa.table({"id": [1, 2]})

    class _LegacyFetchArrowTable:
        def fetch_arrow_table(self):
            return expected_small

    class _LegacyArrowTable:
        def arrow(self):
            return expected_small

    class _LegacyArrowReader:
        def arrow(self):
            return expected_small.to_reader()

    assert _duckdb_relation_to_arrow(_LegacyFetchArrowTable()) == expected_small
    assert _duckdb_relation_to_arrow(_LegacyArrowTable()) == expected_small
    assert _duckdb_relation_to_arrow(_LegacyArrowReader()) == expected_small


def test_duckdb_relation_same_connection_embedding_writes_all_rows(tmp_db):
    duckdb = pytest.importorskip("duckdb")
    from lancedb.embeddings import EmbeddingFunctionRegistry, TextEmbeddingFunction
    from lancedb.pydantic import LanceModel, Vector

    con = duckdb.connect()
    con.execute("CREATE TABLE lookup AS SELECT 7.0::FLOAT AS bonus")

    registry = EmbeddingFunctionRegistry.get_instance()
    func_name = "_test_duckdb_same_conn_embed"

    class _SameConnEmbed(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            # Query the same DuckDB connection while embeddings are generated.
            bonus = con.sql("SELECT bonus FROM lookup").fetchall()[0][0]
            return [[float(len(t)), float(bonus)] for t in texts]

    registry.register(func_name)(_SameConnEmbed)
    try:
        fn = registry.get(func_name).create()

        class _Doc(LanceModel):
            id: int
            text: str = fn.SourceField()
            vector: Vector(2) = fn.VectorField()

        n_rows = 140_000
        rel = con.sql(f"SELECT range AS id, 'doc' AS text FROM range({n_rows})")
        tbl = tmp_db.create_table("duck_same_conn_embed", data=rel, schema=_Doc)
        assert tbl.count_rows() == n_rows

        rel2 = con.sql(
            f"SELECT (range + {n_rows}) AS id, 'doc' AS text FROM range({n_rows})"
        )
        tbl.add(rel2)
        assert tbl.count_rows() == n_rows * 2
        sample = tbl.head(1).to_pylist()[0]
        assert sample["vector"] == [3.0, 7.0]
    finally:
        registry._functions.pop(func_name, None)


def test_duckdb_relation_pragma_disable_optimizer_arrow_backed(tmp_db):
    duckdb = pytest.importorskip("duckdb")

    con = duckdb.connect()
    con.execute("PRAGMA disable_optimizer")
    rel_create = con.from_arrow(pa.table({"id": [1, 2, 3]}).to_reader())
    tbl = tmp_db.create_table("duck_oneshot", rel_create)
    assert tbl.to_arrow()["id"].to_pylist() == [1, 2, 3]

    rel_add = con.from_arrow(pa.table({"id": [4, 5, 6]}).to_reader())
    tbl.add(rel_add)
    assert tbl.to_arrow().sort_by("id")["id"].to_pylist() == [1, 2, 3, 4, 5, 6]


@pytest.mark.asyncio
async def test_duckdb_relation_async_ingest(mem_db_async):
    duckdb = pytest.importorskip("duckdb")

    con = duckdb.connect()
    rel = con.sql("SELECT range AS id, range::DOUBLE AS val FROM range(12)")
    expected = rel.to_arrow_table()

    tbl = await mem_db_async.create_table("async_duck", rel)
    assert (await tbl.to_arrow()).sort_by("id") == expected.sort_by("id")

    await tbl.add(rel)
    assert await tbl.count_rows() == 24


def test_duckdb_detection_stays_lazy(tmp_path, monkeypatch):
    import subprocess
    import sys
    import lancedb.scannable as scannable_mod

    monkeypatch.setitem(sys.modules, "duckdb", None)
    monkeypatch.setattr(scannable_mod, "_registered_modules", set())
    scannable_mod._register_optional_converters()
    assert not scannable_mod._is_duckdb_relation(object())

    code = (
        "import sys, lancedb; "
        f"db = lancedb.connect({str(tmp_path)!r}); "
        "t = db.create_table('plain', [{'id': 1}]); "
        "t.add([{'id': 2}]); "
        "assert 'duckdb' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


@pytest.mark.parametrize("container", [iter, tuple])
def test_polars_lazyframe_batch_append_and_converters(tmp_db, container):
    pl = pytest.importorskip("polars")
    from lancedb.common import data_to_reader

    lf0 = pl.LazyFrame({"id": [1], "name": ["a"]})
    expected0 = lf0.collect().to_arrow()
    assert to_arrow(lf0) == expected0
    assert data_to_reader(lf0).read_all() == expected0

    table = tmp_db.create_table("lazy_batches", lf0)
    batches = [
        pl.LazyFrame({"id": [2], "name": ["b"]}),
        pl.LazyFrame({"name": ["c"], "id": [3]}),
    ]
    table.add(container(batches))

    write = table.begin_write()
    write.add(container([pl.LazyFrame({"id": [4], "name": ["d"]})]))
    write.commit()

    assert table.to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "name": "a"},
        {"id": 2, "name": "b"},
        {"id": 3, "name": "c"},
        {"id": 4, "name": "d"},
    ]


@pytest.mark.asyncio
async def test_polars_lazyframe_batch_append_async(mem_db_async):
    pl = pytest.importorskip("polars")

    table = await mem_db_async.create_table(
        "lazy_batches_async", pl.LazyFrame({"id": [1], "name": ["a"]})
    )
    await table.add(
        (
            pl.LazyFrame({"id": [2], "name": ["b"]}),
            pl.LazyFrame({"id": [3], "name": ["c"]}),
        )
    )
    assert (await table.to_arrow()).sort_by("id").to_pylist() == [
        {"id": 1, "name": "a"},
        {"id": 2, "name": "b"},
        {"id": 3, "name": "c"},
    ]


def test_to_arrow_registers_optional_converters_on_demand(tmp_path):
    pytest.importorskip("polars")
    pytest.importorskip("duckdb")
    import subprocess
    import sys

    code = (
        "import lancedb\n"
        "from lancedb.arrow import to_arrow\n"
        f"db = lancedb.connect({str(tmp_path)!r})\n"
        "tbl = db.create_table('lazy_imports', [{'id': 1}])\n"
        "def gen_batches():\n"
        "    import polars as pl\n"
        "    import duckdb\n"
        "    yield pl.DataFrame({'id': [2]})\n"
        "    yield pl.LazyFrame({'id': [3]})\n"
        "    yield duckdb.sql('SELECT 4::BIGINT AS id')\n"
        "tbl.add(gen_batches())\n"
        "assert tbl.to_arrow().sort_by('id')['id'].to_pylist() == [1, 2, 3, 4]\n"
        "import polars as pl, duckdb\n"
        "assert to_arrow(pl.DataFrame({'id': [5]})).to_pylist() == [{'id': 5}]\n"
        "assert to_arrow(pl.LazyFrame({'id': [6]})).to_pylist() == [{'id': 6}]\n"
        "rel = duckdb.sql('SELECT 7::BIGINT AS id')\n"
        "assert to_arrow(rel).to_pylist() == [{'id': 7}]\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_optional_converter_registration_waits_for_concurrent_caller():
    import subprocess
    import sys

    import lancedb

    code = """
import builtins
import sys
import threading
import types
import pyarrow as pa
import lancedb
from lancedb import scannable

assert lancedb.__file__ == sys.argv[1]

class FakeDataFrame:
    def __init__(self, values):
        self._values = values
    def __len__(self):
        return len(self._values)
    def to_arrow(self):
        return pa.table({"id": self._values})
    def __iter__(self):
        raise AssertionError("fell back to iterable instead of waiting for converter")

class FakeLazyFrame:
    pass

fake_pl = types.ModuleType("polars")
fake_pl.DataFrame = FakeDataFrame
fake_pl.LazyFrame = FakeLazyFrame

entered = threading.Event()
release = threading.Event()
real_import = builtins.__import__
first_hook = threading.Event()

def blocking_import(name, *args, **kwargs):
    if name == "polars" and not first_hook.is_set():
        first_hook.set()
        entered.set()
        assert release.wait(timeout=10), "timed out waiting to release import"
    return real_import(name, *args, **kwargs)

scannable._registered_modules.discard("polars")
sys.modules["polars"] = fake_pl
builtins.__import__ = blocking_import

results = {}
errors = {}

def call_worker(label, fn):
    try:
        results[label] = fn().reader().read_all().to_pylist()
    except BaseException as exc:
        errors[label] = exc

target = pa.schema([("id", pa.int64())])
t1 = threading.Thread(
    target=call_worker,
    args=("first", lambda: scannable.to_scannable(FakeDataFrame([1]))),
)
t2 = threading.Thread(
    target=call_worker,
    args=("second", lambda: scannable.to_scannable(FakeDataFrame([2]))),
)
t3 = threading.Thread(
    target=call_worker,
    args=(
        "append",
        lambda: scannable._to_scannable_for_append(FakeDataFrame([3]), target),
    ),
)

try:
    t1.start()
    assert entered.wait(timeout=10)
    t2.start()
    t3.start()
    t2.join(timeout=0.2)
    t3.join(timeout=0.2)
finally:
    release.set()
    t1.join(timeout=10)
    t2.join(timeout=10)
    t3.join(timeout=10)
    builtins.__import__ = real_import

assert not errors, errors
assert results == {
    "first": [{"id": 1}],
    "second": [{"id": 2}],
    "append": [{"id": 3}],
}
"""
    result = subprocess.run(
        [sys.executable, "-c", code, lancedb.__file__],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_optional_converter_registration_retries_after_import_error():
    import subprocess
    import sys

    import lancedb

    code = """
import builtins
import sys
import types
import pyarrow as pa
import lancedb
from lancedb import scannable

assert lancedb.__file__ == sys.argv[1]

class FakeDataFrame:
    def __init__(self, values):
        self._values = values
    def __len__(self):
        return len(self._values)
    def to_arrow(self):
        return pa.table({"id": self._values})
    def __iter__(self):
        raise AssertionError("fell back to iterable after transient import error")

class FakeLazyFrame:
    pass

fake_pl = types.ModuleType("polars")
fake_pl.DataFrame = FakeDataFrame
fake_pl.LazyFrame = FakeLazyFrame

real_import = builtins.__import__
should_fail = [True]

def flaky_import(name, *args, **kwargs):
    if name == "polars" and should_fail[0]:
        should_fail[0] = False
        raise ImportError("transient failure")
    return real_import(name, *args, **kwargs)

scannable._registered_modules.discard("polars")
sys.modules["polars"] = fake_pl
builtins.__import__ = flaky_import

try:
    try:
        scannable._register_optional_converters()
    except ImportError:
        pass
    else:
        raise AssertionError("expected transient ImportError")
    assert "polars" not in scannable._registered_modules
    actual = scannable.to_scannable(FakeDataFrame([42])).reader().read_all()
    assert actual.to_pylist() == [{"id": 42}]
finally:
    builtins.__import__ = real_import
"""
    result = subprocess.run(
        [sys.executable, "-c", code, lancedb.__file__],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
