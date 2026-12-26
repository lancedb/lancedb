# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Polars lacks some Arrow types, so reads convert those columns."""

from uuid import UUID

import numpy as np
import pyarrow as pa
import pytest

import lancedb
from lancedb.integrations.pyarrow import _PolarsDatasetAdapter
from lancedb.permutation import Permutation, Transforms
from lancedb.query_result import QueryMetadata, QueryPage
from lancedb.util import to_polars_arrow

pl = pytest.importorskip("polars")

UUID_BYTES = UUID(int=7).bytes


def _extension(name: str) -> dict:
    # PyArrow 16 has no classes for these types, only the field metadata.
    return {"ARROW:extension:name": name, "ARROW:extension:metadata": ""}


JSON = pa.field("v", pa.string(), metadata=_extension("arrow.json"))
UUIDS = pa.field("v", pa.binary(16), metadata=_extension("arrow.uuid"))

COLUMNS = {
    "json": (JSON, ['{"a":1}', None], pl.String),
    "uuid": (UUIDS, [UUID_BYTES, None], pl.Binary),
    "nested": (
        pa.field("v", pa.struct([UUIDS, pa.field("j", pa.list_(JSON))])),
        [{"v": UUID_BYTES, "j": ['{"a":1}', None]}, {"v": None, "j": None}],
        pl.Struct({"v": pl.Binary, "j": pl.List(pl.String)}),
    ),
    "map": (
        pa.field("v", pa.map_(pa.string(), pa.int32())),
        [[{"key": "a", "value": 1}, {"key": "b", "value": None}], None],
        pl.List(pl.Struct({"key": pl.String, "value": pl.Int32})),
    ),
    "nested map": (
        pa.field("v", pa.struct([pa.field("m", pa.map_(pa.string(), pa.float16()))])),
        [{"m": [{"key": "a", "value": np.float16(1.5)}]}, {"m": None}],
        pl.Struct({"m": pl.List(pl.Struct({"key": pl.String, "value": pl.Float32}))}),
    ),
    "dictionary": (
        pa.field("v", pa.dictionary(pa.int8(), pa.int64())),
        [5, None],
        pl.Int64,
    ),
    "nested dictionary": (
        pa.field(
            "v",
            pa.struct(
                [
                    pa.field("b", pa.dictionary(pa.int8(), pa.binary())),
                    pa.field("s", pa.dictionary(pa.int8(), pa.string())),
                ]
            ),
        ),
        [{"b": b"a", "s": "x"}, {"b": None, "s": "y"}],
        pl.Struct({"b": pl.Binary, "s": pl.Categorical}),
    ),
    "float16": (
        pa.field("v", pa.float16()),
        [np.float16(1.5), None],
        pl.Float32,
    ),
    "float16 vector": (
        pa.field("v", pa.list_(pa.float16(), 2)),
        [[np.float16(1.5), np.float16(-2)], [np.float16(0), np.float16(4)]],
        pl.Array(pl.Float32, 2),
    ),
}


@pytest.fixture(params=[*COLUMNS, "tensor"])
def extension_table(request, tmp_path):
    ids = pa.array([1, 2])
    if request.param == "tensor":
        tensor_type = pa.fixed_shape_tensor(pa.float32(), [2])
        values = [[1.0, 2.0], [3.0, 4.0]]
        storage = pa.array(values, tensor_type.storage_type)
        column = pa.ExtensionArray.from_storage(tensor_type, storage)
        data = pa.table({"id": ids, "v": column})
        dtype = pl.Array(pl.Float32, 2)
    else:
        field, values, dtype = COLUMNS[request.param]
        schema = pa.schema([pa.field("id", pa.int64()), field])
        data = pa.Table.from_arrays([ids, pa.array(values, field.type)], schema=schema)
    table = lancedb.connect(tmp_path).create_table("test", data)
    return table, values, dtype


def _check(frame, values, dtype):
    frame = frame.sort("id")
    assert frame["id"].to_list() == [1, 2]
    assert frame["v"].dtype == dtype
    actual = frame["v"].to_list()
    assert [v.to_list() if isinstance(v, pl.Series) else v for v in actual] == values


def test_query_to_polars_reads_extension_types(extension_table):
    table, values, dtype = extension_table
    _check(table.search().to_polars(), values, dtype)
    data = table.search().to_arrow()
    page = QueryPage(data.to_batches(), data.schema, None, QueryMetadata(None))
    _check(page.to_polars(), values, dtype)
    empty = table.search().where("id > 2").to_polars()
    assert empty.shape == (0, 2)
    assert empty["v"].dtype == dtype


@pytest.mark.asyncio
async def test_async_query_to_polars_reads_extension_types(extension_table, tmp_path):
    _, values, dtype = extension_table
    table = await (await lancedb.connect_async(tmp_path)).open_table("test")
    _check(await table.query().to_polars(), values, dtype)


def test_table_to_polars_reads_extension_types(extension_table):
    table, values, dtype = extension_table
    lazy = table.to_polars()
    assert lazy.collect_schema()["v"] == dtype
    _check(lazy.collect(), values, dtype)
    assert lazy.filter(pl.col("id") > 1).select("id").collect()["id"].to_list() == [2]

    # Polars reads a limited scan with head() instead of to_table().
    dataset = _PolarsDatasetAdapter(table)
    scan = pl.scan_pyarrow_dataset(dataset)
    for limited in [lazy.head(1).collect(), scan.head(1).collect()]:
        assert limited.shape == (1, 2)
        assert limited["v"].dtype == dtype

    # Polars 1.40 and later read both kinds of scan with to_batches().
    batches = list(dataset.to_batches())
    assert all(batch.schema == dataset.schema for batch in batches)
    _check(pl.from_arrow(batches), values, dtype)


@pytest.mark.parametrize(
    "value_type",
    [
        pa.string(),
        pa.large_string(),
        pa.string_view(),
        pa.binary(),
        pa.binary_view(),
        pa.int64(),
    ],
)
def test_dictionaries_keep_their_values_and_nulls(value_type):
    """Null values in a dictionary stay null, and views can be read, at any depth."""
    first, second = (1, 2) if pa.types.is_integer(value_type) else ("a", "b")
    if "binary" in str(value_type):
        first, second = b"a", b"b"
    dictionary = pa.array([first, None, second], value_type)
    column = pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 2]), dictionary)
    entries = pa.StructArray.from_arrays([pa.array(["k"] * 4), column], ["key", "x"])
    tensor = pa.ExtensionArray.from_storage(
        pa.fixed_shape_tensor(column.type, [1]),
        pa.FixedSizeListArray.from_arrays(column, 1),
    )
    data = pa.table(
        {
            "v": column,
            "struct": pa.StructArray.from_arrays([column], ["x"]),
            "list": pa.ListArray.from_arrays(pa.array([0, 1, 1, 3, 4]), column),
            "fixed": pa.FixedSizeListArray.from_arrays(entries, 1),
            "tensor": tensor,
            "tensors": pa.StructArray.from_arrays([tensor], ["x"]),
        }
    )
    expected = [first, None, None, second]
    for table, values in [(data, expected), (data.slice(1), expected[1:])]:
        frame = Transforms.arrow2polars(table.combine_chunks().to_batches()[0])
        assert frame["v"].to_list() == values
        assert [row["x"] for row in frame["struct"].to_list()] == values
        assert [row[0]["x"] for row in frame["fixed"].to_list()] == values
        assert frame["tensor"].to_list() == [[value] for value in values]
        assert [row["x"] for row in frame["tensors"].to_list()] == [[v] for v in values]
        lists = [[first], [], [None, None], [second]]
        assert frame["list"].to_list() == lists[4 - len(values) :]
        is_text = isinstance(first, str)
        assert (frame["v"].dtype == pl.Categorical) == is_text

    empty = to_polars_arrow(pa.Table.from_batches([], schema=data.schema))
    assert empty.schema == to_polars_arrow(data).schema


def test_permutation_polars_format_reads_extension_types(extension_table):
    table, values, dtype = extension_table
    permutation = Permutation.identity(table)
    for reader in [
        permutation.with_format("polars"),
        permutation.with_transform(Transforms.arrow2polars),
    ]:
        _check(reader.__getitems__([0, 1]), values, dtype)
