# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Polars lacks some Arrow types, so reads convert those columns."""

import warnings
from uuid import UUID

import numpy as np
import pyarrow as pa
import pytest
from packaging.version import Version

import lancedb
from lancedb.index import FTS
from lancedb.integrations.pyarrow import _PolarsDatasetAdapter
from lancedb.permutation import Permutation, Transforms
from lancedb.query_result import QueryMetadata, QueryPage
from lancedb.rerankers import MRRReranker
from lancedb.util import arrow_to_polars, to_polars_arrow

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


@pytest.mark.parametrize("index_type", [pa.int8(), pa.int32()], ids=str)
@pytest.mark.asyncio
async def test_dictionaries_of_several_fragments(tmp_path, index_type):
    """Every fragment has its own dictionary, also inside of lists and structs."""
    dictionary = pa.dictionary(index_type, pa.string())
    item = pa.struct([("x", dictionary)])
    schema = pa.schema(
        [
            ("v", dictionary),
            ("list", pa.list_(dictionary)),
            ("struct", item),
            ("structs", pa.list_(item)),
            ("map", pa.map_(pa.string(), dictionary)),
            # Older versions of Polars lose "v" if this column has several chunks.
            ("point", pa.struct([("y", pa.int64())])),
        ]
    )
    # Together, the fragments have more values than an int8 index can count.
    names = [[f"{i}-{j}" for j in range(100)] for i in range(2)]
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", schema=schema)
    for values in names:
        columns = {
            "v": values,
            "list": [[v, None] for v in values],
            "struct": [{"x": v} for v in values],
            "structs": [[{"x": v}] for v in values],
            "map": [[("k", v)] for v in values],
            "point": [{"y": i} for i in range(len(values))],
        }
        table.add(pa.table(columns, schema=schema))

    async_table = await (await lancedb.connect_async(tmp_path)).open_table("t")
    values = sum(names, [])
    for frame in [
        table.search().to_polars(),
        await async_table.query().to_polars(),
        table.to_polars().collect(),
    ]:
        assert frame["v"].to_list() == values
        assert frame["list"].to_list() == [[v, None] for v in values]
        assert frame["struct"].to_list() == [{"x": v} for v in values]
        assert frame["structs"].to_list() == [[{"x": v}] for v in values]
        assert [row[0]["value"] for row in frame["map"].to_list()] == values
        assert frame["point"].to_list() == [{"y": i % 100} for i in range(200)]


def test_null_values_in_dictionaries_of_several_fragments(tmp_path):
    """Tables with data storage version 2.0 can keep nulls in their dictionaries."""

    def rows(values):
        column = pa.DictionaryArray.from_arrays(pa.array([0, 1, None, 2]), values)
        lists = pa.ListArray.from_arrays(pa.array([0, 1, 2, 3, 4]), column)
        return pa.table(
            {"list": lists, "struct": pa.StructArray.from_arrays([column], ["x"])}
        )

    db = lancedb.connect(tmp_path)
    table = db.create_table("t", rows(["a", None, "b"]), data_storage_version="2.0")
    table.add(rows([None, "c", "a"]))
    values = ["a", None, None, "b", None, "c", None, "a"]
    frame = table.search().to_polars()
    assert frame["list"].to_list() == [[value] for value in values]
    assert frame["struct"].to_list() == [{"x": value} for value in values]


@pytest.mark.parametrize("nulls", [False, True])
def test_sliced_fixed_size_lists_keep_their_values(nulls):
    """Polars gets only the list values that belong to the rows of a slice."""
    values = [[i, i + 1] for i in range(12)]
    if nulls:
        values[5] = None
    vector = pa.array(values, pa.list_(pa.float32(), 2))
    storage = pa.array(values, pa.list_(pa.int64(), 2))
    half = pa.list_(pa.float16(), 2)
    items = [v and [{"x": x} for x in v] for v in values]
    data = pa.table(
        {
            "vector": pa.chunked_array([vector.slice(0, 7), vector.slice(7)]),
            "half": vector.cast(half),
            "tensor": pa.ExtensionArray.from_storage(
                pa.fixed_shape_tensor(pa.int64(), [2]), storage
            ),
            "structs": pa.array(items, pa.list_(pa.struct([("x", pa.int64())]), 2)),
            # The conversion casts these columns, which slices the inner lists.
            "in_struct": pa.array([{"v": v} for v in values], pa.struct([("v", half)])),
            "in_list": pa.array([[v] for v in values], pa.list_(half)),
            "in_map": pa.array(
                [[("k", v)] for v in values], pa.map_(pa.string(), half)
            ),
            "point": pa.array([{"x": i} for i in range(12)]),
            "kind": pa.array(["a", "b"] * 6).dictionary_encode(),
        }
    )
    # Older versions of Polars lose "kind" if "point" has several chunks.
    assert to_polars_arrow(data)["point"].num_chunks == 1
    for start, length in [(0, 12), (0, 8), (4, 6), (5, 1), (6, 0)]:
        rows = slice(start, start + length)
        table = data.slice(start, length)
        frames = [arrow_to_polars(table)]
        if length:
            batch = table.combine_chunks().to_batches()[0]
            frames.append(Transforms.arrow2polars(batch))
        for frame in frames:
            for name in ["vector", "half", "tensor"]:
                assert frame[name].to_list() == values[rows]
            assert frame["structs"].to_list() == items[rows]
            assert frame["in_struct"].to_list() == [{"v": v} for v in values[rows]]
            assert frame["in_list"].to_list() == [[v] for v in values[rows]]
            pairs = [[{"key": "k", "value": v}] for v in values[rows]]
            assert frame["in_map"].to_list() == pairs
            assert frame["kind"].to_list() == (["a", "b"] * 6)[rows]


@pytest.mark.asyncio
async def test_hybrid_to_polars_reads_null_vectors(tmp_path):
    vectors = [None if i == 0 else [float(i), 0.0] for i in range(25)]
    data = pa.table(
        {
            "id": range(25),
            "text": ["rocket" if i == 0 else f"planet {i}" for i in range(25)],
            "vector": pa.array(vectors, pa.list_(pa.float32(), 2)),
        }
    )
    table = lancedb.connect(tmp_path).create_table("test", data)
    table.create_index("text", config=FTS())
    async_table = await (await lancedb.connect_async(tmp_path)).open_table("test")
    query = async_table.query().nearest_to([1.0, 0.0]).nearest_to_text("rocket")
    frames = [await query.limit(5).to_polars()]
    query = table.search(query_type="hybrid").vector([1.0, 0.0]).text("rocket")
    frames.append(query.rerank(MRRReranker()).limit(5).to_polars())
    for frame in frames:
        ids = frame["id"].to_list()
        assert len(ids) == 5 and 0 in ids
        assert frame["vector"].to_list() == [vectors[i] for i in ids]


def test_permutation_polars_format_reads_extension_types(extension_table):
    table, values, dtype = extension_table
    permutation = Permutation.identity(table)
    for reader in [
        permutation.with_format("polars"),
        permutation.with_transform(Transforms.arrow2polars),
    ]:
        _check(reader.__getitems__([0, 1]), values, dtype)


@pytest.fixture
def enum_table(tmp_path):
    """A table created from Polars Enum columns, which then gets another value."""
    if Version(pl.__version__) < Version("1.32"):
        pytest.skip("Older versions of Polars ignore the categories")
    data = pl.DataFrame({"id": [1, 2], "v": ["a", None], "kept": ["a", "b"]})
    enum = pl.Enum(["a", "b"])
    data = data.with_columns(pl.col("v", "kept").cast(enum))
    data = data.with_columns(struct=pl.struct(x="v"), list=pl.concat_list("kept", "v"))
    table = lancedb.connect(tmp_path).create_table("test", data)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        for frame in [table.search().to_polars(), table.to_polars().collect()]:
            assert frame.schema == data.schema
    row = {"v": "c", "kept": "a", "struct": {"x": "c"}, "list": ["a", "c"]}
    table.add([{"id": 3, **row}])
    return table


def _check_enums(frame):
    frame = frame.sort("id")
    assert frame["v"].to_list() == ["a", None, "c"]
    assert frame["struct"].to_list() == [{"x": "a"}, {"x": None}, {"x": "c"}]
    assert frame["list"].to_list() == [["a", "a"], ["b", None], ["a", "c"]]
    assert frame["v"].dtype == pl.Categorical
    # A column with only known values stays an Enum.
    assert frame["kept"].dtype == pl.Enum(["a", "b"])
    assert frame["kept"].to_list() == ["a", "b", "a"]


@pytest.mark.asyncio
async def test_query_to_polars_keeps_values_outside_an_enum(enum_table, tmp_path):
    _check_enums(enum_table.search().to_polars())
    known = enum_table.search().where("id < 3").to_polars()
    assert known["v"].dtype == pl.Enum(["a", "b"])
    unnamed = enum_table.search().select({"column_0": "id", "": "v"}).to_polars()
    assert unnamed.to_dict(as_series=False) == {
        "column_0": [1, 2, 3],
        "column_1": ["a", None, "c"],
    }
    data = enum_table.search().to_arrow()
    page = QueryPage(data.to_batches(), data.schema, None, QueryMetadata(None))
    _check_enums(page.to_polars())
    reader = Permutation.identity(enum_table).with_format("polars")
    _check_enums(reader.__getitems__([0, 1, 2]))
    table = await (await lancedb.connect_async(tmp_path)).open_table("test")
    _check_enums(await table.query().to_polars())


def test_table_to_polars_warns_about_values_outside_an_enum(enum_table):
    lazy = enum_table.to_polars()
    with pytest.warns(UserWarning, match=r"\['v', 'struct', 'list'\].*Polars Enum"):
        assert lazy.collect().shape == (3, 5)
