# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import inspect
import json
import sys
import warnings
from collections import OrderedDict, defaultdict
from datetime import date, datetime, time, timedelta, timezone
from enum import Enum
from typing import (
    Annotated,
    Any,
    Dict,
    List,
    Literal,
    NewType,
    Optional,
    Tuple,
    Union,
)

import numpy as np
import pyarrow as pa
from typing import FrozenSet, Set
import pydantic
import pytest
import collections.abc
from typing import Mapping, Sequence
import lancedb.pydantic
from lancedb.conftest import MockTextEmbeddingFunction
from lancedb.index import FTS
from lancedb.pydantic import (
    LanceModel,
    MultiVector,
    Vector,
    model_to_dict,
    pydantic_to_schema,
)
from packaging.version import Version
from pydantic import BaseModel
from pydantic import Field
from pydantic.alias_generators import to_camel
from typing_extensions import TypeAliasType


def test_pydantic_to_arrow():
    class StructModel(pydantic.BaseModel):
        a: str
        b: Optional[float]

    class TestModel(pydantic.BaseModel):
        id: int
        s: str
        vec: list[float]
        li: list[int]
        lili: list[list[float]]
        litu: list[tuple[float, float]]
        opt: Optional[str] = None
        st: StructModel
        dt: date
        dtt: datetime
        dt_with_tz: datetime = Field(json_schema_extra={"tz": "Asia/Shanghai"})
        # d: dict

    # TODO: test we can actually convert the model into data.
    # m = TestModel(
    #     id=1,
    #     s="hello",
    #     vec=[1.0, 2.0, 3.0],
    #     li=[2, 3, 4],
    #     lili=[[2.5, 1.5], [3.5, 4.5], [5.5, 6.5]],
    #     litu=[(2.5, 1.5), (3.5, 4.5), (5.5, 6.5)],
    #     st=StructModel(a="a", b=1.0),
    #     dt=date.today(),
    #     dtt=datetime.now(),
    #     dt_with_tz=datetime.now(pytz.timezone("Asia/Shanghai")),
    # )

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.int64(), False),
            pa.field("s", pa.utf8(), False),
            pa.field("vec", pa.list_(pa.float64()), False),
            pa.field("li", pa.list_(pa.int64()), False),
            pa.field("lili", pa.list_(pa.list_(pa.float64())), False),
            pa.field("litu", pa.list_(pa.list_(pa.float64())), False),
            pa.field("opt", pa.utf8(), True),
            pa.field(
                "st",
                pa.struct(
                    [pa.field("a", pa.utf8(), False), pa.field("b", pa.float64(), True)]
                ),
                False,
            ),
            pa.field("dt", pa.date32(), False),
            pa.field("dtt", pa.timestamp("us"), False),
            pa.field("dt_with_tz", pa.timestamp("us", tz="Asia/Shanghai"), False),
        ]
    )
    assert schema == expect_schema


def test_optional_types_py310():
    class TestModel(pydantic.BaseModel):
        a: str | None
        b: None | str
        c: Optional[str]

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("a", pa.utf8(), True),
            pa.field("b", pa.utf8(), True),
            pa.field("c", pa.utf8(), True),
        ]
    )
    assert schema == expect_schema


def test_optional_structs():
    class SplitInfo(pydantic.BaseModel):
        start_frame: int
        end_frame: int

    class TestModel(pydantic.BaseModel):
        id: str
        split: SplitInfo | None = None

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.utf8(), False),
            pa.field(
                "split",
                pa.struct(
                    [
                        pa.field("start_frame", pa.int64(), False),
                        pa.field("end_frame", pa.int64(), False),
                    ]
                ),
                True,
            ),
        ]
    )
    assert schema == expect_schema


def test_nested_root_models_use_their_root_type():
    class Tags(pydantic.RootModel[list[str]]):
        pass

    class MaybeTags(pydantic.RootModel[Optional[list[str]]]):
        pass

    class TestModel(LanceModel):
        tags: Tags
        maybe_tags: MaybeTags

    row = TestModel(tags=["news", "python"], maybe_tags=None)
    schema = pydantic_to_schema(TestModel)

    assert schema == pa.schema(
        [
            pa.field("tags", pa.list_(pa.utf8()), False),
            pa.field("maybe_tags", pa.list_(pa.utf8()), True),
        ]
    )
    assert pa.Table.from_pylist([model_to_dict(row)], schema=schema).to_pylist() == [
        {"tags": ["news", "python"], "maybe_tags": None}
    ]


def test_optional_struct_list_py310():
    class SplitInfo(pydantic.BaseModel):
        start_frame: int
        end_frame: int

    class TestModel(pydantic.BaseModel):
        id: str
        splits: list[SplitInfo] | None = None

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.utf8(), False),
            pa.field(
                "splits",
                pa.list_(
                    pa.struct(
                        [
                            pa.field("start_frame", pa.int64(), False),
                            pa.field("end_frame", pa.int64(), False),
                        ]
                    )
                ),
                True,
            ),
        ]
    )
    assert schema == expect_schema


def test_nested_struct_list():
    class SplitInfo(pydantic.BaseModel):
        start_frame: int
        end_frame: int

    class TestModel(pydantic.BaseModel):
        id: str
        splits: list[SplitInfo]

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.utf8(), False),
            pa.field(
                "splits",
                pa.list_(
                    pa.struct(
                        [
                            pa.field("start_frame", pa.int64(), False),
                            pa.field("end_frame", pa.int64(), False),
                        ]
                    )
                ),
                False,
            ),
        ]
    )
    assert schema == expect_schema


def test_bare_generic_raises_type_error():
    # A bare, unparameterised List/Tuple has no element type to map to Arrow.
    # It should raise a clear TypeError, not crash with AttributeError: __args__.
    for bare in (List, Tuple):

        class TestModel(pydantic.BaseModel):
            items: bare

        with pytest.raises(TypeError, match="unsupported type"):
            pydantic_to_schema(TestModel)


def test_tuple_with_mixed_element_types_raises_type_error():
    # An Arrow list has one element type, so Tuple[int, str] has no Arrow
    # equivalent. It used to map to list<int64> and fail later, on write.
    class TestModel(pydantic.BaseModel):
        pair: Tuple[int, str]

    with pytest.raises(TypeError, match="same type"):
        pydantic_to_schema(TestModel)


def test_homogeneous_tuples_map_to_lists():
    class TestModel(pydantic.BaseModel):
        pair: Tuple[int, int]
        many: Tuple[float, ...]

    schema = pydantic_to_schema(TestModel)

    assert schema.field("pair").type == pa.list_(pa.int64())
    assert schema.field("many").type == pa.list_(pa.float64())


UserId = NewType("UserId", int)
Label = NewType("Label", str)
SubLabel = NewType("SubLabel", Label)


def test_new_types_map_to_their_supertype():
    class TestModel(pydantic.BaseModel):
        user: UserId
        maybe_user: Optional[UserId]
        labels: List[Label]
        sub: SubLabel

    schema = pydantic_to_schema(TestModel)

    assert schema.field("user").type == pa.int64()
    assert not schema.field("user").nullable
    assert schema.field("maybe_user").type == pa.int64()
    assert schema.field("maybe_user").nullable
    assert schema.field("labels").type == pa.list_(pa.utf8())
    assert schema.field("sub").type == pa.utf8()


UserIdAlias = TypeAliasType("UserIdAlias", int)
MaybeLabel = TypeAliasType("MaybeLabel", Optional[str])
Scores = TypeAliasType("Scores", List[float])
NewTypeAlias = TypeAliasType("NewTypeAlias", UserId)
VectorAlias = TypeAliasType("VectorAlias", Vector(2))
StrictVectorAlias = TypeAliasType("StrictVectorAlias", Vector(2, nullable=False))
MultiVectorAlias = TypeAliasType("MultiVectorAlias", MultiVector(2))
MaybeLiteral = TypeAliasType("MaybeLiteral", Literal["a", None])


class FrozenPoint(pydantic.BaseModel):
    model_config = pydantic.ConfigDict(frozen=True)
    x: int


PointAlias = TypeAliasType("PointAlias", FrozenPoint)


def test_type_aliases_map_to_their_value():
    class TestModel(pydantic.BaseModel):
        user: UserIdAlias
        maybe_user: Optional[UserIdAlias]
        label: MaybeLabel
        labels: List[MaybeLabel]
        by_name: Dict[str, MaybeLabel]
        scores: Scores
        new_type: NewTypeAlias

    schema = pydantic_to_schema(TestModel)

    assert schema == pa.schema(
        [
            pa.field("user", pa.int64(), False),
            pa.field("maybe_user", pa.int64(), True),
            pa.field("label", pa.utf8(), True),
            pa.field("labels", pa.list_(pa.utf8()), False),
            pa.field("by_name", pa.map_(pa.utf8(), pa.utf8()), False),
            pa.field("scores", pa.list_(pa.float64()), False),
            pa.field("new_type", pa.int64(), False),
        ]
    )


def test_vector_aliases_keep_their_nullability():
    class Direct(pydantic.BaseModel):
        vector: Vector(2)
        strict: Vector(2, nullable=False)
        multi: MultiVector(2)

    class Aliased(pydantic.BaseModel):
        vector: VectorAlias
        strict: StrictVectorAlias
        multi: MultiVectorAlias

    schema = pydantic_to_schema(Aliased)

    assert schema == pydantic_to_schema(Direct)
    assert [field.nullable for field in schema] == [True, False, True]


def test_vector_alias_accepts_null_vectors(mem_db):
    class TestModel(LanceModel):
        id: int
        vector: VectorAlias

    table = mem_db.create_table("test_vector_alias", schema=TestModel)
    table.add([{"id": 1, "vector": [1.0, 2.0]}, {"id": 2, "vector": None}])

    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0], None]


def test_optional_of_nullable_type_alias():
    class TestModel(pydantic.BaseModel):
        label: Optional[MaybeLabel]
        literal: Optional[MaybeLiteral]
        labels: List[Optional[MaybeLabel]]

    assert pydantic_to_schema(TestModel) == pa.schema(
        [
            pa.field("label", pa.utf8(), True),
            pa.field("literal", pa.utf8(), True),
            pa.field("labels", pa.list_(pa.utf8()), False),
        ]
    )


@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.10"),
    reason="older Pydantic versions cannot build a set of aliased models",
)
def test_set_of_aliased_models_is_rejected():
    class TestModel(pydantic.BaseModel):
        points: Set[PointAlias]

    with pytest.raises(TypeError, match="cannot dump a set of models"):
        pydantic_to_schema(TestModel)


@pytest.mark.skipif(sys.version_info < (3, 12), reason="needs the type statement")
@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.10"),
    reason="older Pydantic versions do not support the type statement",
)
@pytest.mark.parametrize("annotation", ["Tree", "frozenset[Tree]"])
def test_recursive_type_alias_is_rejected(annotation):
    # The type statement is a syntax error before Python 3.12.
    namespace = {}
    exec("type Tree = tuple[Tree, ...]", namespace)
    model = pydantic.create_model("TestModel", tree=(eval(annotation, namespace), ...))

    with pytest.raises(TypeError, match="unsupported type Tree"):
        pydantic_to_schema(model)


def test_type_alias_vector_field():
    embedding = MockTextEmbeddingFunction.create()

    class TestModel(LanceModel):
        text: str = embedding.SourceField()
        vector: Scores = embedding.VectorField()

    field = TestModel.to_arrow_schema().field("vector")
    assert field.type == pa.list_(pa.float32(), embedding.ndims())
    assert field.nullable


def test_type_alias_round_trip(mem_db):
    class TestModel(LanceModel):
        user: UserIdAlias
        label: MaybeLabel = None

    rows = [TestModel(user=1, label="a"), TestModel(user=2)]
    table = mem_db.create_table("test_type_alias", schema=TestModel)
    table.add(rows)

    assert table.search().to_pydantic(TestModel) == rows


def test_dicts_map_to_maps():
    class Point(pydantic.BaseModel):
        x: int
        y: int

    class TestModel(pydantic.BaseModel):
        tags: dict[str, str]
        legacy_tags: Dict[str, str]
        counts: dict[str, Optional[int]]
        by_id: dict[int, str]
        by_day: dict[date, float]
        lists: Optional[dict[str, List[float]]] = None
        nested: dict[str, dict[str, int]]
        points: dict[str, Optional[Point]]
        vectors: dict[str, Vector(2)]

    schema = pydantic_to_schema(TestModel)

    point = pa.struct(
        [pa.field("x", pa.int64(), False), pa.field("y", pa.int64(), False)]
    )
    assert schema.field("tags").type == pa.map_(pa.utf8(), pa.utf8())
    assert not schema.field("tags").nullable
    assert schema.field("legacy_tags").type == pa.map_(pa.utf8(), pa.utf8())
    assert schema.field("counts").type == pa.map_(pa.utf8(), pa.int64())
    assert schema.field("by_id").type == pa.map_(pa.int64(), pa.utf8())
    assert schema.field("by_day").type == pa.map_(pa.date32(), pa.float64())
    assert schema.field("lists").type == pa.map_(pa.utf8(), pa.list_(pa.float64()))
    assert schema.field("lists").nullable
    assert schema.field("nested").type == pa.map_(
        pa.utf8(), pa.map_(pa.utf8(), pa.int64())
    )
    assert schema.field("points").type == pa.map_(pa.utf8(), point)
    assert schema.field("vectors").type == pa.map_(pa.utf8(), pa.list_(pa.float32(), 2))


def test_dict_round_trip(tmp_path):
    import lancedb

    class Point(pydantic.BaseModel):
        x: int
        y: int

    class Row(LanceModel):
        id: int
        tags: dict[str, str]
        counts: Optional[dict[int, Optional[int]]] = None
        points: dict[str, Optional[Point]] = {}

    rows = [
        Row(
            id=1,
            tags={"a": "x", "b": "y"},
            counts={1: 1, 2: None},
            points={"p": Point(x=1, y=2), "q": None},
        ),
        Row(id=2, tags={}),
    ]
    table = lancedb.connect(tmp_path).create_table("dicts", rows, schema=Row)
    assert table.schema == Row.to_arrow_schema()
    assert table.search().to_arrow().to_pylist() == [
        {
            "id": 1,
            "tags": [("a", "x"), ("b", "y")],
            "counts": [(1, 1), (2, None)],
            "points": [("p", {"x": 1, "y": 2}), ("q", None)],
        },
        {"id": 2, "tags": [], "counts": None, "points": []},
    ]


@pytest.mark.parametrize("bare_dict", [dict, Dict])
def test_bare_dict_raises_type_error(bare_dict):
    class TestModel(pydantic.BaseModel):
        tags: bare_dict

    with pytest.raises(TypeError, match="key and value types"):
        pydantic_to_schema(TestModel)


class _Point(pydantic.BaseModel):
    x: int
    y: int


class _DictRow(LanceModel):
    id: int
    tags: dict[str, str]
    nested: dict[str, dict[str, int]] = {}
    points: list[dict[str, _Point]] = []


_DICT_ROWS = [
    _DictRow(
        id=1,
        tags={"a": "x"},
        nested={"n": {"m": 1}},
        points=[{"p": _Point(x=1, y=2)}],
    ),
    _DictRow(id=2, tags={}),
]


def test_dict_to_pydantic_round_trip(mem_db):
    table = mem_db.create_table("dicts", _DICT_ROWS, schema=_DictRow)

    assert table.search().to_pydantic(_DictRow) == _DICT_ROWS


@pytest.mark.asyncio
async def test_dict_to_pydantic_round_trip_async(mem_db_async):
    table = await mem_db_async.create_table("dicts", _DICT_ROWS, schema=_DictRow)

    assert await table.query().to_pydantic(_DictRow) == _DICT_ROWS


class _DictInputRow(LanceModel):
    id: int
    tags: dict[str, str]
    counts: dict[int, int] = {}
    point: Optional[_Point] = None
    labels: Optional[dict[str, list[str]]] = None


@pytest.mark.parametrize("input_type", ["rows", "pandas", "iterator"])
@pytest.mark.parametrize("operation", ["create", "add"])
def test_dict_rows_write_to_map_columns(mem_db, operation, input_type):
    rows = [
        {
            "id": 1,
            "tags": {"a": "x"},
            "counts": {1: 2},
            "point": None,
            "labels": {"l": ["m"]},
        },
        {"id": 2, "tags": {}, "counts": {}, "point": None, "labels": None},
    ]
    if input_type == "pandas":
        pd = pytest.importorskip("pandas")

        data = pd.DataFrame(rows)
    elif input_type == "iterator":
        # One batch per row, so each batch is converted on its own.
        data = iter([rows[:1], rows[1:]])
    else:
        data = rows
    if operation == "create":
        table = mem_db.create_table("dicts", data, schema=_DictInputRow)
    else:
        table = mem_db.create_table("dicts", schema=_DictInputRow)
        table.add(data)

    # Nullability is not compared: tables created from dict rows are nullable.
    assert [(field.name, field.type) for field in table.schema] == [
        (field.name, field.type) for field in _DictInputRow.to_arrow_schema()
    ]
    assert sorted(table.search().to_pydantic(_DictInputRow), key=lambda r: r.id) == [
        _DictInputRow(id=1, tags={"a": "x"}, counts={1: 2}, labels={"l": ["m"]}),
        _DictInputRow(id=2, tags={}, counts={}),
    ]


_QUANTITIES_SCHEMA = pa.schema(
    [
        (
            "info",
            pa.struct(
                [
                    ("tags", pa.map_(pa.int64(), pa.string())),
                    ("quantity", pa.int64()),
                ]
            ),
        )
    ]
)


@pytest.mark.parametrize("input_type", ["rows", "pandas"])
@pytest.mark.parametrize(
    "info",
    [{"tags": None, "quantity": 2.7}, {"tags": {1.5: "a", 1.8: "b"}, "quantity": 1}],
    ids=["sibling", "key"],
)
def test_fractional_values_next_to_maps_are_rejected(mem_db, input_type, info):
    rows = [{"info": info}]
    if input_type == "pandas":
        pd = pytest.importorskip("pandas")

        data = pd.DataFrame(rows)
    else:
        data = rows
    with pytest.raises((RuntimeError, pa.ArrowInvalid), match="truncated"):
        mem_db.create_table("quantities", data, schema=_QUANTITIES_SCHEMA)


@pytest.mark.skipif(not hasattr(pa, "json_"), reason="requires PyArrow JSON type")
@pytest.mark.parametrize("input_type", ["rows", "pandas"])
def test_json_next_to_maps_is_encoded(tmp_path, input_type):
    import lancedb

    schema = pa.schema(
        [
            ("id", pa.int64()),
            (
                "info",
                pa.struct(
                    [
                        ("tags", pa.map_(pa.string(), pa.string())),
                        ("value", pa.json_()),
                    ]
                ),
            ),
        ]
    )
    table = lancedb.connect(tmp_path).create_table(
        "json_maps",
        schema=schema,
        storage_options={"new_table_data_storage_version": "2.2"},
    )
    rows = [{"id": 1, "info": {"tags": None, "value": '{"x": 1}'}}]
    if input_type == "pandas":
        pd = pytest.importorskip("pandas")

        table.add(pd.DataFrame(rows))
    else:
        table.add(rows)

    result = table.search().where("json_extract(info.value, '$.x') = '1'").to_arrow()
    assert result["id"].to_pylist() == [1]


class _TimeKeyRow(LanceModel):
    id: int
    values: dict[time, str] = {}
    nested: dict[str, dict[time, str]] = {}


@pytest.mark.parametrize("input_type", ["rows", "pandas"])
@pytest.mark.parametrize("operation", ["create", "add"])
@pytest.mark.parametrize("column", ["values", "nested"])
def test_timezone_aware_time_dict_keys_in_rows_are_rejected(
    mem_db, operation, input_type, column
):
    keys = {
        time(12, tzinfo=timezone.utc): "utc",
        time(12, tzinfo=timezone(timedelta(hours=1))): "plus1",
    }
    rows = [
        {
            "id": 1,
            "values": keys if column == "values" else {},
            "nested": {"n": keys} if column == "nested" else {},
        }
    ]
    if input_type == "pandas":
        pd = pytest.importorskip("pandas")

        data = pd.DataFrame(rows)
    else:
        data = rows
    with pytest.raises(ValueError, match="timezone-naive"):
        if operation == "create":
            mem_db.create_table("times", data, schema=_TimeKeyRow)
        else:
            mem_db.create_table("times", schema=_TimeKeyRow).add(data)


def test_timezone_aware_time_dict_keys_are_rejected(tmp_path):
    import lancedb

    class Row(LanceModel):
        values: dict[time, str]

    row = Row(
        values={
            time(12, tzinfo=timezone.utc): "utc",
            time(12, tzinfo=timezone(timedelta(hours=1))): "plus1",
        }
    )
    with pytest.raises(ValueError, match="timezone-naive"):
        lancedb.connect(tmp_path).create_table("times", [row], schema=Row)


def test_optional_dict_keys_raise_type_error():
    class TestModel(pydantic.BaseModel):
        tags: dict[Optional[str], int]

    with pytest.raises(TypeError, match="Map keys cannot be null"):
        pydantic_to_schema(TestModel)


def test_nested_struct_list_optional():
    class SplitInfo(pydantic.BaseModel):
        start_frame: int
        end_frame: int

    class TestModel(pydantic.BaseModel):
        id: str
        splits: Optional[list[SplitInfo]] = None

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.utf8(), False),
            pa.field(
                "splits",
                pa.list_(
                    pa.struct(
                        [
                            pa.field("start_frame", pa.int64(), False),
                            pa.field("end_frame", pa.int64(), False),
                        ]
                    )
                ),
                True,
            ),
        ]
    )
    assert schema == expect_schema


def test_nested_struct_list_optional_items():
    class SplitInfo(pydantic.BaseModel):
        start_frame: int
        end_frame: int

    class TestModel(pydantic.BaseModel):
        id: str
        splits: list[Optional[SplitInfo]]

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.utf8(), False),
            pa.field(
                "splits",
                pa.list_(
                    pa.field(
                        "item",
                        pa.struct(
                            [
                                pa.field("start_frame", pa.int64(), False),
                                pa.field("end_frame", pa.int64(), False),
                            ]
                        ),
                        True,
                    )
                ),
                False,
            ),
        ]
    )
    assert schema == expect_schema


def test_nested_struct_list_optional_container_and_items():
    class SplitInfo(pydantic.BaseModel):
        start_frame: int
        end_frame: int

    class TestModel(pydantic.BaseModel):
        id: str
        splits: Optional[list[Optional[SplitInfo]]] = None

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.utf8(), False),
            pa.field(
                "splits",
                pa.list_(
                    pa.field(
                        "item",
                        pa.struct(
                            [
                                pa.field("start_frame", pa.int64(), False),
                                pa.field("end_frame", pa.int64(), False),
                            ]
                        ),
                        True,
                    )
                ),
                True,
            ),
        ]
    )
    assert schema == expect_schema


def test_nested_struct_list_optional_items_pep604():
    class SplitInfo(pydantic.BaseModel):
        start_frame: int
        end_frame: int

    class TestModel(pydantic.BaseModel):
        id: str
        splits: list[SplitInfo | None]

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.utf8(), False),
            pa.field(
                "splits",
                pa.list_(
                    pa.field(
                        "item",
                        pa.struct(
                            [
                                pa.field("start_frame", pa.int64(), False),
                                pa.field("end_frame", pa.int64(), False),
                            ]
                        ),
                        True,
                    )
                ),
                False,
            ),
        ]
    )
    assert schema == expect_schema


def test_pydantic_to_arrow_py38():
    class StructModel(pydantic.BaseModel):
        a: str
        b: Optional[float]

    class TestModel(pydantic.BaseModel):
        id: int
        s: str
        vec: List[float]
        li: List[int]
        lili: List[List[float]]
        litu: List[Tuple[float, float]]
        opt: Optional[str] = None
        st: StructModel
        dt: date
        dtt: datetime
        dt_with_tz: datetime = Field(json_schema_extra={"tz": "Asia/Shanghai"})
        # d: dict

    # TODO: test we can actually convert the model to Arrow data.
    # m = TestModel(
    #     id=1,
    #     s="hello",
    #     vec=[1.0, 2.0, 3.0],
    #     li=[2, 3, 4],
    #     lili=[[2.5, 1.5], [3.5, 4.5], [5.5, 6.5]],
    #     litu=[(2.5, 1.5), (3.5, 4.5), (5.5, 6.5)],
    #     st=StructModel(a="a", b=1.0),
    #     dt=date.today(),
    #     dtt=datetime.now(),
    #     dt_with_tz=datetime.now(pytz.timezone("Asia/Shanghai")),
    # )

    schema = pydantic_to_schema(TestModel)

    expect_schema = pa.schema(
        [
            pa.field("id", pa.int64(), False),
            pa.field("s", pa.utf8(), False),
            pa.field("vec", pa.list_(pa.float64()), False),
            pa.field("li", pa.list_(pa.int64()), False),
            pa.field("lili", pa.list_(pa.list_(pa.float64())), False),
            pa.field("litu", pa.list_(pa.list_(pa.float64())), False),
            pa.field("opt", pa.utf8(), True),
            pa.field(
                "st",
                pa.struct(
                    [pa.field("a", pa.utf8(), False), pa.field("b", pa.float64(), True)]
                ),
                False,
            ),
            pa.field("dt", pa.date32(), False),
            pa.field("dtt", pa.timestamp("us"), False),
            pa.field("dt_with_tz", pa.timestamp("us", tz="Asia/Shanghai"), False),
        ]
    )
    assert schema == expect_schema


def test_nullable_vector():
    class NullableModel(pydantic.BaseModel):
        vec: Vector(16, nullable=False)

    schema = pydantic_to_schema(NullableModel)
    assert schema == pa.schema([pa.field("vec", pa.list_(pa.float32(), 16), False)])

    class DefaultModel(pydantic.BaseModel):
        vec: Vector(16)

    schema = pydantic_to_schema(DefaultModel)
    assert schema == pa.schema([pa.field("vec", pa.list_(pa.float32(), 16), True)])

    class NotNullableModel(pydantic.BaseModel):
        vec: Vector(16)

    schema = pydantic_to_schema(NotNullableModel)
    assert schema == pa.schema([pa.field("vec", pa.list_(pa.float32(), 16), True)])


@pytest.mark.parametrize("vector_type", [Vector, MultiVector])
@pytest.mark.parametrize(
    "value_type, values",
    [
        (pa.int64(), [-(2**53 + 1), 2**53 + 3]),
        (pa.uint64(), [2**53 + 1, 2**64 - 1]),
        (pa.int8(), [-128, 127]),
        (pa.uint8(), [0, 255]),
        (pa.float32(), [1.25, 2.5]),
        (pa.float64(), [1.25, 2.5]),
    ],
)
def test_typed_vector_round_trip(tmp_path, vector_type, value_type, values):
    import lancedb

    annotation = vector_type(2, value_type=value_type)
    expected = [values, values] if vector_type is MultiVector else values

    class Row(LanceModel):
        id: int
        payload: annotation

    row = Row(id=1, payload=expected)
    table = lancedb.connect(tmp_path).create_table("typed_vectors", [row], schema=Row)
    table.add([Row(id=2, payload=expected)])
    assert table.schema == Row.to_arrow_schema()
    assert table.search().to_arrow().to_pylist() == [
        {"id": 1, "payload": expected},
        {"id": 2, "payload": expected},
    ]
    assert json.loads(row.model_dump_json())["payload"] == expected


@pytest.mark.parametrize("vector_type", [Vector, MultiVector])
@pytest.mark.parametrize("nullable", [False, True])
def test_integer_vector_validation(vector_type, nullable):
    annotation = vector_type(2, value_type=pa.int64(), nullable=nullable)

    class Row(LanceModel):
        payload: annotation

    def shape(values):
        return [values] if vector_type is MultiVector else values

    assert Row.to_arrow_schema().field("payload").nullable is nullable
    assert Row(payload=shape([1.0, -2.0])).model_dump()["payload"] == shape([1, -2])
    with pytest.raises(pydantic.ValidationError, match="valid integer"):
        Row(payload=shape([1.5, 2]))
    with pytest.raises(pydantic.ValidationError):
        Row(payload=shape([1]))
    with pytest.raises(pydantic.ValidationError):
        Row(payload=shape([1, 2, 3]))
    with pytest.raises(pydantic.ValidationError):
        Row(payload=None)

    class OptionalRow(LanceModel):
        payload: Optional[annotation] = None

    assert OptionalRow(payload=None).payload is None


@pytest.mark.parametrize("vector_type", [Vector, MultiVector])
@pytest.mark.parametrize(
    "value_type, valid, invalid",
    [
        (pa.int8(), [-128, 127], [-129, 128]),
        (pa.uint8(), [0, 255], [-1, 256]),
        (pa.int64(), [-(2**63), 2**63 - 1], [-(2**63) - 1, 2**63]),
        (pa.uint64(), [0, 2**64 - 1], [-1, 2**64]),
    ],
)
def test_integer_vector_elements_must_fit_value_type(
    vector_type, value_type, valid, invalid
):
    annotation = vector_type(2, value_type=value_type)

    class Row(LanceModel):
        payload: annotation

    def shape(values):
        return [values] if vector_type is MultiVector else values

    assert Row(payload=shape(valid)).model_dump()["payload"] == shape(valid)
    for value in invalid:
        with pytest.raises(pydantic.ValidationError):
            Row(payload=shape([value, valid[0]]))


@pytest.mark.parametrize("vector_type", [Vector, MultiVector])
@pytest.mark.parametrize("value_type", [pa.bool_(), pa.string(), "float32", None])
def test_vector_rejects_non_numeric_value_type(vector_type, value_type):
    with pytest.raises(TypeError, match="value_type must be an integer or floating"):
        vector_type(2, value_type=value_type)


def test_bare_vector_raises_clear_error():
    namespace = {
        "__name__": "test_model_without_pyarrow",
        "LanceModel": LanceModel,
        "Vector": Vector,
    }

    with pytest.raises(TypeError, match=r"Vector must be parameterized.*Vector\(128\)"):
        exec("class TestModel(LanceModel):\n    vector: Vector", namespace)


def test_bare_multivector_raises_clear_error():
    namespace = {
        "__name__": "test_model_without_pyarrow",
        "LanceModel": LanceModel,
        "MultiVector": MultiVector,
    }

    with pytest.raises(
        TypeError, match=r"MultiVector must be parameterized.*MultiVector\(128\)"
    ):
        exec("class TestModel(LanceModel):\n    vector: MultiVector", namespace)


@pytest.mark.parametrize("factory", [Vector, MultiVector])
def test_pydantic_vector_rejects_invalid_dimensions(factory):
    for bad in (0, -1, -16):
        with pytest.raises(ValueError, match="dim must be a positive integer"):
            factory(bad)
    for bad in (True, False, 1.5, "128"):
        with pytest.raises(TypeError, match="dim must be an int"):
            factory(bad)
    with pytest.raises(OverflowError, match="32-bit signed integer"):
        factory(2**31)


@pytest.mark.parametrize("factory", [Vector, MultiVector])
@pytest.mark.parametrize("nullable", ["false", "", 0, 1, None, object()])
def test_pydantic_vector_rejects_non_boolean_nullable(factory, nullable):
    with pytest.raises(
        TypeError,
        match=f"nullable must be a bool, got {type(nullable).__name__}",
    ):
        factory(2, nullable=nullable)


@pytest.mark.parametrize("factory", [Vector, MultiVector])
@pytest.mark.parametrize(
    "nullable,expected", [(True, True), (False, False), (np.bool_(True), True)]
)
def test_pydantic_vector_accepts_boolean_nullable(factory, nullable, expected):
    class TestModel(LanceModel):
        vector: factory(2, nullable=nullable)

    assert TestModel.to_arrow_schema().field("vector").nullable is expected


def test_schema_vector_rejects_invalid_dimensions():
    import lancedb

    assert lancedb.vector(128) == pa.list_(pa.float32(), 128)
    for bad in (0, -1, -16):
        with pytest.raises(ValueError, match="dimension must be a positive integer"):
            lancedb.vector(bad)
    for bad in (True, False, 1.5, "128"):
        with pytest.raises(TypeError, match="dimension must be an int"):
            lancedb.vector(bad)
    with pytest.raises(OverflowError, match="32-bit signed integer"):
        lancedb.vector(2**31)


@pytest.mark.parametrize("np_type", [np.int32, np.int64, np.uint16])
def test_vector_accepts_numpy_integer_dimensions(np_type):
    import lancedb

    dim = np_type(4)
    assert lancedb.vector(dim) == pa.list_(pa.float32(), 4)

    class TestModel(LanceModel):
        vec: Vector(dim)
        multi: MultiVector(dim)

    schema = TestModel.to_arrow_schema()
    assert schema.field("vec").type == pa.list_(pa.float32(), 4)
    assert schema.field("multi").type == pa.list_(pa.list_(pa.float32(), 4))
    assert type(Vector(dim).dim()) is int
    assert type(MultiVector(dim).dim()) is int

    with pytest.raises(ValueError, match="dim must be a positive integer"):
        Vector(np_type(0))
    with pytest.raises(TypeError, match="dim must be an int"):
        Vector(np.bool_(True))


def test_embedding_vector_list_annotation():
    embedding = MockTextEmbeddingFunction.create()

    class StaticTypingModel(LanceModel):
        text: str = embedding.SourceField()
        vector: list[float] = embedding.VectorField()

    schema = pydantic_to_schema(StaticTypingModel)
    assert schema == pa.schema(
        [
            pa.field("text", pa.utf8(), False),
            pa.field("vector", pa.list_(pa.float32(), embedding.ndims()), True),
        ]
    )

    model = StaticTypingModel(text="hello", vector=[0.0] * embedding.ndims())
    assert model.vector == [0.0] * embedding.ndims()


def test_fixed_size_list_field():
    class TestModel(pydantic.BaseModel):
        vec: Vector(16)
        li: List[int]

    data = TestModel(vec=list(range(16)), li=[1, 2, 3])
    assert json.loads(data.model_dump_json()) == {
        "vec": list(range(16)),
        "li": [1, 2, 3],
    }

    schema = pydantic_to_schema(TestModel)
    assert schema == pa.schema(
        [
            pa.field("vec", pa.list_(pa.float32(), 16)),
            pa.field("li", pa.list_(pa.int64()), False),
        ]
    )

    json_schema = TestModel.model_json_schema()

    assert json_schema == {
        "properties": {
            "vec": {
                "items": {"type": "number"},
                "maxItems": 16,
                "minItems": 16,
                "title": "Vec",
                "type": "array",
            },
            "li": {"items": {"type": "integer"}, "title": "Li", "type": "array"},
        },
        "required": ["vec", "li"],
        "title": "TestModel",
        "type": "object",
    }


def test_fixed_size_list_validation():
    class TestModel(pydantic.BaseModel):
        vec: Vector(8)

    with pytest.raises(pydantic.ValidationError):
        TestModel(vec=range(9))

    with pytest.raises(pydantic.ValidationError):
        TestModel(vec=range(7))

    TestModel(vec=range(8))


def test_lance_model():
    class TestModel(LanceModel):
        vector: Vector(16) = Field(default=[0.0] * 16)
        li: List[int] = Field(default=[1, 2, 3])

    schema = pydantic_to_schema(TestModel)
    assert schema == TestModel.to_arrow_schema()
    assert TestModel.field_names() == ["vector", "li"]

    t = TestModel()
    assert t == TestModel(vec=[0.0] * 16, li=[1, 2, 3])


def test_lance_model_with_json_schema_callback(mem_db):
    def remove_default(schema):
        del schema["default"]

    class Document(LanceModel):
        text: str = Field(default="", json_schema_extra=remove_default)

    table = mem_db.create_table("documents", schema=Document)
    assert table.schema == pa.schema([pa.field("text", pa.string(), nullable=False)])
    field_schema = Document.model_json_schema()["properties"]["text"]
    assert "default" not in field_schema


def test_optional_nested_model():
    class WAMedia(BaseModel):
        url: str
        mimetype: str
        filename: Optional[str]
        error: Optional[str]
        data: bytes

    class WALocation(BaseModel):
        description: Optional[str]
        latitude: str
        longitude: str

    class ReplyToMessage(BaseModel):
        id: str
        participant: str
        body: str

    class Message(BaseModel):
        id: str
        timestamp: int
        from_: str
        fromMe: bool
        to: str
        body: str
        hasMedia: Optional[bool]
        media: WAMedia
        mediaUrl: Optional[str]
        ack: Optional[int]
        ackName: Optional[str]
        author: Optional[str]
        location: Optional[WALocation]
        vCards: Optional[List[str]]
        replyTo: Optional[ReplyToMessage]

    class AnyEvent(LanceModel):
        id: str
        session: str
        metadata: Optional[str] = None
        engine: str
        event: str

    class MessageEvent(AnyEvent):
        payload: Message

    schema = pydantic_to_schema(MessageEvent)

    payload = schema.field("payload")
    assert payload.type == pa.struct(
        [
            pa.field("id", pa.utf8(), False),
            pa.field("timestamp", pa.int64(), False),
            pa.field("from_", pa.utf8(), False),
            pa.field("fromMe", pa.bool_(), False),
            pa.field("to", pa.utf8(), False),
            pa.field("body", pa.utf8(), False),
            pa.field("hasMedia", pa.bool_(), True),
            pa.field(
                "media",
                pa.struct(
                    [
                        pa.field("url", pa.utf8(), False),
                        pa.field("mimetype", pa.utf8(), False),
                        pa.field("filename", pa.utf8(), True),
                        pa.field("error", pa.utf8(), True),
                        pa.field("data", pa.binary(), False),
                    ]
                ),
                False,
            ),
            pa.field("mediaUrl", pa.utf8(), True),
            pa.field("ack", pa.int64(), True),
            pa.field("ackName", pa.utf8(), True),
            pa.field("author", pa.utf8(), True),
            pa.field(
                "location",
                pa.struct(
                    [
                        pa.field("description", pa.utf8(), True),
                        pa.field("latitude", pa.utf8(), False),
                        pa.field("longitude", pa.utf8(), False),
                    ]
                ),
                True,  # Optional
            ),
            pa.field("vCards", pa.list_(pa.utf8()), True),
            pa.field(
                "replyTo",
                pa.struct(
                    [
                        pa.field("id", pa.utf8(), False),
                        pa.field("participant", pa.utf8(), False),
                        pa.field("body", pa.utf8(), False),
                    ]
                ),
                True,
            ),
        ]
    )


def test_multi_vector():
    class TestModel(pydantic.BaseModel):
        vec: MultiVector(8)

    schema = pydantic_to_schema(TestModel)
    assert schema == pa.schema(
        [pa.field("vec", pa.list_(pa.list_(pa.float32(), 8)), True)]
    )

    with pytest.raises(pydantic.ValidationError):
        TestModel(vec=[[1.0] * 7])

    with pytest.raises(pydantic.ValidationError):
        TestModel(vec=[[1.0] * 9])

    TestModel(vec=[[1.0] * 8])
    TestModel(vec=[[1.0] * 8, [2.0] * 8])

    TestModel(vec=[])


def test_multi_vector_nullable():
    class NullableModel(pydantic.BaseModel):
        vec: MultiVector(16, nullable=False)

    schema = pydantic_to_schema(NullableModel)
    assert schema == pa.schema(
        [pa.field("vec", pa.list_(pa.list_(pa.float32(), 16)), False)]
    )

    class DefaultModel(pydantic.BaseModel):
        vec: MultiVector(16)

    schema = pydantic_to_schema(DefaultModel)
    assert schema == pa.schema(
        [pa.field("vec", pa.list_(pa.list_(pa.float32(), 16)), True)]
    )


def test_list_of_vectors_keeps_child_nullability():
    class TestModel(pydantic.BaseModel):
        strict: List[Vector(4, nullable=False)]
        default: List[Vector(4)]
        optional: List[Optional[Vector(4, nullable=False)]]
        strict_multi: List[MultiVector(4, nullable=False)]
        nested: List[List[Vector(4, nullable=False)]]

    schema = pydantic_to_schema(TestModel)

    assert schema == pa.schema(
        [
            pa.field(
                "strict",
                pa.list_(pa.field("item", pa.list_(pa.float32(), 4), False)),
                False,
            ),
            pa.field("default", pa.list_(pa.list_(pa.float32(), 4)), False),
            pa.field(
                "optional",
                pa.list_(pa.field("item", pa.list_(pa.float32(), 4), True)),
                False,
            ),
            pa.field(
                "strict_multi",
                pa.list_(pa.field("item", pa.list_(pa.list_(pa.float32(), 4)), False)),
                False,
            ),
            pa.field(
                "nested",
                pa.list_(pa.list_(pa.field("item", pa.list_(pa.float32(), 4), False))),
                False,
            ),
        ]
    )


def test_multi_vector_in_lance_model():
    class TestModel(LanceModel):
        id: int
        vectors: MultiVector(16) = Field(default=[[0.0] * 16])

    schema = pydantic_to_schema(TestModel)
    assert schema == TestModel.to_arrow_schema()
    assert TestModel.field_names() == ["id", "vectors"]

    t = TestModel(id=1)
    assert t.vectors == [[0.0] * 16]


def test_aliases_in_lance_model(mem_db):
    data = [
        {"vector": [3.1, 4.1], "item": "foo", "price": 10.0},
        {"vector": [5.9, 6.5], "item": "bar", "price": 20.0},
    ]
    tbl = mem_db.create_table("items", data=data)

    class TestModel(LanceModel):
        name: str = Field(alias="item")
        price: float
        distance: float = Field(alias="_distance")

    model = (
        tbl.search([5.9, 6.5])
        .distance_type("cosine")
        .limit(1)
        .to_pydantic(TestModel)[0]
    )
    assert hasattr(model, "name")
    assert hasattr(model, "distance")
    assert model.distance < 0.01


@pytest.mark.asyncio
async def test_aliases_in_lance_model_async(mem_db_async):
    data = [
        {"vector": [8.3, 2.5], "item": "foo", "price": 12.0},
        {"vector": [7.7, 3.9], "item": "bar", "price": 11.2},
    ]
    tbl = await mem_db_async.create_table("items", data=data)

    class TestModel(LanceModel):
        name: str = Field(alias="item")
        price: float
        distance: float = Field(alias="_distance")

    model = (
        await tbl.vector_search([7.7, 3.9])
        .distance_type("cosine")
        .limit(1)
        .to_pydantic(TestModel)
    )[0]
    assert hasattr(model, "name")
    assert hasattr(model, "distance")
    assert model.distance < 0.01


def test_aliased_lance_model_reads_back_its_own_table(mem_db):
    # The schema and add() use field names, so to_pydantic() must accept rows
    # keyed by field name even though pydantic validates by alias.
    class Item(LanceModel):
        user_id: int = Field(alias="userId")
        vector: Vector(2)

    tbl = mem_db.create_table("aliased_items", schema=Item)
    tbl.add([Item(userId=1, vector=[0.1, 0.2])])
    assert tbl.schema.names == ["user_id", "vector"]

    [item] = tbl.search([0.1, 0.2]).limit(1).to_pydantic(Item)
    assert item.user_id == 1
    [item] = tbl.search().to_pydantic(Item)
    assert item.user_id == 1


def test_nested_aliased_model_reads_back_with_populate_by_name(mem_db):
    # Nested models are stored by field name. A nested model with aliases reads
    # them back when it opts in to validation by name.
    class Address(BaseModel):
        model_config = pydantic.ConfigDict(
            alias_generator=to_camel,
            populate_by_name=True,
        )
        street_name: str

    class Person(LanceModel):
        person_id: int
        home: Address
        previous: List[Address] = []
        vector: Vector(2)

    tbl = mem_db.create_table("people", schema=Person)
    home = Address(streetName="Main St")
    tbl.add([Person(person_id=1, home=home, previous=[home], vector=[0.1, 0.2])])

    [person] = tbl.search([0.1, 0.2]).limit(1).to_pydantic(Person)
    assert person.home.street_name == "Main St"
    assert [a.street_name for a in person.previous] == ["Main St"]


def test_to_pydantic_with_forbidden_extra_skips_search_columns(mem_db):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(extra="forbid")
        text: str
        vector: Vector(2)

    item = Item(text="red fox", vector=[1.0, 2.0])
    tbl = mem_db.create_table("items", data=[item])
    tbl.create_index("text", config=FTS())

    assert tbl.search([1.0, 2.0]).limit(1).to_pydantic(Item) == [item]
    assert tbl.search("fox", query_type="fts").to_pydantic(Item) == [item]
    assert tbl.search().with_row_id(True).to_pydantic(Item) == [item]

    class ScoredItem(Item):
        distance: float = Field(alias="_distance")

    [scored] = tbl.search([1.0, 2.0]).limit(1).to_pydantic(ScoredItem)
    assert scored.distance == 0.0


@pytest.mark.asyncio
async def test_to_pydantic_with_forbidden_extra_rejects_stored_query_index(
    mem_db, mem_db_async
):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(extra="forbid")
        id: int

    data = pa.table({"id": [1], "query_index": [7]})
    tbl = mem_db.create_table("items", data=data)
    with pytest.raises(pydantic.ValidationError, match="query_index"):
        tbl.search().select(["id", "query_index"]).to_pydantic(Item)

    async_tbl = await mem_db_async.create_table("items", data=data)
    with pytest.raises(pydantic.ValidationError, match="query_index"):
        await async_tbl.query().select(["id", "query_index"]).to_pydantic(Item)


@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.11"),
    reason="serialize_by_alias requires pydantic>=2.11",
)
@pytest.mark.parametrize("operation", ["create", "add"])
def test_lance_model_writes_use_field_names_with_serialize_by_alias(mem_db, operation):
    class Metadata(BaseModel):
        model_config = pydantic.ConfigDict(serialize_by_alias=True)
        source_id: Optional[int] = Field(serialization_alias="sourceId")

    class Item(LanceModel):
        model_config = pydantic.ConfigDict(serialize_by_alias=True)
        vector: Vector(2) = Field(alias="embedding")
        metadata: Metadata

    item = Item(embedding=[1.0, 2.0], metadata=Metadata(source_id=42))
    if operation == "create":
        table = mem_db.create_table("items", data=[item])
    else:
        table = mem_db.create_table("items", schema=Item)
        table.add([item])

    assert table.to_arrow().to_pylist() == [
        {"vector": [1.0, 2.0], "metadata": {"source_id": 42}}
    ]
    assert table.search([1.0, 2.0]).to_pydantic(Item) == [item]
    from lancedb.arrow import to_arrow

    assert to_arrow([item]).to_pylist() == [
        {"vector": [1.0, 2.0], "metadata": {"source_id": 42}}
    ]


@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.11"),
    reason="serialize_by_alias requires pydantic>=2.11",
)
def test_update_struct_preserves_serialize_by_alias(mem_db):
    class Meta(BaseModel):
        model_config = pydantic.ConfigDict(serialize_by_alias=True)
        keep: int
        source_id: int = Field(serialization_alias="sourceId")

    table = mem_db.create_table("items", data=[{"meta": {"keep": 0, "sourceId": 7}}])
    table.update(values={"meta": Meta(keep=1, source_id=42)})

    assert table.to_arrow().to_pylist() == [{"meta": {"keep": 1, "sourceId": 42}}]


@pytest.mark.parametrize(
    "validation_alias",
    [
        pydantic.AliasChoices("userId"),
        pydantic.AliasPath("userId"),
        pydantic.AliasChoices(pydantic.AliasPath("profile", "userId"), "userId"),
    ],
    ids=["alias-choices", "alias-path", "nested-alias-with-flat-choice"],
)
def test_aliased_lance_model_with_complex_validation_alias_reads_back_its_own_table(
    mem_db, validation_alias
):
    class Item(LanceModel):
        user_id: int = Field(validation_alias=validation_alias)
        vector: Vector(2)

    tbl = mem_db.create_table("aliased_items", schema=Item)
    tbl.add([Item(userId=1, vector=[0.1, 0.2])])
    assert tbl.schema.names == ["user_id", "vector"]

    [item] = tbl.search().to_pydantic(Item)
    assert item.user_id == 1


@pytest.fixture(
    params=["shadowed", "safe"], ids=["shadowed-flat-alias", "same-root-safe"]
)
def stored_address_alias_case(request):
    class City(LanceModel):
        city: str

    choices = [pydantic.AliasPath("shipping", "alternate"), "shipping"]
    address = {"city": "Paris"}
    address_type = City
    if request.param == "shadowed":

        class Address(City):
            alternate: Optional[City] = None

        choices.append("destination")
        address["alternate"] = {"city": "Rome"}
        address_type = Address

    class Order(LanceModel):
        address: address_type = Field(validation_alias=pydantic.AliasChoices(*choices))

    order = Order.model_validate({choices[-1]: address})
    return Order, order, address


def test_alias_choices_preserve_stored_address(mem_db, stored_address_alias_case):
    Order, order, address = stored_address_alias_case
    tbl = mem_db.create_table("orders", schema=Order)
    tbl.add([order])
    assert tbl.search().to_arrow().to_pylist() == [{"address": address}]

    [result] = tbl.search().to_pydantic(Order)
    assert result.model_dump() == {"address": address}


@pytest.mark.asyncio
async def test_alias_choices_preserve_stored_address_async(
    mem_db_async, stored_address_alias_case
):
    Order, order, address = stored_address_alias_case
    tbl = await mem_db_async.create_table("orders", schema=Order)
    await tbl.add([order])
    query = await tbl.search()
    assert (await query.to_arrow()).to_pylist() == [{"address": address}]

    [result] = await query.to_pydantic(Order)
    assert result.model_dump() == {"address": address}


@pytest.fixture(
    params=[
        (None, 42),
        ({"name": "Pat"}, 42),
        ({"userId": 7}, 7),
        ({"userId": None}, None),
    ],
    ids=["null-profile", "missing-leaf", "supplied-leaf", "supplied-null-leaf"],
)
def profile_alias_case(request):
    class Item(LanceModel):
        user_id: Optional[int] = Field(
            validation_alias=pydantic.AliasChoices(
                pydantic.AliasPath("profile", "userId"), "userId"
            )
        )

    profile, expected = request.param
    fields = (
        [("userId", pa.int64())]
        if profile and "userId" in profile
        else [("name", pa.string())]
    )
    data = pa.table(
        {"user_id": [42], "profile": pa.array([profile], type=pa.struct(fields))}
    )
    return Item, data, expected


def test_alias_choices_read_actual_nested_value(mem_db, profile_alias_case):
    Item, data, expected = profile_alias_case
    tbl = mem_db.create_table("items", data=data)

    [result] = tbl.search().to_pydantic(Item)
    assert result.user_id == expected


@pytest.mark.asyncio
async def test_alias_choices_read_actual_nested_value_async(
    mem_db_async, profile_alias_case
):
    Item, data, expected = profile_alias_case
    tbl = await mem_db_async.create_table("items", data=data)

    [result] = await (await tbl.search()).to_pydantic(Item)
    assert result.user_id == expected


def test_lower_priority_alias_takes_precedence_over_field_name(mem_db):
    class Item(LanceModel):
        user_id: int = Field(
            validation_alias=pydantic.AliasChoices("primaryId", "secondaryId")
        )

    row = {"user_id": 1, "secondaryId": 2}
    tbl = mem_db.create_table("aliased_items", data=[row])

    [arrow_row] = tbl.search().to_arrow().to_pylist()
    assert Item(**arrow_row).user_id == 2
    [item] = tbl.search().to_pydantic(Item)
    assert item.user_id == 2


@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.11"),
    reason="validate_by_alias/validate_by_name require pydantic>=2.11",
)
def test_aliased_lance_model_with_name_only_validation(mem_db):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(
            validate_by_alias=False, validate_by_name=True
        )
        user_id: int = Field(default=0, alias="userId")

    tbl = mem_db.create_table("name_only_items", schema=Item)
    item = Item(user_id=42)
    assert item.user_id == 42
    tbl.add([item])
    [item] = tbl.search().to_pydantic(Item)
    assert item.user_id == 42


def test_aliased_lance_model_with_populate_by_name(mem_db):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(populate_by_name=True)
        user_id: int = Field(default=0, alias="userId")

    tbl = mem_db.create_table("populate_by_name_items", schema=Item)
    item = Item(user_id=42)
    assert item.user_id == 42
    tbl.add([item])
    [item] = tbl.search().to_pydantic(Item)
    assert item.user_id == 42


@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.11"),
    reason="validate_by_name requires pydantic>=2.11",
)
def test_explicit_validate_by_name_false_overrides_populate_by_name(mem_db):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(
            populate_by_name=True,
            validate_by_name=False,
        )
        user_id: int = Field(default=0, alias="userId")

    tbl = mem_db.create_table("validate_by_name_precedence_items", schema=Item)
    item = Item(userId=42)
    assert item.user_id == 42
    tbl.add([item])
    assert tbl.schema.names == ["user_id"]
    assert tbl.search().to_arrow().to_pylist() == [{"user_id": 42}]

    [item] = tbl.search().to_pydantic(Item)
    assert item.user_id == 42


def test_field_name_fallback_preserves_populate_by_name_reader(mem_db):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(populate_by_name=True)
        value: int = Field(default=0, validation_alias="id")
        id: int = Field(default=-1, alias="recordId")

    row = {"value": 1}
    assert Item(**row).model_dump() == {"value": 1, "id": -1}
    tbl = mem_db.create_table("populate_by_name_readers", data=[row])

    [arrow_row] = tbl.search().to_arrow().to_pylist()
    assert arrow_row == row
    [item] = tbl.search().to_pydantic(Item)
    assert item.model_dump() == {"value": 1, "id": -1}


def test_field_name_that_is_another_fields_alias_keeps_its_meaning(mem_db):
    class Item(LanceModel):
        record_id: int = Field(default=0, alias="id")
        id: int = Field(default=-1, alias="legacy_id")

    tbl = mem_db.create_table("alias_collision_items", data=[{"id": 42}])
    [item] = tbl.search().to_pydantic(Item)
    assert item.model_dump() == {"record_id": 42, "id": -1}


@pytest.mark.parametrize(
    "validation_alias",
    [
        pydantic.AliasChoices("id", "recordId"),
        pydantic.AliasPath("id"),
        pydantic.AliasChoices(pydantic.AliasPath("id"), "recordId"),
    ],
)
def test_field_name_read_by_another_fields_alias_choices_or_path(
    mem_db, validation_alias
):
    class Item(LanceModel):
        record_id: int = Field(default=0, validation_alias=validation_alias)
        id: int = Field(default=-1, alias="legacy_id")

    tbl = mem_db.create_table("alias_choices_items", data=[{"id": 42}])
    [item] = tbl.search().to_pydantic(Item)
    assert item.model_dump() == {"record_id": 42, "id": -1}


def test_field_name_fallback_does_not_change_another_fields_alias_choice(mem_db):
    class Item(LanceModel):
        value: int = Field(
            default=0, validation_alias=pydantic.AliasChoices("id", "valueId")
        )
        record_id: int = Field(
            default=-1, validation_alias=pydantic.AliasChoices("id", "recordId")
        )

    row = {"value": 1, "recordId": 42}
    assert Item(**row).model_dump() == {"value": 0, "record_id": 42}
    tbl = mem_db.create_table("shared_alias_items", data=[row])

    [arrow_row] = tbl.search().to_arrow().to_pylist()
    assert arrow_row == row
    [item] = tbl.search().to_pydantic(Item)
    assert item.model_dump() == {"value": 0, "record_id": 42}


@pytest.mark.asyncio
async def test_aliased_lance_model_reads_back_its_own_table_async(mem_db_async):
    class Item(LanceModel):
        user_id: int = Field(alias="userId")
        vector: Vector(2)

    tbl = await mem_db_async.create_table("aliased_items", schema=Item)
    await tbl.add([Item(userId=1, vector=[0.1, 0.2])])

    [item] = await tbl.vector_search([0.1, 0.2]).limit(1).to_pydantic(Item)
    assert item.user_id == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "validation_alias",
    [
        pydantic.AliasChoices("userId"),
        pydantic.AliasPath("userId"),
        pydantic.AliasChoices(pydantic.AliasPath("profile", "userId"), "userId"),
    ],
    ids=["alias-choices", "alias-path", "nested-alias-with-flat-choice"],
)
async def test_aliased_lance_model_with_complex_validation_alias_reads_back_async(
    mem_db_async, validation_alias
):
    class Item(LanceModel):
        user_id: int = Field(validation_alias=validation_alias)
        vector: Vector(2)

    tbl = await mem_db_async.create_table("aliased_items", schema=Item)
    await tbl.add([Item(userId=1, vector=[0.1, 0.2])])
    assert (await tbl.schema()).names == ["user_id", "vector"]

    [item] = await tbl.vector_search([0.1, 0.2]).limit(1).to_pydantic(Item)
    assert item.user_id == 1


@pytest.mark.asyncio
async def test_lower_priority_alias_takes_precedence_over_field_name_async(
    mem_db_async,
):
    class Item(LanceModel):
        user_id: int = Field(
            validation_alias=pydantic.AliasChoices("primaryId", "secondaryId")
        )

    row = {"user_id": 1, "secondaryId": 2}
    tbl = await mem_db_async.create_table("aliased_items", data=[row])

    [arrow_row] = (await (await tbl.search()).to_arrow()).to_pylist()
    assert Item(**arrow_row).user_id == 2
    [item] = await (await tbl.search()).to_pydantic(Item)
    assert item.user_id == 2


@pytest.mark.asyncio
async def test_field_name_fallback_does_not_change_another_fields_alias_choice_async(
    mem_db_async,
):
    class Item(LanceModel):
        value: int = Field(
            default=0, validation_alias=pydantic.AliasChoices("id", "valueId")
        )
        record_id: int = Field(
            default=-1, validation_alias=pydantic.AliasChoices("id", "recordId")
        )

    row = {"value": 1, "recordId": 42}
    assert Item(**row).model_dump() == {"value": 0, "record_id": 42}
    tbl = await mem_db_async.create_table("shared_alias_items", data=[row])

    [arrow_row] = (await (await tbl.search()).to_arrow()).to_pylist()
    assert arrow_row == row
    [item] = await (await tbl.search()).to_pydantic(Item)
    assert item.model_dump() == {"value": 0, "record_id": 42}


@pytest.mark.asyncio
async def test_field_name_fallback_preserves_populate_by_name_reader_async(
    mem_db_async,
):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(populate_by_name=True)
        value: int = Field(default=0, validation_alias="id")
        id: int = Field(default=-1, alias="recordId")

    row = {"value": 1}
    assert Item(**row).model_dump() == {"value": 1, "id": -1}
    tbl = await mem_db_async.create_table("populate_by_name_readers", data=[row])

    [arrow_row] = (await (await tbl.search()).to_arrow()).to_pylist()
    assert arrow_row == row
    [item] = await (await tbl.search()).to_pydantic(Item)
    assert item.model_dump() == {"value": 1, "id": -1}


@pytest.mark.asyncio
@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.11"),
    reason="validate_by_name requires pydantic>=2.11",
)
async def test_explicit_validate_by_name_false_overrides_populate_by_name_async(
    mem_db_async,
):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(
            populate_by_name=True,
            validate_by_name=False,
        )
        user_id: int = Field(default=0, alias="userId")

    tbl = await mem_db_async.create_table(
        "validate_by_name_precedence_items", schema=Item
    )
    item = Item(userId=42)
    assert item.user_id == 42
    await tbl.add([item])
    assert (await tbl.schema()).names == ["user_id"]
    assert (await (await tbl.search()).to_arrow()).to_pylist() == [{"user_id": 42}]

    [item] = await (await tbl.search()).to_pydantic(Item)
    assert item.user_id == 42


def test_enum_types():
    """Enum fields should map to the Arrow type of their value (issue #1846)."""

    class StrStatus(str, Enum):
        PENDING = "pending"
        RUNNING = "running"
        DONE = "done"

    class IntPriority(int, Enum):
        LOW = 1
        MEDIUM = 2
        HIGH = 3

    class TestModel(pydantic.BaseModel):
        status: StrStatus
        priority: IntPriority
        opt_status: Optional[StrStatus] = None

    schema = pydantic_to_schema(TestModel)

    assert schema.field("status").type == pa.dictionary(pa.int32(), pa.utf8())
    assert schema.field("priority").type == pa.int64()
    assert schema.field("opt_status").type == pa.dictionary(pa.int32(), pa.utf8())
    assert schema.field("opt_status").nullable


@pytest.mark.parametrize("container", ["field", "optional", "list", "nested"])
@pytest.mark.parametrize("values", [("text", 7), (1, 2.5), (False, "no")])
def test_mixed_enum_values_are_rejected(container, values):
    Mixed = Enum("Mixed", {"FIRST": values[0], "SECOND": values[1]})

    class Nested(pydantic.BaseModel):
        value: Mixed

    annotation = {
        "field": Mixed,
        "optional": Optional[Mixed],
        "list": List[Mixed],
        "nested": Nested,
    }[container]
    model = pydantic.create_model("Model", value=(annotation, ...))

    with pytest.raises(TypeError, match="Enum.*Mixed.*same type"):
        pydantic_to_schema(model)


def test_empty_enum_schema_is_unchanged():
    class Empty(Enum):
        pass

    class Model(pydantic.BaseModel):
        value: Empty

    assert pydantic_to_schema(Model).field("value").type == pa.utf8()


def test_plain_enum_values_are_written(mem_db):
    """Members of an Enum without a str/int mixin are written as their values."""

    class Color(Enum):
        RED = "red"
        BLUE = "blue"

    class Priority(Enum):
        LOW = 1
        HIGH = 2

    class Tag(LanceModel):
        color: Color

    class TestModel(LanceModel):
        color: Color
        priority: Priority
        opt_color: Optional[Color] = None
        colors: List[Color]
        tag: Tag
        vector: Vector(2)

    rows = [
        TestModel(
            color=Color.RED,
            priority=Priority.HIGH,
            opt_color=Color.BLUE,
            colors=[Color.BLUE, Color.RED],
            tag=Tag(color=Color.BLUE),
            vector=[1.0, 2.0],
        ),
        TestModel(
            color=Color.BLUE,
            priority=Priority.LOW,
            colors=[],
            tag=Tag(color=Color.RED),
            vector=[3.0, 4.0],
        ),
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    assert tbl.to_arrow().select(["color", "priority", "opt_color"]).to_pylist() == [
        {"color": "red", "priority": 2, "opt_color": "blue"},
        {"color": "blue", "priority": 1, "opt_color": None},
    ]
    assert tbl.search().to_pydantic(TestModel) == rows


def test_literal_time_and_timedelta_types():
    class TestModel(pydantic.BaseModel):
        status: Literal["todo", "done"]
        priority: Literal[1, 2, 3]
        flag: Literal[True]
        tags: List[Literal["a", "b"]]
        opt_status: Optional[Literal["todo", "done"]] = None
        starts: time
        starts_list: List[time]
        opt_starts: Optional[time] = None
        duration: timedelta
        durations: List[timedelta]

    schema = pydantic_to_schema(TestModel)

    assert schema.field("status").type == pa.utf8()
    assert schema.field("priority").type == pa.int64()
    assert schema.field("flag").type == pa.bool_()
    assert schema.field("tags").type == pa.list_(pa.utf8())
    assert schema.field("opt_status").type == pa.utf8()
    assert schema.field("opt_status").nullable
    assert schema.field("starts").type == pa.time64("us")
    assert schema.field("starts_list").type == pa.list_(pa.time64("us"))
    assert schema.field("opt_starts").type == pa.time64("us")
    assert schema.field("opt_starts").nullable
    assert schema.field("duration").type == pa.duration("us")
    assert schema.field("durations").type == pa.list_(pa.duration("us"))


@pytest.mark.parametrize(
    "annotation",
    [
        Literal["a", 1],
        Optional[Literal["a", 1]],
        List[Literal["a", 1]],
    ],
    ids=["field", "optional", "list"],
)
def test_literal_with_mixed_value_types_raises_type_error(annotation):
    TestModel = pydantic.create_model("TestModel", value=(annotation, ...))

    with pytest.raises(TypeError, match="same type"):
        pydantic_to_schema(TestModel)


def test_literal_with_none_is_nullable():
    # Literal["a", None] is the same type as Optional[Literal["a"]] (PEP 586)
    class TestModel(pydantic.BaseModel):
        status: Literal["todo", "done", None] = None
        opt_status: Optional[Literal["todo", None]] = None
        tags: List[Literal["a", "b", None]]

    schema = pydantic_to_schema(TestModel)

    assert schema.field("status").type == pa.utf8()
    assert schema.field("status").nullable
    assert schema.field("opt_status").type == pa.utf8()
    assert schema.field("opt_status").nullable
    assert schema.field("tags").type == pa.list_(pa.field("item", pa.utf8(), True))


def test_literal_with_none_round_trip(mem_db):
    class TestModel(LanceModel):
        status: Literal["todo", "done", None] = None
        vector: Vector(2)

    rows = [
        TestModel(status="done", vector=[1.0, 2.0]),
        TestModel(status=None, vector=[3.0, 4.0]),
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    assert tbl.search().to_pydantic(TestModel) == rows


def test_literal_of_plain_enum_with_none_raises_type_error():
    # The stored value "red" would not validate against Color.RED on read.
    class Color(Enum):
        RED = "red"

    for annotation in (Literal[Color.RED, None], Optional[Literal[Color.RED, None]]):
        TestModel = pydantic.create_model("TestModel", color=(annotation, None))

        with pytest.raises(TypeError, match="same type"):
            pydantic_to_schema(TestModel)


def test_literal_of_str_enum_with_none_round_trip(mem_db):
    class Color(str, Enum):
        RED = "red"

    class TestModel(LanceModel):
        color: Literal[Color.RED, None] = None
        vector: Vector(2)

    rows = [
        TestModel(color=Color.RED, vector=[1.0, 2.0]),
        TestModel(color=None, vector=[3.0, 4.0]),
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    assert tbl.search().to_pydantic(TestModel) == rows


def test_abstract_sequence_and_mapping_types():
    class TestModel(LanceModel):
        values: Sequence[int]
        names: collections.abc.Sequence[str]
        rows: Sequence[Sequence[float]]
        optional_values: Optional[Sequence[int]]
        nullable_items: Sequence[Optional[int]]
        scores: Mapping[str, float]
        counts: Optional[collections.abc.Mapping[str, Optional[int]]]

    class Concrete(LanceModel):
        values: List[int]
        names: List[str]
        rows: List[List[float]]
        optional_values: Optional[List[int]]
        nullable_items: List[Optional[int]]
        scores: Dict[str, float]
        counts: Optional[Dict[str, Optional[int]]]

    assert pydantic_to_schema(TestModel) == pydantic_to_schema(Concrete)


def test_abstract_sequence_and_mapping_round_trip(mem_db):
    class TestModel(LanceModel):
        values: Sequence[int]
        scores: Mapping[str, float]
        vector: Vector(2)

    rows = [
        TestModel(values=[1, 2], scores={"a": 1.5}, vector=[1.0, 2.0]),
        TestModel(values=[], scores={}, vector=[3.0, 4.0]),
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    assert tbl.search().to_pydantic(TestModel) == rows


@pytest.mark.parametrize("annotation", [Sequence, Mapping])
def test_bare_abstract_collection_raises_type_error(annotation):
    class TestModel(LanceModel):
        value: annotation

    with pytest.raises(TypeError, match="Specify the"):
        pydantic_to_schema(TestModel)


@pytest.mark.parametrize("annotation", [Sequence[float], Optional[Sequence[float]]])
def test_embedding_sequence(annotation):
    embedding = MockTextEmbeddingFunction.create()

    class Row(LanceModel):
        text: str = embedding.SourceField()
        vector: annotation = embedding.VectorField()

    field = pydantic_to_schema(Row).field("vector")
    assert field.type == pa.list_(pa.float32(), embedding.ndims())
    assert field.nullable
    assert Row.parse_embedding_functions()[0].vector_column == "vector"


def test_embedding_sequence_round_trip(mem_db):
    embedding = MockTextEmbeddingFunction.create()

    class Row(LanceModel):
        text: str = embedding.SourceField()
        vector: Sequence[float] = embedding.VectorField()

    tbl = mem_db.create_table("test", schema=Row)
    tbl.add([{"text": "hello"}])

    assert len(tbl.to_arrow().column("vector")[0]) == embedding.ndims()


def test_literal_time_and_timedelta_round_trip(mem_db):
    class TestModel(LanceModel):
        status: Literal["todo", "done"]
        starts: time
        duration: timedelta
        vector: Vector(2)

    rows = [
        TestModel(
            status="done",
            starts=time(9, 30),
            duration=timedelta(minutes=45),
            vector=[1.0, 2.0],
        ),
        TestModel(
            status="todo",
            starts=time(17, 0, 0, 250),
            duration=timedelta(days=1, microseconds=5),
            vector=[3.0, 4.0],
        ),
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    assert tbl.search().to_pydantic(TestModel) == rows


def test_set_and_frozenset_types():
    class TestModel(LanceModel):
        ids: set[int]
        names: FrozenSet[str]
        optional_ids: Optional[Set[int]]
        nullable_items: Set[Optional[int]]
        groups: List[frozenset[int]]
        days: set[date]

    class Concrete(LanceModel):
        ids: List[int]
        names: List[str]
        optional_ids: Optional[List[int]]
        nullable_items: List[Optional[int]]
        groups: List[List[int]]
        days: List[date]

    assert pydantic_to_schema(TestModel) == pydantic_to_schema(Concrete)


def test_set_and_frozenset_round_trip(mem_db):
    class Nested(LanceModel):
        tags: Set[str]

    class TestModel(LanceModel):
        ids: set[int]
        names: FrozenSet[str]
        nullable_items: Set[Optional[int]]
        groups: List[frozenset[int]]
        nested: Nested
        vector: Vector(2)

    rows = [
        TestModel(
            ids={3, 1, 2},
            names=frozenset({"x", "a"}),
            nullable_items={None, 1},
            groups=[frozenset({1}), frozenset({2, 3})],
            nested=Nested(tags={"p", "q"}),
            vector=[1.0, 2.0],
        ),
        TestModel(
            ids=set(),
            names=frozenset(),
            nullable_items=set(),
            groups=[],
            nested=Nested(tags=set()),
            vector=[3.0, 4.0],
        ),
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    assert tbl.search().to_pydantic(TestModel) == rows
    # Elements that can be ordered are stored in order, not in hash order.
    assert tbl.to_arrow().column("ids").to_pylist()[0] == [1, 2, 3]


def test_bare_set_raises_type_error():
    class TestModel(LanceModel):
        value: Set

    with pytest.raises(TypeError, match="Specify the element type"):
        pydantic_to_schema(TestModel)


class FrozenChild(LanceModel):
    model_config = pydantic.ConfigDict(frozen=True)
    value: int


@pytest.mark.parametrize(
    "annotation",
    [
        Set[FrozenChild],
        FrozenSet[FrozenChild],
        Optional[Set[FrozenChild]],
        Set[Optional[FrozenChild]],
        List[FrozenSet[FrozenChild]],
        Set[Tuple[FrozenChild, ...]],
    ],
)
def test_set_of_models_raises_type_error(annotation):
    class TestModel(LanceModel):
        children: annotation

    with pytest.raises(TypeError, match="cannot dump a set of models"):
        pydantic_to_schema(TestModel)


def test_set_of_models_in_nested_model_raises_type_error():
    class Parent(LanceModel):
        children: Set[FrozenChild]

    class TestModel(LanceModel):
        parent: Parent

    with pytest.raises(TypeError, match="cannot dump a set of models"):
        pydantic_to_schema(TestModel)


def test_aware_and_naive_datetime_types():
    class TestModel(pydantic.BaseModel):
        aware: pydantic.AwareDatetime
        aware_with_tz: pydantic.AwareDatetime = Field(
            json_schema_extra={"tz": "Asia/Shanghai"}
        )
        aware_list: List[pydantic.AwareDatetime]
        opt_aware: Optional[pydantic.AwareDatetime] = None
        naive: pydantic.NaiveDatetime
        naive_list: List[pydantic.NaiveDatetime]
        opt_naive: Optional[pydantic.NaiveDatetime] = Field(
            default=None, json_schema_extra={"tz": None}
        )

    schema = pydantic_to_schema(TestModel)

    assert schema.field("aware").type == pa.timestamp("us", tz="UTC")
    assert schema.field("aware_with_tz").type == pa.timestamp("us", tz="Asia/Shanghai")
    assert schema.field("aware_list").type == pa.list_(pa.timestamp("us", tz="UTC"))
    assert schema.field("opt_aware").type == pa.timestamp("us", tz="UTC")
    assert schema.field("opt_aware").nullable
    assert schema.field("naive").type == pa.timestamp("us")
    assert schema.field("naive_list").type == pa.list_(pa.timestamp("us"))
    assert schema.field("opt_naive").type == pa.timestamp("us")
    assert schema.field("opt_naive").nullable


@pytest.mark.parametrize(
    "annotation",
    [
        pydantic.NaiveDatetime,
        Optional[pydantic.NaiveDatetime],
        List[pydantic.NaiveDatetime],
    ],
    ids=["field", "optional", "list"],
)
def test_naive_datetime_rejects_timezone_extra(annotation):
    model = pydantic.create_model(
        "TestModel",
        timestamp=(annotation, Field(json_schema_extra={"tz": "Asia/Shanghai"})),
    )

    with pytest.raises(ValueError, match="NaiveDatetime.*'tz'.*json_schema_extra"):
        pydantic_to_schema(model)


@pytest.mark.parametrize(
    ("storage_timezone", "expected_offset"),
    [(None, timedelta(0)), ("Asia/Shanghai", timedelta(hours=8))],
    ids=["utc-default", "timezone-override"],
)
def test_aware_and_naive_datetime_round_trip(mem_db, storage_timezone, expected_offset):
    class TestModel(LanceModel):
        aware: pydantic.AwareDatetime = Field(
            json_schema_extra={"tz": storage_timezone}
        )
        naive: pydantic.NaiveDatetime
        vector: Vector(2)

    rows = [
        TestModel(
            aware=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
            naive=datetime(2026, 1, 2, 3, 4, 5),
            vector=[1.0, 2.0],
        ),
        TestModel(
            aware=datetime(
                2026, 6, 7, 8, 9, 10, 11, tzinfo=timezone(timedelta(hours=6))
            ),
            naive=datetime(2026, 6, 7, 8, 9, 10, 11),
            vector=[3.0, 4.0],
        ),
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    result = tbl.search().to_pydantic(TestModel)
    assert result == rows  # Aware datetime equality compares instants.
    assert all(row.aware.utcoffset() == expected_offset for row in result)


def test_past_and_future_date_types():
    class TestModel(pydantic.BaseModel):
        past_date: pydantic.PastDate
        future_date: pydantic.FutureDate
        opt_past_date: Optional[pydantic.PastDate] = None
        future_date_list: List[pydantic.FutureDate]
        past_dt: pydantic.PastDatetime
        future_dt: pydantic.FutureDatetime
        past_dt_with_tz: pydantic.PastDatetime = Field(json_schema_extra={"tz": "UTC"})
        opt_future_dt: Optional[pydantic.FutureDatetime] = None
        past_dt_list: List[pydantic.PastDatetime]

    schema = pydantic_to_schema(TestModel)

    assert schema.field("past_date").type == pa.date32()
    assert schema.field("future_date").type == pa.date32()
    assert schema.field("opt_past_date").type == pa.date32()
    assert schema.field("opt_past_date").nullable
    assert schema.field("future_date_list").type == pa.list_(pa.date32())
    assert schema.field("past_dt").type == pa.timestamp("us")
    assert schema.field("future_dt").type == pa.timestamp("us")
    assert schema.field("past_dt_with_tz").type == pa.timestamp("us", tz="UTC")
    assert schema.field("opt_future_dt").type == pa.timestamp("us")
    assert schema.field("opt_future_dt").nullable
    assert schema.field("past_dt_list").type == pa.list_(pa.timestamp("us"))


def test_past_and_future_date_round_trip(mem_db):
    class TestModel(LanceModel):
        past_date: pydantic.PastDate
        future_date: pydantic.FutureDate
        past_dt: pydantic.PastDatetime
        future_dt: pydantic.FutureDatetime
        vector: Vector(2)

    rows = [
        TestModel(
            past_date=date(2020, 1, 2),
            future_date=date(2999, 1, 2),
            past_dt=datetime(2020, 1, 2, 3, 4, 5),
            future_dt=datetime(2999, 1, 2, 3, 4, 5),
            vector=[1.0, 2.0],
        )
    ]
    tbl = mem_db.create_table("test", schema=TestModel)
    tbl.add(rows)

    assert tbl.search().to_pydantic(TestModel) == rows


@pytest.mark.parametrize("container", ["field", "list", "nested", "enum"])
def test_tz_aware_time_is_rejected_before_write(mem_db, container):
    class Nested(LanceModel):
        starts: time

    aware = time(9, 30, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    AwareTime = Enum("AwareTime", {"MORNING": aware})
    Model = pydantic.create_model(
        "TestModel",
        __base__=LanceModel,
        **{
            container: {
                "field": (time, ...),
                "list": (List[time], ...),
                "nested": (Nested, ...),
                "enum": (AwareTime, ...),
            }[container]
        },
    )
    row = Model(
        **{
            container: {
                "field": aware,
                "list": [aware],
                "nested": Nested(starts=aware),
                "enum": AwareTime.MORNING,
            }[container]
        }
    )

    table_name = f"timezone_aware_{container}"
    with pytest.raises(ValueError, match="timezone-naive wall-clock.*tzinfo"):
        mem_db.create_table(table_name, data=[row])
    assert table_name not in mem_db.table_names()


class _WalkColor(Enum):
    RED = "red"


class _WalkChild(pydantic.BaseModel):
    name: str


class _WalkRow(LanceModel):
    id: int
    title: str
    score: float
    flag: bool
    raw: bytes
    day: date
    at: datetime
    span: timedelta
    missing: Optional[str]
    tags: List[str]
    counts: Dict[str, int]
    child: _WalkChild
    children: List[_WalkChild]
    vector: Vector(2)
    multi: MultiVector(2)


@pytest.mark.parametrize("operation", ["add", "create_table"])
def test_plain_model_rows_skip_value_conversion(mem_db, monkeypatch, operation):
    row = _WalkRow(
        id=1,
        title="a",
        score=1.5,
        flag=True,
        raw=b"x",
        day=date(2026, 1, 2),
        at=datetime(2026, 1, 2, 3, 4),
        span=timedelta(seconds=1),
        missing=None,
        tags=["a"],
        counts={"a": 1},
        child=_WalkChild(name="b"),
        children=[_WalkChild(name="c")],
        vector=[1.0, 2.0],
        multi=[[1.0, 2.0]],
    )
    calls = []
    convert = lancedb.pydantic._model_value_to_arrow_compatible

    def counting(value):
        calls.append(value)
        return convert(value)

    monkeypatch.setattr(lancedb.pydantic, "_model_value_to_arrow_compatible", counting)
    if operation == "add":
        table = mem_db.create_table("test", schema=_WalkRow)
        table.add([row])
    else:
        table = mem_db.create_table("test", data=[row])

    assert len(calls) == 0
    assert table.search().to_pydantic(_WalkRow) == [row]
    # repr tells a tuple or an Enum member from the value the full walk returns.
    assert repr(model_to_dict(row)) == repr(convert(row.model_dump()))


class _Loose(LanceModel):
    model_config = pydantic.ConfigDict(extra="allow")
    value: str = "a"


class _Computed(LanceModel):
    value: str = "a"

    @pydantic.computed_field
    @property
    def color(self) -> str:
        return _WalkColor.RED


class _WalkColors(pydantic.RootModel[List[_WalkColor]]):
    pass


class _Typed(LanceModel):
    color: Optional[_WalkColor] = None
    at: Optional[time] = None
    ids: Optional[Set[int]] = None
    kind: Optional[Literal[_WalkColor.RED]] = None
    pairs: Optional[Tuple[_WalkChild, ...]] = None
    root: Optional[_WalkColors] = None


def _assigned(value):
    row = _Loose()
    row.value = value
    return row


@pytest.mark.parametrize(
    "row",
    [
        # Values that do not match the annotation, which Pydantic does not check.
        _assigned(_WalkColor.RED),
        _assigned({3, 1, 2}),
        _assigned([None, _WalkColor.RED]),
        _assigned((None, 1)),
        _assigned({"a": [{"b": _WalkColor.RED}]}),
        _assigned({_WalkColor.RED: 1}),
        _Loose.model_construct(value=frozenset({2, 1})),
        _Loose(extra=_WalkColor.RED),
        _Computed(),
        # Annotated types that always need the walk.
        _Typed(color=_WalkColor.RED),
        _Typed(at=time(1, 2)),
        _Typed(ids={3, 1, 2}),
        _Typed(kind=_WalkColor.RED),
        _Typed(pairs=(_WalkChild(name="a"),)),
        _Typed(root=_WalkColors([_WalkColor.RED])),
    ],
)
def test_model_to_dict_converts_values_regardless_of_annotation(row):
    converted = lancedb.pydantic._model_value_to_arrow_compatible(
        row.model_dump(warnings=False)
    )
    # repr tells an Enum member from its value and a tuple or set from a list.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert repr(model_to_dict(row)) == repr(converted)


class _WalkStrColor(str, Enum):
    RED = "red"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (["ok", _WalkColor.RED], ["ok", "red"]),
        ([1, _WalkColor.RED], [1, "red"]),
        ([1.5, _WalkColor.RED], [1.5, "red"]),
        ([b"x", _WalkColor.RED], [b"x", "red"]),
        ([True, _WalkColor.RED], [True, "red"]),
        ([_WalkStrColor.RED, _WalkColor.RED], ["red", "red"]),
        (("ok", _WalkColor.RED), ("ok", "red")),
        ((_WalkColor.RED, "ok"), ("red", "ok")),
        (["ok", {"a": _WalkColor.RED}, {3, 1, 2}], ["ok", {"a": "red"}, [1, 2, 3]]),
        (["ok", time(12, 0)], ["ok", time(12, 0)]),
    ],
)
@pytest.mark.parametrize("with_extra_enum", [False, True])
def test_model_to_dict_converts_elements_after_scalar_head(
    raw, expected, with_extra_enum
):
    row = _Loose(extra=_WalkColor.RED) if with_extra_enum else _Loose()
    row.value = raw
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = model_to_dict(row)
    assert repr(result["value"]) == repr(expected)
    if with_extra_enum:
        assert repr(result["extra"]) == repr("red")


def test_model_to_dict_converts_mixed_set_elements():
    row = _assigned({"ok", _WalkColor.RED})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = model_to_dict(row)
    assert isinstance(result["value"], list)
    assert sorted(result["value"]) == ["ok", "red"]
    assert all(type(v) is str for v in result["value"])


@pytest.mark.parametrize(
    "raw",
    [
        ["ok", time(12, 0, tzinfo=timezone.utc)],
        [1, time(12, 0, tzinfo=timezone.utc)],
        [True, time(12, 0, tzinfo=timezone.utc)],
        [_WalkStrColor.RED, time(12, 0, tzinfo=timezone.utc)],
        ("ok", time(12, 0, tzinfo=timezone.utc)),
        {"ok", time(12, 0, tzinfo=timezone.utc)},
        ["ok", {"at": time(12, 0, tzinfo=timezone.utc)}],
    ],
)
@pytest.mark.parametrize("with_extra_enum", [False, True])
def test_model_to_dict_rejects_tz_aware_time_after_scalar_head(raw, with_extra_enum):
    row = _Loose(extra=_WalkColor.RED) if with_extra_enum else _Loose()
    row.value = raw
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with pytest.raises(ValueError, match="timezone-naive"):
            model_to_dict(row)


def test_table_add_converts_enum_after_scalar_head_and_map_tuple_pairs(mem_db):
    class Item(LanceModel):
        tags: list[str]

    item = Item.model_construct(tags=["ok", _WalkColor.RED])
    item_table = mem_db.create_table("item_scalar_head", schema=Item)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        item_table.add([item])
    assert item_table.to_arrow().to_pylist() == [{"tags": ["ok", "red"]}]

    map_schema = pa.schema([pa.field("m", pa.map_(pa.string(), pa.string()))])
    map_table = mem_db.create_table("map_tuple_enum", schema=map_schema)
    map_table.add([{"m": [("k", _WalkColor.RED), (_WalkColor.RED, "v")]}])
    assert map_table.to_arrow().to_pylist() == [{"m": [("k", "red"), ("red", "v")]}]

    time_map_schema = pa.schema([pa.field("m", pa.map_(pa.string(), pa.time64("us")))])
    time_map_table = mem_db.create_table("map_tuple_time", schema=time_map_schema)
    with pytest.raises(ValueError, match="timezone-naive"):
        time_map_table.add([{"m": [("k", time(12, 0, tzinfo=timezone.utc))]}])
    time_map_table.add([{"m": [("k", time(12, 0))]}])
    assert time_map_table.to_arrow().to_pylist() == [{"m": [("k", time(12, 0))]}]


@pytest.mark.skipif(
    Version(pydantic.VERSION) < Version("2.11"),
    reason="validate_by_alias requires pydantic>=2.11",
)
@pytest.mark.asyncio
@pytest.mark.parametrize("validate_by_alias", [False, True])
async def test_to_pydantic_forbidden_extras_respect_disabled_aliases(
    mem_db, mem_db_async, validate_by_alias
):
    class Item(LanceModel):
        model_config = pydantic.ConfigDict(
            extra="forbid", validate_by_name=True, validate_by_alias=validate_by_alias
        )
        id: int
        vector: Vector(2)
        distance: float = Field(default=9.0, alias="_distance")

    data = pa.table(
        {"id": [1], "vector": pa.array([[1.0, 2.0]], type=pa.list_(pa.float32(), 2))}
    )
    tbl = mem_db.create_table("alias_metadata", data=data)
    async_tbl = await mem_db_async.create_table("alias_metadata", data=data)

    [result] = tbl.search([1.0, 2.0]).limit(1).to_pydantic(Item)
    [async_result] = (
        await async_tbl.vector_search([1.0, 2.0]).limit(1).to_pydantic(Item)
    )
    expected = 0.0 if validate_by_alias else 9.0
    assert result.distance == expected
    assert async_result.distance == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("nested", [False, True])
async def test_to_pydantic_rejects_duplicate_arrow_map_keys(
    mem_db, mem_db_async, nested
):
    map_type = pa.map_(pa.string(), pa.int64())
    entries = [("key", 1), ("key", 2)]
    if nested:

        class Row(LanceModel):
            tags: list[dict[str, int]]

        data = pa.table({"tags": pa.array([[entries]], type=pa.list_(map_type))})
    else:

        class Row(LanceModel):
            tags: dict[str, int]

        data = pa.table({"tags": pa.array([entries], type=map_type)})
    table = mem_db.create_table("duplicate_map", data)
    async_table = await mem_db_async.create_table("duplicate_map", data)
    assert table.search().to_arrow().to_pylist() == data.to_pylist()
    with pytest.raises(ValueError, match="duplicate map key"):
        table.search().to_pydantic(Row)
    with pytest.raises(ValueError, match="duplicate map key"):
        await async_table.query().to_pydantic(Row)


async def _maybe_await(value):
    return await value if inspect.isawaitable(value) else value


def _by_id(rows):
    return sorted(rows, key=lambda r: r["id"] if isinstance(r, dict) else r.id)


def test_blob_schema_json_and_fixed_size_list():
    from lancedb.pydantic import Blob
    from lancedb.table import _pylist_to_arrow_with_blobs

    class Meta(LanceModel):
        tag: str
        thumb: Blob
        opt_thumb: Optional[Blob] = None

    ImageBlob = NewType("ImageBlob", Blob)
    BlobAlias = TypeAliasType("BlobAlias", Blob)

    class RootBlob(pydantic.RootModel[Blob]):
        pass

    class MyModel(LanceModel):
        id: int
        embedding: Vector(4)
        image: Blob
        opt_image: Optional[Blob] = None
        pipe_image: Blob | None = None
        meta: Meta
        opt_meta: Optional[Meta] = None
        gallery: list[Blob]
        opt_gallery: list[Optional[Blob]]
        nt: ImageBlob
        alias: BlobAlias
        root: RootBlob

    schema = MyModel.to_arrow_schema()
    meta_t = pa.struct(
        [
            pa.field("tag", pa.utf8(), False),
            lancedb.blob("thumb", False),
            lancedb.blob("opt_thumb"),
        ]
    )
    for expected in (
        lancedb.blob("image", False),
        lancedb.blob("opt_image", True),
        lancedb.blob("pipe_image", True),
        pa.field("meta", meta_t, False),
        pa.field("opt_meta", meta_t, True),
        pa.field("gallery", pa.list_(lancedb.blob("item")), False),
        pa.field("opt_gallery", pa.list_(lancedb.blob("item")), False),
        lancedb.blob("nt", False),
        lancedb.blob("alias", False),
        lancedb.blob("root", False),
    ):
        assert schema.field(expected.name).equals(expected, check_metadata=True)

    with pytest.raises(TypeError, match="type annotation"):
        Blob()
    for mode in ("validation", "serialization"):
        js = MyModel.model_json_schema(mode=mode)
        json.dumps(js)
        assert {"image", "opt_image"} <= js["properties"].keys()

    row = MyModel(
        id=1,
        embedding=[1.0, 0.0, 0.0, 0.0],
        image=b"\x89PNG",
        meta=Meta(tag="t", thumb={"uri": "s3://b/t.jpg", "position": 0, "size": 10}),
        gallery=[b"a", "s3://b/g.jpg"],
        opt_gallery=[None],
        nt=ImageBlob(b"n"),
        alias=b"a",
        root=RootBlob(b"r"),
    )
    assert model_to_dict(row) == row.model_dump()
    assert row.model_dump()["meta"]["thumb"]["size"] == 10

    fsl_schema = pa.schema([pa.field("f", pa.list_(lancedb.blob("item", False), 2))])
    assert _pylist_to_arrow_with_blobs([{"f": [b"a", b"b"]}], fsl_schema).schema.equals(
        fsl_schema, check_metadata=True
    )


def test_blob_validation_inputs_and_errors():
    from types import MappingProxyType

    from lancedb.pydantic import Blob

    class Row(LanceModel):
        image: Blob
        opt: Optional[Blob] = None

    for raw, expected in (
        (b"\x89PNG\x00\xff", b"\x89PNG\x00\xff"),
        (b"", b""),
        (bytearray(b"abc"), b"abc"),
        (memoryview(b"xyz"), b"xyz"),
        ("file:///tmp/a.bin", "file:///tmp/a.bin"),
        ({"data": bytearray(b"inline")}, {"data": b"inline"}),
        (MappingProxyType({"data": b"map"}), {"data": b"map"}),
        ({"uri": "s3://b/k"}, {"uri": "s3://b/k"}),
        (
            {"uri": "s3://b/k", "position": np.uint64(4), "size": np.int64(8)},
            {"uri": "s3://b/k", "position": 4, "size": 8},
        ),
    ):
        val = Row(image=raw).image
        assert val == expected and type(val) is type(expected)
    assert Row(image=b"ok", opt=None).opt is None

    u = "file:///a"
    bad_inputs = [None, "", 123, True, [1, 2], {}, {"data": None, "uri": None}]
    bad_inputs += [{"data": b"a", "uri": u}, {"uri": ""}, {"uri": u, "position": 0}]
    bad_inputs += [{"uri": u, "size": 4}, {"uri": u, "position": 0, "size": 0}]
    bad_inputs += [{"uri": u, "position": -1, "size": 4}]
    bad_inputs += [{"uri": u, "position": True, "size": 4}]
    bad_inputs += [{"uri": u, "position": np.timedelta64(1, "s"), "size": 4}]
    bad_inputs += [{"uri": u, "position": 2**64, "size": 4}]
    bad_inputs += [{"uri": u, "position": 0, "size": 2**64}]
    bad_inputs += [{"data": b"ab", "position": 0, "size": 2}, {"foo": 1}]
    for bad in bad_inputs:
        with pytest.raises(pydantic.ValidationError):
            Row(image=bad)

    desc = {"kind": 0, "position": 0, "size": 3, "blob_id": 0, "blob_uri": ""}
    with pytest.raises(pydantic.ValidationError, match="blob_mode='bytes'"):
        Row(image=desc)


@pytest.mark.asyncio
@pytest.mark.parametrize("is_async", [False, True])
async def test_blob_table_round_trip(tmp_path, is_async):
    import importlib.util

    from lancedb.pydantic import Blob

    class Meta(LanceModel):
        tag: str
        thumb: Optional[Blob] = None

    class Photo(LanceModel):
        id: int
        embedding: Vector(4)
        image: Blob
        opt_image: Optional[Blob] = None
        meta: Meta
        opt_meta: Optional[Meta] = None

    r1 = Photo(
        id=1,
        embedding=[1.0, 0.0, 0.0, 0.0],
        image=b"\x89PNG\x00\xff",
        opt_image=b"o1",
        meta=Meta(tag="a", thumb=b"t1"),
        opt_meta=Meta(tag="oa", thumb=b"opt-thumb"),
    )
    r2 = Photo(
        id=2,
        embedding=[0.0, 1.0, 0.0, 0.0],
        image=b"",
        meta=Meta(tag="b"),
    )
    cols = ["image", "opt_image", "meta.thumb", "opt_meta.thumb"]
    connect = lancedb.connect_async if is_async else lancedb.connect
    db = await _maybe_await(connect(tmp_path / f"db_{is_async}"))
    tbl = await _maybe_await(db.create_table("photos", schema=Photo))
    assert await _maybe_await(tbl.blob_columns()) == cols
    for batch in ([r1], [r2.model_dump()], []):
        await _maybe_await(tbl.add(batch))

    q = tbl.query if is_async else tbl.search
    vq = tbl.vector_search if is_async else tbl.search
    arrow = (await _maybe_await(q().to_arrow(blob_mode="bytes"))).sort_by("id")
    assert arrow.schema.field("image").type == pa.large_binary()
    assert arrow["image"].to_pylist() == [r1.image, r2.image]
    assert arrow["opt_image"].to_pylist() == [b"o1", None]
    rows = _by_id(await _maybe_await(q().to_list(blob_mode="bytes")))
    assert rows[0]["meta"] == {"tag": "a", "thumb": b"t1"}
    assert rows[1]["opt_meta"] is None
    if importlib.util.find_spec("pandas") is not None:
        df = (await _maybe_await(q().to_pandas(blob_mode="bytes"))).sort_values("id")
        assert df["image"].tolist() == [r1.image, r2.image]
    assert _by_id(await _maybe_await(q().to_pydantic(Photo, blob_mode="bytes"))) == [
        r1,
        r2,
    ]
    vec_q = vq([1.0, 0.0, 0.0, 0.0]).limit(1)
    assert await _maybe_await(vec_q.to_pydantic(Photo, blob_mode="bytes")) == [r1]
    assert await _maybe_await(
        tbl.take_offsets([0]).to_pydantic(Photo, blob_mode="bytes")
    ) == [r1]

    t2 = await _maybe_await(db.create_table("from_models", data=[r1, r2]))
    assert await _maybe_await(t2.blob_columns()) == cols
    q2 = t2.query if is_async else t2.search
    assert _by_id(await _maybe_await(q2().to_pydantic(Photo, blob_mode="bytes"))) == [
        r1,
        r2,
    ]

    if not is_async:
        assert tbl.__getitems__([]).num_rows == 0
        lazy_t = tbl.search().to_arrow().schema.field("image").type
        assert "_lance_row_id" in [f.name for f in lazy_t]
        desc = _by_id(tbl.search().to_list(blob_mode="descriptions"))[0]["image"]
        assert desc["size"] == len(r1.image) and "_lance_row_id" not in desc

    upd = r1.model_copy(
        update={"image": b"updated", "meta": Meta(tag="a", thumb=b"t1-new")}
    )
    await _maybe_await(
        tbl.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute([upd])
    )
    assert _by_id(await _maybe_await(q().to_pydantic(Photo, blob_mode="bytes"))) == [
        upd,
        r2,
    ]
    await _maybe_await(tbl.add([r1], mode="overwrite"))
    assert await _maybe_await(tbl.blob_columns()) == cols
    assert await _maybe_await(q().to_pydantic(Photo, blob_mode="bytes")) == [r1]


@pytest.mark.asyncio
@pytest.mark.parametrize("is_async", [False, True])
async def test_blob_external_uri_and_dict_round_trip(tmp_path, is_async):
    from lancedb.pydantic import Blob

    payload = b"0123456789abcdef"
    f = tmp_path / "external.bin"
    f.write_bytes(payload)
    uri = f.as_uri()

    class Asset(LanceModel):
        id: int
        image: Optional[Blob] = None

    pairs = [
        (b"inline", b"inline"),
        (uri, payload),
        ({"data": b"from-dict"}, b"from-dict"),
        ({"uri": uri, "position": 2, "size": 4}, payload[2:6]),
        (None, None),
    ]
    rows = [Asset(id=i, image=raw) for i, (raw, _) in enumerate(pairs, 1)]
    expected = [Asset(id=i, image=exp) for i, (_, exp) in enumerate(pairs, 1)]
    connect = lancedb.connect_async if is_async else lancedb.connect
    db = await _maybe_await(connect(tmp_path / f"ext_{is_async}"))
    tbl = await _maybe_await(db.create_table("assets", schema=Asset))
    await _maybe_await(tbl.add(rows, allow_external_blob_outside_bases=True))
    rd = await _maybe_await(
        db.open_table("assets", allow_external_blob_outside_bases=True)
    )
    q = rd.query if is_async else rd.search
    assert (
        _by_id(await _maybe_await(q().to_pydantic(Asset, blob_mode="bytes")))
        == expected
    )
    if not is_async:
        tb = db.create_table(
            "assets_base",
            data=rows,
            initial_bases=[lancedb.BasePath(path=tmp_path.as_uri(), name="root")],
        )
        assert _by_id(tb.search().to_pydantic(Asset, blob_mode="bytes")) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("is_async", [False, True])
async def test_blob_to_pydantic_modes_and_projections(mem_db, mem_db_async, is_async):
    from lancedb.pydantic import Blob

    class Meta(LanceModel):
        thumb: Blob

    class StrictPhoto(LanceModel):
        model_config = pydantic.ConfigDict(extra="forbid")
        id: int
        embedding: Vector(2)
        image: Blob
        meta: Meta

    NestedOnly = pydantic.create_model(
        "NestedOnly", __base__=LanceModel, id=(int, ...), meta=(Meta, ...)
    )
    IdOnly = pydantic.create_model("IdOnly", __base__=LanceModel, id=(int, ...))
    DescModel = pydantic.create_model(
        "DescModel", __base__=LanceModel, id=(int, ...), image=(dict, ...)
    )
    OptPhoto = pydantic.create_model(
        "OptPhoto", __base__=LanceModel, id=(int, ...), image=(Optional[Blob], None)
    )
    Aliased = pydantic.create_model(
        "Aliased", __base__=LanceModel, id=(int, ...), image=(Blob, Field(alias="img"))
    )

    db = mem_db_async if is_async else mem_db
    tbl = await _maybe_await(db.create_table("photos", schema=StrictPhoto))
    q = tbl.query if is_async else tbl.search
    vq = tbl.vector_search if is_async else tbl.search

    # Empty table has no descriptor rows to validate, so default/descriptions return [].
    for mode in ("lazy", "descriptions"):
        assert await _maybe_await(q().to_pydantic(StrictPhoto, blob_mode=mode)) == []

    row = StrictPhoto(id=1, embedding=[1.0, 0.0], image=b"hello", meta=Meta(thumb=b"t"))
    await _maybe_await(tbl.add([row]))

    for call in (
        lambda: q().to_pydantic(StrictPhoto),
        lambda: q().to_pydantic(StrictPhoto, blob_mode="descriptions"),
        lambda: q().to_pydantic(NestedOnly),
        lambda: tbl.take_offsets([0]).to_pydantic(StrictPhoto),
        lambda: q().select({"id": "id", "img": "image"}).to_pydantic(Aliased),
    ):
        with pytest.raises(ValueError, match="blob_mode='bytes'"):
            await _maybe_await(call())
    aliased_q = q().select({"id": "id", "img": "image"})
    assert await _maybe_await(aliased_q.to_pydantic(Aliased, blob_mode="bytes")) == [
        Aliased(id=1, img=b"hello")
    ]
    for qb in (q(), tbl.take_offsets([0])):
        with pytest.raises(ValueError, match="blob_mode must be one of"):
            await _maybe_await(qb.to_pydantic(StrictPhoto, blob_mode="invalid"))  # type: ignore[arg-type]

    vec_q = vq([1.0, 0.0]).limit(1)
    assert await _maybe_await(vec_q.to_pydantic(StrictPhoto, blob_mode="bytes")) == [
        row
    ]
    assert await _maybe_await(q().to_pydantic(IdOnly)) == [IdOnly(id=1)]
    desc_rows = await _maybe_await(q().to_pydantic(DescModel, blob_mode="descriptions"))
    assert desc_rows[0].image["size"] == 5
    assert await _maybe_await(q().select(["id"]).to_pydantic(OptPhoto)) == [
        OptPhoto(id=1)
    ]


def test_blob_list_and_map_nesting(mem_db):
    from lancedb.pydantic import Blob

    class Gallery(LanceModel):
        id: int
        images: list[Blob]

    tbl = mem_db.create_table("gallery", schema=Gallery)
    assert tbl.blob_columns() == []
    tbl.add([Gallery(id=1, images=[b"one", b"two"])])
    tbl.add([{"id": 2, "images": [b"three"]}])
    tbl.merge_insert(
        "id"
    ).when_matched_update_all().when_not_matched_insert_all().execute(
        [Gallery(id=1, images=[b"updated"])]
    )
    desc = _by_id(tbl.search().to_list(blob_mode="descriptions"))
    assert [d["size"] for d in desc[0]["images"]] == [7]
    assert [d["size"] for d in desc[1]["images"]] == [5]
    with pytest.raises(ValueError, match="blob_mode='bytes'"):
        tbl.search().to_pydantic(Gallery)
    with pytest.raises(ValueError, match="blobs inside lists"):
        tbl.search().to_pydantic(Gallery, blob_mode="bytes")

    Nested = pydantic.create_model("Nested", __base__=LanceModel, thumb=(Blob, ...))
    MapBlob = pydantic.create_model(
        "MapBlob", __base__=LanceModel, id=(int, ...), images=(dict[str, Blob], ...)
    )
    NestedMap = pydantic.create_model(
        "NestedMap", __base__=LanceModel, id=(int, ...), items=(dict[str, Nested], ...)
    )

    for call in (
        lambda: mem_db.create_table("m1", schema=MapBlob),
        lambda: mem_db.create_table("m2", data=[MapBlob(id=1, images={"a": b"x"})]),
        lambda: mem_db.create_table(
            "m3", data=[NestedMap(id=1, items={"a": Nested(thumb=b"x")})]
        ),
    ):
        with pytest.raises(
            TypeError, match="Blob fields inside a map are not supported"
        ):
            call()


def test_blob_pydantic_accepts_lance_blob_object(tmp_path):
    lance_blob = pytest.importorskip("lance.blob").Blob
    from lancedb.pydantic import Blob

    blob_file = tmp_path / "lance_blob.bin"
    blob_file.write_bytes(b"ext-lance")

    class Item(LanceModel):
        id: int
        image: Blob

    db = lancedb.connect(tmp_path / "lance_blob_db")
    tbl = db.create_table("items", schema=Item)
    tbl.add(
        [
            Item(id=1, image=lance_blob.from_bytes(b"in-lance")),
            Item(id=2, image=lance_blob.from_uri(blob_file.as_uri())),
        ],
        allow_external_blob_outside_bases=True,
    )
    rd = db.open_table("items", allow_external_blob_outside_bases=True)
    assert _by_id(rd.search().to_pydantic(Item, blob_mode="bytes")) == [
        Item(id=1, image=b"in-lance"),
        Item(id=2, image=b"ext-lance"),
    ]


def test_blob_pydantic_without_pylance(tmp_path):
    import subprocess
    import textwrap

    script = textwrap.dedent(
        """\
        import asyncio, importlib.abc, sys
        class MissingLance(importlib.abc.MetaPathFinder):
            def find_spec(self, name, path, target=None):
                if name == "lance" or name.startswith("lance."):
                    raise ModuleNotFoundError(name, name="lance")
        sys.meta_path.insert(0, MissingLance())
        from typing import Optional
        import lancedb
        from lancedb.pydantic import Blob, LanceModel, Vector

        class Photo(LanceModel):
            id: int
            embedding: Vector(2)
            image: Blob
            opt_image: Optional[Blob] = None

        assert Photo.to_arrow_schema().field("image").equals(
            lancedb.blob("image", nullable=False), check_metadata=True
        )
        rows = [
            Photo(id=1, embedding=[1.0, 0.0], image=b"one", opt_image=b"opt"),
            Photo(id=2, embedding=[0.0, 1.0], image=b"two", opt_image=None),
        ]
        tbl = lancedb.connect(f"{sys.argv[1]}/s").create_table("p", schema=Photo)
        tbl.add(rows)
        assert tbl.blob_columns() == ["image", "opt_image"]
        got = sorted(
            tbl.search().to_pydantic(Photo, blob_mode="bytes"), key=lambda r: r.id
        )
        assert got == rows

        async def run():
            adb = await lancedb.connect_async(f"{sys.argv[1]}/a")
            atbl = await adb.create_table("p", schema=Photo)
            await atbl.add(rows)
            assert await atbl.blob_columns() == ["image", "opt_image"]
            agot = sorted(
                await atbl.query().to_pydantic(Photo, blob_mode="bytes"),
                key=lambda r: r.id,
            )
            assert agot == rows

        asyncio.run(run())
        assert "lance" not in sys.modules
        """
    )
    res = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)], capture_output=True, text=True
    )
    assert res.returncode == 0, res.stderr


@pytest.mark.parametrize("case", ["multi_chunk", "zero_chunk"])
def test_blob_chunked_array_wrap_and_round_trip(tmp_path, case):
    from lancedb.pydantic import Blob
    from lancedb.table import _blob_storage_type, _wrap_blob_extensions

    class Meta(LanceModel):
        tag: str
        thumb: Optional[Blob] = None

    class Photo(LanceModel):
        id: int
        image: Blob
        meta: Optional[Meta] = None

    schema = Photo.to_arrow_schema()
    storage_schema = pa.schema(
        [f.with_type(_blob_storage_type(f.type)) for f in schema]
    )
    if case == "multi_chunk":
        t1 = pa.Table.from_pylist(
            [
                {
                    "id": 1,
                    "image": {"data": b"one"},
                    "meta": {"tag": "a", "thumb": {"data": b"t1"}},
                }
            ],
            schema=storage_schema,
        )
        t2 = pa.Table.from_pylist(
            [
                {
                    "id": 2,
                    "image": {"data": b"two"},
                    "meta": {"tag": "b", "thumb": None},
                },
                {"id": 3, "image": {"data": b"three"}, "meta": None},
            ],
            schema=storage_schema,
        )
        raw = pa.concat_tables([t1, t2])
        expected_chunks = 2
        expected = [
            Photo(id=1, image=b"one", meta=Meta(tag="a", thumb=b"t1")),
            Photo(id=2, image=b"two", meta=Meta(tag="b", thumb=None)),
            Photo(id=3, image=b"three", meta=None),
        ]
    else:
        raw = pa.Table.from_arrays(
            [pa.chunked_array([], type=f.type) for f in storage_schema],
            schema=storage_schema,
        )
        expected_chunks = 0
        expected = []

    wrapped = pa.Table.from_arrays(
        [_wrap_blob_extensions(raw.column(i), f.type) for i, f in enumerate(schema)],
        schema=schema,
    )
    assert wrapped.column("image").num_chunks == expected_chunks
    assert wrapped.column("meta").num_chunks == expected_chunks

    db = lancedb.connect(tmp_path / case)
    tbl = db.create_table("photos", data=wrapped, schema=Photo)
    assert _by_id(tbl.search().to_pydantic(Photo, blob_mode="bytes")) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("as_dict", [False, True], ids=["model", "dict"])
@pytest.mark.parametrize("operation", ["add", "create", "merge", "overwrite"])
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_blob_keeps_nanoseconds(tmp_path, as_dict, operation, is_async):
    pd = pytest.importorskip("pandas")
    from lancedb.pydantic import Blob

    class Inner(pydantic.BaseModel):
        image: Blob
        ts: datetime
        dur: timedelta

    class Row(LanceModel):
        id: int
        image: Blob
        ts: datetime
        dur: timedelta
        inner: Inner
        items: list[Inner]

    def with_ns(data_type: pa.DataType) -> pa.DataType:
        if pa.types.is_timestamp(data_type):
            return pa.timestamp("ns", data_type.tz)
        if pa.types.is_duration(data_type):
            return pa.duration("ns")
        if pa.types.is_struct(data_type):
            return pa.struct(
                [field.with_type(with_ns(field.type)) for field in data_type]
            )
        if pa.types.is_list(data_type):
            return pa.list_(
                data_type.value_field.with_type(with_ns(data_type.value_type))
            )
        return data_type

    base_schema = Row.to_arrow_schema()
    schema = pa.schema(
        [field.with_type(with_ns(field.type)) for field in base_schema],
        metadata=base_schema.metadata,
    )
    precise_ts = pd.Timestamp("2020-01-01 01:02:03.004567891")
    precise_dur = pd.Timedelta(1001)
    row = Row(
        id=1,
        image=b"top",
        ts=precise_ts,
        dur=precise_dur,
        inner=Inner(image=b"nested", ts=precise_ts, dur=precise_dur),
        items=[Inner(image=b"listed", ts=precise_ts, dur=precise_dur)],
    )
    payload = [row.model_dump()] if as_dict else [row]

    connect = lancedb.connect_async if is_async else lancedb.connect
    db = await _maybe_await(connect(tmp_path / f"db_{as_dict}_{operation}_{is_async}"))
    if operation == "create":
        tbl = await _maybe_await(db.create_table("photos", data=payload, schema=schema))
    else:
        tbl = await _maybe_await(db.create_table("photos", schema=schema))
        if operation == "add":
            await _maybe_await(tbl.add(payload))
        elif operation == "merge":
            await _maybe_await(
                tbl.merge_insert("id").when_not_matched_insert_all().execute(payload)
            )
        else:
            await _maybe_await(tbl.add(payload, mode="overwrite"))

    q = tbl.query if is_async else tbl.search
    stored = await _maybe_await(q().to_arrow())
    inner_col = stored.column("inner").combine_chunks()
    items_val = stored.column("items").combine_chunks().values
    if operation == "overwrite":
        assert stored.schema.field("ts").type == pa.timestamp("us")
        assert stored.schema.field("dur").type == pa.duration("us")
        assert inner_col.type.field("ts").type == pa.timestamp("us")
        assert inner_col.type.field("dur").type == pa.duration("us")
        assert items_val.type.field("ts").type == pa.timestamp("us")
        assert items_val.type.field("dur").type == pa.duration("us")
    else:
        assert stored.column("ts")[0].as_py() == precise_ts
        assert stored.column("dur")[0].as_py() == precise_dur
        assert inner_col.field("ts")[0].as_py() == precise_ts
        assert inner_col.field("dur")[0].as_py() == precise_dur
        assert items_val.field("ts")[0].as_py() == precise_ts
        assert items_val.field("dur")[0].as_py() == precise_dur

    blobs = await _maybe_await(
        q().select(["id", "image", "inner"]).to_list(blob_mode="bytes")
    )
    assert blobs[0]["image"] == b"top"
    assert blobs[0]["inner"]["image"] == b"nested"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key_type, values",
    [
        (tuple[int, ...], {(): "empty", (1, 2): "pair"}),
        (tuple[tuple[int, int], tuple[int, int]], {((1, 2), (3, 4)): "nested"}),
        (frozenset[int], {frozenset({2, 1}): "set", frozenset(): "empty"}),
    ],
)
async def test_pydantic_map_collection_keys_round_trip(
    mem_db, mem_db_async, key_type, values
):
    row_type = pydantic.create_model(
        "CollectionKeys", __base__=LanceModel, values=(dict[key_type, str], ...)
    )
    expected = row_type(values=values)
    table = mem_db.create_table("collection_keys", [expected])
    async_table = await mem_db_async.create_table("collection_keys", [expected])
    assert table.search().to_pydantic(row_type) == [expected]
    assert await async_table.query().to_pydantic(row_type) == [expected]


@pytest.mark.asyncio
async def test_pydantic_map_duplicate_collection_keys(mem_db, mem_db_async):
    class Row(LanceModel):
        values: dict[tuple[int, ...], str]

    data = pa.table(
        {
            "values": pa.array(
                [[([1, 2], "first"), ([1, 2], "second")]],
                type=pa.map_(pa.list_(pa.int64()), pa.string()),
            )
        }
    )
    table = mem_db.create_table("duplicate_collection_keys", data)
    async_table = await mem_db_async.create_table("duplicate_collection_keys", data)
    assert table.search().to_arrow().to_pylist() == data.to_pylist()
    with pytest.raises(ValueError, match="duplicate map key"):
        table.search().to_pydantic(Row)
    with pytest.raises(ValueError, match="duplicate map key"):
        await async_table.query().to_pydantic(Row)


def test_reject_colliding_collection_keys_on_write(mem_db):
    schema = pa.schema([("values", pa.map_(pa.list_(pa.int64()), pa.string()))])
    data = [{"values": {(1, 2): "a", frozenset({1, 2}): "b"}}]
    with pytest.raises(ValueError, match="duplicate map key"):
        mem_db.create_table("colliding_keys", data, schema=schema)


@pytest.mark.asyncio
async def test_reject_colliding_frozenset_keys(mem_db, mem_db_async):
    class Row(LanceModel):
        values: dict[frozenset[int], str]

    class Ordered(LanceModel):
        values: dict[tuple[int, ...], str]

    data = pa.table(
        {
            "values": pa.array(
                [[([1, 2], "a"), ([2, 1], "b")]],
                type=pa.map_(pa.list_(pa.int64()), pa.string()),
            )
        }
    )
    table = mem_db.create_table("set_keys", data)
    async_table = await mem_db_async.create_table("set_keys", data)
    assert table.search().to_pydantic(Ordered)[0].values == {(1, 2): "a", (2, 1): "b"}
    with pytest.raises(ValueError, match="duplicate map key"):
        table.search().to_pydantic(Row)
    with pytest.raises(ValueError, match="duplicate map key"):
        await async_table.query().to_pydantic(Row)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "routing", ["union", "root", "list_root", "path", "choices", "overlap"]
)
async def test_collection_key_readers(mem_db, mem_db_async, routing):
    from typing import Union

    map_type = pa.map_(pa.list_(pa.int64()), pa.string())
    pairs = [([1, 2], "a"), ([2, 1], "b")]
    data = pa.table({"values": pa.array([pairs], type=map_type)})
    if routing == "union":

        class Row(pydantic.BaseModel):
            values: dict[Union[frozenset[int], str], str]
    elif routing in ("root", "list_root"):
        annotation = dict[frozenset[int], str]
        if routing == "list_root":
            annotation = list[annotation]
            data = pa.table({"values": pa.array([[pairs]], type=pa.list_(map_type))})

        class Row(LanceModel):
            values: pydantic.RootModel[annotation]
    elif routing == "overlap":

        class Row(LanceModel):
            selected: dict[frozenset[int], str] = pydantic.Field(alias="values")
            values: dict[tuple[int, ...], str] = pydantic.Field(
                default_factory=dict, alias="legacy"
            )
    else:
        alias = pydantic.AliasPath("child", "values")
        if routing == "choices":
            alias = pydantic.AliasChoices("missing", alias)

        class Row(LanceModel):
            selected: dict[frozenset[int], str] = pydantic.Field(validation_alias=alias)

        data = pa.table(
            {
                "child": pa.array(
                    [{"values": pairs}], type=pa.struct([("values", map_type)])
                )
            }
        )
    table = mem_db.create_table("map_readers", data)
    async_table = await mem_db_async.create_table("map_readers", data)
    with pytest.raises(ValueError, match="duplicate map key"):
        table.search().to_pydantic(Row)
    with pytest.raises(ValueError, match="duplicate map key"):
        await async_table.query().to_pydantic(Row)


def test_shared_map_alias_preserves_order(mem_db):
    class Row(LanceModel):
        unordered: dict[frozenset[int], str] = pydantic.Field(alias="values")
        ordered: dict[tuple[int, ...], str] = pydantic.Field(alias="values")

    data = pa.table(
        {
            "values": pa.array(
                [[([2, 1], "a")]], type=pa.map_(pa.list_(pa.int64()), pa.string())
            )
        }
    )
    row = mem_db.create_table("shared", data).search().to_pydantic(Row)[0]
    assert row.ordered == {(2, 1): "a"}
    assert row.unordered == {frozenset({1, 2}): "a"}


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["projected", "reordered", "dataclass", "deque"])
@pytest.mark.parametrize("collision", [True, False])
async def test_nested_map_readers(mem_db, mem_db_async, shape, collision):
    from collections import deque
    from dataclasses import dataclass
    from typing_extensions import TypedDict

    values = [([1, 2], "a"), ([2, 1] if collision else [3], "b")]
    map_type = pa.map_(pa.list_(pa.int64()), pa.string())
    if shape == "deque":

        class Row(LanceModel):
            child: deque[dict[frozenset[int], str]]

        column = pa.array([[values]], type=pa.list_(map_type))
    else:
        if shape == "dataclass":

            @dataclass
            class Child:
                values: dict[frozenset[int], str]
        elif shape == "projected":

            class Child(TypedDict):
                values: dict[frozenset[int], str]
        else:

            class Child(TypedDict):
                values: dict[frozenset[int], str]
                counter: int

        class Row(LanceModel):
            child: Child

        column = pa.array(
            [{"counter": 1, "values": values}],
            type=pa.struct([("counter", pa.int64()), ("values", map_type)]),
        )
    data = pa.table({"child": column})
    table = mem_db.create_table("nested_maps", data)
    async_table = await mem_db_async.create_table("nested_maps", data)
    if collision:
        with pytest.raises(ValueError, match="duplicate map key"):
            table.search().to_pydantic(Row)
        with pytest.raises(ValueError, match="duplicate map key"):
            await async_table.query().to_pydantic(Row)
    else:
        expected = {frozenset({1, 2}): "a", frozenset({3}): "b"}
        child = [expected] if shape == "deque" else {"counter": 1, "values": expected}
        assert table.search().to_pydantic(Row) == [Row(child=child)]
        assert await async_table.query().to_pydantic(Row) == [Row(child=child)]


def test_unverifiable_map_container(mem_db):
    from typing import Iterable

    class Row(LanceModel):
        children: Iterable[dict[frozenset[int], str]]

    column = pa.array(
        [[[([1, 2], "a"), ([2, 1], "b")]]],
        type=pa.list_(pa.map_(pa.list_(pa.int64()), pa.string())),
    )
    table = mem_db.create_table("lazy_maps", pa.table({"children": column}))
    with pytest.raises(ValueError, match="duplicate map key"):
        table.search().to_pydantic(Row)


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["typed_dict", "dataclass", "extras"])
@pytest.mark.parametrize("collision", [True, False])
async def test_map_validation_sources(mem_db, mem_db_async, shape, collision):
    from pydantic import Field
    from pydantic.dataclasses import dataclass
    from typing_extensions import Annotated, TypedDict

    map_type = pa.map_(pa.list_(pa.int64()), pa.string())
    pairs = [([1, 2], "a"), ([2, 1] if collision else [4], "b")]
    if shape == "extras":

        class Row(LanceModel):
            model_config = pydantic.ConfigDict(extra="allow")
            id: int
            __pydantic_extra__: dict[str, dict[frozenset[int], str]]

        data = pa.table({"id": [1], "stored": pa.array([pairs], type=map_type)})
    else:
        if shape == "typed_dict":

            class Child(TypedDict):
                values: Annotated[
                    dict[frozenset[int], str], Field(validation_alias="stored")
                ]
        else:

            @dataclass
            class Child:
                values: dict[frozenset[int], str] = Field(validation_alias="stored")

        class Row(LanceModel):
            child: Child

        column = pa.array(
            [{"values": [([3], "unrelated")], "stored": pairs}],
            type=pa.struct([("values", map_type), ("stored", map_type)]),
        )
        data = pa.table({"child": column})
    table = mem_db.create_table("sources", data)
    async_table = await mem_db_async.create_table("sources", data)
    if collision:
        with pytest.raises(ValueError, match="duplicate map key"):
            table.search().to_pydantic(Row)
        with pytest.raises(ValueError, match="duplicate map key"):
            await async_table.query().to_pydantic(Row)
    else:
        stored = {tuple(k): v for k, v in pairs}
        expected = (
            Row(id=1, stored=stored)
            if shape == "extras"
            else Row(child={"stored": stored})
        )
        assert table.search().to_pydantic(Row) == [expected]
        assert await async_table.query().to_pydantic(Row) == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize("collision", [True, False])
@pytest.mark.parametrize(
    "shape",
    [
        "union",
        "tagged_union",
        "deque",
        "type_alias",
        "annotated_list",
        "alias_generator",
        "dataclass_metadata",
    ],
)
async def test_effective_structured_map_alias(mem_db, mem_db_async, shape, collision):
    import dataclasses
    from typing import Union
    from pydantic import ConfigDict, Field, create_model
    from pydantic.alias_generators import to_camel
    from typing_extensions import Annotated, TypeAliasType, TypedDict

    class Child(TypedDict):
        values: Annotated[dict[frozenset[int], str], Field(validation_alias="stored")]

    map_type = pa.map_(pa.list_(pa.int64()), pa.string())
    struct_type = pa.struct([("values", map_type), ("stored", map_type)])
    raw = {
        "values": [([3], "safe")],
        "stored": [([1, 2], "a"), ([2, 1] if collision else [4], "b")],
    }
    if shape == "union":
        annotation = Union[Child, str]
    elif shape in ("tagged_union", "deque"):
        from collections import deque
        from typing import Literal

        class Tagged(Child):
            kind: Literal["a"]
            info: Annotated[
                dict[str, int], Field(default_factory=lambda: {"x": 0, "y": 0})
            ]

        class Other(TypedDict):
            kind: Literal["b"]

        struct_type = pa.struct([*struct_type, ("kind", pa.string())])
        raw["kind"] = "a"
        if shape == "tagged_union":
            annotation = Annotated[Union[Tagged, Other], Field(discriminator="kind")]
        else:
            annotation = deque[Tagged]
            raw = [raw]
            struct_type = pa.list_(struct_type)
    elif shape == "type_alias":
        annotation = TypeAliasType("Children", list[Child])
        raw = [raw]
        struct_type = pa.list_(struct_type)
    elif shape == "annotated_list":
        annotation = list[Annotated[Child, Field(description="item")]]
        raw = [raw]
        struct_type = pa.list_(struct_type)
    elif shape == "alias_generator":

        class GeneratedChild(TypedDict):
            __pydantic_config__ = ConfigDict(alias_generator=to_camel)
            my_values: dict[frozenset[int], str]

        annotation = GeneratedChild
        raw = {"my_values": raw["values"], "myValues": raw["stored"]}
        struct_type = pa.struct([("my_values", map_type), ("myValues", map_type)])
    else:

        @dataclasses.dataclass
        class MetadataChild:
            values: dict[frozenset[int], str] = dataclasses.field(
                metadata={"alias": "stored"}
            )

        annotation = MetadataChild
    Row = create_model("Row", __base__=LanceModel, child=(annotation, ...))
    data = pa.table({"child": pa.array([raw], type=struct_type)})
    table = mem_db.create_table("alias_sources", data)
    async_table = await mem_db_async.create_table("alias_sources", data)
    if collision:
        with pytest.raises(ValueError, match="duplicate map key"):
            table.search().to_pydantic(Row)
        with pytest.raises(ValueError, match="duplicate map key"):
            await async_table.query().to_pydantic(Row)
    else:
        assert table.search().to_pydantic(Row) == await async_table.query().to_pydantic(
            Row
        )


@pytest.mark.asyncio
async def test_dataclass_union_map_reader(mem_db, mem_db_async):
    from dataclasses import dataclass, field
    from typing import Union

    @dataclass
    class Integers:
        integers: dict[str, int] = field(metadata={"alias": "payload"})

    @dataclass
    class Strings:
        strings: dict[str, str] = field(metadata={"alias": "payload"})

    class Row(LanceModel):
        child: Union[Integers, Strings]

    child = pa.struct([("payload", pa.map_(pa.string(), pa.string()))])
    data = pa.table({"child": pa.array([{"payload": [("a", "text")]}], type=child)})
    expected = [Row(child=Strings(strings={"a": "text"}))]
    table = mem_db.create_table("selected_reader", data)
    async_table = await mem_db_async.create_table("selected_reader", data)
    assert table.search().to_pydantic(Row) == expected
    assert await async_table.query().to_pydantic(Row) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("typed_dict_first", [True, False])
@pytest.mark.parametrize("wrapped", [False, True])
async def test_typed_dict_or_dataclass_map_reader(
    mem_db, mem_db_async, typed_dict_first, wrapped
):
    from dataclasses import dataclass, field
    from typing import Union

    from pydantic import AfterValidator
    from typing_extensions import TypedDict

    class Integers(TypedDict):
        integers: Annotated[dict[str, int], Field(alias="payload")]

    @dataclass
    class Strings:
        strings: dict[str, str] = field(metadata={"alias": "payload"})

    integers = Integers
    if wrapped:
        integers = Annotated[Integers, AfterValidator(lambda value: value)]
    readers = (integers, Strings) if typed_dict_first else (Strings, integers)

    class Row(LanceModel):
        child: Union[readers]

    for name, item_type, value, expected in [
        ("strings", pa.string(), "text", Strings(strings={"a": "text"})),
        ("integers", pa.int64(), 1, {"integers": {"a": 1}}),
    ]:
        child = pa.struct([("payload", pa.map_(pa.string(), item_type))])
        rows = pa.array([{"payload": [("a", value)]}], type=child)
        data = pa.table({"child": rows})
        table = mem_db.create_table(name, data)
        async_table = await mem_db_async.create_table(name, data)
        [row] = table.search().to_pydantic(Row)
        [async_row] = await async_table.query().to_pydantic(Row)
        assert row.child == async_row.child == expected


@pytest.mark.parametrize("in_union", [True, False])
def test_validator_that_replaces_map_reader(mem_db, in_union):
    from dataclasses import dataclass
    from typing import Union

    from pydantic import AfterValidator

    @dataclass
    class Reader:
        payload: dict[frozenset[int], str]

    replaced = Annotated[Reader, AfterValidator(lambda reader: (reader.payload,))]

    class Row(LanceModel):
        child: Union[replaced, int] if in_union else replaced

    child = pa.struct([("payload", pa.map_(pa.list_(pa.int64()), pa.string()))])
    entries = [([1, 2], "a"), ([2, 1], "b")]
    data = pa.table({"child": pa.array([{"payload": entries}], type=child)})
    table = mem_db.create_table("replaced", data)

    with pytest.raises(ValueError, match="duplicate map key"):
        table.search().to_pydantic(Row)


@pytest.mark.asyncio
@pytest.mark.parametrize("collision", [True, False])
@pytest.mark.parametrize("shape", ["mapping", "model", "dataclass", "typed_dict"])
async def test_validator_that_reshapes_map_reader(
    mem_db, mem_db_async, shape, collision
):
    from dataclasses import dataclass
    from typing import Union

    from pydantic import AfterValidator
    from typing_extensions import TypedDict

    class Other(TypedDict):
        unrelated: Annotated[dict[str, int], Field(alias="payload")]

    @dataclass
    class Reader:
        payload: dict[frozenset[int], str]

    class DictReader(TypedDict):
        payload: dict[frozenset[int], str]

    class Projection(pydantic.BaseModel):
        values: dict[frozenset[int], str]

    @dataclass
    class DataclassProjection:
        kind: Literal["projection"]
        values: dict[frozenset[int], str]

    if shape == "typed_dict":
        annotation = Annotated[
            DictReader, AfterValidator(lambda reader: {"values": reader["payload"]})
        ]
    else:
        project = {
            "mapping": lambda reader: {"values": reader.payload},
            "model": lambda reader: Projection(values=reader.payload),
            "dataclass": lambda reader: DataclassProjection(
                "projection", reader.payload
            ),
        }[shape]
        other = DataclassProjection if shape == "dataclass" else Other
        annotation = Union[other, Annotated[Reader, AfterValidator(project)]]
    Row = pydantic.create_model("Row", __base__=LanceModel, child=(annotation, ...))

    entries = [([1, 2], "a"), ([2, 1] if collision else [3], "b")]
    child = pa.struct([("payload", pa.map_(pa.list_(pa.int64()), pa.string()))])
    data = pa.table({"child": pa.array([{"payload": entries}], type=child)})
    table = mem_db.create_table("reshaped", data)
    async_table = await mem_db_async.create_table("reshaped", data)
    if collision:
        with pytest.raises(ValueError, match="duplicate map key"):
            table.search().to_pydantic(Row)
        with pytest.raises(ValueError, match="duplicate map key"):
            await async_table.query().to_pydantic(Row)
        return
    [row] = table.search().to_pydantic(Row)
    [async_row] = await async_table.query().to_pydantic(Row)
    assert row == async_row
    values = row.child["values"] if isinstance(row.child, dict) else row.child.values
    assert values == {frozenset({1, 2}): "a", frozenset({3}): "b"}


@pytest.mark.parametrize("collision", [True, False])
@pytest.mark.parametrize("reader", ["adds_key", "before", "wrap", "init", "hidden"])
def test_map_keys_that_validators_handle(mem_db, reader, collision):
    from pydantic import (
        AfterValidator,
        BeforeValidator,
        PlainValidator,
        TypeAdapter,
        WrapValidator,
    )

    values = dict[frozenset[str], str]
    if reader == "adds_key":
        # The result has as many keys as the stored map.
        values = Annotated[values, AfterValidator(lambda v: {**v, "added": "c"})]
    elif reader == "before":
        values = Annotated[values, BeforeValidator(lambda v: dict(v))]
    elif reader == "wrap":
        values = Annotated[values, WrapValidator(lambda v, read: [read(v)])]
    elif reader == "hidden":
        values = Annotated[values, PlainValidator(TypeAdapter(values).validate_python)]

    class Child(pydantic.BaseModel):
        payload: values

        if reader == "init":

            def __init__(self, **data):
                super().__init__(**data)

    class Row(LanceModel):
        child: Child

    entries = [(["a", "b"], "a"), (["b", "a"] if collision else ["c"], "b")]
    child = pa.struct([("payload", pa.map_(pa.list_(pa.string()), pa.string()))])
    data = pa.table({"child": pa.array([{"payload": entries}], type=child)})
    table = mem_db.create_table("validators", data)

    # Nothing shows which keys a plain validator reads.
    if collision or reader == "hidden":
        with pytest.raises(ValueError, match="duplicate map key"):
            table.search().to_pydantic(Row)
        return
    [row] = table.search().to_pydantic(Row)
    stored = {frozenset(key): value for key, value in entries}
    expected = {
        "adds_key": {**stored, "added": "c"},
        "wrap": [stored],
    }.get(reader, stored)
    assert row.child.payload == expected


@pytest.mark.parametrize("lower", ["outer", "inner"])
def test_map_keys_of_a_type_that_fields_share(mem_db, lower):
    from pydantic import ConfigDict
    from typing_extensions import TypeAliasType

    Values = TypeAliasType("Values", dict[frozenset[str], str])

    class Child(pydantic.BaseModel):
        model_config = ConfigDict(str_to_lower=lower == "inner")
        payload: Values
        other: Optional[Values] = None

    class Row(LanceModel):
        model_config = ConfigDict(str_to_lower=lower == "outer")
        child: Child

    child = pa.struct([("payload", pa.map_(pa.list_(pa.string()), pa.string()))])
    entries = [(["A"], "a"), (["a"], "b")]
    data = pa.table({"child": pa.array([{"payload": entries}], type=child)})
    table = mem_db.create_table("shared_type", data)

    # The version of Pydantic decides which of the two settings a shared type has.
    read = Row(child={"payload": {("A",): "a", ("a",): "b"}})
    if len(read.child.payload) == 1:
        with pytest.raises(ValueError, match="duplicate map key"):
            table.search().to_pydantic(Row)


async def _assert_map_rows(mem_db, mem_db_async, model, data, expected):
    """Read `data` as `model` with both APIs, or expect an error if a map lost keys."""
    table = mem_db.create_table("maps", data)
    async_table = await mem_db_async.create_table("maps", data)
    assert table.search().to_arrow().to_pylist() == data.to_pylist()
    if expected is None:
        with pytest.raises(ValueError, match="duplicate map key"):
            table.search().to_pydantic(model)
        with pytest.raises(ValueError, match="duplicate map key"):
            await async_table.query().to_pydantic(model)
    else:
        assert table.search().to_pydantic(model) == [expected]
        assert await async_table.query().to_pydantic(model) == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize("lower", [True, False])
@pytest.mark.parametrize("reader", ["key", "before", "wrap", "union"])
async def test_map_keys_that_depend_on_another_field(
    mem_db, mem_db_async, reader, lower
):
    from pydantic import (
        AfterValidator,
        BeforeValidator,
        ValidationInfo,
        WrapValidator,
    )

    def fold(key, info: ValidationInfo):
        if info.data and info.data.get("lower"):
            return tuple(item.lower() for item in key)
        return key

    def wrap(key, handler, info: ValidationInfo):
        return fold(handler(key), info)

    validator = {"before": BeforeValidator(fold), "wrap": WrapValidator(wrap)}.get(
        reader, AfterValidator(fold)
    )
    values = dict[Annotated[tuple[str, ...], validator], str]
    if reader == "union":
        values = Union[values, int]

    class Row(LanceModel):
        lower: bool
        payload: values

    entries = [(["A"], "a"), (["a"], "b")]
    map_type = pa.map_(pa.list_(pa.string()), pa.string())
    data = pa.table({"lower": [lower], "payload": pa.array([entries], type=map_type)})
    expected = Row(lower=lower, payload={("A",): "a", ("a",): "b"})
    assert len(expected.payload) == (1 if lower else 2)
    await _assert_map_rows(mem_db, mem_db_async, Row, data, None if lower else expected)


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [Any, dict, dict[tuple[int, ...], str]])
async def test_map_keys_that_a_validator_converts(mem_db, mem_db_async, source):
    from pydantic import AfterValidator, TypeAdapter

    convert = TypeAdapter(dict[frozenset[int], str]).validate_python

    class Row(LanceModel):
        payload: Annotated[source, AfterValidator(convert)]

    map_type = pa.map_(pa.list_(pa.int64()), pa.string())
    entries = [([1, 2], "a"), ([2, 1], "b")]
    data = pa.table({"payload": pa.array([entries], type=map_type)})
    await _assert_map_rows(mem_db, mem_db_async, Row, data, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("collision", [True, False])
@pytest.mark.parametrize("alias", ["choices", "name_and_alias"])
async def test_map_keys_of_an_extra_with_an_unused_alias(
    mem_db, mem_db_async, alias, collision
):
    from pydantic import AliasChoices, ConfigDict

    class ChoicesRow(LanceModel):
        model_config = ConfigDict(extra="allow")
        __pydantic_extra__: dict[str, dict[frozenset[int], str]]
        payload: dict[tuple[int, ...], str] = Field(
            validation_alias=AliasChoices("primary", "fallback")
        )

    class NameRow(LanceModel):
        model_config = ConfigDict(extra="allow", populate_by_name=True)
        __pydantic_extra__: dict[str, dict[frozenset[int], str]]
        payload: dict[tuple[int, ...], str] = Field(alias="primary")

    Row, extra = {
        "choices": (ChoicesRow, "fallback"),
        "name_and_alias": (NameRow, "payload"),
    }[alias]
    map_type = pa.map_(pa.list_(pa.int64()), pa.string())
    entries = [([1, 2], "a"), ([2, 1] if collision else [4], "b")]
    data = pa.table(
        {
            "primary": pa.array([[([3], "c")]], type=map_type),
            extra: pa.array([entries], type=map_type),
        }
    )
    expected = Row(
        **{"primary": {(3,): "c"}, extra: {tuple(key): v for key, v in entries}}
    )
    assert len(expected.model_extra[extra]) == (1 if collision else 2)
    await _assert_map_rows(
        mem_db, mem_db_async, Row, data, None if collision else expected
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("collision", [True, False])
@pytest.mark.parametrize("container", [OrderedDict, defaultdict, Mapping])
async def test_map_containers(mem_db, mem_db_async, container, collision):
    class Node(pydantic.BaseModel):
        payload: container[frozenset[int], str]
        child: Optional["Node"] = None

    class Row(LanceModel):
        node: Node

    entries = [([1, 2], "a"), ([2, 1] if collision else [3], "b")]
    payload = pa.field("payload", pa.map_(pa.list_(pa.int64()), pa.string()))
    node = pa.struct([payload, pa.field("child", pa.struct([payload]))])
    value = {"payload": [([4], "c")], "child": {"payload": entries}}
    data = pa.table({"node": pa.array([value], type=node)})
    child = {"payload": {tuple(key): v for key, v in entries}}
    expected = Row(node={"payload": {(4,): "c"}, "child": child})
    assert len(expected.node.child.payload) == (1 if collision else 2)
    await _assert_map_rows(
        mem_db, mem_db_async, Row, data, None if collision else expected
    )


def test_invalid_map_keys_have_the_error_of_pydantic(mem_db):
    class Child(pydantic.BaseModel):
        payload: dict[frozenset[int], str]

    class Row(LanceModel):
        child: Union[Child, int]

    child = pa.struct([("payload", pa.map_(pa.list_(pa.string()), pa.string()))])
    value = {"payload": [(["a"], "b")]}
    data = pa.table({"child": pa.array([value], type=child)})
    table = mem_db.create_table("invalid", data)

    with pytest.raises(pydantic.ValidationError) as expected:
        Row(child={"payload": {("a",): "b"}})
    with pytest.raises(pydantic.ValidationError) as error:
        table.search().to_pydantic(Row)
    assert str(error.value) == str(expected.value)
