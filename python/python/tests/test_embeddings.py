# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import inspect
import json
import os
import pickle
import threading
from collections import UserDict, UserList
from contextlib import nullcontext
from functools import cached_property
from types import SimpleNamespace
from typing import List, Optional, Union
from unittest.mock import MagicMock, patch

import lance
import lancedb
import numpy as np
import pyarrow as pa
import pytest
import pandas as pd
from lancedb.conftest import MockTextEmbeddingFunction
from lancedb.embeddings import (
    EmbeddingFunctionConfig,
    EmbeddingFunctionRegistry,
)
from lancedb.embeddings.base import (
    TextEmbeddingFunction,
    UntrustedEmbeddingConfigError,
    UntrustedEmbeddingFunction,
)
from lancedb.embeddings.registry import get_registry, register
from lancedb.embeddings.utils import retry
from lancedb.pydantic import LanceModel, MultiVector, Vector
from lancedb.remote.table import RemoteTable


@pytest.fixture(autouse=True)
def isolated_embedding_registry(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())


def mock_embed_func(input_data):
    return [np.random.randn(128).tolist() for _ in range(len(input_data))]


def test_embedding_function_hashes_nested_mutable_fields():
    class NestedConfigEmbeddingFunction(TextEmbeddingFunction):
        settings: dict
        labels: list

        def ndims(self):
            return 1

        def generate_embeddings(self, texts):
            return [[0.0] for _ in texts]

    first = NestedConfigEmbeddingFunction(
        settings={"nested": [{"left": 1, "right": 2}]},
        labels=["example", {"enabled": True}],
    )
    equal = NestedConfigEmbeddingFunction(
        settings={"nested": [{"right": 2, "left": 1}]},
        labels=["example", {"enabled": True}],
    )
    different = NestedConfigEmbeddingFunction(
        settings={"nested": [{"right": 3, "left": 1}]},
        labels=["example", {"enabled": True}],
    )

    assert first == equal
    assert hash(first) == hash(equal)
    assert equal in {first}
    assert {first: "value"}[equal] == "value"
    assert first != different


def test_embedding_function_hash_ignores_cached_property_values():
    class CachedClientEmbeddingFunction(TextEmbeddingFunction):
        value: int = 1

        @cached_property
        def client(self):
            return object()

        def ndims(self):
            return 1

        def generate_embeddings(self, texts):
            return [[0.0] for _ in texts]

    function = CachedClientEmbeddingFunction()
    functions = {function}
    initial_hash = hash(function)

    function.client

    assert "client" in vars(function)
    assert hash(function) == initial_hash
    assert function in functions


@pytest.mark.parametrize(
    ("first_value", "second_value"),
    [
        (
            UserDict({"items": UserList([bytearray(b"value")])}),
            {"items": [b"value"]},
        ),
        (
            UserList([UserDict({"keys": {"left": 1}.keys()})]),
            [{"keys": {"left"}}],
        ),
    ],
)
def test_embedding_function_hashes_equal_collection_types_equally(
    first_value, second_value
):
    class CollectionEmbeddingFunction(TextEmbeddingFunction):
        value: object

        def ndims(self):
            return 1

        def generate_embeddings(self, texts):
            return [[0.0] for _ in texts]

    first = CollectionEmbeddingFunction(value=first_value)
    second = CollectionEmbeddingFunction(value=second_value)

    assert first == second
    assert hash(first) == hash(second)
    assert second in {first}


def test_embedding_function_hashes_equal_unhashable_types_equally():
    class FirstEqualUnhashable:
        __hash__ = None

        def __eq__(self, other):
            return isinstance(other, (FirstEqualUnhashable, SecondEqualUnhashable))

    class SecondEqualUnhashable:
        __hash__ = None

        def __eq__(self, other):
            return isinstance(other, (FirstEqualUnhashable, SecondEqualUnhashable))

    class UnhashableEmbeddingFunction(TextEmbeddingFunction):
        value: object

        def ndims(self):
            return 1

        def generate_embeddings(self, texts):
            return [[0.0] for _ in texts]

    first = UnhashableEmbeddingFunction(value=FirstEqualUnhashable())
    second = UnhashableEmbeddingFunction(value=SecondEqualUnhashable())

    assert first == second
    assert hash(first) == hash(second)


def test_embedding_function_hashes_memoryview_like_bytes():
    class BytesEmbeddingFunction(TextEmbeddingFunction):
        value: object

        def ndims(self):
            return 1

        def generate_embeddings(self, texts):
            return [[0.0] for _ in texts]

    writable_view = BytesEmbeddingFunction(value=memoryview(bytearray(b"value")))
    read_only_view = BytesEmbeddingFunction(value=memoryview(b"value"))
    raw = BytesEmbeddingFunction(value=b"value")

    assert writable_view == read_only_view == raw
    assert hash(writable_view) == hash(read_only_view) == hash(raw)


def test_ollama_embedding_function_is_hashable():
    ollama = get_registry().get("ollama").create()

    hash(ollama)


def test_ollama_embedding_function_hash_matches_equal_httpx_headers():
    httpx = pytest.importorskip("httpx")
    ollama = get_registry().get("ollama")
    headers = {"X-Test": "value"}

    first = ollama.create(ollama_client_kwargs={"headers": httpx.Headers(headers)})
    second = ollama.create(ollama_client_kwargs={"headers": headers})

    assert first == second
    assert hash(first) == hash(second)
    assert second in {first}


def _open_table_with_embedding_metadata(tmp_path, metadata):
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 2)),
        ],
        metadata={b"embedding_functions": metadata},
    )
    rows = pa.Table.from_pylist([{"id": 1, "text": "one", "vector": [0, 1]}], schema)
    lance.write_dataset(rows, tmp_path / "example.lance")
    return lancedb.connect(tmp_path).open_table("example")


@pytest.mark.parametrize(
    ("metadata", "detail"),
    [
        (b"", "expected UTF-8 JSON"),
        (b"null", "expected a list"),
        (b'{"name":"example"}', "expected a list"),
        (b"[null]", "entry 0 must be an object"),
        (b"[{}]", "entry 0 requires 'name' to be a str"),
        (
            b'[{"name":"example","source_column":"text","vector_column":"vector","model":[]}]',
            "entry 0 requires 'model' to be a dict",
        ),
    ],
)
def test_malformed_embedding_metadata(tmp_path, metadata, detail):
    table = _open_table_with_embedding_metadata(tmp_path, metadata)
    error = f"Invalid embedding_functions metadata: {detail}"

    assert table.count_rows() == 1
    with pytest.raises(ValueError, match=error):
        table.add([{"id": 2, "text": "two", "vector": [1, 0]}])
    with pytest.raises(ValueError, match=error):
        table.merge_insert("id").when_matched_update_all().execute(
            [{"id": 1, "text": "updated", "vector": [1, 0]}]
        )
    with pytest.raises(ValueError, match=error):
        table.update(where="id = 1", values={"text": "updated"})
    with pytest.raises(ValueError, match=error):
        _ = table.embedding_functions
    assert table.to_arrow()["text"].to_pylist() == ["one"]


def test_empty_object_embedding_metadata_preserves_precomputed_writes(tmp_path):
    table = _open_table_with_embedding_metadata(tmp_path, b"{}")

    assert table.embedding_functions == {}
    table.add([{"id": 2, "text": "two", "vector": [1, 0]}])
    table.merge_insert("id").when_matched_update_all().execute(
        [{"id": 1, "text": "merged", "vector": [1, 1]}]
    )
    table.update(where="id = 2", values={"text": "updated"})

    rows = table.to_arrow().sort_by("id").to_pylist()
    assert rows == [
        {"id": 1, "text": "merged", "vector": [1, 1]},
        {"id": 2, "text": "updated", "vector": [1, 0]},
    ]


def test_embedding_metadata_requires_utf8():
    with pytest.raises(
        ValueError, match="Invalid embedding_functions metadata: expected UTF-8 JSON"
    ):
        get_registry().parse_functions({b"embedding_functions": bytes([255])})


def test_unregistered_embedding_metadata_preserves_precomputed_writes(tmp_path):
    metadata = json.dumps(
        [
            {
                "name": "example-unregistered",
                "source_column": "text",
                "vector_column": "vector",
                "model": {},
            }
        ]
    ).encode()
    table = _open_table_with_embedding_metadata(tmp_path, metadata)

    table.add([{"id": 2, "text": "two", "vector": [1, 0]}])
    assert table.count_rows() == 2
    with pytest.raises(ValueError, match="'example-unregistered' is not registered"):
        _ = table.embedding_functions
    # The native writer surfaces errors from the embedding stream as RuntimeError.
    with pytest.raises(RuntimeError, match="'example-unregistered' is not registered"):
        table.add([{"id": 3, "text": "needs an embedding"}])
    assert table.count_rows() == 2


@pytest.fixture
def embedding_schema():
    func = MockTextEmbeddingFunction.create()

    class Doc(LanceModel):
        id: int
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    return Doc


@pytest.fixture
def overwrite_embedder():
    @register("overwrite-testing")
    class OverwriteEmbeddingFunction(TextEmbeddingFunction):
        value: Union[int, float] = 1
        multi_vector: bool = False
        token: Optional[str] = None

        @staticmethod
        def sensitive_keys():
            return ["token"]

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            if self.multi_vector:
                return [[[self.value, len(text)], [self.value, 0]] for text in texts]
            return [[self.value, len(text)] for text in texts]

    return OverwriteEmbeddingFunction


def _overwrite_embedding_metadata(function, source="text", *, vector_column="vector"):
    return get_registry().get_table_metadata(
        [
            EmbeddingFunctionConfig(
                source_column=source, vector_column=vector_column, function=function
            )
        ]
    )


def _overwrite_embedding_schema(
    function,
    vector_type=pa.list_(pa.float32(), 2),
    *,
    nullable=True,
    vector_column="vector",
):
    return pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field(vector_column, vector_type, nullable=nullable),
        ],
        metadata=_overwrite_embedding_metadata(function, vector_column=vector_column),
    )


def test_overwrite_reuses_embedding_function(tmp_db, overwrite_embedder):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", [{"text": "old"}], schema=schema)

    table.add([{"text": "new"}], mode="overwrite")

    assert table.to_arrow().to_pylist() == [{"text": "new", "vector": [1, 3]}]
    assert table.schema.metadata == schema.metadata
    reopened = tmp_db.open_table("docs")
    reopened.add([{"text": "newer"}])
    result = reopened.search("newer", query_type="vector").limit(1).to_list()
    assert result[0]["text"] == "newer"


@pytest.mark.asyncio
async def test_async_overwrite_reuses_embedding_function(
    tmp_db_async, overwrite_embedder
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = await tmp_db_async.create_table("docs", [{"text": "old"}], schema=schema)

    await table.add([{"text": "new"}], mode="overwrite")

    assert (await table.to_arrow()).to_pylist() == [{"text": "new", "vector": [1, 3]}]
    assert (await table.schema()).metadata == schema.metadata
    reopened = await tmp_db_async.open_table("docs")
    await reopened.add([{"text": "newer"}])
    query = await reopened.search("newer", query_type="vector")
    result = await query.limit(1).to_list()
    assert result[0]["text"] == "newer"


@pytest.mark.parametrize("reopen", [False, True], ids=["original", "reopened"])
def test_staged_overwrite_reuses_embedding_function(tmp_db, overwrite_embedder, reopen):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", [{"text": "old"}], schema=schema)

    write = table.begin_write("overwrite")
    worker = tmp_db.open_table("docs").open_write(write.id) if reopen else write
    worker.add([{"text": "new"}])
    write.commit()

    reopened = tmp_db.open_table("docs")
    assert reopened.to_arrow().to_pylist() == [{"text": "new", "vector": [1, 3]}]
    assert reopened.schema.metadata == schema.metadata


@pytest.mark.parametrize(
    "second_vector", [[8.0, 9.0], None], ids=["precomputed", "null"]
)
def test_overwrite_preserves_provided_embeddings(
    tmp_db, overwrite_embedder, second_vector
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", schema=schema)
    replacement = pa.table(
        {"text": ["first", "second"], "vector": [[6.0, 7.0], second_vector]},
        schema=schema.with_metadata({b"origin": b"replacement"}),
    )

    table.add(replacement, mode="overwrite")

    expected_second = [1.0, 6.0] if second_vector is None else second_vector
    assert table.to_arrow()["vector"].to_pylist() == [[6.0, 7.0], expected_second]
    assert table.schema.metadata == {b"origin": b"replacement", **schema.metadata}


def test_overwrite_fills_null_vectors_with_fractional_embeddings(
    tmp_db, overwrite_embedder
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create(value=1.5))
    table = tmp_db.create_table("docs", schema=schema)

    table.add(
        [{"text": "first", "vector": [6, 7]}, {"text": "second", "vector": None}],
        mode="overwrite",
    )

    assert table.to_arrow()["vector"].to_pylist() == [[6.0, 7.0], [1.5, 6.0]]
    assert table.schema.metadata == schema.metadata


@pytest.mark.parametrize("write", ["add", "merge_insert"])
def test_append_fills_null_vectors_next_to_provided_ones(
    tmp_db, overwrite_embedder, write
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", schema=schema)
    rows = [{"text": "first", "vector": [6.0, 7.0]}, {"text": "second", "vector": None}]

    if write == "add":
        table.add(rows)
    else:
        table.merge_insert("text").when_not_matched_insert_all().execute(rows)

    result = table.to_arrow().sort_by("text")
    assert result["vector"].to_pylist() == [[6.0, 7.0], [1.0, 6.0]]


@pytest.mark.asyncio
async def test_async_append_fills_null_vectors_next_to_provided_ones(
    tmp_db_async, overwrite_embedder
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = await tmp_db_async.create_table("docs", schema=schema)

    await table.add(
        [{"text": "first", "vector": [6.0, 7.0]}, {"text": "second", "vector": None}]
    )

    assert (await table.to_arrow())["vector"].to_pylist() == [[6.0, 7.0], [1.0, 6.0]]


@pytest.mark.parametrize(
    "on_bad_vectors,expected",
    [
        ("drop", [{"text": "second", "vector": [1.0, 6.0]}]),
        (
            "fill",
            [
                {"text": "first", "vector": [6.0, 7.0]},
                {"text": "second", "vector": [1.0, 6.0]},
            ],
        ),
    ],
)
def test_append_embeds_null_rows_next_to_wrong_width_vectors(
    tmp_db, overwrite_embedder, on_bad_vectors, expected
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", schema=schema)
    vectors = pa.array([[6.0, 7.0, 8.0], None], type=pa.list_(pa.float32(), 3))

    table.add(
        pa.table({"text": ["first", "second"], "vector": vectors}),
        on_bad_vectors=on_bad_vectors,
    )

    assert table.to_arrow().to_pylist() == expected


@pytest.mark.parametrize(
    "on_bad_vectors,expected",
    [
        ("drop", [[1.0, 6.0]]),
        ("fill", [[0.0, 0.0], [1.0, 6.0]]),
        ("null", [None, [1.0, 6.0]]),
    ],
)
def test_append_embeds_null_rows_next_to_empty_vectors(
    tmp_db, overwrite_embedder, on_bad_vectors, expected
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", schema=schema)

    table.add(
        [{"text": "first", "vector": []}, {"text": "second", "vector": None}],
        on_bad_vectors=on_bad_vectors,
    )

    assert table.to_arrow()["vector"].to_pylist() == expected


def test_inferred_integer_vectors_reject_fractional_embeddings(
    tmp_db, overwrite_embedder
):
    config = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="vector",
        function=overwrite_embedder.create(value=0.25),
    )
    rows = [{"text": "manual", "vector": [300, 400]}, {"text": "new", "vector": None}]

    with pytest.raises(pa.ArrowInvalid, match="truncated"):
        tmp_db.create_table("docs", rows, embedding_functions=[config])


@pytest.mark.parametrize(
    "target_scalar,input_scalar",
    [
        (pa.float32(), pa.uint8()),
        (pa.float16(), pa.uint8()),
        (pa.float64(), pa.int64()),
    ],
    ids=["float32-from-uint8", "float16-from-uint8", "float64-from-int64"],
)
def test_overwrite_partial_fixed_integer_vectors(
    tmp_db, overwrite_embedder, target_scalar, input_scalar
):
    schema = _overwrite_embedding_schema(
        overwrite_embedder.create(value=0.25), pa.list_(target_scalar, 2)
    )
    table = tmp_db.create_table("docs", schema=schema)
    data = pa.table(
        {
            "text": ["manual", "new"],
            "vector": pa.array([[6, 7], None], type=pa.list_(input_scalar, 2)),
        }
    )

    table.add(data, mode="overwrite")

    reopened = tmp_db.open_table("docs")
    assert reopened.schema.field("vector").type == pa.list_(target_scalar, 2)
    assert reopened.to_arrow()["vector"].to_pylist() == [[6.0, 7.0], [0.25, 3.0]]
    assert reopened.schema.metadata == schema.metadata
    reopened.add([{"text": "later"}])
    assert reopened.to_arrow()["vector"].to_pylist() == [
        [6.0, 7.0],
        [0.25, 3.0],
        [0.25, 5.0],
    ]


def test_overwrite_partial_fixed_integer_multivectors(tmp_db, overwrite_embedder):
    schema = _overwrite_embedding_schema(
        overwrite_embedder.create(value=0.25, multi_vector=True),
        pa.list_(pa.list_(pa.float32(), 2)),
    )
    table = tmp_db.create_table("docs", schema=schema)
    data = pa.table(
        {
            "text": ["manual", "new"],
            "vector": pa.array(
                [[[6, 7]], None], type=pa.list_(pa.list_(pa.uint8(), 2))
            ),
        }
    )

    table.add(data, mode="overwrite")

    reopened = tmp_db.open_table("docs")
    assert reopened.schema.field("vector").type == pa.list_(pa.list_(pa.float32(), 2))
    assert reopened.to_arrow()["vector"].to_pylist() == [
        [[6.0, 7.0]],
        [[0.25, 3.0], [0.25, 0.0]],
    ]
    assert reopened.schema.metadata == schema.metadata


def test_overwrite_partial_python_integer_multivectors(tmp_db, overwrite_embedder):
    schema = _overwrite_embedding_schema(
        overwrite_embedder.create(value=0.25, multi_vector=True),
        pa.list_(pa.list_(pa.float32(), 2)),
    )
    table = tmp_db.create_table("docs", schema=schema)

    table.add(
        [
            {"text": "manual", "vector": [[6, 7], [8, 9]]},
            {"text": "new", "vector": None},
        ],
        mode="overwrite",
    )

    reopened = tmp_db.open_table("docs")
    assert reopened.schema.field("vector").type == pa.list_(pa.list_(pa.float32(), 2))
    assert reopened.to_arrow()["vector"].to_pylist() == [
        [[6.0, 7.0], [8.0, 9.0]],
        [[0.25, 3.0], [0.25, 0.0]],
    ]
    assert reopened.schema.metadata == schema.metadata

    # Overwriting with wider nested integer lists replaces the schema cleanly
    # and drops the stale 2-D multivector embedding binding.
    table.add([{"text": "wider", "vector": [[1, 2, 3]]}], mode="overwrite")
    reopened = tmp_db.open_table("docs")
    assert reopened.schema.field("vector").type == pa.list_(pa.list_(pa.float32(), 3))
    assert reopened.to_arrow()["vector"].to_pylist() == [[[1.0, 2.0, 3.0]]]
    assert b"embedding_functions" not in (reopened.schema.metadata or {})


@pytest.mark.parametrize(
    "vector_array,expected_first",
    [
        (
            pa.array(
                [[[6, 7], [8, 9]], None],
                type=pa.list_(pa.list_(pa.uint8(), 2), 2),
            ),
            [[6.0, 7.0], [8.0, 9.0]],
        ),
        (
            pa.array(
                [[[6, 7]], None],
                type=pa.list_(pa.list_(pa.uint8(), 2), 1),
            ),
            [[6.0, 7.0]],
        ),
        (
            pa.array(
                [[[6, 7], [8, 9]], None],
                type=pa.list_(pa.list_(pa.int64()), 2),
            ),
            [[6.0, 7.0], [8.0, 9.0]],
        ),
    ],
    ids=[
        "fixed-outer-2-fixed-inner",
        "fixed-outer-1-fixed-inner",
        "fixed-outer-var-inner",
    ],
)
def test_overwrite_partial_fixed_outer_integer_multivectors(
    tmp_db, overwrite_embedder, vector_array, expected_first
):
    schema = _overwrite_embedding_schema(
        overwrite_embedder.create(value=0.25, multi_vector=True),
        pa.list_(pa.list_(pa.float32(), 2)),
    )
    table = tmp_db.create_table("docs", schema=schema)
    data = pa.table({"text": ["manual", "new"], "vector": vector_array})

    table.add(data, mode="overwrite")

    reopened = tmp_db.open_table("docs")
    assert reopened.schema.field("vector").type == pa.list_(pa.list_(pa.float32(), 2))
    assert reopened.to_arrow()["vector"].to_pylist() == [
        expected_first,
        [[0.25, 3.0], [0.25, 0.0]],
    ]
    assert reopened.schema.metadata == schema.metadata


def test_overwrite_partial_uint8_vectors_preserved_for_uint8_schema(
    tmp_db, overwrite_embedder
):
    schema = _overwrite_embedding_schema(
        overwrite_embedder.create(value=1), pa.list_(pa.uint8(), 2)
    )
    table = tmp_db.create_table("docs", schema=schema)
    data = pa.table(
        {
            "text": ["manual", "new"],
            "vector": pa.array([[6, 7], None], type=pa.list_(pa.uint8(), 2)),
        }
    )

    table.add(data, mode="overwrite")

    reopened = tmp_db.open_table("docs")
    assert reopened.schema.field("vector").type == pa.list_(pa.uint8(), 2)
    assert reopened.to_arrow()["vector"].to_pylist() == [[6, 7], [1, 3]]
    assert reopened.schema.metadata == schema.metadata


def test_overwrite_keeps_named_vector_searchable(tmp_db, overwrite_embedder):
    schema = _overwrite_embedding_schema(
        overwrite_embedder.create(), vector_column="feature"
    )
    table = tmp_db.create_table("docs", schema=schema)

    table.add([{"text": "new", "feature": [1.0, 3.0]}], mode="overwrite")

    assert table.schema.field("feature").type == pa.list_(pa.float32(), 2)
    assert table.schema.metadata == schema.metadata
    reopened = tmp_db.open_table("docs")
    result = reopened.search("new", vector_column_name="feature", query_type="vector")
    assert result.limit(1).to_list()[0]["feature"] == [1.0, 3.0]


@pytest.mark.parametrize(
    "vector_type,expected",
    [
        (pa.list_(pa.float16(), 2), [[1.0, 3.0]]),
        (pa.list_(pa.float64(), 2), [[1.0, 3.0]]),
        (pa.list_(pa.uint8(), 2), [[1, 3]]),
        (pa.list_(pa.list_(pa.float32(), 2)), [[[1.0, 3.0], [1.0, 0.0]]]),
    ],
    ids=["float16", "float64", "uint8", "multivector"],
)
def test_overwrite_preserves_embedding_vector_field(
    tmp_db, overwrite_embedder, vector_type, expected
):
    function = overwrite_embedder.create(multi_vector=pa.types.is_list(vector_type))
    schema = _overwrite_embedding_schema(function, vector_type, nullable=False)
    table = tmp_db.create_table("docs", schema=schema)

    table.add([{"text": "new"}], mode="overwrite")

    assert "vector" in table.schema.names
    assert table.schema.field("vector") == schema.field("vector")
    assert table.to_arrow()["vector"].to_pylist() == expected


@pytest.mark.parametrize("precomputed", [False, True], ids=["generated", "precomputed"])
def test_overwrite_preserves_embedding_variable_reference(
    tmp_db, overwrite_embedder, monkeypatch, precomputed
):
    variables = get_registry()._variables
    monkeypatch.setitem(variables, "overwrite_test_token", "test-token")
    function = overwrite_embedder.create(token="$var:overwrite_test_token")
    schema = _overwrite_embedding_schema(function)
    table = tmp_db.create_table("docs", schema=schema)

    if precomputed:
        monkeypatch.delitem(variables, "overwrite_test_token")
        data = [{"text": "new", "vector": [6.0, 7.0]}]
    else:
        data = [{"text": "new"}]
    table.add(data, mode="overwrite")

    stored = (table.schema.metadata or {}).get(b"embedding_functions")
    assert stored == schema.metadata[b"embedding_functions"]
    assert b"$var:overwrite_test_token" in stored
    assert b"test-token" not in stored
    assert table.to_arrow()["vector"].to_pylist() == (
        [[6.0, 7.0]] if precomputed else [[1.0, 3.0]]
    )
    if precomputed:
        monkeypatch.setitem(variables, "overwrite_test_token", "test-token")
    reopened = tmp_db.open_table("docs")
    assert reopened.embedding_functions["vector"].function.token == "test-token"


@pytest.mark.parametrize(
    "replacement",
    [
        {"title": "unrelated"},
        {"text": "scalar", "vector": "label"},
        {"text": "scalar", "vector": 42},
    ],
    ids=["unrelated", "string", "integer"],
)
def test_overwrite_drops_stale_embedding_function(
    tmp_db, overwrite_embedder, replacement
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", schema=schema)
    assert table.embedding_functions["vector"].source_column == "text"

    table.add([replacement], mode="overwrite")

    assert table.to_arrow().to_pylist() == [replacement]
    assert b"embedding_functions" not in (table.schema.metadata or {})
    assert table.embedding_functions == {}


def test_overwrite_drops_embeddings_when_vector_width_changes(
    tmp_db, overwrite_embedder
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    table = tmp_db.create_table("docs", schema=schema)
    assert "vector" in table.embedding_functions
    replacement = [{"text": "wider", "vector": [1.0, 2.0, 3.0]}]

    table.add(replacement, mode="overwrite")

    assert table.schema.field("vector").type == pa.list_(pa.float32(), 3)
    assert table.to_arrow().to_pylist() == replacement
    assert b"embedding_functions" not in (table.schema.metadata or {})
    assert table.embedding_functions == {}


@pytest.mark.parametrize(
    "enterprise_wrapper", [False, True], ids=["embedded", "enterprise"]
)
@pytest.mark.parametrize("clear", [False, True], ids=["replace", "clear"])
def test_overwrite_respects_explicit_embedding_metadata(
    tmp_db, overwrite_embedder, enterprise_wrapper, clear
):
    schema = _overwrite_embedding_schema(overwrite_embedder.create())
    embedded = tmp_db.create_table("docs", schema=schema)
    table = RemoteTable(embedded._table, "test_db") if enterprise_wrapper else embedded
    before = table.embedding_functions
    assert before["vector"].source_column == "text"
    assert table.embedding_functions is before
    metadata = (
        {b"embedding_functions": b"[]"}
        if clear
        else _overwrite_embedding_metadata(
            overwrite_embedder.create(value=4), source="replacement"
        )
    )
    replacement = pa.table(
        {"text": ["old"], "replacement": ["newer"]}, metadata=metadata
    )

    table.add(replacement, mode="overwrite")

    assert table.schema.metadata == replacement.schema.metadata
    after = table.embedding_functions
    if clear:
        assert after == {}
        assert "vector" not in table.schema.names
    else:
        assert after["vector"].source_column == "replacement"
        assert embedded.to_arrow()["vector"].to_pylist() == [[4.0, 5.0]]
    assert table.embedding_functions is after


def test_overwrite_retains_only_compatible_embeddings(tmp_db, overwrite_embedder):
    function = overwrite_embedder.create()
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 2)),
            pa.field("other_text", pa.string()),
            pa.field("other_vector", pa.list_(pa.float32(), 2)),
        ],
        metadata=get_registry().get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text", vector_column="vector", function=function
                ),
                EmbeddingFunctionConfig(
                    source_column="other_text",
                    vector_column="other_vector",
                    function=function,
                ),
            ]
        ),
    )
    table = tmp_db.create_table("docs", schema=schema)

    table.add([{"text": "new"}], mode="overwrite")

    assert table.to_arrow().to_pylist() == [{"text": "new", "vector": [1, 3]}]
    stored = json.loads(table.schema.metadata[b"embedding_functions"])
    assert stored == json.loads(schema.metadata[b"embedding_functions"])[:1]


@pytest.mark.parametrize("column", ["text", "vector", "`text`", "`vector`"])
@pytest.mark.parametrize("operation", ["rename", "drop"])
def test_embedding_columns_schema_evolution(
    tmp_path, embedding_schema, column, operation
):
    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=embedding_schema)
    table.add([{"id": 1, "text": "hello"}])
    schema, version = table.schema, table.version

    with pytest.raises(ValueError, match="used by an embedding function"):
        if operation == "rename":
            table.alter_columns(
                {"path": "id", "rename": "doc_id"},
                {"path": column, "rename": "renamed"},
            )
        else:
            table.drop_columns(["id", column])

    assert table.schema == schema
    assert table.version == version
    assert table.embedding_functions["vector"].source_column == "text"
    reopened = db.open_table("docs")
    reopened.add([{"id": 2, "text": "world"}])
    assert reopened.count_rows() == 2
    assert reopened.to_arrow()["vector"].null_count == 0

    # Columns outside the embedding binding can still evolve.
    reopened.alter_columns({"path": "id", "rename": "doc_id"})
    reopened.drop_columns(["doc_id"])
    reopened.add([{"text": "again"}])
    assert reopened.count_rows() == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("column", ["text", "vector"])
@pytest.mark.parametrize("operation", ["rename", "drop"])
async def test_async_embedding_columns_schema_evolution(
    tmp_path, embedding_schema, column, operation
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("docs", schema=embedding_schema)
    await table.add([{"id": 1, "text": "hello"}])
    schema, version = await table.schema(), await table.version()

    with pytest.raises(ValueError, match="used by an embedding function"):
        if operation == "rename":
            await table.alter_columns({"path": column, "rename": "renamed"})
        else:
            await table.drop_columns([column])

    assert await table.schema() == schema
    assert await table.version() == version
    assert (await table.embedding_functions())["vector"].source_column == "text"
    reopened = await db.open_table("docs")
    await reopened.add([{"id": 2, "text": "world"}])
    assert await reopened.count_rows() == 2
    assert (await reopened.to_arrow())["vector"].null_count == 0


def test_embedding_function(tmp_path):
    registry = EmbeddingFunctionRegistry.get_instance()

    # let's create a table
    table = pa.table(
        {
            "text": pa.array(["hello world", "goodbye world"]),
            "vector": [np.random.randn(10), np.random.randn(10)],
        }
    )
    conf = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="vector",
        function=MockTextEmbeddingFunction.create(),
    )
    metadata = registry.get_table_metadata([conf])
    table = table.replace_schema_metadata(metadata)

    # Write it to disk
    lance.write_dataset(table, tmp_path / "test.lance")

    # Load this back
    ds = lance.dataset(tmp_path / "test.lance")

    # can we get the serialized version back out?
    configs = registry.parse_functions(ds.schema.metadata)

    conf = configs["vector"]
    func = conf.function
    actual = func.compute_query_embeddings("hello world")

    # And we make sure we can call it
    expected = func.compute_query_embeddings("hello world")

    assert np.allclose(actual, expected)


def test_embedding_function_registered_without_alias(tmp_path):
    registry = EmbeddingFunctionRegistry.get_instance()

    @registry.register()
    class NoAliasEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [np.array([1.0, 2.0]) for _ in texts]

    assert registry.get("NoAliasEmbeddingFunction") is NoAliasEmbeddingFunction

    func = NoAliasEmbeddingFunction.create()

    class Schema(LanceModel):
        text: str = func.SourceField()
        vector: Vector(2) = func.VectorField()

    db = lancedb.connect(tmp_path)
    db.create_table("test", schema=Schema)

    # The class name is written to the table metadata, so the function can be
    # resolved again when the table is reopened.
    table = lancedb.connect(tmp_path).open_table("test")
    table.add([{"text": "hello"}])
    conf = table.embedding_functions["vector"]
    assert isinstance(conf.function, NoAliasEmbeddingFunction)
    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 2.0]]


def test_instructor_ndims_uses_instruction():
    instructor = get_registry().get("instructor").create()
    model = MagicMock()
    model.encode.return_value = np.zeros((1, 384))

    with patch.object(type(instructor), "get_model", return_value=model):
        assert instructor.ndims() == 384

    model.encode.assert_called_once_with(
        ["foo"],
        prompt=instructor.source_instruction,
        batch_size=instructor.batch_size,
        show_progress_bar=instructor.show_progress_bar,
        normalize_embeddings=instructor.normalize_embeddings,
    )


def _fake_instructor(monkeypatch):
    from lancedb.embeddings import instructor as instructor_module

    class FakeSentenceTransformer:
        def __init__(self, name, device):
            self.name = name
            self.device = device
            self.include_prompt = True
            self.calls = []

        def set_pooling_include_prompt(self, include_prompt):
            self.include_prompt = include_prompt

        def encode(self, texts, prompt, **kwargs):
            self.calls.append((texts, prompt))
            return np.array([[len(text)] for text in texts], dtype=float)

    modules = {
        "sentence_transformers": SimpleNamespace(
            SentenceTransformer=FakeSentenceTransformer
        ),
        "torch": None,
    }
    monkeypatch.setattr(
        instructor_module, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    return (
        get_registry()
        .get("instructor")
        .create(
            name="org/instructor-model",
            source_instruction="Represent the document: ",
            query_instruction="Represent the question: ",
        )
    )


def test_instructor_passes_instruction_as_prompt(monkeypatch):
    instructor = _fake_instructor(monkeypatch)

    instructor.compute_source_embeddings(pa.array([" first", "second "]))
    instructor.compute_query_embeddings("third")

    model = instructor.get_model()
    assert (model.name, model.device) == ("org/instructor-model", "cpu")
    assert model.include_prompt is False
    assert model.calls == [
        (["first", "second"], "Represent the document: "),
        (["third"], "Represent the question: "),
    ]


def test_instructor_accepts_instruction_text_pairs(monkeypatch):
    instructor = _fake_instructor(monkeypatch)

    embeddings = instructor.generate_embeddings(
        [
            ["Represent the question: ", "a"],
            ["Represent the document: ", " bb"],
            ["Represent the question: ", "ccc "],
        ]
    )

    assert instructor.get_model().calls == [
        (["a", "ccc"], "Represent the question: "),
        (["bb"], "Represent the document: "),
    ]
    assert embeddings == [[1.0], [2.0], [3.0]]


def test_instructor_skips_null_source_texts(monkeypatch):
    instructor = _fake_instructor(monkeypatch)

    embeddings = instructor.compute_source_embeddings(
        pa.array([" first", None, "second "])
    )

    assert instructor.get_model().calls == [
        (["first", "second"], "Represent the document: "),
    ]
    assert embeddings == [[5.0], None, [6.0]]

    all_null = instructor.compute_source_embeddings(
        pa.array([None, None], type=pa.string())
    )
    assert all_null == [None, None]
    assert len(instructor.get_model().calls) == 1


def test_embedding_function_variables():
    @register("variable-testing")
    class VariableTestingFunction(TextEmbeddingFunction):
        key1: str
        secret_key: Optional[str] = None

        @staticmethod
        def sensitive_keys():
            return ["secret_key"]

        def ndims():
            pass

        def generate_embeddings(self, _texts):
            pass

    registry = EmbeddingFunctionRegistry.get_instance()

    # Should error if variable is not set
    with pytest.raises(ValueError, match="Variable 'test' not found"):
        registry.get("variable-testing").create(
            key1="$var:test",
        )

    # Should use default values if not set
    func = registry.get("variable-testing").create(key1="$var:test:some_value")
    assert func.key1 == "some_value"

    # Secret variables only go into sensitive fields
    registry.set_var("test", "some_value")
    with pytest.raises(ValueError, match="Variable 'test' is secret") as exc_info:
        registry.get("variable-testing").create(key1="$var:test")
    assert "some_value" not in str(exc_info.value)

    # Should set a variable that the embedding function understands
    registry.set_var("test", "some_value", secret=False)
    func = registry.get("variable-testing").create(key1="$var:test")
    assert func.key1 == "some_value"

    # Should reject secrets that aren't passed in as variables
    with pytest.raises(
        ValueError,
        match="Sensitive key 'secret_key' cannot be set to a hardcoded value",
    ):
        registry.get("variable-testing").create(
            key1="whatever", secret_key="some_value"
        )

    # Should not serialize secrets.
    registry.set_var("secret", "secret_value")
    func = registry.get("variable-testing").create(
        key1="whatever", secret_key="$var:secret"
    )
    assert func.secret_key == "secret_value"
    assert func.safe_model_dump()["secret_key"] == "$var:secret"


@pytest.mark.parametrize(
    "name,kwargs,key",
    [
        (
            "openai",
            {"default_headers": {"Authorization": "Bearer sk-1"}},
            "Authorization",
        ),
        ("openai", {"default_headers": {"x-api-key": "sk-1"}}, "x-api-key"),
        (
            "ollama",
            {"ollama_client_kwargs": {"headers": {"Authorization": "Bearer sk-1"}}},
            "Authorization",
        ),
        ("ollama", {"ollama_client_kwargs": {"auth": ["user", "pw"]}}, "auth"),
    ],
)
def test_nested_credentials_cannot_be_hardcoded(name, kwargs, key):
    registry = EmbeddingFunctionRegistry.get_instance()

    with pytest.raises(
        ValueError, match=f"Sensitive key '{key}' cannot be set to a hardcoded value"
    ):
        registry.get(name).create(**kwargs)


@pytest.mark.parametrize(
    "name,kwargs,key",
    [
        ("openai", {"api_key": "$var:missing_key:sk-inline"}, "api_key"),
        (
            "openai",
            {"default_headers": {"Authorization": "$var:missing_tok:Bearer sk-1"}},
            "Authorization",
        ),
        (
            "ollama",
            {"ollama_client_kwargs": {"headers": {"X-Api-Key": "$var:k:sk-1"}}},
            "X-Api-Key",
        ),
    ],
)
def test_credentials_cannot_carry_an_inline_default(name, kwargs, key):
    registry = EmbeddingFunctionRegistry.get_instance()

    with pytest.raises(
        ValueError,
        match=f"Sensitive key '{key}' must use a registry variable without a default",
    ):
        registry.get(name).create(**kwargs)


@pytest.mark.parametrize(
    "kwargs,key",
    [
        # The names inside a credential-like setting need not look like one.
        ({"ollama_client_kwargs": {"cookies": {"session": "abc123"}}}, "cookies"),
        ({"ollama_client_kwargs": {"auth": {"user": "u", "pass": "p"}}}, "auth"),
        (
            {"ollama_client_kwargs": {"cookies": {"session": "$var:c:abc123"}}},
            "cookies",
        ),
    ],
)
def test_values_under_a_credential_setting_are_credentials(kwargs, key):
    registry = EmbeddingFunctionRegistry.get_instance()

    with pytest.raises(ValueError, match=f"Sensitive key '{key}' "):
        registry.get("ollama").create(**kwargs)


def test_credentials_under_a_credential_setting_stay_out_of_table_metadata():
    registry = EmbeddingFunctionRegistry.get_instance()
    registry.set_var("session_cookie", "session-secret-xyz")
    registry.set_var("gateway_token", "Bearer token-secret-xyz")

    functions = [
        registry.get("ollama").create(
            ollama_client_kwargs={"cookies": {"session": "$var:session_cookie"}}
        ),
        registry.get("openai").create(
            default_headers={"Authorization": "$var:gateway_token"}
        ),
    ]

    for i, func in enumerate(functions):
        conf = EmbeddingFunctionConfig(
            function=func, source_column="text", vector_column=f"vector{i}"
        )
        table_metadata = registry.get_table_metadata([conf])
        stored = str(table_metadata["embedding_functions"])
        assert "secret-xyz" not in stored
        assert "$var:" in stored


def test_table_metadata_is_a_snapshot_of_the_creation_arguments():
    registry = EmbeddingFunctionRegistry.get_instance()
    headers = {"X-Request-Source": "ci"}
    func = registry.get("openai").create(default_headers=headers)

    headers["X-Request-Source"] = "edited-later"
    headers["X-Added-Later"] = "yes"

    conf = EmbeddingFunctionConfig(
        function=func, source_column="text", vector_column="vector"
    )
    stored = str(registry.get_table_metadata([conf])["embedding_functions"])
    assert "edited-later" not in stored
    assert "X-Added-Later" not in stored
    assert "'ci'" in stored or '"ci"' in stored


def test_non_credential_variables_may_still_have_defaults():
    registry = EmbeddingFunctionRegistry.get_instance()

    func = registry.get("openai").create(
        default_headers={"X-Request-Source": "$var:missing_src:ci"}
    )

    assert func.default_headers["X-Request-Source"] == "ci"


def test_nested_credentials_use_variables_and_are_not_serialized():
    registry = EmbeddingFunctionRegistry.get_instance()
    registry.set_var("gateway_token", "Bearer sk-secret")

    func = registry.get("openai").create(
        default_headers={
            "Authorization": "$var:gateway_token",
            "X-Request-Source": "ci",
        }
    )

    assert func.default_headers["Authorization"] == "Bearer sk-secret"
    dumped = func.safe_model_dump()
    assert dumped["default_headers"]["Authorization"] == "$var:gateway_token"
    assert "sk-secret" not in str(dumped)


def test_nested_settings_that_are_not_credentials_are_allowed():
    registry = EmbeddingFunctionRegistry.get_instance()

    registry.get("openai").create(default_headers={"X-Request-Source": "ci"})
    func = registry.get("ollama").create(
        options={"num_predict": 8, "max_tokens": 5}, ollama_client_kwargs={"timeout": 5}
    )
    assert func.options["max_tokens"] == 5


def test_restoring_existing_metadata_with_nested_credentials_still_works():
    # Tables written before this check may already hold a hardcoded header.
    # Opening them must keep working; only creating a new config is checked.
    cls = EmbeddingFunctionRegistry.get_instance().get("openai")
    args = {"default_headers": {"Authorization": "Bearer old"}}

    assert cls._resolve_variables(args) == args


def test_openai_variables_survive_metadata_round_trip():
    registry = EmbeddingFunctionRegistry.get_instance()

    registry.set_var("test_api_key", "sk-test-key-12345")

    conf = EmbeddingFunctionConfig(
        source_column="text",
        vector_column="vector",
        function=registry.get("openai").create(
            api_key="$var:test_api_key", base_url="https://api.example.com"
        ),
    )

    metadata = registry.get_table_metadata([conf])

    # Create a mock arrow table with the metadata
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), 1536)),
        ]
    )
    table = pa.table({"text": [], "vector": []}, schema=schema)
    table = table.replace_schema_metadata(metadata)

    ds = lance.write_dataset(table, "memory://")

    configs = registry.parse_functions(ds.schema.metadata)

    assert "vector" in configs
    parsed_func = configs["vector"].function

    assert parsed_func.api_key == "sk-test-key-12345"
    assert parsed_func.base_url == "https://api.example.com"
    assert parsed_func.safe_model_dump()["api_key"] == "$var:test_api_key"

    with patch("lancedb.embeddings.openai.attempt_import_or_raise") as import_openai:
        parsed_func._openai_client

    import_openai.return_value.OpenAI.assert_called_once_with(
        api_key="sk-test-key-12345", base_url="https://api.example.com"
    )


@pytest.mark.parametrize("key", ["embedding_functions", b"embedding_functions"])
@pytest.mark.parametrize("as_bytes", [False, True])
def test_parse_functions_accepts_str_and_bytes_metadata(key, as_bytes):
    registry = EmbeddingFunctionRegistry.get_instance()
    func = MockTextEmbeddingFunction.create()
    conf = EmbeddingFunctionConfig(
        vector_column="vector", source_column="text", function=func
    )
    raw = registry.get_table_metadata([conf])["embedding_functions"]
    value = raw if as_bytes else raw.decode("utf-8")

    configs = registry.parse_functions({key: value})
    assert "vector" in configs
    assert configs["vector"].source_column == "text"
    assert configs["vector"].vector_column == "vector"
    assert isinstance(configs["vector"].function, MockTextEmbeddingFunction)


def test_embedding_with_bad_results(tmp_path):
    @register("null-embedding")
    class NullEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 128

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> list[Union[np.array, None]]:
            # Return None, which is bad if field is non-nullable
            a = [
                (
                    np.full(self.ndims(), np.nan)
                    if i % 2 == 0
                    else np.random.randn(self.ndims())
                )
                for i in range(len(texts))
            ]
            return a

    db = lancedb.connect(tmp_path)
    registry = EmbeddingFunctionRegistry.get_instance()
    model = registry.get("null-embedding").create()

    class Schema(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    table = db.create_table("test", schema=Schema, mode="overwrite")
    with pytest.raises(RuntimeError):
        # Default on_bad_vectors is "error"
        table.add([{"text": "hello world"}])

    table.add(
        [{"text": "hello world"}, {"text": "bar"}],
        on_bad_vectors="drop",
    )

    df = table.to_pandas()
    assert len(table) == 1
    assert df.iloc[0]["text"] == "bar"

    @register("nan-embedding")
    class NanEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 128

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> list[Union[np.array, None]]:
            # Return NaN to produce bad vectors
            return [
                [np.NAN] * 128 if i % 2 == 0 else np.random.randn(self.ndims())
                for i in range(len(texts))
            ]

    db = lancedb.connect(tmp_path)
    registry = EmbeddingFunctionRegistry.get_instance()
    model = registry.get("nan-embedding").create()

    table = db.create_table("test2", schema=Schema, mode="overwrite")
    table.alter_columns(dict(path="vector", nullable=True))
    table.add(
        [{"text": "hello world"}, {"text": "bar"}],
        on_bad_vectors="null",
    )
    assert len(table) == 2
    tbl = table.to_arrow()
    assert tbl["vector"].null_count == 1


@pytest.mark.parametrize("operation", ["create", "append"])
@pytest.mark.parametrize("policy", ["error", "drop", "fill", "null"])
def test_embedding_with_empty_output_vectors(tmp_path, operation, policy):
    """Unusable generated embeddings must still obey the bad-vector policy."""

    @register("empty-vec-embedding")
    class EmptyVecEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts: Union[List[str], np.ndarray]) -> list:
            outputs = {"empty": [], "missing": None, "wrong_width": [6.0]}
            return [outputs.get(text, [1.0, 2.0]) for text in texts]

    db = lancedb.connect(tmp_path)
    registry = EmbeddingFunctionRegistry.get_instance()
    model = registry.get("empty-vec-embedding").create()

    class Schema(LanceModel):
        text: str = model.SourceField()
        feature: Vector(model.ndims(), nullable=True) = model.VectorField()

    table_name = "test_empty_vec"
    if operation == "append":
        table = db.create_table(table_name, schema=Schema)

    good = {"text": "good", "feature": [1.0, 2.0]}
    texts = ["good", "empty", "missing", "wrong_width"]
    data = [{"text": text} for text in texts]

    def write():
        options = dict(on_bad_vectors=policy, fill_value=-1.0)
        if operation == "append":
            table.add(data, **options)
        else:
            config = EmbeddingFunctionConfig(
                source_column="text", vector_column="feature", function=model
            )
            db.create_table(table_name, data, embedding_functions=[config], **options)

    if policy == "error":
        with pytest.raises((RuntimeError, ValueError), match="Vector column 'feature'"):
            write()
        if operation == "append":
            assert db.open_table(table_name).count_rows() == 0
        return

    write()
    expected = [good]
    if policy != "drop":
        replacement = [-1.0, -1.0] if policy == "fill" else None
        expected.extend({"text": text, "feature": replacement} for text in texts[1:])
    assert db.open_table(table_name).to_arrow().to_pylist() == expected


@pytest.mark.parametrize("operation", ["create", "append"])
@pytest.mark.parametrize("policy", ["error", "drop", "fill", "null"])
def test_failed_binary_embeddings_stay_null(tmp_path, operation, policy):
    @register("binary-embedding")
    class BinaryEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts: Union[List[str], np.ndarray]) -> list:
            outputs = {"empty": [], "missing": None, "wrong_width": [6]}
            return [outputs.get(text, [255, 255]) for text in texts]

    model = BinaryEmbeddingFunction.create()

    class Schema(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims(), value_type=pa.uint8()) = model.VectorField()

    db = lancedb.connect(tmp_path)
    texts = ["empty", "valid", "missing", "wrong_width"]
    data = [{"text": text} for text in texts]
    if operation == "create":
        db.create_table("binary", data, schema=Schema, on_bad_vectors=policy)
    else:
        db.create_table("binary", schema=Schema).add(data, on_bad_vectors=policy)

    reopened = db.open_table("binary")
    assert reopened.schema.field("vector").type == pa.list_(pa.uint8(), 2)
    results = (
        reopened.search(np.array([0, 0], dtype=np.uint8))
        .distance_type("hamming")
        .limit(len(texts))
        .to_arrow()
    )
    assert results["text"].to_pylist() == ["valid"]
    assert reopened.to_arrow().to_pylist() == [
        {"text": text, "vector": [255, 255] if text == "valid" else None}
        for text in texts
    ]


def test_with_existing_vectors(tmp_path):
    @register("mock-embedding")
    class MockEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 128

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> List[np.array]:
            return [np.random.randn(self.ndims()).tolist() for _ in range(len(texts))]

    registry = get_registry()
    model = registry.get("mock-embedding").create()

    class Schema(LanceModel):
        text: str = model.SourceField()
        vector: Vector(model.ndims()) = model.VectorField()

    db = lancedb.connect(tmp_path)
    tbl = db.create_table("test", schema=Schema, mode="overwrite")
    tbl.add([{"text": "hello world", "vector": np.zeros(128).tolist()}])

    embeddings = tbl.to_arrow()["vector"].to_pylist()
    assert not np.any(embeddings), "all zeros"


def test_embedding_function_with_pandas(tmp_path):
    @register("mock-embedding")
    class _MockEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 128

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> List[np.array]:
            return [np.random.randn(self.ndims()).tolist() for _ in range(len(texts))]

    registry = get_registry()
    func = registry.get("mock-embedding").create()

    class TestSchema(LanceModel):
        text: str = func.SourceField()
        val: int
        vector: Vector(func.ndims()) = func.VectorField()

    df = pd.DataFrame(
        {
            "text": ["hello world", "goodbye world"],
            "val": [1, 2],
        }
    )
    db = lancedb.connect(tmp_path)
    tbl = db.create_table("test", schema=TestSchema, mode="overwrite", data=df)
    schema = tbl.schema
    assert schema.field("text").type == pa.string()
    assert schema.field("val").type == pa.int64()
    assert schema.field("vector").type == pa.list_(pa.float32(), 128)

    df = pd.DataFrame(
        {
            "text": ["extra", "more"],
            "val": [4, 5],
        }
    )
    tbl.add(df)

    assert tbl.count_rows() == 4
    embeddings = tbl.to_arrow()["vector"]
    assert embeddings.null_count == 0

    df = pd.DataFrame(
        {
            "text": ["with", "embeddings"],
            "val": [6, 7],
            "vector": [np.zeros(128).tolist(), np.zeros(128).tolist()],
        }
    )
    tbl.add(df)

    embeddings = tbl.search().where("val > 5").to_arrow()["vector"].to_pylist()
    assert not np.any(embeddings), "all zeros"


def test_multiple_embeddings_for_pandas(tmp_path):
    @register("mock-embedding")
    class MockFunc1(TextEmbeddingFunction):
        def ndims(self):
            return 128

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> List[np.array]:
            return [np.random.randn(self.ndims()).tolist() for _ in range(len(texts))]

    @register("mock-embedding2")
    class MockFunc2(TextEmbeddingFunction):
        def ndims(self):
            return 512

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> List[np.array]:
            return [np.random.randn(self.ndims()).tolist() for _ in range(len(texts))]

    registry = get_registry()
    func1 = registry.get("mock-embedding").create()
    func2 = registry.get("mock-embedding2").create()

    class TestSchema(LanceModel):
        text: str = func1.SourceField()
        val: int
        vec1: Vector(func1.ndims()) = func1.VectorField()
        prompt: str = func2.SourceField()
        vec2: Vector(func2.ndims()) = func2.VectorField()

    df = pd.DataFrame(
        {
            "text": ["hello world", "goodbye world"],
            "val": [1, 2],
            "prompt": ["hello", "goodbye"],
        }
    )
    db = lancedb.connect(tmp_path)
    tbl = db.create_table("test", schema=TestSchema, mode="overwrite", data=df)

    schema = tbl.schema
    assert schema.field("text").type == pa.string()
    assert schema.field("val").type == pa.int64()
    assert schema.field("vec1").type == pa.list_(pa.float32(), 128)
    assert schema.field("prompt").type == pa.string()
    assert schema.field("vec2").type == pa.list_(pa.float32(), 512)
    assert tbl.count_rows() == 2


@pytest.mark.slow
def test_embedding_function_rate_limit(tmp_path):
    def _get_schema_from_model(model):
        class Schema(LanceModel):
            text: str = model.SourceField()
            vector: Vector(model.ndims()) = model.VectorField()

        return Schema

    db = lancedb.connect(tmp_path)
    registry = EmbeddingFunctionRegistry.get_instance()
    model = registry.get("test-rate-limited").create(max_retries=0)
    schema = _get_schema_from_model(model)
    table = db.create_table("test", schema=schema, mode="overwrite")
    table.add([{"text": "hello world"}])
    with pytest.raises(Exception):
        table.add([{"text": "hello world"}])
    assert len(table) == 1

    model = registry.get("test-rate-limited").create()
    schema = _get_schema_from_model(model)
    table = db.create_table("test", schema=schema, mode="overwrite")
    table.add([{"text": "hello world"}])
    table.add([{"text": "hello world"}])
    assert len(table) == 2


def test_add_optional_vector(tmp_path):
    @register("mock-embedding")
    class MockEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 128

        def generate_embeddings(
            self, texts: Union[List[str], np.ndarray]
        ) -> List[np.array]:
            """
            Generate the embeddings for the given texts
            """
            return [np.random.randn(self.ndims()).tolist() for _ in range(len(texts))]

    registry = get_registry()
    model = registry.get("mock-embedding").create()

    class LanceSchema(LanceModel):
        id: str
        vector: Vector(model.ndims()) = model.VectorField(default=None)
        text: str = model.SourceField()

    db = lancedb.connect(tmp_path)
    tbl = db.create_table("optional_vector", schema=LanceSchema)

    # add works
    expected = LanceSchema(id="id", text="text")
    tbl.add([expected])
    assert not (np.abs(tbl.to_pandas()["vector"][0]) < 1e-6).all()


@pytest.mark.slow
@pytest.mark.parametrize(
    "embedding_type",
    [
        "openai",
        "sentence-transformers",
        "huggingface",
        "ollama",
        "cohere",
        "instructor",
        "voyageai",
    ],
)
def test_embedding_function_safe_model_dump(embedding_type):
    registry = get_registry()

    # Note: Some embedding types might require specific parameters
    try:
        model = registry.get(embedding_type).create({"max_retries": 1})
    except Exception as e:
        pytest.skip(f"Skipping {embedding_type} due to error: {str(e)}")

    dumped_model = model.safe_model_dump()

    assert all(not k.startswith("_") for k in dumped_model.keys()), (
        f"{embedding_type}: Dumped model contains keys starting with underscore"
    )

    assert "max_retries" in dumped_model, (
        f"{embedding_type}: Essential field 'max_retries' is missing from dumped model"
    )

    assert isinstance(dumped_model, dict), (
        f"{embedding_type}: Dumped model is not a dictionary"
    )

    for key in model.__dict__:
        if key.startswith("_"):
            assert key not in dumped_model, (
                f"{embedding_type}: Private attribute '{key}' "
                f"is present in dumped model"
            )


@patch("time.sleep")
def test_retry(mock_sleep):
    test_function = MagicMock(side_effect=[Exception] * 9 + ["result"])
    test_function = retry()(test_function)
    result = test_function()
    assert mock_sleep.call_count == 9
    assert result == "result"


@pytest.mark.skipif(
    os.environ.get("OPENAI_API_KEY") is None, reason="OpenAI API key not set"
)
def test_openai_propagates_api_key(monkeypatch):
    # Make sure that if we set it as a variable, the API key is propagated
    api_key = os.environ["OPENAI_API_KEY"]
    monkeypatch.delenv("OPENAI_API_KEY")

    uri = "memory://"
    registry = get_registry()
    registry.set_var("open_api_key", api_key)
    func = registry.get("openai").create(
        name="text-embedding-ada-002",
        max_retries=0,
        api_key="$var:open_api_key",
    )

    class Words(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    db = lancedb.connect(uri)
    table = db.create_table("words", schema=Words, mode="overwrite")
    table.add([{"text": "hello world"}, {"text": "goodbye world"}])

    query = "greetings"
    actual = table.search(query).limit(1).to_pydantic(Words)[0]
    assert len(actual.text) > 0


@pytest.mark.parametrize("base_url", [None, "http://localhost:11434/v1"])
def test_openai_compatible_model_uses_dim_for_ndims(base_url):
    # Unlisted model names use the explicit dimension independently of base_url.
    openai = get_registry().get("openai")
    func = openai.create(
        name="nomic-embed-text",
        base_url=base_url,
        dim=768,
    )
    assert func.ndims() == 768

    class Schema(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    schema = Schema.to_arrow_schema()
    assert schema.field("vector").type == pa.list_(pa.float32(), 768)


def test_openai_unknown_model_without_dim_raises_clear_error():
    openai = get_registry().get("openai")
    func = openai.create(
        name="nomic-embed-text",
        base_url="http://localhost:11434/v1",
    )
    with pytest.raises(ValueError, match="dim"):
        func.ndims()


@pytest.mark.parametrize(
    ("name", "dim", "expected_dim"),
    [
        ("text-embedding-ada-002", None, 1536),
        ("text-embedding-ada-002", 512, 1536),
        ("text-embedding-3-large", None, 3072),
        ("text-embedding-3-large", 1024, 1024),
        ("text-embedding-3-small", None, 1536),
        ("text-embedding-3-small", 512, 512),
    ],
)
def test_openai_known_model_ndims(name, dim, expected_dim):
    func = get_registry().get("openai").create(name=name, dim=dim)
    assert func.ndims() == expected_dim


def test_openai_client_rebuilds_on_in_place_mutation_and_excludes_from_copy_pickle(
    monkeypatch,
):
    import copy
    import pickle
    import threading
    from types import SimpleNamespace

    from lancedb.embeddings import openai as openai_mod

    created = []

    class FakeClient:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.lock = threading.Lock()
            created.append(kwargs)

    fake_openai = SimpleNamespace(
        OpenAI=lambda **kw: FakeClient(**kw),
        AzureOpenAI=lambda **kw: FakeClient(azure=True, **kw),
        OpenAIError=Exception,
        AuthenticationError=Exception,
        BadRequestError=Exception,
    )
    monkeypatch.setattr(
        openai_mod, "attempt_import_or_raise", lambda *a, **kw: fake_openai
    )

    registry = get_registry()
    registry.set_var("test_openai_stale_key", "key-1")
    func = registry.get("openai").create(
        name="custom",
        dim=4,
        base_url="https://a.example/v1",
        api_key="$var:test_openai_stale_key",
    )
    first = func._openai_client
    assert func._openai_client is first
    assert first.kwargs["base_url"] == "https://a.example/v1"

    func.base_url = "https://b.example/v1"
    second = func._openai_client
    assert second is not first
    assert second.kwargs["base_url"] == "https://b.example/v1"

    deep = copy.deepcopy(func)
    assert "_openai_client" not in deep.__dict__
    restored = pickle.loads(pickle.dumps(func))
    assert "_openai_client" not in restored.__dict__
    assert restored._openai_client.kwargs["base_url"] == "https://b.example/v1"


@patch("time.sleep")
def test_openai_no_retry_on_401(mock_sleep):
    """
    Test that OpenAI embedding function does not retry on 401 authentication
    errors.
    """
    from lancedb.embeddings.utils import retry_with_exponential_backoff

    # Create a mock that raises an AuthenticationError
    class MockAuthenticationError(Exception):
        """Mock OpenAI AuthenticationError"""

        pass

    MockAuthenticationError.__name__ = "AuthenticationError"

    mock_func = MagicMock(side_effect=MockAuthenticationError("Invalid API key"))

    # Wrap the function with retry logic
    wrapped_func = retry_with_exponential_backoff(mock_func, max_retries=3)

    # Should raise without retrying
    with pytest.raises(MockAuthenticationError):
        wrapped_func()

    # Verify that the function was only called once (no retries)
    assert mock_func.call_count == 1
    # Verify that sleep was never called (no retries)
    assert mock_sleep.call_count == 0


class _HttpStatusError(Exception):
    """Stand-in for provider SDK errors (openai, cohere, ...) with a status code."""

    def __init__(self, status_code, message="error"):
        super().__init__(message)
        self.status_code = status_code


class _ResponseStatusError(Exception):
    """Stand-in for requests/httpx errors, which expose `response.status_code`."""

    def __init__(self, status_code):
        super().__init__(f"HTTP {status_code}")
        self.response = MagicMock(status_code=status_code)


def _run_with_retry(side_effect, **kwargs):
    """Run a function through the retry helper with a mocked `time.sleep`.

    Returns (mock_func, sleeps, error).
    """
    from lancedb.embeddings.utils import retry_with_exponential_backoff

    mock_func = MagicMock(side_effect=side_effect)
    sleeps = []
    error = None
    with patch("time.sleep", side_effect=sleeps.append):
        try:
            retry_with_exponential_backoff(mock_func, **kwargs)()
        except Exception as e:
            error = e
    return mock_func, sleeps, error


@pytest.mark.parametrize("max_retries", [0, 1, 3])
@pytest.mark.parametrize("error_type", [TimeoutError, _HttpStatusError])
def test_retry_preserves_original_error_when_exhausted(max_retries, error_type):
    original = (
        error_type(503, "provider unavailable")
        if error_type is _HttpStatusError
        else error_type("provider unavailable")
    )
    mock_func, sleeps, error = _run_with_retry(original, max_retries=max_retries)
    assert error is original
    assert mock_func.call_count == max_retries + 1
    assert len(sleeps) == max_retries


@pytest.mark.parametrize("max_retries", [-1, -10])
def test_embedding_rejects_negative_max_retries(max_retries):
    with pytest.raises(ValueError, match="max_retries"):
        MockTextEmbeddingFunction(max_retries=max_retries)


@pytest.mark.parametrize("status", [400, 401, 403, 404, 405, 410, 413, 422])
@pytest.mark.parametrize("make_error", [_HttpStatusError, _ResponseStatusError])
def test_retry_does_not_retry_permanent_http_errors(status, make_error):
    err = make_error(status)
    mock_func, sleeps, error = _run_with_retry(err, max_retries=7)

    assert error is err
    assert mock_func.call_count == 1
    assert sleeps == []


@pytest.mark.parametrize("status", [408, 409, 429, 500, 502, 503, 504])
@pytest.mark.parametrize("make_error", [_HttpStatusError, _ResponseStatusError])
def test_retry_retries_transient_http_errors(status, make_error):
    mock_func, sleeps, error = _run_with_retry(
        [make_error(status), make_error(status), "result"], max_retries=7
    )

    assert error is None
    assert mock_func.call_count == 3
    assert len(sleeps) == 2


@pytest.mark.parametrize(
    "exc",
    [
        ConnectionError("connection reset"),
        TimeoutError("timed out"),
        OSError("network is unreachable"),
        ValueError("custom embedding function failure"),
        RuntimeError("boom"),
        Exception("plain exception"),
    ],
)
def test_retry_retries_errors_without_http_status(exc):
    mock_func, sleeps, error = _run_with_retry([exc, exc, "result"], max_retries=7)

    assert error is None
    assert mock_func.call_count == 3
    assert len(sleeps) == 2


def test_retry_error_status_attributes_of_other_types_are_ignored():
    # `code` is a string for openai errors ("model_not_found"), and arbitrary
    # exceptions may carry unrelated numeric attributes. Neither is an HTTP status.
    class WeirdError(Exception):
        code = "model_not_found"
        status_code = None

    class ExitCodeError(Exception):
        code = 2

    for exc in (WeirdError("a"), ExitCodeError("b")):
        mock_func, sleeps, error = _run_with_retry(exc, max_retries=2)
        assert mock_func.call_count == 3
        assert len(sleeps) == 2


def test_retry_botocore_style_errors():
    # botocore ClientError exposes `response["ResponseMetadata"]["HTTPStatusCode"]`.
    # Bedrock reports throttling with a 400, which must stay retryable.
    class ClientError(Exception):
        def __init__(self, status, code):
            super().__init__(code)
            self.response = {
                "ResponseMetadata": {"HTTPStatusCode": status},
                "Error": {"Code": code},
            }

    throttled = ClientError(400, "ThrottlingException")
    mock_func, sleeps, error = _run_with_retry([throttled, "result"], max_retries=3)
    assert error is None
    assert mock_func.call_count == 2

    invalid = ClientError(400, "ValidationException")
    mock_func, sleeps, error = _run_with_retry(invalid, max_retries=3)
    assert error is invalid
    assert mock_func.call_count == 1
    assert sleeps == []


def test_retry_authentication_error_by_name_not_retried():
    class AuthenticationError(Exception):
        pass

    mock_func, sleeps, error = _run_with_retry(AuthenticationError("bad key"))
    assert isinstance(error, AuthenticationError)
    assert mock_func.call_count == 1
    assert sleeps == []


def test_retry_delay_is_capped_by_max_delay():
    # Default settings (7 retries, 60s cap): the old implementation could sleep for
    # up to ~47 minutes in a single retry and hours in total.
    exc = _HttpStatusError(503)
    for seed in range(50):
        import random

        random.seed(seed)
        _, sleeps, _ = _run_with_retry(exc)
        assert len(sleeps) == 7
        assert max(sleeps) <= 60
        assert sum(sleeps) <= 7 * 60

    # Custom cap
    _, sleeps, _ = _run_with_retry(exc, max_retries=10, max_delay=5)
    assert len(sleeps) == 10
    assert max(sleeps) <= 5


def test_retry_delay_without_jitter_is_exact_exponential_then_capped():
    _, sleeps, _ = _run_with_retry(
        _HttpStatusError(500),
        initial_delay=1,
        exponential_base=2,
        jitter=False,
        max_retries=8,
        max_delay=30,
    )
    assert sleeps == [2, 4, 8, 16, 30, 30, 30, 30]


def test_retry_jitter_is_bounded():
    # Each wait is within [delay / 2, delay], where delay grows by exponential_base
    # per retry (no random factor is compounded across retries).
    exc = _HttpStatusError(500)
    for seed in range(50):
        import random

        random.seed(seed)
        _, sleeps, _ = _run_with_retry(exc, max_retries=8, max_delay=100)
        for i, slept in enumerate(sleeps):
            delay = min(2 ** (i + 1), 100)
            assert delay / 2 <= slept <= delay

    # Extremes of the random source map to the ends of the range
    with patch("random.random", return_value=0.0):
        _, sleeps, _ = _run_with_retry(exc, max_retries=3)
    assert sleeps == [1, 2, 4]
    with patch("random.random", return_value=1.0):
        _, sleeps, _ = _run_with_retry(exc, max_retries=3)
    assert sleeps == [2, 4, 8]


def test_retry_large_max_retries_does_not_overflow():
    _, sleeps, _ = _run_with_retry(_HttpStatusError(503), max_retries=1500)
    assert len(sleeps) == 1500
    assert max(sleeps) <= 60


def _register_failing_embedding(name, error):
    """Register an embedding function that always raises `error`.

    Returns the class and a list that records every call. The function is
    re-created from table metadata, so the call count has to live outside of it.
    """
    calls = []

    @register(name)
    class FailingEmbeddingFunction(TextEmbeddingFunction):
        def ndims(self):
            return 4

        def generate_embeddings(self, texts):
            calls.append(len(texts))
            raise error

    return FailingEmbeddingFunction, calls


@pytest.mark.parametrize("max_retries", [0, 2])
@pytest.mark.parametrize("kind", ["query", "source"])
def test_embedding_retry_preserves_provider_error(max_retries, kind):
    original = TimeoutError("embedding provider timed out")
    cls, calls = _register_failing_embedding(
        f"preserve-error-{kind}-{max_retries}", original
    )
    func = cls.create(max_retries=max_retries)
    compute = getattr(func, f"compute_{kind}_embeddings_with_retry")
    inputs = "hello" if kind == "query" else ["hello"]
    with patch("lancedb.embeddings.utils._wait_for_retry") as sleep:
        with pytest.raises(TimeoutError) as exc:
            compute(inputs)
    assert exc.value is original
    assert len(calls) == max_retries + 1
    assert sleep.call_count == max_retries


@pytest.mark.parametrize("status", [400, 404, 422])
def test_permanent_embedding_error_is_not_retried(tmp_path, status):
    """A permanent provider error (e.g. a misspelled model name) must surface
    immediately from both `table.add` and `table.search` instead of being retried
    with minutes of backoff."""
    error = _HttpStatusError(status, "The model `typo-embed` does not exist")
    cls, calls = _register_failing_embedding(f"failing-embedding-{status}", error)
    func = cls.create()  # default max_retries=7

    class Schema(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("t", schema=Schema)

    with patch("lancedb.embeddings.utils._wait_for_retry") as mock_sleep:
        with pytest.raises(Exception, match="The model `typo-embed` does not exist"):
            table.add([{"text": "hello"}])
        assert len(calls) == 1

        with pytest.raises(_HttpStatusError, match="does not exist"):
            table.search("hello").limit(1).to_list()
        assert len(calls) == 2

    mock_sleep.assert_not_called()


def test_transient_embedding_error_is_retried_in_table_add(tmp_path):
    cls, calls = _register_failing_embedding(
        "failing-embedding-503", _HttpStatusError(503, "provider unavailable")
    )
    func = cls.create(max_retries=2)

    class Schema(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("t", schema=Schema)

    with patch("lancedb.embeddings.utils._wait_for_retry") as mock_sleep:
        with pytest.raises(Exception, match="provider unavailable"):
            table.add([{"text": "hello"}])

    assert len(calls) == 3
    assert mock_sleep.call_count == 2
    assert all(call.args[0] <= 60 for call in mock_sleep.call_args_list)


@patch("time.sleep")
@pytest.mark.parametrize(
    "error",
    [
        pytest.param("missing_key", id="missing-api-key"),
        pytest.param(ImportError("No module named 'voyageai'"), id="missing-package"),
    ],
)
def test_no_retry_on_deterministic_errors(mock_sleep, error):
    from lancedb.embeddings.utils import (
        api_key_not_found_help,
        retry_with_exponential_backoff,
    )

    def func():
        if error == "missing_key":
            api_key_not_found_help("voyageai")
        raise error

    mock_func = MagicMock(side_effect=func)
    wrapped_func = retry_with_exponential_backoff(mock_func, max_retries=3)

    with pytest.raises((ValueError, ImportError)):
        wrapped_func()

    assert mock_func.call_count == 1
    assert mock_sleep.call_count == 0


@patch("time.sleep")
def test_retry_on_wrapped_provider_error(mock_sleep):
    """Providers such as Bedrock wrap throttling in a plain ValueError."""
    from lancedb.embeddings.utils import retry_with_exponential_backoff

    mock_func = MagicMock(
        side_effect=[
            ValueError("Error raised by boto3 client: ThrottlingException"),
            [0.1],
        ]
    )
    wrapped_func = retry_with_exponential_backoff(mock_func, max_retries=3)

    assert wrapped_func() == [0.1]
    assert mock_func.call_count == 2
    assert mock_sleep.call_count == 1


def test_openai_bad_request_partial_batch_recovery():
    # Regression test for issue #1677

    # Fake exception types, avoids requiring the optional openai/httpx deps
    class FakeBadRequestError(Exception):
        pass

    class FakeAuthenticationError(Exception):
        pass

    fake_openai_module = MagicMock()
    fake_openai_module.BadRequestError = FakeBadRequestError
    fake_openai_module.AuthenticationError = FakeAuthenticationError

    registry = get_registry()
    model = registry.get("openai").create(name="text-embedding-ada-002")

    def fake_create(input, model=None, **kwargs):
        # Full batch always rejected
        if len(input) > 1:
            raise FakeBadRequestError("bad request")
        if input[0] == "bad text":
            raise FakeBadRequestError("bad request")
        embedding = MagicMock()
        embedding.index = 0
        embedding.embedding = [0.1, 0.2, 0.3]
        result = MagicMock()
        result.data = [embedding]
        return result

    mock_client = MagicMock()
    mock_client.embeddings.create.side_effect = fake_create

    with (
        patch(
            "lancedb.embeddings.openai.attempt_import_or_raise",
            return_value=fake_openai_module,
        ),
        patch.object(type(model), "_openai_client", new_callable=lambda: mock_client),
    ):
        embeddings = model.generate_embeddings(["good text", "bad text"])

    assert embeddings[0] == [0.1, 0.2, 0.3]
    assert embeddings[1] is None


@pytest.fixture
def mock_openai_client(monkeypatch):
    client = MagicMock()
    client.embeddings.create.return_value.data = []
    monkeypatch.setattr(
        "lancedb.embeddings.openai.attempt_import_or_raise",
        lambda _: SimpleNamespace(
            AuthenticationError=type("AuthenticationError", (Exception,), {}),
            BadRequestError=type("BadRequestError", (Exception,), {}),
        ),
    )
    monkeypatch.setattr(get_registry().get("openai"), "_openai_client", client)
    return client


def test_openai_keeps_embedding_indices_aligned_with_input_rows(mock_openai_client):
    model = get_registry().get("openai").create(name="text-embedding-3-small", dim=2)
    mock_openai_client.embeddings.create.return_value.data = [
        SimpleNamespace(index=1, embedding=[0.0, 1.0]),
        SimpleNamespace(index=0, embedding=[1.0, 0.0]),
    ]

    assert model.compute_source_embeddings(["alpha", None, "beta", ""]) == [
        [1.0, 0.0],
        None,
        [0.0, 1.0],
        None,
    ]
    mock_openai_client.embeddings.create.assert_called_once_with(
        input=["alpha", "beta"],
        model="text-embedding-3-small",
        extra_body={"dimensions": 2},
    )


def test_openai_preserves_a_missing_embedding_at_its_original_row(mock_openai_client):
    model = get_registry().get("openai").create()
    mock_openai_client.embeddings.create.return_value.data = [
        SimpleNamespace(index=1, embedding=[0.0, 1.0]),
    ]

    assert model.compute_source_embeddings(["alpha", None, "beta"]) == [
        None,
        None,
        [0.0, 1.0],
    ]


@pytest.mark.parametrize("indices", [[0, 0], [0, 2], [0, -1]])
def test_openai_rejects_duplicate_or_out_of_range_embedding_indices(
    mock_openai_client, indices
):
    model = get_registry().get("openai").create()
    mock_openai_client.embeddings.create.return_value.data = [
        SimpleNamespace(index=index, embedding=[1.0, 0.0]) for index in indices
    ]

    with pytest.raises(ValueError, match="embedding index"):
        model.compute_source_embeddings(["alpha", "beta"])


@pytest.mark.parametrize(
    ("texts", "expected"),
    [([], []), ([None, ""], [None, None])],
    ids=["empty-batch", "all-inputs-filtered"],
)
def test_openai_skips_batches_without_valid_text(mock_openai_client, texts, expected):
    model = get_registry().get("openai").create()

    assert model.compute_source_embeddings(texts) == expected
    mock_openai_client.embeddings.create.assert_not_called()


def test_openai_add_all_invalid_texts_as_null_vectors(mock_openai_client, tmp_path):
    model = get_registry().get("openai").create(name="text-embedding-3-small", dim=2)

    class TextModel(LanceModel):
        text: Optional[str] = model.SourceField()
        vector: Optional[Vector(model.ndims())] = model.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("words", schema=TextModel)
    table.add([{"text": None}, {"text": ""}], on_bad_vectors="null")

    assert table.to_arrow().to_pylist() == [
        {"text": None, "vector": None},
        {"text": "", "vector": None},
    ]
    mock_openai_client.embeddings.create.assert_not_called()


def test_ollama_embeddings_pickle():
    """OllamaEmbeddings must pickle even after the cached client is created."""
    registry = get_registry()
    model = registry.get("ollama").create(name="nomic-embed-text")

    # Simulate accessing the cached client, which stores it on the instance.
    model.__dict__["_ollama_client"] = MagicMock()

    pickled = pickle.dumps(model)
    restored = pickle.loads(pickled)

    assert restored.name == "nomic-embed-text"
    assert restored.host is None
    assert "_ollama_client" not in restored.__dict__


def test_open_clip_transfers_text_tokens_once(monkeypatch):
    from lancedb.embeddings import open_clip

    monkeypatch.setattr(
        open_clip,
        "attempt_import_or_raise",
        lambda _: SimpleNamespace(no_grad=nullcontext),
    )
    provider = open_clip.OpenClipEmbeddings.model_construct(
        device="cuda", normalize=False
    )
    tokens = MagicMock()
    provider._tokenizer = MagicMock(return_value=tokens)
    provider._model = MagicMock()
    provider._model.encode_text.return_value.cpu.return_value.numpy.return_value = (
        np.array([[1.0, 2.0]])
    )

    np.testing.assert_array_equal(
        provider.compute_query_embeddings("hello"), [[1.0, 2.0]]
    )
    tokens.to.assert_called_once_with("cuda")
    provider._model.encode_text.assert_called_once_with(tokens.to.return_value)


@pytest.mark.parametrize(
    ("update", "expected_width"),
    [
        ({"name": "second-model"}, 3),
        ({"pretrained": "second-checkpoint"}, 3),
        ({"device": "cuda"}, 2),
    ],
    ids=["model", "checkpoint", "device"],
)
def test_open_clip_model_copy_reloads_backend(monkeypatch, update, expected_width):
    from lancedb.embeddings import open_clip

    def load(name, *, pretrained):
        model = MagicMock()
        width = 2 if (name, pretrained) == ("first-model", "first-checkpoint") else 3
        model.encode_text.return_value.cpu.return_value.numpy.return_value = np.ones(
            (1, width)
        )
        return model, None, MagicMock()

    backend = SimpleNamespace(
        create_model_and_transforms=MagicMock(side_effect=load),
        get_tokenizer=MagicMock(side_effect=lambda _: MagicMock()),
    )
    modules = {"open_clip": backend, "torch": SimpleNamespace(no_grad=nullcontext)}
    monkeypatch.setattr(
        open_clip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    provider = (
        get_registry()
        .get("open-clip")
        .create(name="first-model", pretrained="first-checkpoint", normalize=False)
    )
    assert provider.ndims() == 2

    updated = provider.model_copy(update=update)

    assert updated.ndims() == expected_width
    assert updated.compute_query_embeddings("hello")[0].shape == (expected_width,)
    backend.create_model_and_transforms.assert_called_with(
        updated.name, pretrained=updated.pretrained
    )
    backend.get_tokenizer.assert_called_with(updated.name)
    assert updated._tokenizer is not provider._tokenizer
    assert updated._preprocess is not provider._preprocess
    updated._model.to.assert_called_once_with(updated.device)
    updated._model.eval.assert_called_once_with()
    provider._model.to.assert_called_once_with("cpu")
    assert provider.ndims() == 2
    assert provider.compute_query_embeddings("hello")[0].shape == (2,)

    unchanged_backend = updated.model_copy(update={"batch_size": 2})
    assert unchanged_backend.ndims() == expected_width
    assert unchanged_backend._model is updated._model
    assert backend.create_model_and_transforms.call_count == 2


def test_open_clip_opens_percent_encoded_file_uri(tmp_path):
    """OpenCLIP should decode local file URIs before opening them."""
    Image = pytest.importorskip("PIL.Image")
    from lancedb.embeddings.open_clip import OpenClipEmbeddings

    image_path = tmp_path / "test image.png"
    Image.new("RGB", (4, 4), color="red").save(image_path, format="PNG")

    with OpenClipEmbeddings._to_pil(None, image_path.as_uri()) as image:
        assert image.size == (4, 4)


@pytest.mark.parametrize("allow_image_downloads", [True, False])
def test_open_clip_preserves_image_inputs(tmp_path, monkeypatch, allow_image_downloads):
    Image = pytest.importorskip("PIL.Image")
    from lancedb.embeddings import open_clip

    image_path = tmp_path / "image #1%.png"
    Image.new("RGB", (4, 4)).save(image_path)
    encoded = image_path.read_bytes()
    url = "https://example.org/image.png"
    retrieve = MagicMock(return_value=encoded)
    monkeypatch.setattr("lancedb.embeddings.base.url_retrieve", retrieve)
    embedder = open_clip.OpenClipEmbeddings.model_construct(
        allow_image_downloads=allow_image_downloads
    )

    for source in (str(image_path), image_path, encoded):
        with embedder._to_pil(source) as image:
            assert image.size == (4, 4)
    if allow_image_downloads:
        with embedder._to_pil(url) as image:
            assert image.size == (4, 4)
        retrieve.assert_called_once_with(url, timeout=10.0, max_bytes=52428800)
    else:
        with pytest.raises(ValueError, match="URL downloads are disabled"):
            embedder._to_pil(url)
        retrieve.assert_not_called()


@pytest.fixture
def open_clip_image_table(tmp_path, monkeypatch):
    Image = pytest.importorskip("PIL.Image")
    from lancedb.embeddings import open_clip

    image_path = tmp_path / "frame #1%.png"
    Image.new("RGB", (4, 4), "red").save(image_path)

    def preprocess(image):
        assert image.getpixel((0, 0)) == (255, 0, 0)
        return SimpleNamespace(unsqueeze=lambda _: np.array([1.0, 0.0]))

    preprocess_image = MagicMock(side_effect=preprocess)
    backend = MagicMock()
    backend.create_model_and_transforms.return_value = (
        MagicMock(),
        None,
        preprocess_image,
    )
    modules = {
        "open_clip": backend,
        "torch": SimpleNamespace(no_grad=nullcontext),
        "PIL.Image": Image,
    }
    monkeypatch.setattr(
        open_clip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    text_encoder = MagicMock(return_value=np.array([0.0, 1.0]))
    monkeypatch.setattr(
        open_clip.OpenClipEmbeddings, "generate_text_embeddings", text_encoder
    )
    monkeypatch.setattr(
        open_clip.OpenClipEmbeddings,
        "_encode_and_normalize_image",
        lambda _, tensor: tensor,
    )
    embedder = get_registry().get("open-clip").create(max_retries=0)

    class Frames(LanceModel):
        image_path: str = embedder.SourceField()
        vector: Vector(embedder.ndims()) = embedder.VectorField()

    text_encoder.reset_mock()
    return Frames, image_path, text_encoder, preprocess_image


@pytest.mark.parametrize("input_kind", ["path", "pil", "str", "bytes"])
def test_open_clip_single_source_image(open_clip_image_table, input_kind):
    from PIL import Image

    from lancedb.embeddings.open_clip import OpenClipEmbeddings

    _, image_path, _, preprocess_image = open_clip_image_table
    embedder = OpenClipEmbeddings()
    with Image.open(image_path) as image:
        source = {
            "path": image_path,
            "pil": image,
            "str": str(image_path),
            "bytes": image_path.read_bytes(),
        }[input_kind]
        actual = embedder.compute_source_embeddings(source)
        assert len(actual) == 1
        np.testing.assert_array_equal(actual[0], [1.0, 0.0])
        assert image.getpixel((0, 0)) == (255, 0, 0)
    preprocess_image.assert_called_once()


def test_open_clip_image_path_search(tmp_path, open_clip_image_table):
    from PIL import Image

    schema, image_path, text_encoder, preprocess_image = open_clip_image_table
    db = lancedb.connect(tmp_path / "db")
    table = db.create_table("frames", schema=schema)
    table.add([{"image_path": str(image_path)}])
    table = db.open_table("frames")
    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 0.0]]

    with Image.open(image_path) as image:
        for query in (str(image_path), image, image_path):
            result = table.search(query, query_type="vector").limit(1).to_list()
            assert result[0]["image_path"] == str(image_path)
        assert image.getpixel((0, 0)) == (255, 0, 0)

    text_encoder.assert_called_once_with(str(image_path))
    assert preprocess_image.call_count == 3  # ingestion, PIL query, path query

    corrupt_path = tmp_path / "corrupt.png"
    corrupt_path.write_bytes(b"invalid image")
    for path, error in (
        (tmp_path / "missing.png", FileNotFoundError),
        (corrupt_path, Image.UnidentifiedImageError),
    ):
        with pytest.raises(error):
            table.search(path, query_type="vector")
    text_encoder.assert_called_once_with(str(image_path))


@pytest.mark.asyncio
async def test_async_open_clip_image_path_search(tmp_path, open_clip_image_table):
    from PIL import Image

    schema, image_path, text_encoder, preprocess_image = open_clip_image_table
    db = await lancedb.connect_async(tmp_path / "db")
    table = await db.create_table("frames", schema=schema)
    await table.add([{"image_path": str(image_path)}])
    table = await db.open_table("frames")
    assert (await table.to_arrow())["vector"].to_pylist() == [[1.0, 0.0]]

    with Image.open(image_path) as image:
        for query in (str(image_path), image, image_path):
            search = await table.search(query, query_type="vector")
            result = await search.limit(1).to_list()
            assert result[0]["image_path"] == str(image_path)

    text_encoder.assert_called_once_with(str(image_path))
    assert preprocess_image.call_count == 3  # ingestion, PIL query, path query


@pytest.mark.parametrize(
    "make_images",
    [
        lambda path: [path, None, path],
        lambda path: pa.array([path, None, path]),
        lambda path: pa.chunked_array([[path], [None, path]]),
    ],
)
def test_open_clip_source_embeddings_skip_null_rows(open_clip_image_table, make_images):
    _, image_path, _, preprocess_image = open_clip_image_table
    embedder = get_registry().get("open-clip").create(max_retries=0)

    embeddings = embedder.compute_source_embeddings(make_images(str(image_path)))

    assert [None if e is None else e.tolist() for e in embeddings] == [
        [1.0, 0.0],
        None,
        [1.0, 0.0],
    ]
    assert preprocess_image.call_count == 2


def test_open_clip_add_with_null_image(tmp_path, open_clip_image_table):
    _, image_path, _, _ = open_clip_image_table
    embedder = get_registry().get("open-clip").create(max_retries=0)

    class NullableFrames(LanceModel):
        image_path: Optional[str] = embedder.SourceField()
        vector: Vector(2) = embedder.VectorField(default=None)

    db = lancedb.connect(tmp_path / "db")
    table = db.create_table("frames", schema=NullableFrames)
    table.add(
        [{"image_path": str(image_path)}, {"image_path": None}],
        on_bad_vectors="null",
    )
    assert table.to_arrow()["vector"].to_pylist() == [[1.0, 0.0], None]


def test_siglip_source_embeddings_skip_null_rows(tmp_path, monkeypatch):
    Image = pytest.importorskip("PIL.Image")
    from lancedb.embeddings import siglip

    image_path = tmp_path / "frame.png"
    Image.new("RGB", (4, 4), "red").save(image_path)
    processor = MagicMock(return_value={"pixel_values": MagicMock()})
    transformers = SimpleNamespace(
        AutoProcessor=SimpleNamespace(from_pretrained=lambda *_: processor),
        SiglipModel=SimpleNamespace(from_pretrained=lambda *_: MagicMock()),
    )
    modules = {"transformers": transformers, "torch": None, "PIL.Image": Image}
    monkeypatch.setattr(
        siglip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    monkeypatch.setattr(
        siglip.SigLipEmbeddings,
        "_encode_and_normalize_image",
        lambda *_: np.array([1.0, 0.0]),
    )
    with pytest.warns(DeprecationWarning):
        embedder = get_registry().get("siglip").create(max_retries=0)

    images = [image_path.read_bytes(), None, image_path.read_bytes()]
    embeddings = embedder.compute_source_embeddings(images)

    assert [None if e is None else e.tolist() for e in embeddings] == [
        [1.0, 0.0],
        None,
        [1.0, 0.0],
    ]
    assert processor.call_count == 2


@pytest.fixture
def fake_imagebind(monkeypatch):
    """An imagebind embedder with two-dimensional embeddings and no real model."""
    from lancedb.embeddings import imagebind

    class FakeFeatures:
        def __init__(self, inputs, modality):
            code = {"text": 0.0, "vision": 1.0, "audio": 2.0}[modality]
            self.array = np.array([[len(value), code] for value in inputs])

        def cpu(self):
            return self

        def numpy(self):
            return self.array

    def load(inputs, device):
        assert None not in inputs
        return inputs

    modality = SimpleNamespace(VISION="vision", AUDIO="audio", TEXT="text")
    model = MagicMock()
    model.side_effect = lambda inputs: {
        k: FakeFeatures(v, k) for k, v in inputs.items()
    }
    modules = {
        "torch": SimpleNamespace(no_grad=nullcontext),
        "imagebind": SimpleNamespace(
            imagebind_model=SimpleNamespace(
                ModalityType=modality, imagebind_huge=lambda pretrained: model
            )
        ),
        "imagebind.data": SimpleNamespace(
            load_and_transform_vision_data=load,
            load_and_transform_audio_data=load,
            load_and_transform_text=load,
        ),
    }
    monkeypatch.setattr(
        imagebind, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    embedder = get_registry().get("imagebind").create(max_retries=0)
    embedder._ndims = 2
    return embedder


@pytest.mark.parametrize("during_load", [True, False], ids=["loading", "failed"])
def test_imagebind_copy_on_load_error(fake_imagebind, during_load):
    import copy
    from concurrent.futures import ThreadPoolExecutor

    provider = fake_imagebind
    started = threading.Event()
    release = threading.Event()

    def fail():
        started.set()
        assert release.wait(timeout=5)
        raise OSError("offline")

    def check_copies():
        for clone in (
            pickle.loads(pickle.dumps(provider)),
            copy.deepcopy(provider),
            provider.model_copy(deep=True),
        ):
            assert clone.model_dump() == provider.model_dump()
            assert "_model_lock" not in clone.__dict__

    with patch.object(type(provider), "get_embedding_model", side_effect=fail) as load:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(getattr, provider, "embedding_model")
            try:
                assert started.wait(timeout=5)
                if during_load:
                    check_copies()
            finally:
                release.set()
            with pytest.raises(OSError, match="offline"):
                future.result(timeout=5)
        if not during_load:
            check_copies()
        load.assert_called_once()


@pytest.mark.parametrize("retry_after_failure", [False, True])
def test_imagebind_concurrent_model_loading(
    fake_imagebind, monkeypatch, retry_after_failure
):
    provider = fake_imagebind.model_copy(update={"batch_size": 1, "max_concurrency": 4})
    if retry_after_failure:
        with patch.object(type(provider), "get_embedding_model", side_effect=OSError):
            with pytest.raises(OSError):
                _ = provider.embedding_model

    model = provider.get_embedding_model()
    infer = model.side_effect
    concurrent = threading.Barrier(4, timeout=5)
    duplicate = threading.Event()
    loads = []

    def load(self):
        loads.append(self)
        if len(loads) > 1:
            duplicate.set()
        duplicate.wait(timeout=0.2)
        return model

    def predict(inputs):
        concurrent.wait()
        return infer(inputs)

    monkeypatch.setattr(type(provider), "get_embedding_model", load)
    model.side_effect = predict
    for _ in range(2):
        provider.compute_source_embeddings_with_retry(["a", "b", "c", "d"])
        assert len(loads) == 1


@pytest.mark.parametrize("suffix, modality", [("", 0.0), (".png", 1.0), (".wav", 2.0)])
@pytest.mark.parametrize(
    "source, expected",
    [
        (["a"], [1.0]),
        (["a", "bb"], [1.0, 2.0]),
        (["a", None, "bb"], [1.0, None, 2.0]),
        ([None, "a"], [None, 1.0]),
        ([None, None], [None, None]),
    ],
)
def test_imagebind_source_embeddings(
    fake_imagebind, suffix, modality, source, expected
):
    source = [None if value is None else value + suffix for value in source]

    embeddings = fake_imagebind.compute_source_embeddings(pa.array(source, pa.string()))

    assert [None if e is None else e.tolist() for e in embeddings] == [
        None if length is None else [length + len(suffix), modality]
        for length in expected
    ]


@pytest.mark.parametrize(
    "texts, expected",
    [
        (["a"], [[1.0, 0.0]]),
        (["a", None], [[1.0, 0.0], None]),
        pytest.param(
            ["cat", "cat.jpg", None, "purr.wav", "kitten.png"],
            [[3.0, 0.0], [7.0, 1.0], None, [8.0, 2.0], [10.0, 1.0]],
            id="mixed-text-first",
        ),
        pytest.param(
            ["bark.wav", "dog.jpg"],
            [[8.0, 2.0], [7.0, 1.0]],
            id="mixed-audio-first",
        ),
    ],
)
def test_imagebind_add(tmp_path, fake_imagebind, texts, expected):
    class Docs(LanceModel):
        text: Optional[str] = fake_imagebind.SourceField()
        vector: Vector(2) = fake_imagebind.VectorField(default=None)

    # The table restores its embedding function from the schema metadata.
    with patch.object(type(fake_imagebind), "ndims", return_value=2):
        table = lancedb.connect(tmp_path).create_table("docs", schema=Docs)
        table.add([{"text": text} for text in texts], on_bad_vectors="null")

    assert table.to_arrow()["vector"].to_pylist() == expected


@pytest.mark.parametrize(
    "value, modality",
    [
        ("cat.png", "vision"),
        ("DSC_0001.JPG", "vision"),
        ("scan.Png", "vision"),
        ("bark.wav", "audio"),
        ("ZOOM0001.WAV", "audio"),
        ("a dog playing fetch", "text"),
    ],
)
def test_imagebind_file_extension_case(fake_imagebind, value, modality):
    model = fake_imagebind.embedding_model

    fake_imagebind.compute_source_embeddings(pa.array([value]))
    assert list(model.call_args.args[0]) == [modality]

    fake_imagebind.compute_query_embeddings(value)
    assert list(model.call_args.args[0]) == [modality]


@pytest.mark.parametrize(
    "queries, expected",
    [
        ("cat.jpg", [[7.0, 1.0]]),
        (["cat", "kitten"], [[3.0, 0.0], [6.0, 0.0]]),
        (
            ["cat.jpg", "purr.WAV", "cat", "kitten.png"],
            [[7.0, 1.0], [8.0, 2.0], [3.0, 0.0], [10.0, 1.0]],
        ),
        ([], []),
    ],
)
def test_imagebind_query_embeddings(fake_imagebind, queries, expected):
    embeddings = fake_imagebind.compute_query_embeddings(queries)

    assert [embedding.tolist() for embedding in embeddings] == expected


def test_colpali_source_embeddings_skip_null_rows(monkeypatch):
    from lancedb.embeddings import colpali

    def generate_image_embeddings(self, images):
        assert None not in images
        return [[[float(len(image)), 0.0]] for image in images]

    cls = colpali.ColPaliEmbeddings
    monkeypatch.setattr(colpali, "attempt_import_or_raise", lambda *_: MagicMock())
    monkeypatch.setattr(cls, "_load_model", lambda *_: (MagicMock(), None, None))
    monkeypatch.setattr(cls, "generate_image_embeddings", generate_image_embeddings)
    embedder = get_registry().get("colpali").create(device="cpu", max_retries=0)

    assert embedder.compute_source_embeddings(b"abc") == [[[3.0, 0.0]]]
    images = pa.array([b"a", None, b"bb"], type=pa.binary())
    assert embedder.compute_source_embeddings(images) == [
        [[1.0, 0.0]],
        None,
        [[2.0, 0.0]],
    ]


class _FakeColPaliBatch(dict):
    def to(self, device):
        return self


def _fake_colpali_batch(lengths):
    import torch

    # ColPali processors pad on the left.
    width = max(lengths)
    mask = [[0] * (width - n) + [1] * n for n in lengths]
    return _FakeColPaliBatch(attention_mask=torch.tensor(mask))


class _FakeColPaliModel:
    device = "cpu"

    def __call__(self, attention_mask):
        import torch

        # Token k of an input of n tokens embeds as [n, k + 1]. Like the
        # ColPali models, padding positions come out as zero rows.
        lengths = attention_mask.sum(dim=1, keepdim=True)
        positions = attention_mask.cumsum(dim=1)
        rows = torch.stack([lengths.expand_as(positions), positions], dim=-1)
        return (rows * attention_mask.unsqueeze(-1)).float()


@pytest.fixture
def fake_colpali(monkeypatch):
    pytest.importorskip("torch")
    from lancedb.embeddings import colpali

    # Fake images are token counts; fake queries have one token per word.
    processor = SimpleNamespace(
        tokenizer=SimpleNamespace(padding_side="left"),
        process_images=_fake_colpali_batch,
        process_queries=lambda texts: _fake_colpali_batch(
            [len(text.split()) for text in texts]
        ),
    )
    pooler = MagicMock()
    pooler.pool_embeddings.side_effect = lambda embeddings, **_: [
        item[::2] for item in embeddings
    ]

    monkeypatch.setattr(
        colpali.ColPaliEmbeddings,
        "_load_model",
        lambda *_: (_FakeColPaliModel(), processor, pooler),
    )
    return pooler


def test_colpali_does_not_pool_queries(fake_colpali):
    func = get_registry().get("colpali").create(device="cpu", max_retries=0)

    embeddings = func.compute_query_embeddings("three word query")
    fake_colpali.pool_embeddings.assert_not_called()
    assert embeddings == [[[3.0, 1.0], [3.0, 2.0], [3.0, 3.0]]]


@pytest.mark.parametrize(
    "pooling_strategy, short_rows, long_rows",
    [(None, [1, 2, 3], [1, 2, 3, 4, 5]), ("hierarchical", [1, 3], [1, 3, 5])],
)
def test_colpali_pages_store_only_their_own_rows(
    fake_colpali, pooling_strategy, short_rows, long_rows
):
    func = (
        get_registry()
        .get("colpali")
        .create(device="cpu", pooling_strategy=pooling_strategy, max_retries=0)
    )

    # The pages share one batch, so the shorter one is padded by two rows.
    short_page, long_page = func.generate_image_embeddings([3, 5])
    assert short_page == [[3.0, k] for k in short_rows]
    assert long_page == [[5.0, k] for k in long_rows]
    assert func.generate_image_embeddings([3]) == [short_page]


def test_open_clip_model_in_eval_mode():
    """
    open_clip.create_model_and_transforms returns the model in training mode,
    which leaves dropout, stochastic depth and batch norm in their training
    behaviour. OpenCLIP must switch the model to eval mode before embedding.
    """
    from lancedb.embeddings.open_clip import OpenClipEmbeddings

    class FakeModel:
        training = True

        def to(self, device):
            return self

        def eval(self):
            self.training = False
            return self

    open_clip = MagicMock()
    open_clip.create_model_and_transforms.return_value = (FakeModel(), None, None)

    with patch(
        "lancedb.embeddings.open_clip.attempt_import_or_raise",
        return_value=open_clip,
    ):
        func = OpenClipEmbeddings(name="ViTamin-B", pretrained="datacomp1b")

    open_clip.create_model_and_transforms.assert_called_once_with(
        "ViTamin-B", pretrained="datacomp1b"
    )
    assert func._model.training is False


@pytest.mark.parametrize("allow_image_downloads", [True, False])
def test_jina_generate_image_input_dict_local_path(tmp_path, allow_image_downloads):
    """
    JinaEmbeddings._generate_image_input_dict must accept a local image path
    (str or Path), not just bytes. Previously it crashed with
    `AttributeError: 'function' object has no attribute 'urlparse'` on any
    str/Path input because it called `urlparse.urlparse(image)` instead of
    `urlparse(image)` (urlparse was imported as a function, not a module).
    """
    Image = pytest.importorskip("PIL.Image")
    from lancedb.embeddings.jinaai import JinaEmbeddings

    image_path = tmp_path / "test image #1.png"
    Image.new("RGB", (4, 4), color="red").save(image_path, format="PNG")

    embedding = JinaEmbeddings(allow_image_downloads=allow_image_downloads)
    for image in (str(image_path), image_path):
        image_dict = embedding._generate_image_input_dict(image)
        assert "image" in image_dict
        assert isinstance(image_dict["image"], str) and len(image_dict["image"]) > 0


@pytest.mark.parametrize("allow_image_downloads", [True, False])
def test_jina_embeds_a_file_uri_as_an_image(tmp_path, allow_image_downloads):
    image_module = pytest.importorskip("PIL.Image")
    from lancedb.embeddings.jinaai import JinaEmbeddings

    image_path = tmp_path / "photo \u2603 #1%.png"
    image = image_module.new("RGB", (4, 4), color="red")
    image.save(image_path)
    image_uri = image_path.as_uri()
    embedding = JinaEmbeddings(allow_image_downloads=allow_image_downloads)
    expected_input = embedding._generate_image_input_dict(image)

    with patch.object(
        JinaEmbeddings, "_generate_embeddings", return_value=[[0.0]]
    ) as embed:
        assert embedding.generate_image_embedding(image_uri) == [0.0]
        embed.assert_called_once_with(input=[expected_input])


def test_jina_embeddings_use_their_own_api_key(monkeypatch):
    """Each JinaEmbeddings instance must send its own API key."""
    pytest.importorskip("requests")
    monkeypatch.delenv("JINA_API_KEY", raising=False)
    registry = get_registry()
    registry.set_var("jina_key_a", "key-a")
    registry.set_var("jina_key_b", "key-b")
    func_a = registry.get("jina").create(api_key="$var:jina_key_a")
    func_b = registry.get("jina").create(api_key="$var:jina_key_b")

    sent = []

    def fake_post(session, url, json=None, **kwargs):
        sent.append(session.headers["Authorization"])
        response = MagicMock()
        response.json.return_value = {"data": [{"index": 0, "embedding": [0.0]}]}
        return response

    with patch("requests.Session.post", fake_post):
        func_a.compute_source_embeddings(["hello"])
        func_b.compute_source_embeddings(["hello"])

    assert sent == ["Bearer key-a", "Bearer key-b"]


def test_cohere_default_model_is_not_a_retired_v2_model():
    # Cohere retired embed-english-v2.0, embed-english-light-v2.0 and
    # embed-multilingual-v2.0 on April 4, 2026.
    cohere = get_registry().get("cohere").create()

    assert cohere.name == "embed-multilingual-v3.0"
    assert "v2.0" not in cohere.name
    assert cohere.ndims() == 1024


def test_cohere_embeds_in_batches_of_at_most_96_texts():
    # Cohere's embed endpoint rejects requests with more than 96 texts.
    from lancedb.embeddings.cohere import CohereEmbeddingFunction

    calls = []

    def fake_embed(texts, model, **kwargs):
        assert len(texts) <= 96
        calls.append(list(texts))
        return MagicMock(embeddings=[[float(t)] for t in texts])

    func = get_registry().get("cohere").create()
    texts = [str(i) for i in range(200)]
    # A client without batching of its own, as in cohere 5.0 to 5.1.2
    client = MagicMock(spec=["embed"])
    client.embed.side_effect = fake_embed
    with (
        patch.object(CohereEmbeddingFunction, "client", client),
        patch.object(CohereEmbeddingFunction, "_init_client"),
    ):
        result = func.generate_embeddings(texts)

    assert [len(c) for c in calls] == [96, 96, 8]
    assert [r[0] for r in result] == [float(i) for i in range(200)]


def test_cohere_batches_with_the_installed_sdk():
    cohere = pytest.importorskip("cohere")
    httpx = pytest.importorskip("httpx")
    from lancedb.embeddings.cohere import CohereEmbeddingFunction

    if "httpx_client" not in inspect.signature(cohere.Client).parameters:
        pytest.skip("needs a cohere client that accepts a local transport")

    sizes = []
    # Releases that batch on their own send the three requests concurrently
    concurrent = "batching" in inspect.signature(cohere.Client.embed).parameters
    barrier = threading.Barrier(3 if concurrent else 1)

    def handle(request):
        texts = json.loads(request.content)["texts"]
        sizes.append(len(texts))
        barrier.wait(timeout=10)
        return httpx.Response(
            200,
            json={
                "id": "mock",
                "response_type": "embeddings_floats",
                # the SDK's response merging in 5.1.3/5.1.4 requires meta
                "meta": {
                    "api_version": {"version": "1"},
                    "billed_units": {"input_tokens": len(texts)},
                },
                "texts": texts,
                "embeddings": [[float(t)] for t in texts],
            },
        )

    func = get_registry().get("cohere").create()
    with httpx.Client(transport=httpx.MockTransport(handle)) as transport:
        client = cohere.Client(api_key="offline-test-key", httpx_client=transport)
        with (
            patch.object(CohereEmbeddingFunction, "client", client),
            patch.object(CohereEmbeddingFunction, "_init_client"),
        ):
            result = func.generate_embeddings([str(i) for i in range(200)])

    assert sorted(sizes) == [8, 96, 96]
    assert result == [[float(i)] for i in range(200)]


def test_cohere_embed_v4_is_supported():
    cohere = get_registry().get("cohere").create(name="embed-v4.0")

    assert cohere.ndims() == 1536


@pytest.mark.parametrize("dtype", [np.float16, np.float32, np.float64, None])
@pytest.mark.parametrize("multivector", [False, True])
def test_embeddings_in_half_float_column(tmp_db, dtype, multivector):
    # Arrow builds half-float arrays from np.float16, but not from np.float32, and
    # not from Python floats in older releases.
    expected = [[1.5, -2.0], [0.5, 4.0]] if multivector else [1.5, -2.0]
    generated = expected if dtype is None else np.array(expected, dtype=dtype)

    @register("half-float-testing")
    class HalfFloatEmbedding(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [None if text == "bad" else generated for text in texts]

    func = get_registry().get("half-float-testing").create()
    vector_type = MultiVector if multivector else Vector

    class Schema(LanceModel):
        text: str = func.SourceField()
        vector: vector_type(2, pa.float16()) = func.VectorField()

    table = tmp_db.create_table("half_float", schema=Schema)
    table.add([{"text": "good"}, {"text": "bad"}], on_bad_vectors="null")

    vectors = table.to_arrow().column("vector")
    value_type = vectors.type.value_type
    assert (value_type.value_type if multivector else value_type) == pa.float16()
    assert vectors.to_pylist() == [expected, None]


def test_to_half_float_preserves_none_markers():
    from lancedb.table import _to_half_float

    assert _to_half_float([None, None]) == [None, None]
    partial = _to_half_float([None, 1.5])
    assert partial[0] is None
    assert partial[1] == np.float16(1.5)
    nested = _to_half_float([None, [None, 2.0]])
    assert nested[0] is None
    assert nested[1][0] is None
    assert nested[1][1] == np.float16(2.0)


@pytest.mark.parametrize(
    "method",
    [
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
        "compute_query_embeddings",
        "compute_query_embeddings_with_retry",
    ],
)
@pytest.mark.parametrize(
    "value,expected",
    [
        ("cat", [3.0, 0.0]),
        ("cat.png", [7.0, 1.0]),
        ("purr.wav", [8.0, 2.0]),
        (None, None),
    ],
)
def test_imagebind_numpy_scalar_input(fake_imagebind, method, value, expected):
    result = getattr(fake_imagebind, method)(np.array(value, dtype=object))
    assert len(result) == 1
    if expected is None:
        assert result == [None]
    else:
        assert result[0].tolist() == expected


@pytest.mark.parametrize(
    "method",
    [
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
        "compute_query_embeddings",
        "compute_query_embeddings_with_retry",
    ],
)
@pytest.mark.parametrize(
    "encoder",
    [
        "generate_text_embeddings",
        "generate_image_embeddings",
        "generate_audio_embeddings",
    ],
)
def test_imagebind_rejects_misaligned_model_output(
    fake_imagebind, monkeypatch, method, encoder
):
    sources = {
        "generate_text_embeddings": ["cat", "dog"],
        "generate_image_embeddings": ["cat.png", "dog.png"],
        "generate_audio_embeddings": ["cat.wav", "dog.wav"],
    }
    for returned in (np.ones((1, 4)), np.ones(4), np.ones((2, 3)), np.ones((4, 1))):
        monkeypatch.setattr(
            type(fake_imagebind), encoder, lambda self, inputs: returned
        )
        with pytest.raises(ValueError, match="ImageBind returned embedding shape"):
            getattr(fake_imagebind, method)(sources[encoder])


@pytest.mark.parametrize("value", [np.nan, np.inf, -np.inf])
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_query_embeddings"]
)
def test_imagebind_nonfinite_vector(fake_imagebind, monkeypatch, value, method):
    monkeypatch.setattr(
        type(fake_imagebind),
        "generate_audio_embeddings",
        lambda self, inputs: np.array([[1.0, 2.0], [value, 3.0]]),
    )
    with pytest.raises(ValueError, match="ImageBind.*non-finite.*audio"):
        getattr(fake_imagebind, method)(["a.wav", None, "text", "b.wav"])


@pytest.mark.parametrize(
    "bad_output,match",
    [
        (np.array([[1e39, 1.0]], dtype=np.float64), "float32 range"),
        (np.array([[-1e39, 1.0]], dtype=np.float64), "float32 range"),
        (
            np.ma.array([[np.nan, 1.0]], mask=[[True, False]]),
            "non-numeric or masked",
        ),
        (np.array([[True, False]], dtype=bool), "non-numeric or masked"),
    ],
)
def test_imagebind_rejects_out_of_range_masked_and_bool(
    fake_imagebind, monkeypatch, bad_output, match
):
    monkeypatch.setattr(
        type(fake_imagebind),
        "generate_text_embeddings",
        lambda self, inputs: bad_output,
    )
    with pytest.raises(ValueError, match=match):
        fake_imagebind.compute_source_embeddings(["hello"])


def test_imagebind_accepts_float16_and_unmasked_array(fake_imagebind, monkeypatch):
    monkeypatch.setattr(
        type(fake_imagebind),
        "generate_text_embeddings",
        lambda self, inputs: np.array([[1.0, 2.0]], dtype=np.float16),
    )
    out = fake_imagebind.compute_source_embeddings(["hello"])
    np.testing.assert_array_equal(out[0], np.array([1.0, 2.0], dtype=np.float16))

    unmasked = np.ma.array([[1.0, 2.0]], mask=[[False, False]])
    monkeypatch.setattr(
        type(fake_imagebind),
        "generate_text_embeddings",
        lambda self, inputs: unmasked,
    )
    out = fake_imagebind.compute_source_embeddings(["hello"])
    np.testing.assert_array_equal(out[0], [1.0, 2.0])


@pytest.mark.parametrize(
    ("modality_attr", "loader_attr", "inputs"),
    [
        ("TEXT", "load_and_transform_text", ["large", "small", "zero"]),
        ("VISION", "load_and_transform_vision_data", ["a.png", "b.png", "c.png"]),
        ("AUDIO", "load_and_transform_audio_data", ["a.wav", "b.wav", "c.wav"]),
    ],
)
def test_imagebind_normalize_handles_extreme_scales_and_zeros(
    monkeypatch, modality_attr, loader_attr, inputs
):
    from contextlib import nullcontext
    from lancedb.embeddings.imagebind import ImageBindEmbeddings

    class FakeTensor:
        def __init__(self, array):
            self.array = array

        def norm(self, dim=-1, keepdim=False):
            return np.linalg.norm(self.array, axis=dim, keepdims=keepdim)

        def __itruediv__(self, other):
            self.array /= other
            return self

        def cpu(self):
            return self

        def numpy(self):
            return self.array

    raw = np.array(
        [[3e25, 4e25], [3e-25, 4e-25], [0.0, 0.0]],
        dtype=np.float32,
    )
    raw_copy = raw.copy()
    tensor = FakeTensor(raw)

    emb = ImageBindEmbeddings.create(normalize=True)
    emb._ndims = 2
    emb.__dict__["embedding_model"] = lambda batch: {modality_attr: tensor}
    emb.__dict__["_data"] = SimpleNamespace(**{loader_attr: lambda vals, device: vals})
    emb.__dict__["_ModalityType"] = SimpleNamespace(**{modality_attr: modality_attr})

    monkeypatch.setattr(
        "lancedb.embeddings.imagebind.attempt_import_or_raise",
        lambda module, *args: SimpleNamespace(no_grad=nullcontext),
    )

    out = emb.compute_source_embeddings(inputs)
    expected = np.array([[0.6, 0.8], [0.6, 0.8], [0.0, 0.0]], dtype=np.float32)
    for actual, want in zip(out, expected):
        assert actual.dtype == np.float32
        np.testing.assert_allclose(actual, want, rtol=1e-6, atol=1e-6)
    # Normalization must not mutate the tensor returned by the model.
    np.testing.assert_array_equal(tensor.array, raw_copy)
    np.testing.assert_array_equal(raw, raw_copy)

    # Benign float32 underflow during scaling/norm must not raise under errstate.
    underflow_tensor = FakeTensor(np.array([[1.5, 1e-30]], dtype=np.float32))
    emb.__dict__["embedding_model"] = lambda batch, t=underflow_tensor: {
        modality_attr: t
    }
    with np.errstate(under="raise"):
        underflow_out = emb.compute_query_embeddings(inputs[0])
    np.testing.assert_allclose(
        underflow_out, np.array([[1.0, 0.0]], dtype=np.float32), rtol=1e-6, atol=1e-6
    )

    # Non-finite model outputs must still be rejected when normalize=True.
    for bad in (np.inf, -np.inf, np.nan):
        bad_tensor = FakeTensor(np.array([[bad, 1.0]], dtype=np.float32))
        emb.__dict__["embedding_model"] = lambda batch, t=bad_tensor: {modality_attr: t}
        with pytest.raises(ValueError, match="ImageBind.*non-finite"):
            emb.compute_query_embeddings(inputs[0])


def test_transformers_rejects_out_of_range_masked_and_bool(monkeypatch):
    from lancedb.embeddings import transformers as hf_mod

    class _FakeTensor:
        def __init__(self, arr):
            self._arr = arr
            self.shape = arr.shape

        def mean(self, dim=1):
            return self

        def squeeze(self, dim=0):
            return self

        def tolist(self):
            return self._arr.tolist()

    class _FakeEncoding(dict):
        def to(self, device):
            return self

    provider = hf_mod.TransformersEmbeddingFunction.model_construct(device="cpu")
    provider._ndims = 2
    monkeypatch.setattr(
        hf_mod,
        "attempt_import_or_raise",
        lambda _: SimpleNamespace(no_grad=nullcontext),
    )

    for bad_arr in (
        np.array([1e39, 1.0], dtype=np.float64),
        np.array([-1e39, 1.0], dtype=np.float64),
        np.array([True, False], dtype=bool),
        np.ma.array([np.nan, 1.0], mask=[True, False]),
    ):
        model = MagicMock(
            return_value=SimpleNamespace(last_hidden_state=_FakeTensor(bad_arr))
        )
        model.config.hidden_size = 2
        tokenizer = MagicMock(return_value=_FakeEncoding())
        monkeypatch.setattr(provider, "_ensure_backend", lambda: (model, tokenizer))
        with pytest.raises(ValueError, match="out-of-float32-range"):
            provider.compute_source_embeddings(["hello"])

    # Valid float16 still succeeds
    ok_arr = np.array([1.5, -2.5], dtype=np.float16)
    model = MagicMock(
        return_value=SimpleNamespace(last_hidden_state=_FakeTensor(ok_arr))
    )
    model.config.hidden_size = 2
    tokenizer = MagicMock(return_value=_FakeEncoding())
    monkeypatch.setattr(provider, "_ensure_backend", lambda: (model, tokenizer))
    assert provider.compute_source_embeddings(["hello"]) == [[1.5, -2.5]]


@pytest.mark.parametrize("modality", ["text", "image"])
@pytest.mark.parametrize("normalize", [False, True])
def test_openclip_nonfinite_features(monkeypatch, modality, normalize):
    from lancedb.embeddings import open_clip

    class Features(np.ndarray):
        def norm(self, *, dim, keepdim):
            return np.linalg.norm(self, axis=dim, keepdims=keepdim)

        def cpu(self):
            return self

        def numpy(self):
            return np.asarray(self)

    monkeypatch.setattr(
        open_clip,
        "attempt_import_or_raise",
        lambda _: SimpleNamespace(no_grad=nullcontext),
    )
    provider = open_clip.OpenClipEmbeddings.model_construct(normalize=normalize)
    provider._tokenizer = MagicMock()
    provider._model = MagicMock()
    features = np.array([[0.0, 0.0 if normalize else np.inf]]).view(Features)
    provider._model.encode_text.return_value = features
    provider._model.encode_image.return_value = features
    with (
        np.errstate(invalid="ignore"),
        pytest.raises(ValueError, match="OpenCLIP.*non-finite"),
    ):
        if modality == "text":
            provider.generate_text_embeddings("hello")
        else:
            provider._encode_and_normalize_image(MagicMock())


@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_source_embeddings"]
)
def test_imagebind_path_objects(fake_imagebind, method):
    from pathlib import Path

    embed = getattr(fake_imagebind, method)
    np.testing.assert_array_equal(embed(Path("cat.PNG"))[0], [7, 1])
    result = embed([Path("a.wav"), None, "bird", Path("b.jpg")])
    assert result[1] is None
    np.testing.assert_array_equal(
        [result[0], result[2], result[3]], [[5, 2], [4, 0], [5, 1]]
    )


@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_source_embeddings"]
)
def test_imagebind_byte_paths(fake_imagebind, method):
    embed = getattr(fake_imagebind, method)
    model = fake_imagebind.embedding_model

    embed(b"cat.jpg")
    model.assert_called_with({"vision": ["cat.jpg"]})
    embed([b"song.wav"])
    model.assert_called_with({"audio": ["song.wav"]})

    result = embed([b"song.WAV", None, "bird", b"cat.jpg"])
    assert result[1] is None
    np.testing.assert_array_equal(
        [result[0], result[2], result[3]], [[8, 2], [4, 0], [7, 1]]
    )


@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_source_embeddings"]
)
@pytest.mark.parametrize("value", [b"unknown.bin", b"raw\x00.jpg"])
def test_imagebind_rejects_invalid_bytes(fake_imagebind, method, value):
    with pytest.raises(ValueError, match="image or audio path"):
        getattr(fake_imagebind, method)(["bird", value])
    fake_imagebind.embedding_model.assert_not_called()


@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_source_embeddings"]
)
@pytest.mark.parametrize("name", ["cat.webp", "voice.m4a", "cat"])
def test_imagebind_rejects_unsupported_path_objects(fake_imagebind, method, name):
    from pathlib import Path

    embed = getattr(fake_imagebind, method)
    for value in (Path(name), ["bird", Path(name)]):
        with pytest.raises(ValueError, match="image or audio path"):
            embed(value)
    fake_imagebind.embedding_model.assert_not_called()

    # A string with the same name is still text.
    np.testing.assert_array_equal(embed(name)[0], [len(name), 0])


def test_model_copy_update_written_to_metadata(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())
    monkeypatch.setattr(registry, "_allowed_functions", set())

    @register("dim-echo")
    class DimEcho(TextEmbeddingFunction):
        dim: int = 4
        options: Optional[dict] = None

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    base = DimEcho.create(dim=4, options={"tag": "v1"})
    updated_options = {"tag": "v2"}
    wide = base.model_copy(update={"dim": 8, "options": updated_options})
    updated_options["tag"] = "mutated"

    class Doc(LanceModel):
        text: str = wide.SourceField()
        vector: Vector(wide.ndims()) = wide.VectorField()

    schema = Doc.to_arrow_schema()
    restored = registry.parse_functions(schema.metadata)["vector"].function

    assert schema.field("vector").type.list_size == 8
    assert not isinstance(restored, UntrustedEmbeddingFunction)
    assert isinstance(restored, DimEcho)
    assert restored.ndims() == 8
    assert restored.safe_model_dump() == {"dim": 8, "options": {"tag": "v2"}}
    assert base.safe_model_dump() == {"dim": 4, "options": {"tag": "v1"}}


def test_model_copy_keeps_credentials_out_of_metadata(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", registry._variables.copy())
    monkeypatch.setattr(
        registry, "_secret_variables", registry._secret_variables.copy()
    )
    monkeypatch.setattr(registry, "_trusted_configs", set())

    @register("cred-copy-echo")
    class CredCopyEcho(TextEmbeddingFunction):
        dim: int = 4
        api_key: Optional[str] = None
        headers: Optional[dict] = None

        @staticmethod
        def sensitive_keys():
            return ["api_key"]

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    registry.set_var("cred_copy_key", "secret-from-var")
    base = CredCopyEcho.create(api_key="$var:cred_copy_key", dim=4)

    copied = base.model_copy(
        update={
            "api_key": "raw",
            "headers": {"Authorization": "Bearer raw"},
            "dim": 8,
            "unrelated_field": "ignored",
        }
    )
    assert copied.api_key == "raw"
    assert copied.safe_model_dump() == {"api_key": "$var:cred_copy_key", "dim": 8}

    defaulted_nested = base.model_copy(
        update={
            "headers": {"Authorization": "$var:missing_tok:Bearer raw"},
            "dim": 16,
        }
    )
    assert defaulted_nested.safe_model_dump() == {
        "api_key": "$var:cred_copy_key",
        "dim": 16,
    }

    benign_nested = base.model_copy(
        update={"headers": {"X-Request-Source": "ci"}, "dim": 16}
    )
    assert benign_nested.safe_model_dump() == {
        "api_key": "$var:cred_copy_key",
        "headers": {"X-Request-Source": "ci"},
        "dim": 16,
    }


def test_model_copy_updates_sensitive_variable_ref_in_metadata(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", registry._variables.copy())
    monkeypatch.setattr(
        registry, "_secret_variables", registry._secret_variables.copy()
    )
    monkeypatch.setattr(registry, "_trusted_configs", set())

    @register("cred-rotate-echo")
    class CredRotateEcho(TextEmbeddingFunction):
        dim: int = 4
        api_key: Optional[str] = None

        @staticmethod
        def sensitive_keys():
            return ["api_key"]

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    registry.set_var("cred_rotate_key_1", "secret-one")
    registry.set_var("cred_rotate_key_2", "secret-two")
    base = CredRotateEcho.create(api_key="$var:cred_rotate_key_1", dim=4)

    rotated = base.model_copy(update={"api_key": "$var:cred_rotate_key_2"})
    assert rotated.api_key == "secret-two"
    assert rotated.safe_model_dump() == {"api_key": "$var:cred_rotate_key_2", "dim": 4}
    assert base.api_key == "secret-one"
    assert base.safe_model_dump() == {"api_key": "$var:cred_rotate_key_1", "dim": 4}

    defaulted = base.model_copy(update={"api_key": "$var:missing_rotate_key:fallback"})
    assert defaulted.api_key == "fallback"
    assert defaulted.safe_model_dump() == {
        "api_key": "$var:cred_rotate_key_1",
        "dim": 4,
    }

    class Doc(LanceModel):
        text: str = rotated.SourceField()
        vector: Vector(rotated.ndims()) = rotated.VectorField()

    schema = Doc.to_arrow_schema()
    restored = registry.parse_functions(schema.metadata)["vector"].function
    assert not isinstance(restored, UntrustedEmbeddingFunction)
    assert restored.api_key == "secret-two"
    assert restored.safe_model_dump() == {
        "api_key": "$var:cred_rotate_key_2",
        "dim": 4,
    }

    # Non-string values on a sensitive field stay skipped.
    none_copy = base.model_copy(update={"api_key": None})
    assert none_copy.api_key is None
    assert none_copy.safe_model_dump() == {
        "api_key": "$var:cred_rotate_key_1",
        "dim": 4,
    }


def test_model_copy_resolves_endpoint_variable_for_trust(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", registry._variables.copy())
    monkeypatch.setattr(
        registry, "_secret_variables", registry._secret_variables.copy()
    )
    monkeypatch.setattr(registry, "_trusted_configs", set())
    monkeypatch.setattr(registry, "_allowed_functions", set())
    monkeypatch.setattr(registry, "_allowed_endpoints", set(), raising=False)

    @register("endpoint-copy-echo")
    class EndpointCopyEcho(TextEmbeddingFunction):
        dim: int = 4
        url: Optional[str] = None

        def endpoints(self):
            return [self.url] if self.url else []

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    registry.set_var("host_two", "https://two.example.com", secret=False)
    base = EndpointCopyEcho.create(url="https://one.example.com", dim=4)
    copied = base.model_copy(update={"url": "$var:host_two"})

    assert copied.url == "https://two.example.com"
    assert copied.safe_model_dump()["url"] == "$var:host_two"

    class Doc(LanceModel):
        text: str = copied.SourceField()
        vector: Vector(copied.ndims()) = copied.VectorField()

    schema = Doc.to_arrow_schema()
    restored = registry.parse_functions(schema.metadata)["vector"].function
    assert not isinstance(restored, UntrustedEmbeddingFunction)
    assert restored.url == "https://two.example.com"


def test_model_copy_preserves_safe_nested_values_when_stripping_credentials(
    monkeypatch,
):
    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())

    @register("nested-safe-copy-echo")
    class NestedSafeCopyEcho(TextEmbeddingFunction):
        dim: int = 4
        settings: Optional[dict] = None

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    base = NestedSafeCopyEcho.create(dim=4)
    copied = base.model_copy(
        update={"settings": {"tag": "new", "Authorization": "Bearer raw"}}
    )
    assert copied.settings == {"tag": "new", "Authorization": "Bearer raw"}
    assert copied.safe_model_dump()["settings"] == {"tag": "new"}

    only_secret = base.model_copy(
        update={"settings": {"Authorization": "Bearer raw"}, "dim": 8}
    )
    assert only_secret.safe_model_dump() == {"dim": 8}


def test_model_copy_aliased_field_with_extra_forbid(monkeypatch):
    from pydantic import ConfigDict, Field

    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())

    @register("alias-copy-echo")
    class AliasFunction(TextEmbeddingFunction):
        model_config = ConfigDict(extra="forbid", populate_by_name=False)
        dim: int = Field(4, alias="dimensions")

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    copied = AliasFunction.create(dimensions=4).model_copy(update={"dim": 8})
    assert copied.safe_model_dump() == {"dimensions": 8}

    class Doc(LanceModel):
        text: str = copied.SourceField()
        vector: Vector(copied.ndims()) = copied.VectorField()

    schema = Doc.to_arrow_schema()
    restored = registry.parse_functions(schema.metadata)["vector"].function
    assert not isinstance(restored, UntrustedEmbeddingFunction)
    assert restored.ndims() == 8


def test_model_copy_without_update_keeps_metadata(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())

    @register("copy-no-update-echo")
    class CopyNoUpdateEcho(TextEmbeddingFunction):
        dim: int = 4
        options: Optional[dict] = None

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    base = CopyNoUpdateEcho.create(dim=4, options={"tag": "v1"})
    shallow = base.model_copy()
    deep = base.model_copy(deep=True)

    assert shallow.safe_model_dump() == base.safe_model_dump()
    assert deep.safe_model_dump() == base.safe_model_dump()
    assert shallow.safe_model_dump()["options"] is not base.safe_model_dump()["options"]
    assert deep.safe_model_dump()["options"] is not base.safe_model_dump()["options"]


def test_nvidia_copy_dim_round_trips(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())

    nv = registry.get("nvidia").create()
    assert nv.ndims() == 2048
    small = nv.model_copy(update={"dim": 512})
    assert small.ndims() == 512

    class Doc(LanceModel):
        text: str = small.SourceField()
        vector: Vector(small.ndims()) = small.VectorField()

    schema = Doc.to_arrow_schema()
    restored = registry.parse_functions(schema.metadata)["vector"].function

    assert schema.field("vector").type.list_size == 512
    assert restored.ndims() == 512
    assert small.safe_model_dump() == {"dim": 512}
    assert nv.safe_model_dump() == {}


def test_untrusted_model_copy_does_not_bypass_trust(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())
    monkeypatch.setattr(registry, "_allowed_functions", set())
    monkeypatch.setattr(registry, "_allowed_endpoints", set())
    monkeypatch.setattr(registry, "_allowed_remote_code", set())

    @register("untrusted-copy-echo")
    class UntrustedCopyEcho(TextEmbeddingFunction):
        dim: int = 4

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    metadata = {
        b"embedding_functions": json.dumps(
            [
                {
                    "name": "untrusted-copy-echo",
                    "model": {"dim": 8},
                    "source_column": "text",
                    "vector_column": "vector",
                }
            ]
        ).encode()
    }
    untrusted = registry.parse_functions(metadata)["vector"].function
    assert isinstance(untrusted, UntrustedEmbeddingFunction)

    for copied in (
        untrusted.model_copy(),
        untrusted.model_copy(deep=True),
        untrusted.model_copy(
            update={"max_retries": 1, "dim": 16, "function_name": "other"}
        ),
    ):
        assert isinstance(copied, UntrustedEmbeddingFunction)
        assert copied.safe_model_dump() == {"dim": 8}
        with pytest.raises(UntrustedEmbeddingConfigError):
            copied.ndims()
        with pytest.raises(UntrustedEmbeddingConfigError):
            copied.compute_query_embeddings("hello")

    assert registry._trusted_configs == set()
    again = registry.parse_functions(metadata)["vector"].function
    assert isinstance(again, UntrustedEmbeddingFunction)


def test_model_copy_credential_only_nested_update_removes_stale_metadata(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())

    @register("cred-only-nested-copy")
    class CredOnlyNestedCopy(TextEmbeddingFunction):
        default_headers: Optional[dict[str, str]] = None

        def ndims(self):
            return 4

        def generate_embeddings(self, texts):
            return [[1.0] * 4 for _ in texts]

    base = CredOnlyNestedCopy.create(default_headers={"X-Request-Source": "old"})
    copied = base.model_copy(
        update={"default_headers": {"Authorization": "Bearer raw"}}
    )

    assert base.safe_model_dump() == {"default_headers": {"X-Request-Source": "old"}}
    assert copied.default_headers == {"Authorization": "Bearer raw"}
    assert "default_headers" not in copied.safe_model_dump()

    class Doc(LanceModel):
        text: str = copied.SourceField()
        vector: Vector(4) = copied.VectorField()

    restored = registry.parse_functions(Doc.to_arrow_schema().metadata)[
        "vector"
    ].function
    assert not isinstance(restored, UntrustedEmbeddingFunction)
    assert restored.default_headers is None


def test_model_copy_alias_choices_with_extra_forbid(monkeypatch):
    from pydantic import AliasChoices, ConfigDict, Field

    registry = get_registry()
    monkeypatch.setattr(registry, "_trusted_configs", set())

    @register("alias-choices-copy")
    class AliasChoicesCopy(TextEmbeddingFunction):
        model_config = ConfigDict(extra="forbid")
        dim: int = Field(4, validation_alias=AliasChoices("dimensions", "width"))

        def ndims(self):
            return self.dim

        def generate_embeddings(self, texts):
            return [[1.0] * self.dim for _ in texts]

    copied = AliasChoicesCopy.create(dimensions=4).model_copy(update={"dim": 8})
    assert copied.safe_model_dump() == {"dimensions": 8}

    metadata = registry.get_table_metadata(
        [
            EmbeddingFunctionConfig(
                function=copied, source_column="text", vector_column="vector"
            )
        ]
    )
    restored = registry.parse_functions(metadata)["vector"].function
    assert not isinstance(restored, UntrustedEmbeddingFunction)
    assert restored.ndims() == 8


def test_model_copy_update_evicts_cached_properties(monkeypatch):
    from functools import cached_property

    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", dict(registry._variables))
    monkeypatch.setattr(registry, "_secret_variables", set(registry._secret_variables))

    builds = []

    @register("cached-prop-copy")
    class CachedPropCopy(TextEmbeddingFunction):
        endpoint: str = "https://old.example"

        @cached_property
        def _client(self):
            client = {"endpoint": self.endpoint}
            builds.append(client)
            return client

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            return [[1.0, 0.0] for _ in texts]

    base = CachedPropCopy.create()
    original_client = base._client
    assert original_client == {"endpoint": "https://old.example"}

    # model_copy(update=...) must rebuild cached_property on the copy while
    # leaving the original instance's cached client intact.
    updated = base.model_copy(update={"endpoint": "https://new.example"})
    assert base._client is original_client
    assert updated._client is not original_client
    assert updated._client == {"endpoint": "https://new.example"}

    # Execution-only updates preserve the cached client without rebuilding.
    tuned = base.model_copy(
        update={"batch_size": 4, "max_retries": 2, "max_concurrency": 2}
    )
    assert tuned._client is original_client

    # Real provider regression: JinaEmbeddings._session must pick up updated api_key.
    registry.set_var("jina_copy_k1", "secret-1", secret=True)
    registry.set_var("jina_copy_k2", "secret-2", secret=True)
    jina = registry.get("jina").create(api_key="$var:jina_copy_k1")
    first_session = jina._session
    assert first_session.headers["Authorization"] == "Bearer secret-1"

    jina_updated = jina.model_copy(update={"api_key": "$var:jina_copy_k2"})
    assert jina._session is first_session
    assert jina_updated._session is not first_session
    assert jina_updated._session.headers["Authorization"] == "Bearer secret-2"


@pytest.mark.parametrize(
    ("module_path", "class_name", "kwargs", "cache_attr"),
    [
        ("lancedb.embeddings.jinaai", "JinaEmbeddings", {}, "_session"),
        ("lancedb.embeddings.gemini_text", "GeminiText", {}, "client"),
        ("lancedb.embeddings.gemini_text", "GeminiMultimodal", {}, "client"),
        ("lancedb.embeddings.nvidia", "NvidiaEmbeddings", {}, "_client"),
        ("lancedb.embeddings.watsonx", "WatsonxEmbeddings", {}, "_watsonx_client"),
        ("lancedb.embeddings.oci_genai", "OCIGenAIEmbeddings", {}, "_client"),
        ("lancedb.embeddings.imagebind", "ImageBindEmbeddings", {}, "embedding_model"),
        ("lancedb.embeddings.bedrock", "BedRockText", {}, "client"),
        ("lancedb.embeddings.bedrock", "BedrockImage", {}, "client"),
    ],
)
def test_embedding_cached_property_deep_copy_and_pickle(
    module_path, class_name, kwargs, cache_attr
):
    import copy
    import importlib
    import threading

    class _LockedClient:
        def __init__(self):
            self.lock = threading.RLock()

    cls = getattr(importlib.import_module(module_path), class_name)
    provider = cls(**kwargs)
    locked = _LockedClient()
    provider.__dict__[cache_attr] = locked

    # Deep model_copy (with and without updates) must strip cached properties
    # before copying so unpicklable thread locks do not crash, without mutating
    # the source instance.
    deep_copied = provider.model_copy(deep=True)
    assert cache_attr not in deep_copied.__dict__
    assert provider.__dict__[cache_attr] is locked

    deep_updated = provider.model_copy(update={"batch_size": 2}, deep=True)
    assert cache_attr not in deep_updated.__dict__
    assert deep_updated.batch_size == 2
    assert provider.__dict__[cache_attr] is locked

    # copy.deepcopy must strip cached properties and preserve DAG memo identity.
    pair = copy.deepcopy([provider, provider])
    assert pair[0] is pair[1]
    assert cache_attr not in pair[0].__dict__
    assert provider.__dict__[cache_attr] is locked

    # pickle must omit cached properties without mutating the source instance.
    restored = pickle.loads(pickle.dumps(provider))
    assert cache_attr not in restored.__dict__
    assert provider.__dict__[cache_attr] is locked


@pytest.mark.parametrize("dtype", [bool, complex, str])
def test_imagebind_real_vectors(fake_imagebind, monkeypatch, dtype):
    monkeypatch.setattr(
        type(fake_imagebind),
        "generate_audio_embeddings",
        lambda self, inputs: np.ones(2, dtype=dtype),
    )
    with pytest.raises(ValueError, match="ImageBind.*non-numeric.*audio"):
        fake_imagebind.compute_source_embeddings(["a.wav"])


def test_siglip_concurrent_cold_init_and_mutation_during_load(monkeypatch):
    import copy
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import nullcontext
    from lancedb.embeddings import siglip

    loaded_models = []
    entered = threading.Event()
    proceed = threading.Event()

    def make_model(name):
        m = MagicMock()
        m.loaded_name = name
        m.get_text_features = MagicMock(return_value=MagicMock())
        return m

    transformers = SimpleNamespace(
        AutoProcessor=SimpleNamespace(
            from_pretrained=lambda name: MagicMock(
                return_value=MagicMock(
                    to=MagicMock(return_value={}),
                    __getitem__=lambda _self, k: MagicMock(),
                )
            )
        ),
        SiglipModel=SimpleNamespace(
            from_pretrained=lambda name: (
                (entered.set(), proceed.wait(timeout=5))
                if name == "slow-model"
                else None,
                loaded_models.append(name),
                make_model(name),
            )[-1]
        ),
    )
    torch = SimpleNamespace(no_grad=nullcontext)
    modules = {"transformers": transformers, "torch": torch}
    monkeypatch.setattr(
        siglip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    monkeypatch.setattr(siglip.SigLipEmbeddings, "_to_pil", lambda self, x: x)
    monkeypatch.setattr(
        siglip.SigLipEmbeddings,
        "_feature_vector",
        lambda self, *_: np.array([1.0, 0.0]),
    )
    monkeypatch.setattr(
        siglip.SigLipEmbeddings,
        "_encode_and_normalize_image",
        lambda self, *_: np.array([1.0, 0.0]),
    )

    with pytest.warns(DeprecationWarning):
        source = (
            get_registry()
            .get("siglip")
            .create(batch_size=1, max_concurrency=4, max_retries=0)
        )
    cold = copy.deepcopy(source)
    loaded_models.clear()
    assert len(cold.compute_source_embeddings_with_retry([b"a"] * 4)) == 4
    assert len(loaded_models) == 1

    # Mutation during load must not publish the older model.
    cold.model_name = "slow-model"
    assigned = threading.Event()

    def mutate():
        cold.model_name = "fast-model"
        assigned.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(cold.generate_text_embeddings, "hello")
        assert entered.wait(timeout=5)
        assignment = pool.submit(mutate)
        assert assigned.wait(timeout=5)
        proceed.set()
        future.result(timeout=5)
        assignment.result(timeout=5)

    assert cold._model.loaded_name == "fast-model"


def test_open_clip_copy_pickle_and_in_place_mutation(monkeypatch):
    import copy
    import threading
    from contextlib import nullcontext
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from lancedb.embeddings import get_registry, open_clip

    lock = threading.Lock()
    load_calls = []

    class _Vector(np.ndarray):
        def to(self, device=None):
            return self

        def cpu(self):
            return self

        def numpy(self):
            return np.asarray(self)

    def create_model_and_transforms(name, *, pretrained):
        load_calls.append((name, pretrained))
        width = 2 if name == "first-model" else 4
        model = MagicMock(name=f"model:{name}")
        model._unpickleable = lock
        model.encode_text.return_value = np.ones((1, width), dtype=np.float32).view(
            _Vector
        )
        preprocess = MagicMock(name=f"preprocess:{name}")
        preprocess._unpickleable = lock
        return model, None, preprocess

    def get_tokenizer(name):
        tok = MagicMock(name=f"tok:{name}")
        tok.side_effect = lambda text: np.ones((1, 2), dtype=np.float32).view(_Vector)
        tok._unpickleable = lock
        return tok

    modules = {
        "open_clip": SimpleNamespace(
            create_model_and_transforms=create_model_and_transforms,
            get_tokenizer=get_tokenizer,
        ),
        "torch": SimpleNamespace(no_grad=nullcontext),
    }
    monkeypatch.setattr(
        open_clip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )

    provider = (
        get_registry()
        .get("open-clip")
        .create(name="first-model", pretrained="ckpt1", device="cpu", normalize=False)
    )
    assert provider.ndims() == 2
    assert load_calls == [("first-model", "ckpt1")]

    deep_copied = copy.deepcopy(provider)
    model_deep_copied = provider.model_copy(deep=True)
    unpickled = pickle.loads(pickle.dumps(provider))
    assert load_calls == [("first-model", "ckpt1")]

    for clone in (deep_copied, model_deep_copied, unpickled):
        assert clone.compute_query_embeddings("hello")[0].shape == (2,)
    assert len(load_calls) == 4

    provider.batch_size = 16
    assert len(load_calls) == 4
    provider.name = "second-model"
    assert provider.ndims() == 4
    assert load_calls[-1] == ("second-model", "ckpt1")
    assert provider.safe_model_dump()["name"] == "second-model"


def test_open_clip_atomic_retry_and_concurrent_mutation(monkeypatch):
    import copy
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import nullcontext
    from lancedb.embeddings import open_clip

    entered = threading.Event()
    proceed = threading.Event()

    def create_model_and_transforms(name, pretrained=None):
        if pretrained == "slow-ckpt":
            entered.set()
            assert proceed.wait(timeout=5)
        model = MagicMock()
        model.loaded_pretrained = pretrained
        model.encode_text.return_value.cpu.return_value.numpy.return_value = np.ones(
            (1, 2)
        )
        return model, None, MagicMock()

    backend = SimpleNamespace(
        create_model_and_transforms=create_model_and_transforms,
        get_tokenizer=MagicMock(return_value=MagicMock()),
    )
    modules = {"open_clip": backend, "torch": SimpleNamespace(no_grad=nullcontext)}
    monkeypatch.setattr(
        open_clip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )
    copied = copy.deepcopy(open_clip.OpenClipEmbeddings.create(normalize=False))
    backend.get_tokenizer.side_effect = [
        OSError("temporary fetch failure"),
        MagicMock(),
        MagicMock(),
        MagicMock(),
    ]
    with pytest.raises(OSError, match="temporary fetch failure"):
        copied.compute_query_embeddings("hello")
    assert copied.compute_query_embeddings("retry")[0].shape == (2,)

    # Mutation during load must not publish stale checkpoint.
    copied.pretrained = "slow-ckpt"
    assigned = threading.Event()

    def mutate():
        copied.pretrained = "fast-ckpt"
        assigned.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(copied.compute_query_embeddings, "hello")
        assert entered.wait(timeout=5)
        assignment = pool.submit(mutate)
        assert assigned.wait(timeout=5)
        proceed.set()
        future.result(timeout=5)
        assignment.result(timeout=5)

    assert copied._model.loaded_pretrained == "fast-ckpt"


def test_open_clip_does_not_mix_checkpoint_components_or_stale_ndims(monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import nullcontext
    from PIL import Image
    from lancedb.embeddings import open_clip

    entered = threading.Event()
    proceed = threading.Event()
    pixels = {key: MagicMock() for key in ("A", "B")}
    for tensor in pixels.values():
        tensor.unsqueeze.return_value = tensor
        tensor.to.return_value = tensor

    def load_components(name, *, pretrained):
        model = MagicMock()

        def encode_image(tensor):
            result = MagicMock()
            value = 1 if tensor is pixels[pretrained] else -1
            result.cpu.return_value.numpy.return_value = np.full((1, 2), value)
            return result

        model.encode_image.side_effect = encode_image

        def encode_text(tokens):
            if name == "probe-A":
                entered.set()
                assert proceed.wait(5)
            result = MagicMock()
            result.cpu.return_value.numpy.return_value = np.ones(
                (1, 2 if name == "probe-A" else 3)
            )
            return result

        model.encode_text.side_effect = encode_text

        def preprocess(_image):
            if pretrained == "A" and not entered.is_set():
                entered.set()
                assert proceed.wait(5)
            return pixels[pretrained]

        return model, None, preprocess

    modules = {
        "open_clip": SimpleNamespace(
            create_model_and_transforms=load_components,
            get_tokenizer=lambda _: MagicMock(),
        ),
        "torch": SimpleNamespace(no_grad=nullcontext),
        "PIL.Image": Image,
    }
    monkeypatch.setattr(
        open_clip, "attempt_import_or_raise", lambda name, *_: modules[name]
    )

    provider = open_clip.OpenClipEmbeddings.create(pretrained="A", normalize=False)
    image = Image.new("RGB", (2, 2))
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(provider.compute_query_embeddings, image)
        assert entered.wait(5)
        try:
            provider.pretrained = "B"
            np.testing.assert_array_equal(
                provider.compute_query_embeddings(image)[0], [1, 1]
            )
        finally:
            proceed.set()
        np.testing.assert_array_equal(first.result(5)[0], [1, 1])

    entered.clear()
    proceed.clear()
    probe_provider = open_clip.OpenClipEmbeddings.create(
        name="probe-A", normalize=False
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        old_probe = pool.submit(probe_provider.ndims)
        assert entered.wait(5)
        try:
            probe_provider.name = "probe-B"
            assert probe_provider.ndims() == 3
        finally:
            proceed.set()
        old_probe.result(5)
    assert probe_provider.ndims() == 3


def test_imagebind_live_device(fake_imagebind, monkeypatch):
    loads = []

    def load(provider):
        loads.append(provider.device)
        return object()

    monkeypatch.setattr(type(fake_imagebind), "get_embedding_model", load)
    first = fake_imagebind.embedding_model
    fake_imagebind.device = "cpu"
    fake_imagebind.normalize = True
    assert fake_imagebind.embedding_model is first
    fake_imagebind.device = "cuda"
    second = fake_imagebind.embedding_model
    assert second is not first
    assert fake_imagebind.embedding_model is second
    assert loads == ["cpu", "cuda"]


def test_imagebind_device_change_at_unlock(fake_imagebind, monkeypatch):
    from contextlib import contextmanager

    @contextmanager
    def switch_at_unlock():
        yield
        # Simulate a waiting setter running immediately after the load lock exits.
        fake_imagebind.__dict__.pop("_model_lock")
        fake_imagebind.device = "cuda"

    monkeypatch.setattr(
        type(fake_imagebind), "get_embedding_model", lambda self: self.device
    )
    fake_imagebind.__dict__["_model_lock"] = switch_at_unlock()
    assert fake_imagebind.embedding_model == "cpu"
    assert fake_imagebind.embedding_model == "cuda"


@pytest.mark.parametrize("field", ["max_retries", "batch_size", "max_concurrency"])
@pytest.mark.parametrize("bad_value", [True, False, np.bool_(True), np.bool_(False)])
@pytest.mark.parametrize("provider_name", ["openai", "martllm", "ollama", "jina"])
def test_embedding_execution_config_rejects_bool(provider_name, field, bad_value):
    cls = get_registry().get(provider_name)
    with pytest.raises(ValueError, match=f"{field} must be an integer, not bool"):
        cls.create(**{field: bad_value})
    with pytest.raises(ValueError, match=f"{field} must be an integer, not bool"):
        cls(**{field: bad_value})
    instance = cls.create()
    with pytest.raises(ValueError, match=f"{field} must be an integer, not bool"):
        instance.model_copy(update={field: bad_value})


def test_legacy_metadata_bool_execution_config_remains_readable(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(
        registry, "_allowed_functions", set(registry._allowed_functions)
    )
    registry.allow_function("martllm")
    metadata = {
        "embedding_functions": (
            b'[{"name":"martllm","model":{"max_retries":false,"batch_size":true,'
            b'"max_concurrency":true},"source_column":"text","vector_column":"vector"}]'
        )
    }
    parsed = registry.parse_functions(metadata)["vector"].function
    assert parsed.max_retries == 0
    assert type(parsed.max_retries) is int
    assert parsed.batch_size == 1
    assert type(parsed.batch_size) is int
    assert parsed.max_concurrency == 1
    assert type(parsed.max_concurrency) is int

    # Non-bool updates on the restored function continue to work, while bool
    # updates are rejected before reaching metadata.
    updated = parsed.model_copy(update={"batch_size": 16})
    assert updated.batch_size == 16
    with pytest.raises(ValueError, match="max_retries must be an integer, not bool"):
        parsed.model_copy(update={"max_retries": False})


def test_embedding_execution_helpers_reject_bool():
    from lancedb.embeddings.base import _slice_bounds
    from lancedb.embeddings.utils import retry_with_exponential_backoff

    for bad_value in (True, False, np.bool_(True), np.bool_(False)):
        with pytest.raises(ValueError, match="batch_size must be an integer, not bool"):
            _slice_bounds(["a", "b"], batch_size=bad_value)
        with pytest.raises(ValueError, match="batch_size must be an integer, not bool"):
            _slice_bounds("single", batch_size=bad_value)
        with pytest.raises(
            ValueError, match="max_retries must be an integer, not bool"
        ):
            retry_with_exponential_backoff(lambda: None, max_retries=bad_value)

    # Valid integer values continue to work on both base and overridden batch_size.
    fn = (
        get_registry()
        .get("openai")
        .create(max_retries=0, batch_size=2, max_concurrency=2)
    )
    assert (fn.max_retries, fn.batch_size, fn.max_concurrency) == (0, 2, 2)
    assert _slice_bounds(["a", "b", "c"], batch_size=2) == [(0, 2), (2, 3)]
