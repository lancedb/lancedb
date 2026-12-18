# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""A table's cached embedding functions must follow later trust approvals."""

import json
from typing import Optional

import lancedb
import pyarrow as pa
import pytest
from lancedb.embeddings import (
    EmbeddingFunctionConfig,
    TextEmbeddingFunction,
    UntrustedEmbeddingConfigError,
    get_registry,
)
from lancedb.embeddings.registry import EmbeddingFunctionRegistry


@pytest.fixture
def variable_cache_registry(tmp_path, monkeypatch):
    registry = EmbeddingFunctionRegistry()
    monkeypatch.setattr("lancedb.embeddings.registry.__REGISTRY__", registry)

    @registry.register("cache-variable-stub")
    class VariableStub(TextEmbeddingFunction):
        marker: Optional[str] = None
        markers: Optional[list[str]] = None
        options: Optional[dict[str, str]] = None

        def ndims(self):
            return 2

        def generate_embeddings(self, texts):
            marker = self.marker
            if self.markers:
                marker = self.markers[0]
            if self.options:
                marker = self.options["marker"]
            vector = [1.0, 0.0] if marker == "first" else [0.0, 1.0]
            return [vector for _ in texts]

    def make_table(functions):
        metadata = registry.get_table_metadata(
            [
                EmbeddingFunctionConfig(
                    source_column="text", vector_column=column, function=function
                )
                for column, function in functions.items()
            ]
        )
        schema = pa.schema(
            [pa.field("id", pa.int64()), pa.field("text", pa.string())]
            + [pa.field(column, pa.list_(pa.float32(), 2)) for column in functions],
            metadata=metadata,
        )
        return lancedb.connect(tmp_path).create_table(
            "t",
            schema=schema,
            data=[
                {"id": i, "text": "query", **dict.fromkeys(functions, vector)}
                for i, vector in enumerate(([1.0, 0.0], [0.0, 1.0]))
            ],
        )

    return registry, VariableStub, make_table


@pytest.mark.parametrize(
    "settings,initially_set",
    [
        ({"marker": "$var:cache_marker"}, True),
        ({"markers": ["$var:cache_marker"]}, True),
        ({"options": {"marker": "$var:cache_marker"}}, True),
        ({"marker": "$var:cache_marker:first"}, False),
    ],
)
def test_cached_embeddings_follow_variable_updates(
    variable_cache_registry, settings, initially_set
):
    registry, Stub, make_table = variable_cache_registry
    if initially_set:
        registry.set_var("cache_marker", "first", secret=False)
    table = make_table({"vector": Stub.create(**settings)})
    previous = table.embedding_functions["vector"].function
    assert table.search("query").limit(1).to_list()[0]["id"] == 0

    if initially_set:
        registry.set_var("cache_marker", "first", secret=False)
        assert table.embedding_functions["vector"].function is previous
    registry.set_var("unrelated", "value", secret=False)
    assert table.embedding_functions["vector"].function is previous

    for value, expected_id in [("second", 1), ("first", 0)]:
        registry.set_var("cache_marker", value, secret=False)
        current = table.embedding_functions["vector"].function
        assert current is not previous
        assert table.search("query").limit(1).to_list()[0]["id"] == expected_id
        assert table.embedding_functions["vector"].function is current
        previous = current


def test_variable_update_keeps_other_cached_models(variable_cache_registry):
    registry, Stub, make_table = variable_cache_registry
    registry.set_var("cache_marker", "first", secret=False)
    table = make_table(
        {
            "dynamic": Stub.create(marker="$var:cache_marker"),
            "fixed": Stub.create(marker="first"),
        }
    )
    original = table.embedding_functions
    registry.set_var("cache_marker", "second", secret=False)
    updated = table.embedding_functions
    assert updated["dynamic"].function.marker == "second"
    assert updated["dynamic"].function is not original["dynamic"].function
    assert updated["fixed"].function is original["fixed"].function


def test_cached_variables_follow_registry_reset(variable_cache_registry):
    registry, Stub, make_table = variable_cache_registry
    registry.set_var("cache_marker", "first", secret=False)
    table = make_table({"vector": Stub.create(marker="$var:cache_marker")})
    assert table.search("query").limit(1).to_list()[0]["id"] == 0
    registry.reset()
    registry.register("cache-variable-stub")(Stub)
    registry.allow_function("cache-variable-stub")
    registry.set_var("cache_marker", "second", secret=False)
    assert table.search("query").limit(1).to_list()[0]["id"] == 1


def test_cached_variables_follow_secret_classification(variable_cache_registry):
    registry, Stub, make_table = variable_cache_registry
    registry.set_var("cache_marker", "first", secret=False)
    table = make_table({"vector": Stub.create(marker="$var:cache_marker")})
    assert table.embedding_functions["vector"].function.marker == "first"
    registry.set_var("cache_marker", "first", secret=True)
    with pytest.raises(ValueError, match="Variable 'cache_marker' not found"):
        table.embedding_functions


def test_variable_update_preserves_stored_registry_alias(variable_cache_registry):
    registry, Stub, make_table = variable_cache_registry
    registry.set_var("cache_marker", "first", secret=False)
    table = make_table({"vector": Stub.create(marker="$var:cache_marker")})
    assert table.search("query").limit(1).to_list()[0]["id"] == 0
    registry.register("another-alias")(Stub)
    registry.set_var("cache_marker", "second", secret=False)
    assert table.search("query").limit(1).to_list()[0]["id"] == 1


def test_blocked_column_does_not_rebuild_approved_function(tmp_path, monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", dict(registry._functions))
    monkeypatch.setattr(registry, "_safe_to_restore", set(registry._safe_to_restore))
    monkeypatch.setattr(registry, "_allowed_endpoints", set())
    endpoint = "https://gateway.example.test/v1"
    created = []

    @registry.register("counting-stub", safe_to_restore=True)
    class CountingStub(TextEmbeddingFunction):
        url: Optional[str] = None

        def model_post_init(self, context):
            created.append(self.url)

        def ndims(self):
            return 2

        def endpoints(self):
            return [self.url] if self.url else []

        def generate_embeddings(self, texts):
            return [[1.0, 2.0] for _ in texts]

    columns = {"approved": {}, "blocked": {"url": endpoint}}
    entries = [
        {
            "name": "counting-stub",
            "model": model,
            "source_column": "text",
            "vector_column": column,
        }
        for column, model in columns.items()
    ]
    vector = pa.list_(pa.float32(), 2)
    schema = pa.schema(
        [pa.field("text", pa.string())] + [pa.field(c, vector) for c in columns],
        metadata={b"embedding_functions": json.dumps(entries).encode()},
    )
    tbl = lancedb.connect(tmp_path).create_table("t", schema=schema)
    tbl.add([{"text": "hi", "approved": [1.0, 2.0], "blocked": [1.0, 2.0]}])

    def search(column):
        return tbl.search("hi", vector_column_name=column).limit(1).to_list()

    search("approved")
    search("approved")
    assert created == [None]
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_endpoint"):
        search("blocked")

    registry.allow_endpoint(endpoint)

    assert search("blocked")[0]["text"] == "hi"
    search("blocked")
    search("approved")
    assert created == [None, endpoint]
