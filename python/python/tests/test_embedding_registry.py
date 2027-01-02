# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json

import lancedb
import pyarrow as pa
import pytest
from lancedb.embeddings.base import TextEmbeddingFunction
from lancedb.embeddings.registry import EmbeddingFunctionRegistry, get_registry
from lancedb.pydantic import LanceModel, Vector


class FirstEmbedding(TextEmbeddingFunction):
    def ndims(self):
        return 2

    def generate_embeddings(self, texts):
        return [[1.0, 0.0] if text == "alpha" else [0.0, 1.0] for text in texts]


class SecondEmbedding(FirstEmbedding):
    def generate_embeddings(self, texts):
        return [[0.0, 1.0] if text == "alpha" else [1.0, 0.0] for text in texts]


@pytest.mark.parametrize(
    "first_alias,second_alias,second_class",
    [
        ("shared", "shared", SecondEmbedding),
        (None, "FirstEmbedding", SecondEmbedding),
        ("SecondEmbedding", None, SecondEmbedding),
        (None, None, FirstEmbedding),
        ("", "", FirstEmbedding),
    ],
)
def test_duplicate_registration_preserves_original(
    first_alias, second_alias, second_class
):
    registry = EmbeddingFunctionRegistry()
    registry.register(first_alias)(FirstEmbedding)
    key = first_alias or "FirstEmbedding"
    original_alias = FirstEmbedding.__embedding_function_registry_alias__
    second_attributes = dict(second_class.__dict__)
    with pytest.raises(KeyError, match=f"{key} was already registered"):
        registry.register(second_alias)(second_class)
    assert registry.get(key) is FirstEmbedding
    assert FirstEmbedding.__embedding_function_registry_alias__ == original_alias
    assert dict(second_class.__dict__) == second_attributes


def test_class_name_does_not_collide_with_distinct_alias():
    registry = EmbeddingFunctionRegistry()
    registry.register()(FirstEmbedding)
    same_name = type("FirstEmbedding", (SecondEmbedding,), {})
    registry.register("separate")(same_name)
    assert registry.get("FirstEmbedding") is FirstEmbedding
    assert registry.get("separate") is same_name


def test_same_class_explicit_alias_registration_is_idempotent():
    registry = EmbeddingFunctionRegistry()
    assert registry.register("shared")(FirstEmbedding) is FirstEmbedding
    attributes = dict(FirstEmbedding.__dict__)
    assert registry.register("shared")(FirstEmbedding) is FirstEmbedding
    assert registry.get("shared") is FirstEmbedding
    assert dict(FirstEmbedding.__dict__) == attributes


def test_alias_collision_does_not_change_persisted_table(tmp_path, monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())
    alias = "test-alias-collision-persisted-table"
    registry.register(alias)(FirstEmbedding)
    function = FirstEmbedding.create(max_retries=0)

    class Row(LanceModel):
        text: str = function.SourceField()
        vector: Vector(2) = function.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "rows", schema=Row, data=[{"text": "alpha"}, {"text": "beta"}]
    )
    assert table.search("alpha").limit(1).to_list()[0]["text"] == "alpha"
    assert registry.register(alias)(FirstEmbedding) is FirstEmbedding
    with pytest.raises(KeyError, match=f"{alias} was already registered"):
        registry.register(alias)(SecondEmbedding)
    reopened = lancedb.connect(tmp_path).open_table("rows")
    assert isinstance(reopened.embedding_functions["vector"].function, FirstEmbedding)
    assert reopened.search("alpha").limit(1).to_list()[0]["text"] == "alpha"


def test_unregistered_subclass_is_not_restored_as_its_parent(tmp_path, monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())

    class Parent(FirstEmbedding):
        pass

    class Child(Parent):
        def generate_embeddings(self, texts):
            return [[9.0, 9.0] for _ in texts]

    registry.register("test-unregistered-subclass-parent", safe_to_restore=True)(Parent)
    function = Child.create(max_retries=0)

    class Row(LanceModel):
        text: str = function.SourceField()
        vector: Vector(2) = function.VectorField()

    table = lancedb.connect(tmp_path).create_table("rows", schema=Row)
    with pytest.raises(ValueError, match="'Child' is not registered"):
        _ = table.embedding_functions
    with pytest.raises(RuntimeError, match="'Child' is not registered"):
        table.add([{"text": "alpha"}])
    assert table.count_rows() == 0


def test_unregistered_class_is_not_saved_under_another_functions_name(
    tmp_path, monkeypatch
):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())

    class Other(FirstEmbedding):
        pass

    class Child(FirstEmbedding):
        def generate_embeddings(self, texts):
            return [[9.0, 9.0] for _ in texts]

    registry.register("Child", safe_to_restore=True)(Other)
    function = Child.create(max_retries=0)

    class Row(LanceModel):
        text: str = function.SourceField()
        vector: Vector(2) = function.VectorField()

    with pytest.raises(ValueError, match="registered to 'Other'"):
        lancedb.connect(tmp_path).create_table("rows", schema=Row)


@pytest.fixture
def node_embedding(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", dict(registry._functions))
    monkeypatch.setattr(registry, "_safe_to_restore", set(registry._safe_to_restore))

    class NodeEmbedding(FirstEmbedding):
        pass

    registry.register("from-node", safe_to_restore=True)(NodeEmbedding)
    return NodeEmbedding


def _create_node_table(db, name, model, dim=2):
    """A table with the embedding metadata that the Node.js SDK writes."""
    config = {
        "sourceColumn": "text",
        "vectorColumn": "vector",
        "name": name,
        "model": model,
    }
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), dim)),
        ],
        metadata={"embedding_functions": json.dumps([config])},
    )
    rows = [{"id": 1, "text": "alpha", "vector": [1.0] + [0.0] * (dim - 1)}]
    table = db.create_table("node", pa.Table.from_pylist(rows, schema))
    assert json.loads(table.schema.metadata[b"embedding_functions"]) == [config]
    return table


@pytest.mark.asyncio
async def test_use_table_with_nodejs_embedding_function(tmp_path, node_embedding):
    table = _create_node_table(lancedb.connect(tmp_path), "from-node", {})
    metadata = table.schema.metadata

    config = table.embedding_functions["vector"]
    assert (config.source_column, config.vector_column) == ("text", "vector")
    assert isinstance(config.function, node_embedding)

    table.add([{"id": 2, "text": "beta"}])
    table.add([{"id": 3, "text": "gamma", "vector": [5.0, 5.0]}])
    table.update(where="id = 1", values={"id": 10})
    table.merge_insert("id").when_not_matched_insert_all().execute(
        [{"id": 4, "text": "alpha"}]
    )
    vectors = {row["id"]: row["vector"] for row in table.to_arrow().to_pylist()}
    assert vectors == {10: [1, 0], 2: [0, 1], 3: [5, 5], 4: [1, 0]}
    assert table.search("beta").limit(1).to_list()[0]["id"] == 2

    async_table = await (await lancedb.connect_async(tmp_path)).open_table("node")
    assert list(await async_table.embedding_functions()) == ["vector"]
    await async_table.add([{"id": 5, "text": "alpha"}])
    found = await (await async_table.search("beta")).limit(1).to_list()
    assert found[0]["id"] == 2

    table.add([{"id": 6, "text": "beta"}], mode="overwrite")
    assert table.to_arrow()["vector"].to_pylist() == [[0, 1]]
    assert table.schema.metadata == metadata


@pytest.mark.parametrize(
    "options,model,api_key",
    [
        ({}, "text-embedding-ada-002", None),
        ({"model": None}, "text-embedding-ada-002", None),
        (
            {"model": "text-embedding-3-small", "apiKey": "$var:node_key"},
            "text-embedding-3-small",
            "secret",
        ),
    ],
)
def test_nodejs_openai_options(tmp_path, monkeypatch, options, model, api_key):
    registry = get_registry()
    for name in ("_variables", "_variable_versions"):
        monkeypatch.setattr(registry, name, dict(getattr(registry, name)))
    monkeypatch.setattr(registry, "_secret_variables", set(registry._secret_variables))
    registry.set_var("node_key", "secret")
    table = _create_node_table(lancedb.connect(tmp_path), "openai", options, 1536)

    function = table.embedding_functions["vector"].function
    assert (function.name, function.api_key) == (model, api_key)


@pytest.mark.parametrize(
    "name,options,unsupported",
    [
        (
            "voyageai",
            {"model": "voyage-4", "outputDimension": 2, "baseUrl": "https://a.test"},
            "outputDimension, baseUrl",
        ),
        (
            "voyageai",
            {"model": "voyage-multimodal-3"},
            "model voyage-multimodal-3",
        ),
        ("voyageai", {"model": "$var:voyage"}, r"model \$var:voyage"),
        ("huggingface", {"tokenizerOptions": {"max_length": 8}}, "tokenizerOptions"),
    ],
)
def test_nodejs_options_without_python_equivalent(tmp_path, name, options, unsupported):
    db = lancedb.connect(tmp_path)
    table = _create_node_table(db, name, options)

    # Only an embedding needs the function.
    table.add([{"id": 2, "text": "beta", "vector": [0.0, 1.0]}])
    table.update(where="id = 1", values={"id": 10})
    assert table.search([0.0, 1.0]).limit(1).to_list()[0]["id"] == 2

    error = f"does not support: {unsupported}"
    with pytest.raises(ValueError, match=error):
        table.search("beta").to_list()
    with pytest.raises(RuntimeError, match=error):
        table.add([{"id": 3, "text": "gamma"}])
    assert table.count_rows() == 2
    # Python would store the function without the options.
    config = table.embedding_functions["vector"]
    with pytest.raises(ValueError, match=error):
        db.create_table("copy", schema=table.schema, embedding_functions=[config])


def test_unsupported_nodejs_options_do_not_block_other_columns(
    tmp_path, node_embedding
):
    configs = [
        {"sourceColumn": "text", "vectorColumn": "a", "name": "from-node", "model": {}},
        {
            "sourceColumn": "text",
            "vectorColumn": "b",
            "name": "voyageai",
            "model": {"baseUrl": "https://a.test"},
        },
    ]
    vector = pa.list_(pa.float32(), 2)
    schema = pa.schema(
        {"text": pa.string(), "a": vector, "b": vector},
        metadata={"embedding_functions": json.dumps(configs)},
    )
    rows = [{"text": "alpha", "a": [1, 0], "b": [1, 0]}]
    table = lancedb.connect(tmp_path).create_table(
        "node", pa.Table.from_pylist(rows, schema)
    )

    found = table.search("alpha", vector_column_name="a").limit(1).to_list()
    assert found[0]["_distance"] == 0
    with pytest.raises(ValueError, match="does not support: baseUrl"):
        table.search("alpha", vector_column_name="b").to_list()


def test_python_options_keep_unknown_keys():
    options = {"name": "text-embedding-3-small", "unsupported Node.js options": ["a"]}
    config = {
        "source_column": "text",
        "vector_column": "vector",
        "name": "openai",
        "model": options,
    }
    metadata = {"embedding_functions": json.dumps([config])}
    function = get_registry().parse_functions(metadata)["vector"].function
    assert function.name == "text-embedding-3-small"
