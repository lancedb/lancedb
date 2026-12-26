# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import copy
import gc
import pickle
import sys
import threading
import types
import weakref
from typing import Any, cast

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import get_registry
from lancedb.embeddings.sentence_transformers import SentenceTransformerEmbeddings
from lancedb.pydantic import LanceModel, Vector

# The retrieval prompts in config_sentence_transformers.json of
# google/embeddinggemma-300m
QUERY_PROMPT = "task: search result | query: "
DOCUMENT_PROMPT = "title: none | text: "


class FakeSentenceTransformer:
    """Behaves like sentence-transformers 5, where encode_query and
    encode_document add the model's own prompts."""

    prompts = {"query": QUERY_PROMPT, "document": DOCUMENT_PROMPT}

    def __init__(self):
        self.encoded = []

    def encode(self, texts, prompt=None, **kwargs):
        texts = [(prompt or "") + text for text in texts]
        self.encoded.extend(texts)
        return np.array([[float(len(text)), 1.0] for text in texts])

    def encode_query(self, texts, **kwargs):
        return self.encode(texts, prompt=self.prompts["query"], **kwargs)

    def encode_document(self, texts, **kwargs):
        return self.encode(texts, prompt=self.prompts["document"], **kwargs)


class LegacySentenceTransformer:
    """sentence-transformers before 5 has no encode_query or encode_document."""

    def __init__(self):
        self.encoded = []

    def encode(self, texts, **kwargs):
        self.encoded.extend(texts)
        return np.ones((len(texts), 2))


def use_model(monkeypatch, model):
    monkeypatch.setattr(
        SentenceTransformerEmbeddings, "get_embedding_model", lambda self: model
    )


def test_queries_and_rows_use_the_model_prompts(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    func.compute_query_embeddings("how much protein should a female eat")
    func.compute_source_embeddings(["Protein needs depend on body weight."])

    assert model.encoded == [
        QUERY_PROMPT + "how much protein should a female eat",
        DOCUMENT_PROMPT + "Protein needs depend on body weight.",
    ]


def test_table_embeds_rows_and_queries_with_the_model_prompts(monkeypatch, tmp_path):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    class Passage(LanceModel):
        text: str = func.SourceField()
        vector: Vector(func.ndims()) = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("passages", schema=Passage)
    table.add([{"text": "Protein needs depend on body weight."}])
    table.search("how much protein should a female eat").limit(1).to_list()

    assert DOCUMENT_PROMPT + "Protein needs depend on body weight." in model.encoded
    assert model.encoded[-1] == QUERY_PROMPT + "how much protein should a female eat"


@pytest.mark.parametrize("method", ["generate_embeddings", "compute_source_embeddings"])
def test_table_runs_source_overrides_for_rows_and_queries(
    monkeypatch, tmp_path, method
):
    model = FakeSentenceTransformer()
    # Prompts of one length, so that equal texts get equal vectors.
    monkeypatch.setattr(model, "prompts", {"query": "Q:", "document": "D:"})
    use_model(monkeypatch, model)

    def reversed_order(self, texts, *args, **kwargs):
        rows = getattr(SentenceTransformerEmbeddings, method)(self, texts)
        return [[20 - row[0], row[1]] for row in rows]

    cls = type("Reversed", (SentenceTransformerEmbeddings,), {method: reversed_order})
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", dict(registry._functions))
    # The table restores a registered class. It would restore others as the parent.
    func = registry.register("reversed-sentence-transformers")(cls).create()

    class Passage(LanceModel):
        text: str = func.SourceField()
        vector: Vector(2) = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("passages", schema=Passage)
    table.add([{"text": "a" * 5}, {"text": "b" * 11}])
    hit = table.search("c" * 5).limit(1).to_list()[0]

    assert hit["text"] == "a" * 5
    assert hit["vector"] == [13, 1]
    assert hit["_distance"] == 0
    assert model.encoded == ["D:" + "a" * 5, "D:" + "b" * 11, "Q:" + "c" * 5]


def test_failed_query_does_not_leave_the_query_prompt_on(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = SentenceTransformerEmbeddings.create(name="org/model")

    with monkeypatch.context() as patch:
        patch.setattr(model, "encode_query", lambda *_, **__: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            func.compute_query_embeddings("a question")
    func.compute_source_embeddings(["a passage"])

    assert model.encoded == [DOCUMENT_PROMPT + "a passage"]


def test_older_sentence_transformers_encode_as_before(monkeypatch):
    model = LegacySentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    func.compute_query_embeddings("a question")
    func.compute_source_embeddings(["a passage"])

    assert model.encoded == ["a question", "a passage"]


def test_ndims_encodes_single_string_not_characters(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")

    assert func.ndims() == 2
    assert model.encoded == [DOCUMENT_PROMPT + "foo"]


def test_generate_embeddings_single_string_and_empty_string(monkeypatch):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")
    assert isinstance(func, SentenceTransformerEmbeddings)
    embedder = cast(Any, func)

    hello_embeddings = embedder.generate_embeddings("hello")
    assert hello_embeddings == [[float(len(DOCUMENT_PROMPT + "hello")), 1.0]]

    empty_embeddings = embedder.generate_embeddings("")
    assert empty_embeddings == [[float(len(DOCUMENT_PROMPT)), 1.0]]

    assert model.encoded == [DOCUMENT_PROMPT + "hello", DOCUMENT_PROMPT]


@pytest.mark.parametrize(
    "texts",
    [
        ["alpha", "beta"],
        np.array(["alpha", "beta"]),
        pa.array(["alpha", "beta"]),
        pa.chunked_array([["alpha"], ["beta"]]),
    ],
)
def test_generate_embeddings_list_and_array_inputs(monkeypatch, texts):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")
    assert isinstance(func, SentenceTransformerEmbeddings)
    embedder = cast(Any, func)

    embeddings = embedder.generate_embeddings(texts)

    assert embeddings == [
        [float(len(DOCUMENT_PROMPT + "alpha")), 1.0],
        [float(len(DOCUMENT_PROMPT + "beta")), 1.0],
    ]
    assert model.encoded == [
        DOCUMENT_PROMPT + "alpha",
        DOCUMENT_PROMPT + "beta",
    ]


@pytest.mark.parametrize(
    "texts",
    [
        [],
        np.array([], dtype=str),
        pa.array([], type=pa.string()),
        pa.chunked_array([], type=pa.string()),
    ],
)
def test_generate_embeddings_empty_collections(monkeypatch, texts):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = get_registry().get("sentence-transformers").create(name="org/model")
    assert isinstance(func, SentenceTransformerEmbeddings)
    embedder = cast(Any, func)

    assert embedder.generate_embeddings(texts) == []
    assert model.encoded == []


@pytest.mark.parametrize("mlx", [False, True])
@pytest.mark.parametrize(
    "as_input", [lambda x: x, lambda x: [x], lambda x: pa.array([x])]
)
def test_gte_encodes_single_text_as_one_input(monkeypatch, mlx, as_input):
    from unittest.mock import Mock
    from lancedb.embeddings.gte import GteEmbeddings

    embedder = GteEmbeddings.model_construct(mlx=mlx)
    model = Mock()
    encode = model.run if mlx else model.encode
    encode.side_effect = lambda inputs, **kwargs: np.zeros((len(inputs), 2))
    monkeypatch.setattr(GteEmbeddings, "embedding_model", property(lambda self: model))
    inputs = as_input("hello")
    assert embedder.generate_embeddings(inputs) == [[0.0, 0.0]]
    assert encode.call_args.args[0] == ["hello"]


@pytest.mark.parametrize("mlx", [False, True])
@pytest.mark.parametrize(
    "result",
    [
        np.zeros((1, 3)),
        np.zeros(2),
        np.array([[1.0], [1e100]]),
        np.zeros((2, 0)),
        np.array([[1.0], [np.nan]]),
        np.array([["a"], ["b"]]),
    ],
)
def test_gte_invalid_backend_output(monkeypatch, mlx, result):
    from unittest.mock import Mock
    from lancedb.embeddings.gte import GteEmbeddings

    embedder = GteEmbeddings.model_construct(mlx=mlx)
    model = Mock()
    backend = model.run if mlx else model.encode
    backend.return_value = result
    monkeypatch.setattr(GteEmbeddings, "embedding_model", property(lambda self: model))
    with pytest.raises(ValueError, match="GTE"):
        embedder.generate_embeddings(["first", "second"])


def test_transformer_masked_output_rows(monkeypatch):
    model = FakeSentenceTransformer()
    result = np.ma.array([[1.0, 2.0]], mask=[[False, True]])
    monkeypatch.setattr(model, "encode", lambda *args, **kwargs: result)
    use_model(monkeypatch, model)
    func = SentenceTransformerEmbeddings()
    with pytest.raises(ValueError, match="invalid"):
        func.generate_embeddings(["hello"])
    result.mask = False
    assert func.generate_embeddings(["hello"]) == [[1.0, 2.0]]


def test_each_model_is_loaded_once_across_columns(monkeypatch):
    loaded = []

    class CountingSentenceTransformer(FakeSentenceTransformer):
        def __init__(self, name, **kwargs):
            super().__init__()
            loaded.append(name)

    fake_module = types.ModuleType("sentence_transformers")
    fake_module.SentenceTransformer = CountingSentenceTransformer
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_module)

    registry = get_registry().get("sentence-transformers")
    first = registry.create(name="org/model-a")
    second = registry.create(name="org/model-b")

    for _ in range(3):
        first.generate_embeddings(["hello"])
        second.generate_embeddings(["hello"])

    assert sorted(loaded) == ["org/model-a", "org/model-b"]


def test_sentence_transformer_mutation_does_not_reuse_stale_model(monkeypatch):
    class Model:
        def __init__(self, name, **kwargs):
            self.width = 2 if name == "org/first" else 3

        def encode(self, texts, **kwargs):
            return np.ones((len(texts), self.width))

    monkeypatch.setitem(
        sys.modules,
        "sentence_transformers",
        types.SimpleNamespace(SentenceTransformer=Model),
    )
    changed = SentenceTransformerEmbeddings.create(name="org/first")
    original = SentenceTransformerEmbeddings.create(name="org/first")
    assert changed.ndims() == 2
    assert original.embedding_model is changed.embedding_model
    changed.name = "org/second"
    fresh = SentenceTransformerEmbeddings.create(name="org/second")

    assert len(fresh.compute_query_embeddings("hello")[0]) == 3
    assert changed.ndims() == 3
    assert changed.embedding_model is fresh.embedding_model
    assert len(original.compute_query_embeddings("hello")[0]) == 2


def test_equal_sentence_transformers_keep_loaded_model_after_gc(monkeypatch):
    loaded = []

    class CountingSentenceTransformer(FakeSentenceTransformer):
        def __init__(self, name, **kwargs):
            super().__init__()
            loaded.append(name)

    fake_module = types.ModuleType("sentence_transformers")
    fake_module.SentenceTransformer = CountingSentenceTransformer
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_module)

    registry = get_registry().get("sentence-transformers")
    first = registry.create(name="org/shared-model")
    second = registry.create(name="org/shared-model")
    assert first == second
    first.generate_embeddings(["hello"])
    second.generate_embeddings(["hello"])
    first_ref = weakref.ref(first)
    del first
    gc.collect()
    assert first_ref() is None

    second.generate_embeddings(["world"])
    assert loaded == ["org/shared-model"]


class TwoColumnModels:
    """Counts model loads and builds a table with two embedding columns."""

    def __init__(self, monkeypatch):
        self.loaded = []
        loaded = self.loaded

        class CountingSentenceTransformer(FakeSentenceTransformer):
            def __init__(self, name, **kwargs):
                super().__init__()
                loaded.append(name)

        fake_module = types.ModuleType("sentence_transformers")
        fake_module.SentenceTransformer = CountingSentenceTransformer
        monkeypatch.setitem(sys.modules, "sentence_transformers", fake_module)

    def _schema(self):
        registry = get_registry().get("sentence-transformers")
        first = registry.create(name="org/model-a")
        second = registry.create(name="org/model-b")

        class Docs(LanceModel):
            text_a: str = first.SourceField()
            vector_a: Vector(first.ndims()) = first.VectorField()  # type: ignore
            text_b: str = second.SourceField()
            vector_b: Vector(second.ndims()) = second.VectorField()  # type: ignore

        return Docs

    def _forget_functions(self):
        # Only the table may keep models alive from here on.
        gc.collect()
        self.loaded.clear()

    def create_table(self, db):
        table = db.create_table("docs", schema=self._schema())
        self._forget_functions()
        return table

    async def create_async_table(self, db):
        table = await db.create_table("docs", schema=self._schema())
        self._forget_functions()
        return table


@pytest.fixture
def two_column_models(monkeypatch):
    return TwoColumnModels(monkeypatch)


def test_repeated_adds_reuse_the_tables_embedding_functions(two_column_models):
    db = lancedb.connect("memory://")
    table = two_column_models.create_table(db)
    for _ in range(3):
        table.add([{"text_a": "hello", "text_b": "hello"}])
        gc.collect()

    assert sorted(two_column_models.loaded) == ["org/model-a", "org/model-b"]
    assert table.count_rows() == 3


def test_search_reuses_the_functions_restored_by_add(two_column_models):
    db = lancedb.connect("memory://")
    table = two_column_models.create_table(db)
    table.add([{"text_a": "hello", "text_b": "hello"}])
    gc.collect()
    table.search("hello", vector_column_name="vector_a").limit(1).to_list()
    table.add([{"text_a": "again", "text_b": "again"}])

    assert sorted(two_column_models.loaded) == ["org/model-a", "org/model-b"]


def test_merge_insert_reuses_the_tables_embedding_functions(two_column_models):
    db = lancedb.connect("memory://")
    table = two_column_models.create_table(db)
    table.add([{"text_a": "hello", "text_b": "hello"}])
    for _ in range(2):
        table.merge_insert(
            "text_a"
        ).when_matched_update_all().when_not_matched_insert_all().execute(
            [{"text_a": "hello", "text_b": "world"}]
        )
        gc.collect()

    assert sorted(two_column_models.loaded) == ["org/model-a", "org/model-b"]


def test_precomputed_vectors_do_not_restore_or_load_models(two_column_models):
    db = lancedb.connect("memory://")
    table = two_column_models.create_table(db)
    two_column_models.loaded.clear()
    table.add(
        [
            {
                "text_a": "hello",
                "vector_a": [1.0, 2.0],
                "text_b": "hello",
                "vector_b": [1.0, 2.0],
            }
        ]
    )
    assert two_column_models.loaded == []
    assert table._embedding_function_cache._entries == {}


def test_variable_update_restores_the_cached_function(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_variables", {})
    monkeypatch.setattr(registry, "_secret_variables", set())
    monkeypatch.setattr(registry, "_variable_versions", {})
    loaded = []

    class CountingSentenceTransformer(FakeSentenceTransformer):
        def __init__(self, name, **kwargs):
            super().__init__()
            loaded.append(name)

    fake_module = types.ModuleType("sentence_transformers")
    fake_module.SentenceTransformer = CountingSentenceTransformer
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_module)

    registry.set_var("model_name", "org/model-a", secret=False)

    def create_table():
        func = registry.get("sentence-transformers").create(name="$var:model_name")

        class Docs(LanceModel):
            text: str = func.SourceField()
            vector: Vector(func.ndims()) = func.VectorField()  # type: ignore

        return lancedb.connect("memory://").create_table("docs", schema=Docs)

    table = create_table()
    gc.collect()
    loaded.clear()

    table.add([{"text": "hello"}])
    table.add([{"text": "hello"}])
    assert loaded == ["org/model-a"]

    registry.set_var("model_name", "org/model-b", secret=False)
    table.add([{"text": "hello"}])
    table.add([{"text": "hello"}])
    assert loaded == ["org/model-a", "org/model-b"]


def test_embedding_functions_are_released_with_the_table(two_column_models):
    db = lancedb.connect("memory://")
    table = two_column_models.create_table(db)
    table.add([{"text_a": "hello", "text_b": "hello"}])
    cache = weakref.ref(table._embedding_function_cache)
    assert cache() is not None
    del table
    gc.collect()
    assert cache() is None


@pytest.mark.asyncio
async def test_async_table_reuses_the_tables_embedding_functions(two_column_models):
    db = await lancedb.connect_async("memory://")
    table = await two_column_models.create_async_table(db)
    for _ in range(3):
        await table.add([{"text_a": "hello", "text_b": "hello"}])
        gc.collect()

    assert sorted(two_column_models.loaded) == ["org/model-a", "org/model-b"]
    assert await table.count_rows() == 3


@pytest.mark.asyncio
async def test_async_search_reuses_the_tables_embedding_functions(two_column_models):
    db = await lancedb.connect_async("memory://")
    table = await two_column_models.create_async_table(db)
    await table.add(
        [
            {
                "text_a": "hello",
                "vector_a": [1.0, 2.0],
                "text_b": "hello",
                "vector_b": [1.0, 2.0],
            }
        ]
    )
    gc.collect()
    two_column_models.loaded.clear()

    for _ in range(2):
        query = await table.search("hello", vector_column_name="vector_a")
        assert len(await query.limit(1).to_list()) == 1
        gc.collect()

    # Repeated async searches should load only the queried column's model once.
    assert two_column_models.loaded == ["org/model-a"]

    # Subsequent writes should reuse the model already restored by search.
    await table.add([{"text_a": "again", "text_b": "again"}])
    gc.collect()
    assert sorted(two_column_models.loaded) == ["org/model-a", "org/model-b"]


@pytest.mark.asyncio
async def test_concurrent_cold_search_does_not_block_event_loop(
    two_column_models, monkeypatch
):
    import asyncio
    import threading
    import time

    db = await lancedb.connect_async("memory://")
    table = await two_column_models.create_async_table(db)
    entered, release = threading.Event(), threading.Event()
    original = get_registry()._restore

    def slow_restore(*args):
        entered.set()
        assert release.wait(5)
        return original(*args)

    monkeypatch.setattr(get_registry(), "_restore", slow_restore)
    first = asyncio.create_task(table.search("hello", vector_column_name="vector_a"))
    assert await asyncio.to_thread(entered.wait, 5)
    timer = threading.Timer(0.5, release.set)
    timer.start()
    try:
        started = time.monotonic()
        second = asyncio.create_task(
            table.search("again", vector_column_name="vector_a")
        )
        await asyncio.sleep(0.05)
        elapsed = time.monotonic() - started
    finally:
        release.set()
        await asyncio.gather(first, second)
        timer.cancel()
    assert elapsed < 0.2
    assert two_column_models.loaded == ["org/model-a"]


@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_query_embeddings_with_retry"]
)
def test_sentence_transformers_queries_keep_null_positions(monkeypatch, method):
    model = FakeSentenceTransformer()
    use_model(monkeypatch, model)
    func = SentenceTransformerEmbeddings(max_retries=0)
    result = getattr(func, method)(["alpha", None, "beta"])
    assert result == [
        [float(len(QUERY_PROMPT + "alpha")), 1.0],
        None,
        [float(len(QUERY_PROMPT + "beta")), 1.0],
    ]
    assert model.encoded == [QUERY_PROMPT + "alpha", QUERY_PROMPT + "beta"]


@pytest.mark.parametrize(
    "method",
    [
        "generate_embeddings",
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
        "compute_query_embeddings",
        "compute_query_embeddings_with_retry",
    ],
)
def test_sentence_transformers_empty_batch_does_not_load_model(monkeypatch, method):
    def unexpected_model(self):
        pytest.fail("empty batch must not load the model")

    monkeypatch.setattr(
        SentenceTransformerEmbeddings, "get_embedding_model", unexpected_model
    )
    func = SentenceTransformerEmbeddings(max_retries=0)
    assert getattr(func, method)([]) == []


@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_query_embeddings_with_retry"]
)
def test_sentence_transformers_null_only_queries_do_not_load_model(monkeypatch, method):
    def unexpected_model(self):
        pytest.fail("null queries must not load the model")

    monkeypatch.setattr(
        SentenceTransformerEmbeddings, "get_embedding_model", unexpected_model
    )
    func = SentenceTransformerEmbeddings(max_retries=0)
    assert getattr(func, method)([None, None]) == [None, None]


@pytest.mark.parametrize(
    "result",
    [
        np.array([1.0, 2.0]),
        np.empty((1, 0)),
        np.ones((2, 2)),
        np.array([[True, False]]),
        np.array([["1", "2"]]),
        np.array([[float("nan"), 1.0]]),
        np.array([[float("inf"), 1.0]]),
    ],
)
@pytest.mark.parametrize(
    "method",
    ["generate_embeddings", "compute_source_embeddings", "compute_query_embeddings"],
)
def test_sentence_transformers_rejects_invalid_model_output(
    monkeypatch, result, method
):
    model = FakeSentenceTransformer()
    monkeypatch.setattr(model, "encode", lambda *args, **kwargs: result)
    use_model(monkeypatch, model)
    func = SentenceTransformerEmbeddings(max_retries=0)
    with pytest.raises(ValueError, match="SentenceTransformer.*returned"):
        getattr(func, method)(["text"])


@pytest.mark.parametrize("provider", ["sentence-transformers", "gte-text"])
def test_copy_refreshes_text_dimensions(monkeypatch, provider):
    from unittest.mock import Mock

    cls = get_registry().get(provider)
    calls = []

    def load(self):
        calls.append(self.name)
        model = Mock(spec=["encode"])
        model.encode.return_value = np.zeros((1, 2 if self.name == "first" else 4))
        return model

    monkeypatch.setattr(cls, "embedding_model", property(load))
    original = cls.create(name="first")
    assert original.ndims() == 2
    copied = original.model_copy(update={"name": "second"})
    assert copied.ndims() == 4
    assert copied.safe_model_dump()["name"] == "second"
    assert original.ndims() == 2
    assert original.model_copy(update={"batch_size": 2}).ndims() == 2
    assert calls == ["first", "second"]


def test_gte_mutable_model_settings(monkeypatch):
    from lancedb.embeddings.gte import GteEmbeddings

    class Model:
        def __init__(self, name, device):
            self.width = 2 if name == "first" else 3
            self.device = device

        def encode(self, texts, **kwargs):
            return np.ones((len(texts), self.width))

    monkeypatch.setitem(
        sys.modules,
        "sentence_transformers",
        types.SimpleNamespace(SentenceTransformer=Model),
    )
    changed = GteEmbeddings.create(name="first")
    original = GteEmbeddings.create(name="first")
    assert changed.ndims() == 2
    loaded = original.embedding_model
    assert changed.embedding_model is loaded
    changed.name = "second"
    assert changed.ndims() == 3
    assert len(changed.generate_embeddings("hello")[0]) == 3
    assert original.ndims() == 2
    changed.device = "mps"
    assert changed.embedding_model.device == "mps"
    assert original.embedding_model.device == "cpu"


@pytest.mark.parametrize("provider", ["sentence-transformers", "gte-text"])
@pytest.mark.parametrize("retry_after_failure", [False, True])
def test_concurrent_model_loading(monkeypatch, provider, retry_after_failure):
    loads = []
    failed_attempts = 0
    load_lock = threading.Lock()
    duplicate = threading.Event()
    encode_barrier = threading.Barrier(4, timeout=5)
    fail_loads = retry_after_failure

    class CountingModel:
        def __init__(self, name, **kwargs):
            nonlocal failed_attempts
            if fail_loads:
                with load_lock:
                    failed_attempts += 1
                raise OSError("offline")
            with load_lock:
                loads.append(name)
                count = len(loads)
            if count == 1:
                duplicate.wait(timeout=0.2)
            else:
                duplicate.set()

        def encode(self, texts, **kwargs):
            encode_barrier.wait()
            return np.array([[float(len(text)), 1.0] for text in texts])

    fake_module = types.ModuleType("sentence_transformers")
    fake_module.SentenceTransformer = CountingModel
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_module)

    func = (
        get_registry()
        .get(provider)
        .create(
            name=f"org/{provider}-concurrent-{retry_after_failure}",
            batch_size=1,
            max_concurrency=4,
            max_retries=0,
        )
    )
    texts = ["a", "bb", "ccc", "dddd"]
    expected = [[1.0, 1.0], [2.0, 1.0], [3.0, 1.0], [4.0, 1.0]]

    if retry_after_failure:
        with pytest.raises(OSError, match="offline"):
            func.compute_source_embeddings_with_retry(texts)
        assert failed_attempts >= 1
        assert loads == []
        fail_loads = False

    first = func.compute_source_embeddings_with_retry(texts)
    second = func.compute_source_embeddings_with_retry(texts)

    assert len(loads) == 1
    assert not duplicate.is_set()
    assert first == expected
    assert second == expected

    for clone in (
        pickle.loads(pickle.dumps(func)),
        copy.deepcopy(func),
        func.model_copy(deep=True),
    ):
        assert clone.compute_source_embeddings_with_retry(texts) == expected
    assert len(loads) == 1


@pytest.mark.parametrize("retry_after_failure", [False, True])
def test_gte_mlx_concurrent_model_loading(monkeypatch, retry_after_failure):
    loads = []
    failed_attempts = 0
    load_lock = threading.Lock()
    duplicate = threading.Event()
    run_barrier = threading.Barrier(4, timeout=5)
    fail_loads = retry_after_failure

    class FakeMlxModel:
        dims = 2

        def __init__(self):
            nonlocal failed_attempts
            if fail_loads:
                with load_lock:
                    failed_attempts += 1
                raise OSError("offline")
            with load_lock:
                loads.append("gte-mlx")
                count = len(loads)
            if count == 1:
                duplicate.wait(timeout=0.2)
            else:
                duplicate.set()

        def run(self, texts, *, normalize=True):
            run_barrier.wait()
            return np.array([[float(len(text)), 1.0] for text in texts])

    fake_mlx_module = types.ModuleType("lancedb.embeddings.gte_mlx_model")
    fake_mlx_module.Model = FakeMlxModel
    monkeypatch.setitem(
        sys.modules, "lancedb.embeddings.gte_mlx_model", fake_mlx_module
    )
    monkeypatch.setattr(
        lancedb.embeddings, "gte_mlx_model", fake_mlx_module, raising=False
    )

    func = (
        get_registry()
        .get("gte-text")
        .create(
            mlx=True,
            device="mps" if retry_after_failure else "cpu",
            batch_size=1,
            max_concurrency=4,
            max_retries=0,
        )
    )
    texts = ["a", "bb", "ccc", "dddd"]
    expected = [[1.0, 1.0], [2.0, 1.0], [3.0, 1.0], [4.0, 1.0]]

    if retry_after_failure:
        with pytest.raises(OSError, match="offline"):
            func.compute_source_embeddings_with_retry(texts)
        assert failed_attempts >= 1
        assert loads == []
        fail_loads = False

    first = func.compute_source_embeddings_with_retry(texts)
    second = func.compute_source_embeddings_with_retry(texts)

    assert len(loads) == 1
    assert not duplicate.is_set()
    assert first == expected
    assert second == expected

    for clone in (
        pickle.loads(pickle.dumps(func)),
        copy.deepcopy(func),
        func.model_copy(deep=True),
    ):
        assert clone.compute_source_embeddings_with_retry(texts) == expected
    assert len(loads) == 1


@pytest.mark.parametrize("value", [1e100, -1e100])
def test_sentence_encoder_range(monkeypatch, value):
    model = FakeSentenceTransformer()
    result = np.array([[value, 0.0]])
    monkeypatch.setattr(model, "encode", lambda *args, **kwargs: result)
    use_model(monkeypatch, model)
    func = SentenceTransformerEmbeddings()
    with pytest.raises(ValueError, match="float32"):
        func.generate_embeddings(["hello"])
    result[0, 0] = np.finfo(np.float32).max
    assert func.generate_embeddings(["hello"]) == result.tolist()


def test_sentence_float16_range(monkeypatch):
    model = FakeSentenceTransformer()
    result = np.array([[0.5, -0.25]], dtype=np.float16)
    monkeypatch.setattr(model, "encode", lambda *args, **kwargs: result)
    use_model(monkeypatch, model)
    with np.errstate(over="raise"):
        assert (
            SentenceTransformerEmbeddings().generate_embeddings(["hello"])
            == result.tolist()
        )
