# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import copy
import pickle
import threading
from types import SimpleNamespace
from unittest.mock import patch

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import PylateEmbeddings, get_registry
from lancedb.embeddings import pylate as pylate_module
from lancedb.pydantic import LanceModel, MultiVector


@pytest.fixture
def fake_pylate(monkeypatch):
    loads = []
    calls = []

    class Model:
        def __init__(self, **kwargs):
            loads.append(kwargs)

        def get_sentence_embedding_dimension(self):
            # The projection width differs from the backbone's hidden size.
            return 2

        def encode(self, texts, **kwargs):
            calls.append((texts, kwargs))
            vectors = {"alpha": [1.0, 0.0], "beta": [0.0, 1.0], "other": [-1.0, 0.0]}
            return [
                np.array(
                    ([[0.0, 1.0]] if kwargs["is_query"] else [])
                    + [vectors[word] for word in text.split()],
                    dtype=np.float32,
                )
                for text in texts
            ]

    def fake_import(module, mitigation):
        assert (module, mitigation) == ("pylate.models", "pylate")
        return SimpleNamespace(ColBERT=Model)

    monkeypatch.setattr(pylate_module, "attempt_import_or_raise", fake_import)
    return SimpleNamespace(loads=loads, calls=calls, model=Model)


@pytest.mark.parametrize("retry_after_failure", [False, True])
def test_pylate_concurrent_loading(fake_pylate, monkeypatch, retry_after_failure):
    func = PylateEmbeddings.create(batch_size=1, max_concurrency=4, max_retries=0)
    if retry_after_failure:
        with patch.object(
            fake_pylate.model, "__init__", side_effect=OSError("offline")
        ):
            with pytest.raises(OSError, match="offline"):
                _ = func.embedding_model

    init = fake_pylate.model.__init__
    encode = fake_pylate.model.encode
    duplicate = threading.Event()
    concurrent = threading.Barrier(4, timeout=5)

    def load(self, **kwargs):
        init(self, **kwargs)
        if len(fake_pylate.loads) > 1:
            duplicate.set()
        duplicate.wait(timeout=0.2)

    def predict(self, texts, **kwargs):
        concurrent.wait()
        return encode(self, texts, **kwargs)

    monkeypatch.setattr(fake_pylate.model, "__init__", load)
    monkeypatch.setattr(fake_pylate.model, "encode", predict)
    for _ in range(2):
        func.compute_source_embeddings_with_retry(["alpha"] * 4)
        assert len(fake_pylate.loads) == 1


def test_pylate_copy_on_load_error(fake_pylate):
    func = PylateEmbeddings.create(query_length=16)

    def check_copies():
        for clone in (
            pickle.loads(pickle.dumps(func)),
            copy.deepcopy(func),
            func.model_copy(deep=True),
        ):
            assert clone.model_dump() == func.model_dump()
            assert "_model_lock" not in clone.__dict__

    def fail(**kwargs):
        check_copies()
        raise OSError("offline")

    with patch.object(fake_pylate.model, "__init__", side_effect=fail) as load:
        with pytest.raises(OSError, match="offline"):
            _ = func.embedding_model
        check_copies()
        load.assert_called_once()


def test_pylate_projected_token_vectors_and_query_mode(fake_pylate):
    func = get_registry().get("pylate").create()
    assert isinstance(func, PylateEmbeddings)
    assert func.ndims() == 2

    documents = func.compute_source_embeddings(["alpha beta", "other"])
    query = func.compute_query_embeddings("alpha beta")

    assert documents == [[[1.0, 0.0], [0.0, 1.0]], [[-1.0, 0.0]]]
    assert query == [[[0.0, 1.0], [1.0, 0.0], [0.0, 1.0]]]
    for embedding in documents + query:
        np.testing.assert_allclose(np.linalg.norm(embedding, axis=1), 1.0)
    assert [kwargs["is_query"] for _, kwargs in fake_pylate.calls] == [False, True]
    for _, kwargs in fake_pylate.calls:
        assert kwargs["normalize_embeddings"] is True
        assert kwargs["padding"] is False


@pytest.mark.parametrize(
    "texts",
    [
        ["alpha", None, "alpha beta"],
        pa.array(["alpha", None, "alpha beta"]),
        pa.chunked_array([["alpha"], [None, "alpha beta"]]),
        np.array(["alpha", None, "alpha beta"], dtype=object),
    ],
)
@pytest.mark.parametrize("is_query", [False, True])
def test_pylate_input_order_and_nulls(fake_pylate, texts, is_query):
    func = get_registry().get("pylate").create()
    compute = (
        func.compute_query_embeddings if is_query else func.compute_source_embeddings
    )
    embeddings = compute(texts)

    assert len(embeddings) == 3
    assert embeddings[1] is None
    assert len(embeddings[0]) == 1 + is_query
    assert len(embeddings[2]) == 2 + is_query
    assert fake_pylate.calls[0][0] == ["alpha", "alpha beta"]


def test_pylate_empty_inputs_do_not_load_model(fake_pylate):
    func = get_registry().get("pylate").create()
    for compute in [func.compute_source_embeddings, func.compute_query_embeddings]:
        assert compute([]) == []
        assert compute([None, None]) == [None, None]
    assert fake_pylate.loads == []


def test_pylate_configuration_and_metadata(fake_pylate):
    func = (
        get_registry()
        .get("pylate")
        .create(
            name="org/model",
            device="cpu",
            revision="abc123",
            batch_size=2,
            show_progress_bar=True,
            query_length=64,
            document_length=300,
        )
    )
    assert fake_pylate.loads == []
    func.compute_source_embeddings(["alpha"])
    func.ndims()
    assert fake_pylate.loads == [
        {
            "model_name_or_path": "org/model",
            "device": "cpu",
            "trust_remote_code": False,
            "revision": "abc123",
            "query_length": 64,
            "document_length": 300,
        }
    ]
    assert fake_pylate.calls[0][1]["batch_size"] == 2
    assert fake_pylate.calls[0][1]["show_progress_bar"] is True
    assert func.safe_model_dump()["trust_remote_code"] is False


def test_pylate_lengths_survive_table_reopen(tmp_path, fake_pylate):
    func = get_registry().get("pylate").create(query_length=64, document_length=300)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: MultiVector(func.ndims()) = func.VectorField()

    lancedb.connect(tmp_path).create_table("docs", schema=Document)
    fake_pylate.loads.clear()

    table = lancedb.connect(tmp_path).open_table("docs")
    table.add([{"text": "alpha"}])
    table.search("alpha").metric("cosine").to_list()
    assert fake_pylate.loads
    for load in fake_pylate.loads:
        assert load["query_length"] == 64
        assert load["document_length"] == 300


def test_pylate_multivector_add_reopen_and_search(tmp_path, fake_pylate):
    func = get_registry().get("pylate").create(max_retries=0)

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: MultiVector(func.ndims()) = func.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=Document)
    table.add([{"text": "alpha beta"}, {"text": "other"}])

    table = lancedb.connect(tmp_path).open_table("docs")
    table.add([{"text": "alpha"}])
    vectors = {row["text"]: row["vector"] for row in table.to_arrow().to_pylist()}
    assert vectors == {
        "alpha beta": [[1.0, 0.0], [0.0, 1.0]],
        "other": [[-1.0, 0.0]],
        "alpha": [[1.0, 0.0]],
    }
    results = table.search("alpha beta").metric("cosine").limit(3).to_list()
    assert [row["text"] for row in results] == ["alpha beta", "alpha", "other"]
    assert fake_pylate.calls[-1][1]["is_query"] is True


@pytest.mark.slow
def test_pylate_colbertv2_projection_and_normalization():
    pytest.importorskip("pylate")
    func = get_registry().get("pylate").create()
    assert func.ndims() == 128
    assert any(
        name.endswith("linear.weight") and tuple(weight.shape) == (128, 768)
        for name, weight in func.embedding_model.named_parameters()
    )
    texts = ["What is late interaction?", "ColBERT uses token embeddings."]
    documents = func.compute_source_embeddings(texts)
    queries = func.compute_query_embeddings(texts)
    for embedding in documents + queries:
        embedding = np.asarray(embedding)
        assert embedding.ndim == 2
        assert embedding.shape[0] > 1
        assert embedding.shape[1] == 128
        np.testing.assert_allclose(np.linalg.norm(embedding, axis=1), 1.0, atol=1e-5)
    assert np.shape(queries[0]) != np.shape(documents[0]) or not np.allclose(
        queries[0], documents[0]
    )


@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_query_embeddings"]
)
@pytest.mark.parametrize(
    "embedded",
    [
        np.array([1.0, 2.0]),
        np.ones((2, 3)),
        np.ones((1, 1, 2)),
        np.array([["1", "2"]]),
        np.array([[float("nan"), 0.0]]),
        np.array([[float("inf"), 0.0]]),
        np.array([[1e100, 0.0]]),
        np.ma.masked_array([[1.0, 2.0]], mask=[[False, True]]),
        [np.ma.masked_array([1.0, 2.0], mask=[False, True])],
        [[True, 0.5]],
        [np.array([True, False]), np.array([1.0, 2.0])],
    ],
)
def test_pylate_rejects_invalid_token_matrices(
    fake_pylate, monkeypatch, embedded, method
):
    func = PylateEmbeddings(max_retries=0)
    monkeypatch.setattr(
        func.embedding_model, "encode", lambda texts, **kwargs: [embedded]
    )
    with pytest.raises(ValueError, match="invalid token embeddings at index 0"):
        getattr(func, method)("alpha")


def test_pylate_preserves_empty_token_matrix(fake_pylate, monkeypatch):
    func = PylateEmbeddings(max_retries=0)
    monkeypatch.setattr(
        func.embedding_model, "encode", lambda texts, **kwargs: [np.empty((0, 2))]
    )
    assert func.compute_source_embeddings(["alpha"]) == [[]]


def test_pylate_copy_reloads_encoder(fake_pylate):
    original = PylateEmbeddings.create(query_length=16)
    loaded = original.embedding_model
    copied = original.model_copy(update={"query_length": 32, "revision": "v2"})
    assert len(fake_pylate.loads) == 1
    copied.compute_query_embeddings("alpha")
    assert fake_pylate.loads[-1]["query_length"] == 32
    assert fake_pylate.loads[-1]["revision"] == "v2"
    assert original.embedding_model is loaded
    assert original.model_copy(update={"batch_size": 2}).embedding_model is loaded


def test_pylate_copy_restores_encoder_settings(fake_pylate):
    original = PylateEmbeddings.create(revision="v1")
    original.ndims()
    copied = original.model_copy(update={"revision": "v2", "query_length": 32})
    copied.compute_source_embeddings(["alpha"])
    encoder = fake_pylate.loads[-1]

    class Document(LanceModel):
        text: str = copied.SourceField()
        vector: MultiVector(copied.ndims()) = copied.VectorField()

    metadata = Document.to_arrow_schema().metadata
    restored = get_registry().parse_functions(metadata)["vector"].function
    assert restored.revision == encoder["revision"] == "v2"
    assert restored.query_length == encoder["query_length"] == 32
    assert original.safe_model_dump()["revision"] == "v1"


def test_pylate_deepcopy_pickle_and_deep_model_copy_skip_cached_model(fake_pylate):
    import copy
    import pickle
    import threading

    func = PylateEmbeddings.create(query_length=16)
    loaded = func.embedding_model
    loaded._unpicklable_lock = threading.Lock()
    assert len(fake_pylate.loads) == 1

    deep_copied = copy.deepcopy(func)
    assert "_embedding_model" not in deep_copied.__dict__
    assert deep_copied.embedding_model is not loaded

    model_deep = func.model_copy(deep=True)
    assert "_embedding_model" not in model_deep.__dict__
    assert model_deep.embedding_model is not loaded

    restored = pickle.loads(pickle.dumps(func))
    assert "_embedding_model" not in restored.__dict__
    assert restored.embedding_model is not loaded
    assert func.embedding_model is loaded


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("name", "org/other-colbert"),
        ("device", "cuda"),
        ("trust_remote_code", True),
        ("revision", "v2"),
        ("query_length", 64),
        ("document_length", 256),
    ],
)
def test_pylate_mutation_invalidates_cached_model(fake_pylate, field, value):
    func = PylateEmbeddings.create()
    first = func.embedding_model
    setattr(func, field, value)
    assert "_embedding_model" not in func.__dict__
    reloaded = func.embedding_model
    assert reloaded is not first
    assert (
        fake_pylate.loads[-1]["model_name_or_path" if field == "name" else field]
        == value
    )


def test_pylate_execution_mutation_keeps_cached_model(fake_pylate):
    func = PylateEmbeddings.create()
    first = func.embedding_model
    func.batch_size = 8
    func.show_progress_bar = True
    assert func.embedding_model is first
    assert func.model_copy(update={"show_progress_bar": False}).embedding_model is first
    assert len(fake_pylate.loads) == 1


def test_pylate_mutation_persists_encoder_settings_in_metadata(
    fake_pylate, monkeypatch
):
    registry = get_registry()
    monkeypatch.setattr(
        registry, "_variables", {**registry._variables, "pylate_rev": "v3"}
    )

    func = PylateEmbeddings.create(revision="v1")
    func.ndims()
    func.revision = "v2"
    func.query_length = 48
    func.compute_source_embeddings(["alpha"])
    encoder = fake_pylate.loads[-1]

    class Document(LanceModel):
        text: str = func.SourceField()
        vector: MultiVector(func.ndims()) = func.VectorField()

    metadata = Document.to_arrow_schema().metadata
    restored = registry.parse_functions(metadata)["vector"].function
    assert restored.revision == encoder["revision"] == "v2"
    assert restored.query_length == encoder["query_length"] == 48

    # Variable references assigned in place resolve at runtime while keeping
    # $var: in metadata.
    func.revision = "$var:pylate_rev"
    assert func.revision == "v3"
    assert func.safe_model_dump()["revision"] == "$var:pylate_rev"
    func.compute_query_embeddings("alpha")
    assert fake_pylate.loads[-1]["revision"] == "v3"


def test_pylate_mutation_after_lock_release_is_not_overwritten(fake_pylate):
    import sys

    func = PylateEmbeddings.create(name="old")
    getter = PylateEmbeddings.embedding_model.fget

    def on_return(frame, event, arg):
        if event == "return" and frame.f_code is getter.__code__:
            assert not func._model_lock.locked()
            func.name = "new"
            assert "_embedding_model" not in func.__dict__
        return on_return

    sys.settrace(on_return)
    try:
        _ = func.embedding_model
    finally:
        sys.settrace(None)

    assert func.safe_model_dump()["name"] == "new"
    _ = func.embedding_model
    assert len(fake_pylate.loads) == 2
    assert fake_pylate.loads[-1]["model_name_or_path"] == "new"


def test_pylate_var_false_assignment_validates_bool_without_recording_trust(
    fake_pylate, monkeypatch
):
    from pydantic import ValidationError

    registry = get_registry()
    monkeypatch.setattr(
        registry,
        "_variables",
        {
            **registry._variables,
            "pylate_false": "false",
            "pylate_bad_bool": "not-a-bool",
        },
    )
    monkeypatch.setattr(
        registry, "_allowed_remote_code", set(registry._allowed_remote_code)
    )

    func = PylateEmbeddings.create(name="org/untrusted-colbert", revision="rev-1")
    model_key = func.remote_code_model()
    assert model_key is not None
    assert model_key not in registry._allowed_remote_code

    func.trust_remote_code = "$var:pylate_false"
    assert func.trust_remote_code is False
    assert func.safe_model_dump()["trust_remote_code"] == "$var:pylate_false"
    assert model_key not in registry._allowed_remote_code

    _ = func.embedding_model
    assert fake_pylate.loads[-1]["trust_remote_code"] is False

    # Invalid resolved values raise before mutating metadata or cache.
    loaded = func.embedding_model
    with pytest.raises(ValidationError):
        func.trust_remote_code = "$var:pylate_bad_bool"
    assert func.trust_remote_code is False
    assert func.safe_model_dump()["trust_remote_code"] == "$var:pylate_false"
    assert func.embedding_model is loaded
    assert model_key not in registry._allowed_remote_code
