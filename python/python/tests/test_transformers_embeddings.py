# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from contextlib import contextmanager, nullcontext
from types import SimpleNamespace

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import EmbeddingFunctionConfig
from lancedb.embeddings import transformers as transformers_module
from lancedb.embeddings.registry import get_registry

NDIMS = 4


class _FakeEncoding(dict):
    def to(self, device):
        return self


class _FakeTokenizer:
    def __init__(self, pad_token="[PAD]", max_length=None, default_padding=False):
        self.pad_token = pad_token
        self.max_length = max_length
        self.default_padding = default_padding
        self.calls = []

    def __call__(self, text, **kwargs):
        if text is None:
            raise ValueError("You need to specify either `text` or `text_target`.")
        self.calls.append((text, dict(kwargs)))
        padding = kwargs.get("padding", self.default_padding)
        if padding is not False and padding != "do_not_pad" and self.pad_token is None:
            raise ValueError(
                "Asking to pad but the tokenizer does not have a padding token. "
                "Please select a token to use as `pad_token` "
                "`(tokenizer.pad_token = tokenizer.eos_token e.g.)` or add a new "
                "pad token via `tokenizer.add_special_tokens({'pad_token': '[PAD]'})`."
            )
        length = len(text)
        if kwargs.get("truncation") and self.max_length is not None:
            length = min(length, self.max_length)
        return _FakeEncoding(length=length)


class _FakeTensor:
    def __init__(self, array):
        self.array = np.asarray(array, dtype=float)
        self.shape = self.array.shape

    def mean(self, dim):
        return _FakeTensor(self.array.mean(axis=dim))

    def squeeze(self, dim=None):
        return _FakeTensor(self.array.squeeze(axis=dim))

    def tolist(self):
        return self.array.tolist()


class _FakeTorch:
    def __init__(self):
        self.no_grad_active = False
        self.no_grad_entries = 0

    @contextmanager
    def no_grad(self):
        self.no_grad_entries += 1
        self.no_grad_active = True
        try:
            yield
        finally:
            self.no_grad_active = False


class _FakeModel:
    config = SimpleNamespace(hidden_size=NDIMS)

    def __init__(self, torch):
        self.torch = torch
        self.training = True

    def to(self, device):
        return self

    def eval(self):
        self.training = False

    def __call__(self, length):
        assert self.torch.no_grad_active
        hidden = np.full((1, 2, self.config.hidden_size), float(length))
        return SimpleNamespace(last_hidden_state=_FakeTensor(hidden))


@pytest.fixture
def fake_transformers(monkeypatch):
    torch = _FakeTorch()
    models = []
    tokenizer_calls = []
    model_calls = []

    def load_tokenizer(*args, **kwargs):
        tokenizer_calls.append((args, kwargs))
        return _FakeTokenizer()

    def load_model(*args, **kwargs):
        model_calls.append((args, kwargs))
        model = _FakeModel(torch)
        models.append(model)
        return model

    fake = SimpleNamespace(
        AutoTokenizer=SimpleNamespace(from_pretrained=load_tokenizer),
        AutoModel=SimpleNamespace(from_pretrained=load_model),
    )
    modules = {"transformers": fake, "torch": torch}
    imported_modules = []

    def import_module(name):
        imported_modules.append(name)
        return modules[name]

    monkeypatch.setattr(transformers_module, "attempt_import_or_raise", import_module)
    return SimpleNamespace(
        imported_modules=imported_modules,
        models=models,
        torch=torch,
        tokenizer_calls=tokenizer_calls,
        model_calls=model_calls,
    )


@pytest.mark.parametrize("alias", ["huggingface", "colbert"])
@pytest.mark.parametrize(
    "texts",
    [
        ["hello", None, "world!"],
        pa.array(["hello", None, "world!"], type=pa.string()),
        pa.chunked_array([["hello"], [None, "world!"]], type=pa.string()),
    ],
)
def test_transformers_source_embeddings_skip_null_rows(fake_transformers, alias, texts):
    func = get_registry().get(alias).create(name="fake-model")
    assert fake_transformers.models[0].training is False

    embeddings = func.compute_source_embeddings(texts)

    assert embeddings == [[5.0] * NDIMS, None, [6.0] * NDIMS]


def test_transformers_source_embeddings_all_null(fake_transformers):
    func = get_registry().get("huggingface").create(name="fake-model")

    assert func.compute_source_embeddings([None, None]) == [None, None]
    assert fake_transformers.imported_modules == ["transformers"]
    assert fake_transformers.torch.no_grad_entries == 0


def test_colbert_deprecated_alias_preserves_pooled_vectors(fake_transformers):
    with pytest.warns(DeprecationWarning, match="mean-pooled.*pylate"):
        legacy = get_registry().get("colbert").create()
    generic = get_registry().get("huggingface").create()

    assert legacy.ndims() == generic.ndims() == NDIMS
    for compute in ["compute_source_embeddings", "compute_query_embeddings"]:
        assert getattr(legacy, compute)("hello") == getattr(generic, compute)("hello")
        assert getattr(legacy, compute)("hello") == [[5.0] * NDIMS]


def test_transformers_add_with_null_text(tmp_path, fake_transformers):
    func = get_registry().get("huggingface").create(name="fake-model", max_retries=0)
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), NDIMS)),
        ]
    )
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=schema, embedding_functions=[config])

    table.add(
        [{"text": "hello"}, {"text": None}, {"text": "world!"}],
        on_bad_vectors="null",
    )

    vectors = table.to_arrow().sort_by("text")["vector"].to_pylist()
    assert table.count_rows() == 3
    assert vectors == [[5.0] * NDIMS, [6.0] * NDIMS, None]


def test_transformers_preserves_one_dimension(fake_transformers, monkeypatch):
    monkeypatch.setattr(_FakeModel, "config", SimpleNamespace(hidden_size=1))
    func = get_registry().get("huggingface").create()
    assert func.compute_source_embeddings(["dog", None]) == [[3.0], None]
    assert func.compute_query_embeddings("dog") == [[3.0]]


@pytest.mark.parametrize("trust_remote_code", [False, True])
def test_transformers_passes_trust_remote_code_to_tokenizer_and_model(
    fake_transformers, trust_remote_code
):
    get_registry().get("huggingface").create(
        name="custom/model",
        revision="abc123",
        trust_remote_code=trust_remote_code,
    )
    expected_kwargs = {
        "trust_remote_code": trust_remote_code,
        "revision": "abc123",
    }
    assert fake_transformers.tokenizer_calls == [(("custom/model",), expected_kwargs)]
    assert fake_transformers.model_calls == [(("custom/model",), expected_kwargs)]


@pytest.mark.parametrize("shape", [(1, 2, NDIMS + 1), (1, 2, 0), (1, 2, 2, 2)])
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_query_embeddings"]
)
def test_transformers_wrong_pooled_shape(fake_transformers, shape, method):
    func = get_registry().get("huggingface").create(name="fake-model")
    hidden = _FakeTensor(np.ones(shape))

    class WrongShapeModel(_FakeModel):
        def __call__(self, length):
            return SimpleNamespace(last_hidden_state=hidden)

    func._model = WrongShapeModel(fake_transformers.torch)
    with pytest.raises(ValueError, match="embedding shape.*expected"):
        getattr(func, method)("hello")


@pytest.mark.parametrize("value", [np.nan, np.inf, -np.inf])
@pytest.mark.parametrize(
    "method", ["compute_query_embeddings", "compute_source_embeddings"]
)
def test_hf_bad_values(fake_transformers, value, method):
    func = get_registry().get("huggingface").create(name="fake-model")

    class InvalidModel(_FakeModel):
        def __call__(self, length):
            hidden = np.full((1, 2, NDIMS), value)
            return SimpleNamespace(last_hidden_state=_FakeTensor(hidden))

    func._model = InvalidModel(fake_transformers.torch)
    with pytest.raises(ValueError, match="non-finite"):
        getattr(func, method)("hello")


def test_huggingface_copy_reloads_weights(fake_transformers):
    original = get_registry().get("huggingface").create(revision="v1")
    loaded = original._model
    copied = original.model_copy(update={"revision": "v2"})
    copied.compute_query_embeddings("hello")
    assert copied._model is not loaded
    assert copied._tokenizer is not original._tokenizer
    assert fake_transformers.model_calls[-1][1]["revision"] == "v2"
    assert fake_transformers.tokenizer_calls[-1][1]["revision"] == "v2"
    assert copied.safe_model_dump()["revision"] == "v2"
    assert original._model is loaded
    assert original.model_copy(update={"batch_size": 2})._model is loaded


def test_transformers_copy_pickle_and_in_place_mutation(fake_transformers, monkeypatch):
    import copy
    import pickle
    import threading

    lock = threading.Lock()
    func = get_registry().get("huggingface").create(name="first-model")
    func._model._unpickleable = lock
    func._tokenizer._unpickleable = lock
    initial_calls = len(fake_transformers.model_calls)

    deep_copied = copy.deepcopy(func)
    model_deep_copied = func.model_copy(deep=True)
    unpickled = pickle.loads(pickle.dumps(func))
    assert len(fake_transformers.model_calls) == initial_calls

    for clone in (deep_copied, model_deep_copied, unpickled):
        assert clone.compute_query_embeddings("hello") == [[5.0] * NDIMS]
    assert len(fake_transformers.model_calls) == initial_calls + 3

    func.batch_size = 4
    assert len(fake_transformers.model_calls) == initial_calls + 3
    func.name = "second-model"
    assert func.compute_query_embeddings("hello") == [[5.0] * NDIMS]
    assert fake_transformers.model_calls[-1][0] == ("second-model",)
    assert func.safe_model_dump()["name"] == "second-model"


def test_false_var_assignment_does_not_approve_remote_code(
    fake_transformers, monkeypatch
):
    from lancedb.embeddings.base import UntrustedEmbeddingFunction

    registry = get_registry()
    monkeypatch.setattr(registry, "_allowed_remote_code", set())
    registry.set_var("transformers_false_flag", "false", secret=False)
    func = registry.get("huggingface").create(name="org/unapproved", revision="rev1")
    assert not registry._remote_code_allowed(*func.remote_code_model())

    func.trust_remote_code = "$var:transformers_false_flag"
    assert func.trust_remote_code is False
    restored = registry._restore(
        "huggingface",
        {"name": func.name, "revision": func.revision, "trust_remote_code": True},
    )
    assert isinstance(restored, UntrustedEmbeddingFunction)


def test_mutation_during_load_cannot_publish_old_backend(
    fake_transformers, monkeypatch
):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    func = get_registry().get("huggingface").create(name="first", revision="v1")
    func.revision = "v2"
    backend = transformers_module.attempt_import_or_raise("transformers")
    orig_from_pretrained = backend.AutoModel.from_pretrained
    entered = threading.Event()
    proceed = threading.Event()

    def gated_load(*args, **kwargs):
        if kwargs.get("revision") == "v2":
            entered.set()
            assert proceed.wait(timeout=5)
        model = orig_from_pretrained(*args, **kwargs)
        model.loaded_revision = kwargs["revision"]
        return model

    monkeypatch.setattr(backend.AutoModel, "from_pretrained", gated_load)
    assigned = threading.Event()

    def mutate():
        func.revision = "v3"
        assigned.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(func.ndims)
        assert entered.wait(timeout=5)
        assignment = pool.submit(mutate)
        assert assigned.wait(timeout=5)
        proceed.set()
        assert future.result(timeout=5) == NDIMS
        assignment.result(timeout=5)

    assert func.ndims() == NDIMS
    assert func._model.loaded_revision == "v3"


def test_concurrent_cold_initialization_loads_once(fake_transformers, monkeypatch):
    import copy
    import threading

    original = (
        get_registry()
        .get("huggingface")
        .create(batch_size=1, max_concurrency=4, max_retries=0)
    )
    func = copy.deepcopy(original)
    count = len(fake_transformers.model_calls)
    init = _FakeModel.__init__
    duplicate = threading.Event()

    def load(self, torch):
        init(self, torch)
        if len(fake_transformers.model_calls) > count + 1:
            duplicate.set()
        duplicate.wait(timeout=0.3)

    monkeypatch.setattr(_FakeModel, "__init__", load)
    fake_transformers.torch.no_grad_active = True
    monkeypatch.setattr(fake_transformers.torch, "no_grad", nullcontext)
    assert (
        func.compute_source_embeddings_with_retry(["hello"] * 4) == [[5.0] * NDIMS] * 4
    )
    assert len(fake_transformers.model_calls) == count + 1


@pytest.mark.parametrize("alias", ["huggingface", "colbert"])
@pytest.mark.parametrize("pad_token", [None, "<pad>"])
def test_transformers_without_pad_token_source_and_query(
    fake_transformers, monkeypatch, alias, pad_token
):
    tokenizer = _FakeTokenizer(pad_token=pad_token, max_length=6)
    backend = transformers_module.attempt_import_or_raise("transformers")
    monkeypatch.setattr(
        backend.AutoTokenizer,
        "from_pretrained",
        lambda *args, **kwargs: tokenizer,
    )

    warn_ctx = (
        pytest.warns(DeprecationWarning, match="mean-pooled.*pylate")
        if alias == "colbert"
        else nullcontext()
    )
    with warn_ctx:
        func = get_registry().get(alias).create(name="fake-model")

    assert func.ndims() == NDIMS
    embeddings = func.compute_source_embeddings(
        ["hello", "", None, "world!", "0123456789"]
    )
    assert embeddings == [
        [5.0] * NDIMS,
        [0.0] * NDIMS,
        None,
        [6.0] * NDIMS,
        [6.0] * NDIMS,
    ]
    assert func.compute_query_embeddings("hello") == [[5.0] * NDIMS]

    expected_kwargs = {
        "return_tensors": "pt",
        "padding": False,
        "truncation": True,
    }
    assert tokenizer.calls == [
        ("hello", expected_kwargs),
        ("", expected_kwargs),
        ("world!", expected_kwargs),
        ("0123456789", expected_kwargs),
        ("hello", expected_kwargs),
    ]


def test_transformers_explicitly_disables_default_tokenizer_padding(
    fake_transformers, monkeypatch
):
    tokenizer = _FakeTokenizer(pad_token=None, default_padding=True)
    backend = transformers_module.attempt_import_or_raise("transformers")
    monkeypatch.setattr(
        backend.AutoTokenizer,
        "from_pretrained",
        lambda *args, **kwargs: tokenizer,
    )

    func = get_registry().get("huggingface").create(name="fake-model")

    assert func.compute_source_embeddings(["hello", "world!"]) == [
        [5.0] * NDIMS,
        [6.0] * NDIMS,
    ]
    assert func.compute_query_embeddings("hello") == [[5.0] * NDIMS]
    assert len(tokenizer.calls) == 3
    assert all(kwargs["padding"] is False for _, kwargs in tokenizer.calls)


def test_transformers_table_add_and_search_without_pad_token(
    tmp_path, fake_transformers, monkeypatch
):
    tokenizer = _FakeTokenizer(pad_token=None)
    backend = transformers_module.attempt_import_or_raise("transformers")
    monkeypatch.setattr(
        backend.AutoTokenizer,
        "from_pretrained",
        lambda *args, **kwargs: tokenizer,
    )

    func = get_registry().get("huggingface").create(name="fake-model", max_retries=0)
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("vector", pa.list_(pa.float32(), NDIMS)),
        ]
    )
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=schema, embedding_functions=[config])

    table.add(
        [{"text": "hello"}, {"text": ""}, {"text": None}, {"text": "world!"}],
        on_bad_vectors="null",
    )

    rows = table.to_arrow().sort_by("text")
    assert table.count_rows() == 4
    assert rows["text"].to_pylist() == ["", "hello", "world!", None]
    assert rows["vector"].to_pylist() == [
        [0.0] * NDIMS,
        [5.0] * NDIMS,
        [6.0] * NDIMS,
        None,
    ]
    results = table.search("hello").limit(1).to_list()
    assert results[0]["text"] == "hello"
