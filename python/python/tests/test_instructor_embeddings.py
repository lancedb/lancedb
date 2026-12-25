# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import copy
import pickle
import sys
import threading
import types
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pytest

from lancedb.embeddings import get_registry


class FakeSentenceTransformer:
    """Stands in for sentence_transformers.SentenceTransformer.

    Each encode() call returns the next array from ``results`` when one was
    supplied, so a test can return fewer or more embeddings than the prompt
    group asked for. With ``results=None`` it returns one embedding per text.
    """

    def __init__(self, name, device, results):
        self.name = name
        self.device = device
        self.results = results
        self.calls = []

    def set_pooling_include_prompt(self, include_prompt):
        self.include_prompt = include_prompt

    def encode(self, texts, prompt, **kwargs):
        self.calls.append((texts, prompt))
        if self.results is None:
            return np.array([[len(text)] for text in texts], dtype=float)
        return self.results.pop(0)


def _fake_instructor(monkeypatch, results=None):
    from lancedb.embeddings.instructor import InstructorEmbeddingFunction

    model = FakeSentenceTransformer("org/instructor-model", "cpu", results)
    monkeypatch.setattr(InstructorEmbeddingFunction, "get_model", lambda self: model)
    return (
        get_registry()
        .get("instructor")
        .create(
            name="org/instructor-model",
            source_instruction="Represent the document: ",
            query_instruction="Represent the question: ",
        )
    )


@pytest.mark.parametrize("second", [[0.0, 1.0], [0.0, 0.0, 1.0]])
def test_instructor_mutation_does_not_reuse_stale_model(monkeypatch, second):
    first = [1.0, 0.0]

    class Model(FakeSentenceTransformer):
        def __init__(self, name, device):
            super().__init__(name, device, None)

        def encode(self, texts, **kwargs):
            vector = first if self.name == "org/first" else second
            return np.array([vector] * len(texts))

    monkeypatch.setattr(
        "lancedb.embeddings.instructor.attempt_import_or_raise",
        lambda *args: SimpleNamespace(SentenceTransformer=Model),
    )
    provider = get_registry().get("instructor")
    changed = provider.create(name="org/first")
    original = provider.create(name="org/first")
    assert changed.ndims() == 2
    assert original.ndims() == 2
    assert original.get_model() is changed.get_model()

    changed.name = "org/second"
    fresh = provider.create(name="org/second")
    assert fresh.ndims() == len(second)
    np.testing.assert_array_equal(fresh.compute_query_embeddings("hello")[0], second)
    assert changed.ndims() == len(second)
    assert changed.get_model() is fresh.get_model()
    assert original.ndims() == 2
    np.testing.assert_array_equal(
        original.compute_source_embeddings(["hello"])[0], first
    )


def test_instructor_rejects_group_with_too_few_embeddings(monkeypatch):
    # One group of two texts; the model returns a single embedding.
    instructor = _fake_instructor(monkeypatch, results=[np.zeros((1, 3))])

    with pytest.raises(ValueError, match="returned 1 embeddings for 2 texts"):
        instructor.generate_embeddings(["a", "b"])


def test_instructor_rejects_group_with_too_many_embeddings(monkeypatch):
    # One text; the model returns three embeddings. The excess used to be
    # dropped silently by zip().
    instructor = _fake_instructor(monkeypatch, results=[np.zeros((3, 3))])

    with pytest.raises(ValueError, match="returned 3 embeddings for 1 texts"):
        instructor.generate_embeddings(["a"])


def test_instructor_rejects_only_the_mismatched_prompt_group(monkeypatch):
    # Two prompt groups; only the second one returns the wrong count.
    instructor = _fake_instructor(
        monkeypatch,
        results=[np.zeros((2, 3)), np.zeros((4, 3))],
    )

    with pytest.raises(ValueError, match="returned 4 embeddings for 2 texts"):
        instructor.generate_embeddings(
            [
                ["Represent the question: ", "a"],
                ["Represent the question: ", "b"],
                ["Represent the document: ", "c"],
                ["Represent the document: ", "d"],
            ]
        )

    model = instructor.get_model()
    assert [prompt for _, prompt in model.calls] == [
        "Represent the question: ",
        "Represent the document: ",
    ]


def test_instructor_rejects_mismatched_count_with_null_source_texts(monkeypatch):
    instructor = _fake_instructor(monkeypatch, results=[np.zeros((1, 3))])

    with pytest.raises(ValueError, match="returned 1 embeddings for 2 texts"):
        instructor.compute_source_embeddings(pa.array([" first", None, "second "]))


@pytest.mark.parametrize(
    ("texts", "result"),
    [
        (["a"], np.array([7.0])),
        (["a", "b"], np.array([7.0, 8.0])),
        (["a"], np.array(7.0)),
        (["a", "b"], np.zeros((2, 1, 3))),
        (["a", "b"], np.zeros((2, 0))),
        (["a"], np.array([["a", "b"]])),
        (["a"], np.array([[True, False]])),
        (["a"], np.array([[1, 2]], dtype="timedelta64[D]")),
        (["a", "b"], [7.0, 8.0]),
    ],
)
def test_instructor_rejects_non_2d_embeddings(monkeypatch, texts, result):
    instructor = _fake_instructor(monkeypatch, results=[result])

    with pytest.raises(ValueError):
        instructor.generate_embeddings(texts)


def test_instructor_error_omits_instruction_prompt(monkeypatch):
    secret_prompt = "SYNTHETIC_PRIVATE_INSTRUCTION"
    instructor = _fake_instructor(
        monkeypatch, results=[np.zeros((1, 3)), np.array([7.0])]
    )

    with pytest.raises(
        ValueError, match="returned 1 embeddings for 2 texts"
    ) as exc_count:
        instructor.generate_embeddings([[secret_prompt, "a"], [secret_prompt, "b"]])
    assert secret_prompt not in str(exc_count.value)

    with pytest.raises(ValueError) as exc_shape:
        instructor.generate_embeddings([[secret_prompt, "a"]])
    assert secret_prompt not in str(exc_shape.value)


@pytest.mark.parametrize(
    "method",
    [
        "generate_embeddings",
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
    ],
)
def test_instructor_empty_input_does_not_load_model(monkeypatch, method):
    from lancedb.embeddings.instructor import InstructorEmbeddingFunction

    def unexpected_load(self):
        pytest.fail("empty inputs do not require a model")

    monkeypatch.setattr(InstructorEmbeddingFunction, "get_model", unexpected_load)
    func = InstructorEmbeddingFunction(max_retries=0)
    assert getattr(func, method)([]) == []


@pytest.mark.parametrize(
    "item", [["prompt"], ["prompt", "text", "extra"], [1, "text"], ["prompt", 1]]
)
def test_instructor_rejects_malformed_instruction_pair(monkeypatch, item):
    func = _fake_instructor(monkeypatch)
    model = func.get_model()
    with pytest.raises(ValueError, match="instruction and text strings"):
        func.generate_embeddings([item])
    assert model.calls == []


@pytest.mark.parametrize(
    "method",
    [
        "generate_embeddings",
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
    ],
)
def test_instructor_rejects_inconsistent_width_between_prompt_groups(
    monkeypatch, method
):
    instructor = _fake_instructor(
        monkeypatch, results=[np.ones((1, 2)), np.ones((1, 3))]
    )
    instructor.max_retries = 0
    texts = [["first prompt", "a"], ["second prompt", "b"]]
    with pytest.raises(ValueError, match="inconsistent embedding widths"):
        getattr(instructor, method)(texts)


def test_instructor_equal_width_prompt_groups_keep_input_order(monkeypatch):
    instructor = _fake_instructor(
        monkeypatch,
        results=[np.array([[1.0, 2.0], [5.0, 6.0]]), np.array([[3.0, 4.0]])],
    )
    result = instructor.generate_embeddings(
        [["first", "a"], ["second", "b"], ["first", "c"]]
    )
    assert result == [[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]]


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf")])
@pytest.mark.parametrize("as_array", [False, True])
@pytest.mark.parametrize(
    "method",
    ["generate_embeddings", "compute_source_embeddings", "compute_query_embeddings"],
)
def test_instructor_rejects_nonfinite_embedding_values(
    monkeypatch, value, as_array, method
):
    result = [[1.0, value]]
    if as_array:
        result = np.array(result)
    model = _fake_instructor(monkeypatch, results=[result])
    inputs = "text" if method == "compute_query_embeddings" else ["text"]
    with pytest.raises(ValueError, match="non-finite embedding values"):
        getattr(model, method)(inputs)


def test_instructor_many_groups(monkeypatch):
    class Prompt(str):
        comparisons = 0
        __hash__ = str.__hash__

        def __eq__(self, other):
            Prompt.comparisons += 1
            return super().__eq__(other)

    instructor = _fake_instructor(monkeypatch)
    pairs = [(Prompt(str(i)), str(i)) for i in range(64)]
    pairs.append((Prompt("0"), "last"))
    result = instructor.generate_embeddings(pairs)
    assert result == [[len(text)] for _, text in pairs]
    assert len(instructor.get_model().calls) == 64
    assert Prompt.comparisons < len(pairs) * 2


@pytest.mark.parametrize(
    "text, instruction", [(None, "a"), (b"text", "a"), ("text", 1)]
)
def test_instructor_invalid_plain_input(monkeypatch, text, instruction):
    instructor = _fake_instructor(monkeypatch)
    with pytest.raises(ValueError, match="strings"):
        instructor.generate_embeddings(
            [["valid", "first"], text], instruction=instruction
        )
    assert instructor.get_model().calls == []


@pytest.mark.parametrize("text", ["hello", np.array("hello"), np.str_("hello")])
def test_instructor_direct_single_text(monkeypatch, text):
    func = _fake_instructor(monkeypatch)
    assert func.generate_embeddings(text, instruction="query: ") == [[5.0]]
    assert func.get_model().calls == [(["hello"], "query: ")]


def test_instructor_masked_output_rows(monkeypatch):
    result = np.ma.array([[1.0, 2.0]], mask=[[False, True]])
    func = _fake_instructor(monkeypatch, results=[result])
    with pytest.raises(ValueError, match="invalid"):
        func.generate_embeddings(["text"])


@pytest.mark.parametrize("retry_after_failure", [False, True])
def test_instructor_concurrent_model_loading(monkeypatch, retry_after_failure):
    loads = []
    failed_attempts = 0
    load_lock = threading.Lock()
    duplicate = threading.Event()
    encode_barrier = threading.Barrier(4, timeout=5)
    fail_loads = retry_after_failure

    class CountingInstructorModel:
        def __init__(self, name, device):
            nonlocal failed_attempts
            if fail_loads:
                with load_lock:
                    failed_attempts += 1
                raise OSError("offline")
            with load_lock:
                loads.append((name, device))
                count = len(loads)
            if count == 1:
                duplicate.wait(timeout=0.2)
            else:
                duplicate.set()
            self.include_prompt = None

        def set_pooling_include_prompt(self, include_prompt):
            self.include_prompt = include_prompt

        def encode(self, texts, prompt, **kwargs):
            encode_barrier.wait()
            return np.array([[float(len(text)), 1.0] for text in texts])

    fake_st = types.ModuleType("sentence_transformers")
    fake_st.SentenceTransformer = CountingInstructorModel
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_st)
    monkeypatch.setitem(sys.modules, "torch", types.ModuleType("torch"))

    func = (
        get_registry()
        .get("instructor")
        .create(
            name=f"org/instructor-concurrent-{retry_after_failure}",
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
    assert func.get_model().include_prompt is False
    assert first == expected
    assert second == expected

    for clone in (
        pickle.loads(pickle.dumps(func)),
        copy.deepcopy(func),
        func.model_copy(deep=True),
    ):
        assert clone.compute_source_embeddings_with_retry(texts) == expected
    assert len(loads) == 1


def test_instructor_concurrent_ndims_and_embedding_loads_model_once(monkeypatch):
    loads = []
    foo_probes = 0
    state_lock = threading.Lock()
    start = threading.Barrier(4, timeout=5)
    duplicate_load = threading.Event()
    duplicate_probe = threading.Event()

    class CountingInstructorModel:
        def __init__(self, name, device):
            with state_lock:
                loads.append((name, device))
                count = len(loads)
            if count == 1:
                duplicate_load.wait(timeout=0.2)
            else:
                duplicate_load.set()
            self.include_prompt = None

        def set_pooling_include_prompt(self, include_prompt):
            self.include_prompt = include_prompt

        def encode(self, texts, prompt, **kwargs):
            nonlocal foo_probes
            if texts == ["foo"]:
                with state_lock:
                    foo_probes += 1
                    probe_count = foo_probes
                if probe_count == 1:
                    duplicate_probe.wait(timeout=0.05)
                else:
                    duplicate_probe.set()
            return np.array([[float(len(text)), 1.0] for text in texts])

    fake_st = types.ModuleType("sentence_transformers")
    fake_st.SentenceTransformer = CountingInstructorModel
    monkeypatch.setitem(sys.modules, "sentence_transformers", fake_st)
    monkeypatch.setitem(sys.modules, "torch", types.ModuleType("torch"))

    func = (
        get_registry()
        .get("instructor")
        .create(name="org/instructor-concurrent-ndims", max_retries=0)
    )

    def run_ndims():
        start.wait()
        return func.ndims()

    def run_embed():
        start.wait()
        return func.compute_source_embeddings(["hello"])

    with ThreadPoolExecutor(max_workers=4) as pool:
        ndims_futures = [pool.submit(run_ndims) for _ in range(2)]
        embed_futures = [pool.submit(run_embed) for _ in range(2)]
        ndims_results = [future.result(timeout=5) for future in ndims_futures]
        embed_results = [future.result(timeout=5) for future in embed_futures]

    assert len(loads) == 1
    assert not duplicate_load.is_set()
    assert foo_probes == 1
    assert not duplicate_probe.is_set()
    assert func.get_model().include_prompt is False
    assert ndims_results == [2, 2]
    assert embed_results == [[[5.0, 1.0]], [[5.0, 1.0]]]


@pytest.mark.parametrize("value", [1e100, -1e100])
@pytest.mark.parametrize("as_array", [True, False])
def test_instructor_encoder_range(monkeypatch, value, as_array):
    result = [[0.0, value]]
    func = _fake_instructor(
        monkeypatch, results=[np.array(result) if as_array else result]
    )
    with pytest.raises(ValueError, match="float32"):
        func.generate_embeddings(["text"])


@pytest.mark.parametrize("as_array", [True, False])
def test_instructor_float16_range(monkeypatch, as_array):
    result = [[np.float16(0.5), np.float16(-0.25)]]
    func = _fake_instructor(
        monkeypatch, results=[np.array(result) if as_array else result]
    )
    with np.errstate(over="raise"):
        assert func.generate_embeddings(["text"]) == result
