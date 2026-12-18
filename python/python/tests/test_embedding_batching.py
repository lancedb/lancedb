# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import threading
import time
from types import SimpleNamespace
from typing import ClassVar, List
from unittest.mock import MagicMock, patch

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.embeddings import utils
from lancedb.embeddings.base import TextEmbeddingFunction
from lancedb.embeddings.registry import get_registry, register
from lancedb.pydantic import LanceModel, Vector


@pytest.fixture(autouse=True)
def isolated_embedding_registry(monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", registry._functions.copy())


@pytest.fixture(autouse=True)
def no_retry_sleep(monkeypatch):
    # Retries back off for seconds; keep the tests fast.
    monkeypatch.setattr(
        utils, "time", SimpleNamespace(sleep=lambda _: None, time=time.time)
    )


class StatusError(Exception):
    def __init__(self, status_code):
        super().__init__(f"HTTP {status_code}")
        self.status_code = status_code


def make_function(embed=None, **settings):
    """
    A text embedding function that embeds a text as `[len(text), 1.0]`, recording
    every `generate_embeddings` call. `embed(texts)` runs first and may fail or wait.
    """
    calls = []
    state = {"active": 0, "peak": 0}
    lock = threading.Lock()

    class Recording(TextEmbeddingFunction):
        def ndims(self):
            return 2

        def generate_embeddings(self, texts, *args, **kwargs):
            with lock:
                calls.append(list(texts))
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            try:
                if embed is not None:
                    embed(texts)
                return [np.array([float(len(t)), 1.0]) for t in texts]
            finally:
                with lock:
                    state["active"] -= 1

    return Recording(**settings), calls, state


TEXTS = ["a" * (i + 1) for i in range(7)]


def lengths(embeddings):
    return [None if e is None else int(e[0]) for e in embeddings]


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
@pytest.mark.parametrize("concurrency", [1, 2])
def test_image_embedding_concurrency_bounds_model_calls(
    provider, method, concurrency, monkeypatch
):
    func = (
        get_registry()
        .get(provider)
        .model_construct(batch_size=3, max_concurrency=concurrency, max_retries=0)
    )
    active = peak = 0
    lock = threading.Lock()

    def encode(self, image):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(0.02)
            return [float(image)]
        finally:
            with lock:
                active -= 1

    monkeypatch.setattr(type(func), "generate_image_embedding", encode)
    result = getattr(func, method)(["1", "2", None, "3", "4", "5"])
    assert result == [[1.0], [2.0], None, [3.0], [4.0], [5.0]]
    assert peak == concurrency


def test_whole_input_is_one_call_without_batch_size():
    func, calls, _ = make_function()
    result = func.compute_source_embeddings_with_retry(pa.array(TEXTS))
    assert [len(c) for c in calls] == [7]
    assert lengths(result) == [1, 2, 3, 4, 5, 6, 7]


@pytest.mark.parametrize(
    "to_input",
    [
        pa.array,
        lambda texts: pa.chunked_array([texts[:2], texts[2:]]),
        list,
        tuple,
        lambda texts: np.array(texts, dtype=object),
    ],
    ids=["array", "chunked", "list", "tuple", "ndarray"],
)
def test_input_is_split_into_slices_in_order(to_input):
    func, calls, _ = make_function(batch_size=3)
    result = func.compute_source_embeddings_with_retry(to_input(TEXTS))
    assert [len(c) for c in calls] == [3, 3, 1]
    assert lengths(result) == [1, 2, 3, 4, 5, 6, 7]


@pytest.mark.parametrize(
    "method",
    [
        "compute_source_embeddings",
        "compute_source_embeddings_with_retry",
        "compute_query_embeddings",
        "compute_query_embeddings_with_retry",
    ],
)
def test_numpy_scalar_array_is_one_embedding_input(method):
    func, calls, _ = make_function(batch_size=3, max_retries=0)
    compute = getattr(func, method)
    assert lengths(compute(np.array("hello"))) == [5]
    assert lengths(compute(np.array(None, dtype=object))) == [None]
    assert calls == [["hello"]]


def test_keyword_inputs_are_batched_in_order():
    func, calls, _ = make_function(batch_size=3)
    result = func.compute_source_embeddings_with_retry(texts=pa.array(TEXTS))
    assert [len(c) for c in calls] == [3, 3, 1]
    assert lengths(result) == [1, 2, 3, 4, 5, 6, 7]


def test_input_that_fits_is_not_split_and_strings_are_passed_through():
    func, calls, _ = make_function(batch_size=10)
    func.compute_source_embeddings_with_retry(pa.array(TEXTS))
    func.compute_source_embeddings_with_retry("a single text")
    assert [len(c) for c in calls] == [7, 1]


def test_keyword_batches_preserve_other_arguments():
    seen = []

    class KeywordOnly(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts, *args, **kwargs):
            return [np.zeros(1) for _ in texts]

        def compute_source_embeddings(self, *, inputs, mode):
            seen.append((len(inputs), mode))
            return super().compute_source_embeddings(inputs)

    func = KeywordOnly(batch_size=3)
    func.compute_source_embeddings_with_retry(mode="doc", inputs=TEXTS)
    assert seen == [(3, "doc"), (3, "doc"), (1, "doc")]


def test_extra_arguments_reach_every_slice():
    seen = []

    class WithKwargs(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts, *args, **kwargs):
            return [np.zeros(1) for _ in texts]

        def compute_source_embeddings(self, texts, *args, **kwargs):
            seen.append((len(texts), args, kwargs))
            return super().compute_source_embeddings(texts)

    func = WithKwargs(batch_size=2)
    func.compute_source_embeddings_with_retry(pa.array(TEXTS), "x", mode="doc")
    assert seen == [(2, ("x",), {"mode": "doc"})] * 3 + [(1, ("x",), {"mode": "doc"})]


def test_failed_slice_is_retried_without_repeating_finished_slices():
    attempts = {"second": 0}

    def embed(texts):
        if texts[0] == TEXTS[3]:
            attempts["second"] += 1
            if attempts["second"] == 1:
                raise StatusError(503)

    func, calls, _ = make_function(embed, batch_size=3, max_retries=2)
    result = func.compute_source_embeddings_with_retry(pa.array(TEXTS))
    assert lengths(result) == [1, 2, 3, 4, 5, 6, 7]
    # The first and last slice ran once; only the slice that failed ran twice.
    assert [c[0] for c in calls] == [TEXTS[0], TEXTS[3], TEXTS[3], TEXTS[6]]


def test_permanent_error_is_not_retried_and_stops_later_slices():
    def embed(texts):
        raise StatusError(400)

    func, calls, _ = make_function(embed, batch_size=3)
    with pytest.raises(StatusError):
        func.compute_source_embeddings_with_retry(pa.array(TEXTS))
    assert len(calls) == 1


def test_slices_run_concurrently_and_results_keep_input_order():
    barrier = threading.Barrier(3, timeout=10)

    def embed(texts):
        barrier.wait()  # only passes once all three slices are in flight
        if texts[0] == TEXTS[0]:
            time.sleep(0.1)  # the first slice finishes last

    func, calls, state = make_function(embed, batch_size=2, max_concurrency=3)
    result = func.compute_source_embeddings_with_retry(pa.array(TEXTS[:6]))
    assert state["peak"] == 3
    assert lengths(result) == [1, 2, 3, 4, 5, 6]


def test_concurrency_is_capped_by_max_concurrency():
    def embed(texts):
        time.sleep(0.02)

    func, _, state = make_function(embed, batch_size=1, max_concurrency=2)
    func.compute_source_embeddings_with_retry(pa.array(TEXTS))
    assert state["peak"] == 2


def test_failure_cancels_slices_that_have_not_started():
    def embed(texts):
        if texts[0] == TEXTS[0]:
            raise StatusError(400)
        time.sleep(0.05)

    texts = ["t"] * 40
    texts[0] = TEXTS[0]
    func, calls, _ = make_function(embed, batch_size=1, max_concurrency=2)
    with pytest.raises(StatusError):
        func.compute_source_embeddings_with_retry(pa.array(texts))
    assert len(calls) < 10


def test_failure_stops_queued_slices_while_an_earlier_slice_is_still_running():
    failed = threading.Event()

    def embed(texts):
        if texts[0] == "t0":
            assert failed.wait(5)  # still running when the second slice fails
            time.sleep(0.1)
        elif texts[0] == "t1":
            failed.set()
            raise StatusError(400)

    func, calls, _ = make_function(embed, batch_size=1, max_concurrency=2)
    with pytest.raises(StatusError):
        func.compute_source_embeddings_with_retry(
            pa.array([f"t{i}" for i in range(20)])
        )
    assert [c[0] for c in calls] == ["t0", "t1"]


@pytest.mark.parametrize("failing", ["t0", "t1"])
def test_failure_stops_retries_of_slices_that_are_already_running(failing, monkeypatch):
    # Back off long enough for the other slice to fail in the meantime.
    monkeypatch.setattr(utils.time, "sleep", lambda _: time.sleep(0.2))
    attempts = []
    retrying_started = threading.Event()

    def embed(texts):
        if texts[0] == failing:
            assert retrying_started.wait(5)
            raise StatusError(400)
        attempts.append(texts[0])
        retrying_started.set()
        raise StatusError(503)

    func, _, _ = make_function(embed, batch_size=1, max_concurrency=2, max_retries=7)
    # The permanent error is raised, also when the retrying slice comes first.
    with pytest.raises(StatusError) as error:
        func.compute_source_embeddings_with_retry(pa.array(["t0", "t1"]))
    assert error.value.status_code == 400
    assert len(attempts) == 1


@pytest.mark.parametrize("provider", ["nvidia", "assetfeed", "cohere", "bedrock-text"])
@pytest.mark.parametrize("failing", ["t0", "t1"])
def test_provider_failure_stops_other_requests_retrying(provider, failing, monkeypatch):
    import json

    monkeypatch.setattr(utils.time, "sleep", lambda _: time.sleep(0.2))
    started = threading.Event()
    attempts = []

    def request(text):
        if text == failing:
            assert started.wait(5)
            raise StatusError(400)
        attempts.append(text)
        started.set()
        raise StatusError(503)

    options = dict(batch_size=1, max_concurrency=2, max_retries=7)
    if provider == "cohere":
        options.update(
            name="test-cohere-deployment",
            base_url="https://example.invalid/cohere",
            output_dimension=256,
            api_key="test-key",
        )
    func = get_registry().get(provider)(**options)
    if provider in ("nvidia", "assetfeed"):
        func.__dict__["_client"] = SimpleNamespace()
        monkeypatch.setattr(
            type(func), "_request", lambda self, batch, input_type: request(batch[0])
        )
    elif provider == "cohere":
        func.__dict__["_v2_client"] = SimpleNamespace(
            embed=lambda *, texts, **kwargs: request(texts[0])
        )
    else:
        func.__dict__["client"] = SimpleNamespace(
            invoke_model=lambda **kwargs: request(
                json.loads(kwargs["body"])["inputText"]
            )
        )

    # Bedrock wraps its original HTTP error in ValueError.
    with pytest.raises((StatusError, ValueError), match="HTTP 400"):
        func.compute_source_embeddings_with_retry(["t0", "t1"])
    assert len(attempts) == 1


def test_first_failure_in_input_order_is_raised():
    def embed(texts):
        raise StatusError(400 + int(texts[0][1:]))

    func, _, _ = make_function(embed, batch_size=1, max_concurrency=1)
    with pytest.raises(StatusError) as sequential:
        func.compute_source_embeddings_with_retry(pa.array(["t1", "t2"]))
    func, _, _ = make_function(embed, batch_size=1, max_concurrency=2)
    with pytest.raises(StatusError) as concurrent:
        func.compute_source_embeddings_with_retry(pa.array(["t1", "t2"]))
    assert sequential.value.status_code == concurrent.value.status_code == 401


def test_wrong_number_of_embeddings_is_an_error():
    class Short(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts, *args, **kwargs):
            return [np.zeros(1) for _ in texts[:-1]]

    with pytest.raises(ValueError, match="returned 2 embeddings for 3 inputs"):
        Short(batch_size=3).compute_source_embeddings_with_retry(pa.array(TEXTS))


@pytest.mark.parametrize(
    ("batch_size", "by_keyword"), [(None, False), (None, True), (3, False)]
)
def test_wrong_number_of_embeddings_is_an_error_without_slicing(batch_size, by_keyword):
    class Short(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts, *args, **kwargs):
            return [np.zeros(1) for _ in texts[:-1]]

    kwargs = {"texts": pa.array(TEXTS[:3])} if by_keyword else {}
    args = () if by_keyword else (pa.array(TEXTS[:3]),)

    with pytest.raises(ValueError, match="returned 2 embeddings for 3 inputs"):
        Short(batch_size=batch_size).compute_source_embeddings_with_retry(
            *args, **kwargs
        )


def test_null_texts_are_not_embedded_and_keep_their_position():
    func, calls, _ = make_function()
    result = func.compute_source_embeddings(pa.array(["a", None, "bb", None]))
    assert calls == [["a", "bb"]]
    assert lengths(result) == [1, None, 2, None]


def test_all_null_texts_skip_the_function():
    func, calls, _ = make_function()
    assert func.compute_source_embeddings(pa.array([None, None], pa.string())) == [
        None,
        None,
    ]
    assert calls == []


def test_missing_embeddings_for_present_texts_are_an_error():
    class Short(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts, *args, **kwargs):
            return [np.zeros(1)]

    with pytest.raises(ValueError, match="returned 1 embeddings for 2 inputs"):
        Short().compute_source_embeddings(pa.array(["a", None, "b"]))


@pytest.mark.parametrize("count", [0, 2])
@pytest.mark.parametrize(
    "method",
    [
        "compute_source_embeddings",
        "compute_query_embeddings",
        "compute_query_embeddings_with_retry",
    ],
)
def test_direct_text_embeddings_reject_wrong_count(count, method):
    class IncorrectCount(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts, *args, **kwargs):
            return [np.zeros(1) for _ in range(count)]

    with pytest.raises(ValueError, match=f"returned {count} embeddings for 1 inputs"):
        getattr(IncorrectCount(max_retries=0), method)("hello")


def test_direct_text_embeddings_preserve_array_result():
    class ArrayResult(TextEmbeddingFunction):
        def ndims(self):
            return 1

        def generate_embeddings(self, texts, *args, **kwargs):
            return np.zeros((len(texts), 1))

    result = ArrayResult().compute_source_embeddings(["a", "b"])
    assert isinstance(result, np.ndarray)
    assert result.shape == (2, 1)


@pytest.mark.parametrize("bad", [{"batch_size": 0}, {"max_concurrency": 0}])
def test_invalid_settings_are_rejected(bad):
    with pytest.raises(ValueError):
        make_function(**bad)


@pytest.mark.parametrize(
    "embedding_name",
    ["colpali", "instructor", "open-clip", "siglip"],
)
@pytest.mark.parametrize("bad_batch_size", [0, -1])
def test_subclass_batch_size_override_rejects_non_positive(
    embedding_name, bad_batch_size
):
    from pydantic import ValidationError

    with pytest.raises(ValidationError, match="batch_size"):
        get_registry().get(embedding_name).create(batch_size=bad_batch_size)


@pytest.mark.parametrize("bad_batch_size", [0, -1])
def test_slice_bounds_rejects_non_positive_batch_size(bad_batch_size):
    from lancedb.embeddings.base import _slice_bounds

    with pytest.raises(ValueError, match="batch_size must be greater than 0"):
        _slice_bounds(["a", "b"], bad_batch_size)


# OpenAI


class FakeBadRequest(Exception):
    pass


def openai_function(poison=(), limit=2048, **settings):
    """An OpenAI embedding function over a stub client that enforces `limit`."""
    func = (
        get_registry()
        .get("openai")
        .create(name="text-embedding-3-small", dim=2, **settings)
    )
    requests = []

    def create(input, model=None, **kwargs):
        requests.append(len(input))
        if len(input) > limit or any(text in poison for text in input):
            raise FakeBadRequest("rejected")
        data = [
            SimpleNamespace(index=i, embedding=[float(len(text)), 1.0])
            for i, text in enumerate(input)
        ]
        return SimpleNamespace(data=data)

    client = MagicMock()
    client.embeddings.create.side_effect = create
    fake_module = SimpleNamespace(
        BadRequestError=FakeBadRequest,
        AuthenticationError=type("AuthenticationError", (Exception,), {}),
    )
    return func, client, fake_module, requests


def run_openai(func, client, fake_module, texts):
    with (
        patch(
            "lancedb.embeddings.openai.attempt_import_or_raise",
            return_value=fake_module,
        ),
        patch.object(type(func), "_openai_client", new_callable=lambda: client),
    ):
        return func.compute_source_embeddings_with_retry(pa.array(texts))


def test_openai_sends_requests_of_at_most_batch_size():
    func, client, module, requests = openai_function()
    assert func.batch_size == 256
    texts = [f"text {i}" for i in range(5000)]
    result = run_openai(func, client, module, texts)
    assert requests == [256] * 19 + [136]
    assert [int(e[0]) for e in result] == [len(t) for t in texts]


def test_openai_batch_size_follows_the_setting():
    func, client, module, requests = openai_function(batch_size=100)
    run_openai(func, client, module, [f"text {i}" for i in range(250)])
    assert requests == [100, 100, 50]


def test_openai_one_rejected_text_costs_a_few_requests_not_one_per_text():
    texts = [f"text {i}" for i in range(600)]
    func, client, module, requests = openai_function(poison={texts[300]})
    result = run_openai(func, client, module, texts)
    assert result[300] is None
    assert all(r is not None for i, r in enumerate(result) if i != 300)
    # Two clean slices plus one slice that is halved down to the bad text.
    assert len(requests) < 30


def test_openai_batch_size_above_the_api_limit_is_rejected():
    with pytest.raises(ValueError):
        get_registry().get("openai").create(batch_size=4096)


# End to end


@register("batching-recorder")
class BatchingRecorder(TextEmbeddingFunction):
    sizes: ClassVar[List[int]] = []

    def ndims(self):
        return 2

    def generate_embeddings(self, texts, *args, **kwargs):
        BatchingRecorder.sizes.append(len(texts))
        return [np.array([float(t.split("-")[1]), 1.0]) for t in texts]


def test_add_embeds_in_slices_and_keeps_rows_aligned(tmp_path):
    BatchingRecorder.sizes.clear()
    func = (
        get_registry()
        .get("batching-recorder")
        .create(batch_size=100, max_concurrency=4)
    )

    class Doc(LanceModel):
        id: int
        text: str = func.SourceField()
        vector: Vector(2) = func.VectorField()

    db = lancedb.connect(tmp_path)
    table = db.create_table("docs", schema=Doc)
    table.add(
        pa.table({"id": list(range(450)), "text": [f"row-{i}" for i in range(450)]})
    )

    assert sorted(BatchingRecorder.sizes) == [50, 100, 100, 100, 100]
    rows = table.to_arrow().sort_by("id").to_pylist()
    assert [r["id"] for r in rows] == list(range(450))
    assert [r["vector"][0] for r in rows] == [float(i) for i in range(450)]

    # The settings come back with the table.
    restored = db.open_table("docs").embedding_functions["vector"].function
    assert (restored.batch_size, restored.max_concurrency) == (100, 4)


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
def test_image_embedding_numpy_scalar_input(provider, method, monkeypatch):
    func = get_registry().get(provider).model_construct(batch_size=3, max_retries=0)
    calls = []

    def encode(self, image):
        calls.append(image)
        return [1.0, 2.0]

    monkeypatch.setattr(type(func), "generate_image_embedding", encode)
    compute = getattr(func, method)
    assert compute(np.array(b"image")) == [[1.0, 2.0]]
    assert compute(np.array(None, dtype=object)) == [None]
    assert calls == [b"image"]
