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
from lancedb.embeddings.base import EmbeddingFunctionConfig, TextEmbeddingFunction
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
    monkeypatch.setattr(
        utils, "_wait_for_retry", lambda delay, stop: utils.time.sleep(delay)
    )


def track_retry_backoff(monkeypatch):
    # Observe cancellation on the test thread since an earlier input can mask
    # an exception raised by the retrying worker.
    started = threading.Event()
    cancelled = threading.Event()

    def wait_for_retry(delay, stop):
        started.set()
        if stop is not None and stop.wait(5):
            cancelled.set()

    monkeypatch.setattr(utils, "_wait_for_retry", wait_for_retry)
    return started, cancelled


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
    backoff_started, cancelled = track_retry_backoff(monkeypatch)
    attempts = []

    def embed(texts):
        if texts[0] == failing:
            assert backoff_started.wait(5)
            raise StatusError(400)
        attempts.append(texts[0])
        raise StatusError(503)

    func, _, _ = make_function(embed, batch_size=1, max_concurrency=2, max_retries=7)
    # The permanent error is raised, also when the retrying slice comes first.
    with pytest.raises(StatusError) as error:
        func.compute_source_embeddings_with_retry(pa.array(["t0", "t1"]))
    assert error.value.status_code == 400
    assert cancelled.is_set()
    assert len(attempts) == 1


@pytest.mark.parametrize("provider", ["nvidia", "assetfeed", "cohere", "bedrock-text"])
@pytest.mark.parametrize("failing", ["t0", "t1"])
def test_provider_failure_stops_other_requests_retrying(provider, failing, monkeypatch):
    import json

    backoff_started, cancelled = track_retry_backoff(monkeypatch)
    attempts = []

    def request(text):
        if text == failing:
            assert backoff_started.wait(5)
            raise StatusError(400)
        attempts.append(text)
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
    assert cancelled.is_set()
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


@pytest.mark.parametrize("enabled", [False, True])
def test_openai_reuses_equal_text_only_within_write_batch(tmp_path, enabled):
    func, client, module, _ = openai_function(deduplicate_source_texts=enabled)
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    db = lancedb.connect(tmp_path)
    with (
        patch("lancedb.embeddings.openai.attempt_import_or_raise", return_value=module),
        patch.object(type(func), "_openai_client", new_callable=lambda: client),
    ):
        batch = pa.table(
            {
                "id": [1, 2, 3, 4, 5, 6],
                "text": ["cat", "a", "cat", None, "cat", "a"],
                "vector": [None, None, None, None, [40.0, 20.0], None],
            }
        )
        table = db.create_table(
            "docs",
            data=batch,
            schema=schema,
            embedding_functions=[config],
            on_bad_vectors="null",
        )
        table.add([{"id": 7, "text": "cat"}, {"id": 8, "text": "cat"}])
        sent = [c.kwargs["input"] for c in client.embeddings.create.call_args_list]
        assert sent == (
            [["cat", "a"], ["cat"]]
            if enabled
            else [["cat", "a", "cat", "a"], ["cat", "cat"]]
        )
        assert table.to_arrow().sort_by("id")["vector"].to_pylist() == [
            [3.0, 1.0],
            [1.0, 1.0],
            [3.0, 1.0],
            None,
            [40.0, 20.0],
            [1.0, 1.0],
            [3.0, 1.0],
            [3.0, 1.0],
        ]

        # Other ingestion paths and standalone provider calls stay unchanged.
        table.merge_insert("id").when_not_matched_insert_all().execute(
            [{"id": 11, "text": "m"}, {"id": 12, "text": "m"}]
        )
        staged = table.begin_write()
        staged.add([{"id": 9, "text": "b"}, {"id": 10, "text": "b"}])
        staged.abort()
        func.compute_source_embeddings_with_retry(pa.array(["q", "q"]))
        assert [
            c.kwargs["input"] for c in client.embeddings.create.call_args_list[-3:]
        ] == [["m", "m"], ["b", "b"], ["q", "q"]]


def test_openai_embedding_reuse_is_scoped_to_each_record_batch(tmp_path):
    func, client, module, _ = openai_function(deduplicate_source_texts=True)
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    source = pa.schema([("text", pa.large_string())])
    schema = source.append(pa.field("vector", pa.list_(pa.float32(), 2)))
    batches = [
        pa.record_batch([pa.array(["A", "a", "A"], pa.large_string())], schema=source),
        pa.record_batch([pa.array(["A", "A"], pa.large_string())], schema=source),
    ]
    with (
        patch("lancedb.embeddings.openai.attempt_import_or_raise", return_value=module),
        patch.object(type(func), "_openai_client", new_callable=lambda: client),
    ):
        table = lancedb.connect(tmp_path).create_table(
            "docs",
            data=pa.RecordBatchReader.from_batches(source, batches),
            schema=schema,
            embedding_functions=[config],
        )
        assert [c.kwargs["input"] for c in client.embeddings.create.call_args_list] == [
            ["A", "a"],
            ["A"],
        ]
        assert table.count_rows() == 5


def test_rejected_duplicate_text_keeps_bad_vector_policy(tmp_path):
    func, client, module, _ = openai_function(
        deduplicate_source_texts=True, poison={"reject"}
    )
    config = EmbeddingFunctionConfig(
        source_column="text", vector_column="vector", function=func
    )
    schema = pa.schema(
        [
            ("id", pa.int64()),
            ("text", pa.string()),
            ("vector", pa.list_(pa.float32(), 2)),
        ]
    )
    data = pa.table({"id": [0, 1, 2], "text": ["reject", "x", "reject"]})
    with (
        patch("lancedb.embeddings.openai.attempt_import_or_raise", return_value=module),
        patch.object(type(func), "_openai_client", new_callable=lambda: client),
    ):
        table = lancedb.connect(tmp_path).create_table(
            "docs",
            data=data,
            schema=schema,
            embedding_functions=[config],
            on_bad_vectors="null",
        )
        assert table.to_arrow().sort_by("id")["vector"].to_pylist() == [
            None,
            [1.0, 1.0],
            None,
        ]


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


# Multi-batch API providers: GeminiText, GeminiMultimodal, OCIGenAI, Cohere v1, VoyageAI


def _make_fake_provider(provider: str, monkeypatch, handle_batch, **options):
    """Build an offline provider instance whose API call delegates to `handle_batch`.

    `handle_batch(labels)` receives the list of string labels for one API call
    and returns a list of 2-float vectors (or raises).
    """
    import sys
    from types import ModuleType

    if provider in ("gemini-text", "gemini-multimodal"):
        from lancedb.embeddings import gemini_text

        google = ModuleType("google")
        genai = ModuleType("google.genai")
        types = ModuleType("google.genai.types")
        types.EmbedContentConfig = lambda **kwargs: SimpleNamespace(**kwargs)
        types.Part = SimpleNamespace(
            from_text=lambda *, text: {"text": text},
            from_bytes=lambda *, data, mime_type: {
                "inline_data": {"data": data, "mime_type": mime_type}
            },
        )
        types.Content = lambda **kwargs: kwargs
        genai.types = types
        google.genai = genai
        monkeypatch.setitem(sys.modules, "google", google)
        monkeypatch.setitem(sys.modules, "google.genai", genai)
        monkeypatch.setitem(sys.modules, "google.genai.types", types)
        monkeypatch.setattr(gemini_text, "attempt_import_or_raise", lambda *_: types)

        def embed_content(*, model, contents, config):
            if provider == "gemini-text":
                labels = [c["parts"][0]["text"] for c in contents]
            else:
                labels = [
                    c["parts"][0]["text"]
                    if "text" in c["parts"][0]
                    else c["parts"][0]["inline_data"]["data"].decode("utf-8")
                    for c in contents
                ]
            vectors = handle_batch(labels)
            return SimpleNamespace(
                embeddings=[SimpleNamespace(values=v) for v in vectors]
            )

        client = SimpleNamespace(models=SimpleNamespace(embed_content=embed_content))
        monkeypatch.setattr(gemini_text, "_gemini_client", lambda: client)
        if provider == "gemini-text":
            return get_registry().get("gemini-text").create(dim=2, **options)
        return get_registry().get("gemini-multimodal").create(dim=128, **options)

    if provider == "oci-genai":
        from lancedb.embeddings import oci_genai

        fake_oci = SimpleNamespace(
            exceptions=SimpleNamespace(
                ServiceError=type("ServiceError", (Exception,), {})
            ),
            generative_ai_inference=SimpleNamespace(
                models=SimpleNamespace(
                    EmbedTextDetails=lambda **kw: SimpleNamespace(**kw),
                    OnDemandServingMode=lambda **kw: SimpleNamespace(**kw),
                    DedicatedServingMode=lambda **kw: SimpleNamespace(**kw),
                )
            ),
        )
        monkeypatch.setattr(
            oci_genai, "attempt_import_or_raise", lambda *_, **__: fake_oci
        )

        def embed_text(details):
            vectors = handle_batch(list(details.inputs))
            return SimpleNamespace(data=SimpleNamespace(embeddings=vectors))

        func = (
            get_registry()
            .get("oci-genai")
            .create(compartment_id="ocid1.compartment.oc1..test", **options)
        )
        func.__dict__["_client"] = SimpleNamespace(embed_text=embed_text)
        return func

    if provider == "cohere-v1":
        from lancedb.embeddings.cohere import CohereEmbeddingFunction

        def embed(*, texts, model, input_type):
            return SimpleNamespace(embeddings=handle_batch(list(texts)))

        monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", lambda self: None)
        monkeypatch.setattr(
            CohereEmbeddingFunction, "client", SimpleNamespace(embed=embed)
        )
        return CohereEmbeddingFunction.create(**options)

    if provider in ("voyageai-text", "voyageai-multimodal"):
        from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

        def tokenize(texts, model):
            return [[1] for _ in texts]

        def embed(*, texts, model, input_type, **kwargs):
            return SimpleNamespace(embeddings=handle_batch(list(texts)))

        def multimodal_embed(*, inputs, model, input_type, **kwargs):
            labels = []
            for item in inputs:
                segment = item["content"][0]
                if segment["type"] == "text":
                    labels.append(segment["text"])
                else:
                    # Extract row id from synthetic URL like https://example.invalid/item-3.jpg
                    labels.append(segment["image_url"].rsplit("/", 1)[-1].split(".")[0])
            return SimpleNamespace(embeddings=handle_batch(labels))

        client = SimpleNamespace(
            tokenize=tokenize, embed=embed, multimodal_embed=multimodal_embed
        )
        monkeypatch.setattr(VoyageAIEmbeddingFunction, "client", client)
        name = "voyage-3" if provider == "voyageai-text" else "voyage-multimodal-3"
        return get_registry().get("voyageai").create(name=name, **options)

    raise ValueError(f"Unexpected provider {provider}")


def _provider_inputs_and_limit(provider: str):
    from lancedb.embeddings import cohere, gemini_text, oci_genai, voyageai

    if provider == "gemini-text":
        return lambda i: f"t{i}", gemini_text.EMBEDDING_BATCH_SIZE, 2
    if provider == "gemini-multimodal":
        return lambda i: f"t{i}", gemini_text.EMBEDDING_BATCH_SIZE, 128
    if provider == "oci-genai":
        return lambda i: f"t{i}", oci_genai.EMBEDDING_BATCH_SIZE, 2
    if provider == "cohere-v1":
        return lambda i: f"t{i}", cohere.MAX_BATCH_SIZE, 2
    if provider == "voyageai-text":
        return lambda i: f"t{i}", voyageai.BATCH_SIZE, 2
    if provider == "voyageai-multimodal":
        return (
            lambda i: f"https://example.invalid/t{i}.jpg",
            voyageai.BATCH_SIZE,
            2,
        )
    raise ValueError(f"Unexpected provider {provider}")


_MULTI_BATCH_PROVIDERS = [
    "gemini-text",
    "gemini-multimodal",
    "oci-genai",
    "cohere-v1",
    "voyageai-text",
    "voyageai-multimodal",
]


@pytest.mark.parametrize("provider", _MULTI_BATCH_PROVIDERS)
@pytest.mark.parametrize("status_code", [503, 429])
def test_multi_batch_provider_retries_only_failed_chunk(
    provider, status_code, monkeypatch
):
    make_item, limit, dim = _provider_inputs_and_limit(provider)
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")
        # Linked images count as 3,571 tokens, so 89 fit in one 320,000 token batch.
        chunk_size = 89
    else:
        chunk_size = limit

    lock = threading.Lock()
    call_starts = []
    failed_once = False

    def handle_batch(labels):
        nonlocal failed_once
        with lock:
            call_starts.append(labels[0])
            should_fail = labels[0] == f"t{2 * chunk_size}" and not failed_once
            if should_fail:
                failed_once = True
        if should_fail:
            raise StatusError(status_code)
        return [[float(label[1:])] + [0.0] * (dim - 1) for label in labels]

    func = _make_fake_provider(provider, monkeypatch, handle_batch, max_retries=2)
    items = [make_item(i) for i in range(2 * chunk_size + 5)]
    result = func.compute_source_embeddings_with_retry(items)

    assert len(result) == len(items)
    assert [float(v[0]) for v in result] == [float(i) for i in range(len(items))]
    assert sorted(call_starts) == sorted(
        ["t0", f"t{chunk_size}", f"t{2 * chunk_size}", f"t{2 * chunk_size}"]
    )


@pytest.mark.parametrize("provider", _MULTI_BATCH_PROVIDERS)
@pytest.mark.parametrize(
    "method", ["compute_source_embeddings", "compute_source_embeddings_with_retry"]
)
def test_multi_batch_provider_honors_max_concurrency(provider, method, monkeypatch):
    make_item, limit, dim = _provider_inputs_and_limit(provider)
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")
        chunk_size = 89
    else:
        chunk_size = limit

    lock = threading.Lock()
    active = peak = 0
    barrier = threading.Barrier(3, timeout=5)

    def handle_batch(labels):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            barrier.wait()
            if labels[0] == "t0":
                time.sleep(0.05)
            return [[float(label[1:])] + [0.0] * (dim - 1) for label in labels]
        finally:
            with lock:
                active -= 1

    func = _make_fake_provider(
        provider, monkeypatch, handle_batch, max_concurrency=3, max_retries=0
    )
    items = [make_item(i) for i in range(2 * chunk_size + 5)]
    result = getattr(func, method)(items)

    assert peak == 3
    assert [float(v[0]) for v in result] == [float(i) for i in range(len(items))]


@pytest.mark.parametrize("provider", _MULTI_BATCH_PROVIDERS)
@pytest.mark.parametrize("failing", ["t0", "t1"])
def test_multi_batch_provider_failure_stops_sibling_retries(
    provider, failing, monkeypatch
):
    make_item, _, dim = _provider_inputs_and_limit(provider)
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")

    backoff_started, cancelled = track_retry_backoff(monkeypatch)
    attempts = []
    lock = threading.Lock()

    def handle_batch(labels):
        label = labels[0]
        if label == failing:
            assert backoff_started.wait(5)
            raise StatusError(400)
        with lock:
            attempts.append(label)
        raise StatusError(503)

    func = _make_fake_provider(
        provider,
        monkeypatch,
        handle_batch,
        batch_size=1,
        max_concurrency=2,
        max_retries=7,
    )
    with pytest.raises(StatusError) as error:
        func.compute_source_embeddings_with_retry([make_item(0), make_item(1)])
    assert error.value.status_code == 400
    assert cancelled.is_set()
    assert len(attempts) == 1


@pytest.mark.parametrize("provider", _MULTI_BATCH_PROVIDERS)
def test_multi_batch_provider_respects_user_batch_size_bounds(provider, monkeypatch):
    make_item, limit, dim = _provider_inputs_and_limit(provider)
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")
        effective_limit = 89
    else:
        effective_limit = limit

    sizes = []

    def handle_batch(labels):
        sizes.append(len(labels))
        return [[float(label[1:])] + [0.0] * (dim - 1) for label in labels]

    small_func = _make_fake_provider(
        provider, monkeypatch, handle_batch, batch_size=2, max_retries=0
    )
    items = [make_item(i) for i in range(5)]
    small_result = small_func.compute_source_embeddings_with_retry(items)
    assert sizes == [2, 2, 1]
    assert [float(v[0]) for v in small_result] == [0.0, 1.0, 2.0, 3.0, 4.0]

    sizes.clear()
    large_func = _make_fake_provider(
        provider, monkeypatch, handle_batch, batch_size=limit + 50, max_retries=0
    )
    large_items = [make_item(i) for i in range(effective_limit + 3)]
    large_result = large_func.compute_source_embeddings_with_retry(large_items)
    assert sizes == [effective_limit, 3]
    assert len(large_result) == effective_limit + 3


@pytest.mark.parametrize("provider", _MULTI_BATCH_PROVIDERS)
def test_multi_batch_provider_empty_and_null_preservation(provider, monkeypatch):
    make_item, _, dim = _provider_inputs_and_limit(provider)
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")

    calls = []

    def handle_batch(labels):
        calls.append(list(labels))
        return [[float(label[1:])] + [0.0] * (dim - 1) for label in labels]

    func = _make_fake_provider(
        provider, monkeypatch, handle_batch, batch_size=2, max_concurrency=2
    )
    assert func.compute_source_embeddings([]) == []
    assert func.compute_source_embeddings_with_retry([]) == []
    assert func.compute_source_embeddings([None, None]) == [None, None]
    assert func.compute_source_embeddings_with_retry([None, None]) == [None, None]
    assert calls == []

    mixed = [None, make_item(0), make_item(1), None, make_item(2), None]
    result = func.compute_source_embeddings_with_retry(mixed)
    assert [v is None for v in result] == [True, False, False, True, False, True]
    assert [float(v[0]) for v in result if v is not None] == [0.0, 1.0, 2.0]
    assert sorted(calls) == [["t0", "t1"], ["t2"]]


def _subclass_provider(func, **attributes):
    provider = type(func)
    subclass = type(f"Custom{provider.__name__}", (provider,), attributes)
    if "_client" in func.__dict__:
        # Set on the class so instances restored from table metadata use it too.
        subclass._client = func.__dict__["_client"]
    return subclass.create(**func.safe_model_dump())


def _shifting_override(provider_class, method):
    """An override that adds 1000 to the first coordinate of each vector."""
    original = getattr(provider_class, method)

    def override(self, values, *args, **kwargs):
        return [
            None if vector is None else [vector[0] + 1000.0, *vector[1:]]
            for vector in original(self, values, *args, **kwargs)
        ]

    return override


@pytest.mark.parametrize(
    "provider, method",
    [(provider, "compute_source_embeddings") for provider in _MULTI_BATCH_PROVIDERS]
    + [
        (provider, "generate_embeddings")
        for provider in ("gemini-text", "oci-genai", "cohere-v1")
    ],
)
def test_multi_batch_provider_ingest_honors_subclass_override(
    provider, method, monkeypatch, tmp_path
):
    make_item, _, dim = _provider_inputs_and_limit(provider)
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")

    calls = []
    failed_once = False

    def handle_batch(labels):
        nonlocal failed_once
        calls.append(list(labels))
        if labels[0] == "t2" and not failed_once:
            failed_once = True
            raise StatusError(503)
        return [[float(label[1:])] + [0.0] * (dim - 1) for label in labels]

    base = _make_fake_provider(
        provider, monkeypatch, handle_batch, batch_size=2, max_retries=2
    )
    # The fake vectors are narrower than those of some real models.
    func = _subclass_provider(
        base,
        ndims=lambda self: dim,
        **{method: _shifting_override(type(base), method)},
    )
    register("custom-provider", safe_to_restore=True)(type(func))

    class Schema(LanceModel):
        source: str = func.SourceField()
        vector: Vector(dim) = func.VectorField()

    table = lancedb.connect(tmp_path).create_table("t", schema=Schema)
    items = [make_item(i) for i in range(5)]
    table.add(pa.table({"source": items}))

    stored = {row["source"]: row["vector"][0] for row in table.to_arrow().to_pylist()}
    assert stored == {item: 1000.0 + i for i, item in enumerate(items)}
    # Finished slices are not sent again when a later slice is retried.
    assert calls == [["t0", "t1"], ["t2", "t3"], ["t2", "t3"], ["t4"]]


@pytest.mark.parametrize("provider", _MULTI_BATCH_PROVIDERS)
def test_multi_batch_provider_subclass_without_override_retries_failed_chunk(
    provider, monkeypatch
):
    make_item, limit, dim = _provider_inputs_and_limit(provider)
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")
        limit = 89

    calls = []

    def handle_batch(labels):
        calls.append(labels[0])
        if len(calls) == 2:
            raise StatusError(503)
        return [[float(label[1:])] + [0.0] * (dim - 1) for label in labels]

    base = _make_fake_provider(provider, monkeypatch, handle_batch, max_retries=2)
    func = _subclass_provider(base)
    result = func.compute_source_embeddings_with_retry(
        [make_item(i) for i in range(limit + 1)]
    )
    assert len(result) == limit + 1
    # Without batch_size, the base retry would send the first chunk again.
    assert calls == ["t0", f"t{limit}", f"t{limit}"]


def test_overridden_provider_does_not_nest_concurrency(monkeypatch):
    # Each slice exceeds the API limit, so the provider splits it a second time.
    _, limit, _ = _provider_inputs_and_limit("gemini-text")
    lock = threading.Lock()
    active = peak = 0

    def handle_batch(labels):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.02)
        with lock:
            active -= 1
        return [[float(label[1:]), 0.0] for label in labels]

    base = _make_fake_provider(
        "gemini-text",
        monkeypatch,
        handle_batch,
        batch_size=2 * limit,
        max_concurrency=2,
        max_retries=0,
    )
    method = "compute_source_embeddings"
    func = _subclass_provider(base, **{method: _shifting_override(type(base), method)})
    result = func.compute_source_embeddings_with_retry(
        [f"t{i}" for i in range(4 * limit)]
    )
    assert [vector[0] for vector in result] == [1000.0 + i for i in range(4 * limit)]
    assert peak == 2


def test_cohere_v2_retry_honors_source_and_query_overrides(monkeypatch):
    from lancedb.embeddings.cohere import CohereEmbeddingFunction

    monkeypatch.setattr(get_registry(), "_variables", {"cohere-key": "test-key"})
    requests = []

    def embed(*, texts, input_type, **_):
        requests.append((texts, input_type))
        if len(requests) in (1, 3):
            raise StatusError(503)
        vectors = [[float(len(text)), 0.0] for text in texts]
        return SimpleNamespace(embeddings=SimpleNamespace(float=vectors))

    overrides = {
        method: _shifting_override(CohereEmbeddingFunction, method)
        for method in ("compute_source_embeddings", "compute_query_embeddings")
    }
    custom = type("CustomCohere", (CohereEmbeddingFunction,), overrides)
    custom._v2_client = SimpleNamespace(embed=embed)
    func = custom.create(
        name="embed-v4.0",
        base_url="https://example.invalid/providers/cohere",
        api_key="$var:cohere-key",
        output_dimension=2,
        max_retries=1,
    )
    assert func.compute_source_embeddings_with_retry(["abc"]) == [[1003.0, 0.0]]
    assert func.compute_query_embeddings_with_retry("abc") == [[1003.0, 0.0]]
    assert requests == [
        (["abc"], "search_document"),
        (["abc"], "search_document"),
        (["abc"], "search_query"),
        (["abc"], "search_query"),
    ]


def test_voyageai_empty_batch_with_retry_skips_client_init():
    from lancedb.embeddings.voyageai import VoyageAIEmbeddingFunction

    VoyageAIEmbeddingFunction.client = None
    func = get_registry().get("voyageai").create(name="voyage-3")
    with patch.object(
        type(func), "_get_client", side_effect=AssertionError("client initialized")
    ):
        assert func.compute_source_embeddings_with_retry([]) == []
        assert (
            func.compute_source_embeddings_with_retry(pa.array([], type=pa.string()))
            == []
        )


def test_voyageai_text_token_limit_retry_only_retries_failed_chunk(monkeypatch):
    from lancedb.embeddings import voyageai

    monkeypatch.setitem(voyageai.VOYAGE_TOTAL_TOKEN_LIMITS, "voyage-3", 5)
    calls = []
    failed_once = False

    def tokenize(texts, model):
        return [[1, 2, 3] for _ in texts]

    def embed(*, texts, model, input_type, **kwargs):
        nonlocal failed_once
        calls.append(list(texts))
        if texts == ["t2"] and not failed_once:
            failed_once = True
            raise StatusError(429)
        return SimpleNamespace(embeddings=[[float(t[1:])] for t in texts])

    client = SimpleNamespace(tokenize=tokenize, embed=embed)
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)
    func = get_registry().get("voyageai").create(name="voyage-3", max_retries=2)
    result = func.compute_source_embeddings_with_retry(["t0", "t1", "t2"])

    assert result == [[0.0], [1.0], [2.0]]
    assert calls == [["t0"], ["t1"], ["t2"], ["t2"]]


def test_cohere_v1_sdk_batching_passes_full_input_even_with_batch_size(monkeypatch):
    from lancedb.embeddings.cohere import CohereEmbeddingFunction

    requests = []

    def embed(*, texts, model, input_type):
        requests.append(list(texts))
        return SimpleNamespace(embeddings=[[float(i)] for i in range(len(texts))])

    client = SimpleNamespace(embed=embed, batch_size=96)
    monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", lambda self: None)
    monkeypatch.setattr(CohereEmbeddingFunction, "client", client)
    func = CohereEmbeddingFunction.create(batch_size=2, max_concurrency=2)
    result = func.compute_source_embeddings_with_retry([f"t{i}" for i in range(5)])

    assert requests == [["t0", "t1", "t2", "t3", "t4"]]
    assert result == [[float(i)] for i in range(5)]


def test_oci_genai_concurrent_validates_ndims_in_input_order(monkeypatch):
    first_started = threading.Event()
    second_done = threading.Event()

    def handle_batch(labels):
        if labels[0] == "t0":
            first_started.set()
            assert second_done.wait(5)
            return [[1.0, 2.0]]
        assert first_started.wait(5)
        second_done.set()
        return [[1.0, 2.0, 3.0]]

    func = _make_fake_provider(
        "oci-genai", monkeypatch, handle_batch, batch_size=1, max_concurrency=2
    )
    with pytest.raises(ValueError, match=r"index 1 with 3 dimensions, expected 2"):
        func.compute_source_embeddings_with_retry(["t0", "t1"])
    assert "_resolved_ndims" not in func.__dict__


def test_voyageai_multimodal_encodes_video_paths_lazily_per_slice(
    tmp_path, monkeypatch
):
    pytest.importorskip("PIL.Image")
    from lancedb.embeddings import voyageai

    events = []
    orig_transform = voyageai.transform_input

    def recording_transform(item):
        events.append(("encode", item.name))
        return orig_transform(item)

    def multimodal_embed(*, inputs, model, input_type, **kwargs):
        events.append(("embed", len(inputs)))
        return SimpleNamespace(embeddings=[[float(i)] for i in range(len(inputs))])

    monkeypatch.setattr(voyageai, "transform_input", recording_transform)
    client = SimpleNamespace(multimodal_embed=multimodal_embed)
    monkeypatch.setattr(voyageai.VoyageAIEmbeddingFunction, "client", client)

    # Subcase 1: batch_size=1 encodes one video at a time before each request.
    v0 = tmp_path / "v0.mp4"
    v1 = tmp_path / "v1.mp4"
    v0.write_bytes(b"video-0")
    v1.write_bytes(b"video-1")
    func1 = (
        get_registry()
        .get("voyageai")
        .create(
            name="voyage-multimodal-3",
            batch_size=1,
            max_concurrency=1,
            max_retries=1,
        )
    )
    res1 = func1.compute_source_embeddings_with_retry([v0, v1])
    assert len(res1) == 2
    assert events == [
        ("encode", "v0.mp4"),
        ("embed", 1),
        ("encode", "v1.mp4"),
        ("embed", 1),
    ]

    # Subcase 2: batch_size=None splits by the 320k video token estimate (10 + 2)
    # and does not encode batch 1 until batch 0 is embedded.
    events.clear()
    videos = []
    for i in range(12):
        path = tmp_path / f"b{i}.mp4"
        path.write_bytes(f"video-{i}".encode())
        videos.append(path)
    func2 = (
        get_registry()
        .get("voyageai")
        .create(
            name="voyage-multimodal-3",
            batch_size=None,
            max_concurrency=1,
            max_retries=1,
        )
    )
    res2 = func2.compute_source_embeddings_with_retry(videos)
    assert len(res2) == 12
    assert events == [
        *[("encode", f"b{i}.mp4") for i in range(10)],
        ("embed", 10),
        ("encode", "b10.mp4"),
        ("encode", "b11.mp4"),
        ("embed", 2),
    ]


def test_oci_genai_invalid_embedding_stops_subsequent_slices_sequential(monkeypatch):
    calls = []

    def handle_batch(labels):
        calls.append(list(labels))
        if labels[0] == "t0":
            return [[float("nan"), 1.0]]
        return [[1.0, 2.0]]

    func = _make_fake_provider(
        "oci-genai",
        monkeypatch,
        handle_batch,
        batch_size=1,
        max_concurrency=1,
        max_retries=1,
    )
    with pytest.raises(ValueError, match=r"invalid embedding at index 0"):
        func.compute_source_embeddings_with_retry(["t0", "t1"])
    assert calls == [["t0"]]


def test_oci_genai_invalid_embedding_cancels_concurrent_503_retries(monkeypatch):
    backoff_started, cancelled = track_retry_backoff(monkeypatch)
    attempts = []
    lock = threading.Lock()

    def handle_batch(labels):
        if labels[0] == "t0":
            assert backoff_started.wait(5)
            return [[float("nan"), 1.0]]
        with lock:
            attempts.append(labels[0])
        raise StatusError(503)

    func = _make_fake_provider(
        "oci-genai",
        monkeypatch,
        handle_batch,
        batch_size=1,
        max_concurrency=2,
        max_retries=5,
    )
    with pytest.raises(ValueError, match=r"invalid embedding at index 0"):
        func.compute_source_embeddings_with_retry(["t0", "t1"])
    assert cancelled.is_set()
    assert len(attempts) == 1


@pytest.mark.parametrize("batch_size", [None, 2])
def test_masked_text_sources(batch_size):
    provider, calls, _ = make_function(batch_size=batch_size, max_retries=0)
    texts = np.ma.array(["a", "hidden", "ccc"], mask=[False, True, False])
    result = provider.compute_source_embeddings_with_retry(texts)
    assert lengths(result) == [1, None, 3]
    assert [text for batch in calls for text in batch] == ["a", "ccc"]


def test_masked_text_scalar():
    provider, calls, _ = make_function(max_retries=0)
    result = provider.compute_source_embeddings(np.ma.array("hidden", mask=True))
    assert result == [None]
    assert calls == []


@pytest.mark.parametrize("provider", ["open-clip", "siglip"])
def test_masked_image_rows(provider, monkeypatch):
    func = get_registry().get(provider).model_construct(batch_size=1, max_retries=0)
    calls = []

    def encode(self, image):
        calls.append(image)
        return [1.0]

    monkeypatch.setattr(type(func), "generate_image_embedding", encode)
    assert func.compute_source_embeddings(np.ma.array(b"hidden", mask=True)) == [None]
    images = np.ma.array([b"visible", b"hidden"], mask=[False, True])
    assert func.compute_source_embeddings_with_retry(images) == [[1.0], None]
    assert calls == [b"visible"]


@pytest.mark.parametrize(
    ("provider_name", "method"),
    [
        ("bedrock-text", "compute_source_embeddings"),
        ("bedrock-text", "generate_embeddings"),
        ("nvidia", "compute_source_embeddings"),
        ("nvidia", "generate_embeddings"),
        ("assetfeed", "compute_source_embeddings"),
        ("assetfeed", "generate_embeddings"),
    ],
)
def test_text_provider_retries_honor_source_subclass_overrides(provider_name, method):
    base_cls = get_registry().get(provider_name)
    calls = []

    def override(self, texts, *args, **kwargs):
        batch = list(self.sanitize_input(texts))
        calls.append((batch, dict(kwargs)))
        if len(calls) == 1:
            raise StatusError(503)
        return [[float(len(t)), 1.0] for t in batch]

    custom_cls = type(
        f"Custom{base_cls.__name__}Source",
        (base_cls,),
        {method: override},
    )
    func = custom_cls.model_construct(max_retries=2, batch_size=2)
    result = func.compute_source_embeddings_with_retry(["a", "bb", "ccc"])
    assert result == [[1.0, 1.0], [2.0, 1.0], [3.0, 1.0]]
    assert calls == [
        (["a", "bb"], {}),
        (["a", "bb"], {}),
        (["ccc"], {}),
    ]


@pytest.mark.parametrize(
    ("provider_name", "method"),
    [
        ("bedrock-text", "compute_query_embeddings"),
        ("bedrock-text", "compute_source_embeddings"),
        ("bedrock-text", "generate_embeddings"),
        ("nvidia", "compute_query_embeddings"),
        ("assetfeed", "compute_query_embeddings"),
        ("assetfeed", "compute_source_embeddings"),
        ("assetfeed", "generate_embeddings"),
        ("hopscotch", "compute_query_embeddings"),
        ("hopscotch", "compute_source_embeddings"),
        ("hopscotch", "generate_embeddings"),
        ("sentence-transformers", "compute_source_embeddings"),
        ("sentence-transformers", "generate_embeddings"),
    ],
)
def test_text_provider_retries_honor_query_subclass_overrides(provider_name, method):
    base_cls = get_registry().get(provider_name)
    calls = []

    def override(self, query, *args, **kwargs):
        calls.append((query, dict(kwargs)))
        if len(calls) == 1:
            raise StatusError(503)
        items = list(self.sanitize_input(query))
        return [[float(len(item)), 2.0] for item in items]

    custom_cls = type(
        f"Custom{base_cls.__name__}Query",
        (base_cls,),
        {method: override},
    )
    func = custom_cls.model_construct(max_retries=2)
    result = func.compute_query_embeddings_with_retry("hello")
    assert result == [[5.0, 2.0]]
    assert len(calls) == 2
    assert all("max_retries" not in kwargs for _, kwargs in calls)


@pytest.mark.parametrize("provider_name", ["assetfeed", "hopscotch"])
@pytest.mark.parametrize("method", ["compute_source_embeddings", "generate_embeddings"])
def test_source_override_keeps_the_query_input_type(provider_name, method):
    base_cls = get_registry().get(provider_name)
    input_types = []

    def embed(self, texts, *, input_type, max_retries=0):
        input_types.append(input_type)
        return [[1.0] for _ in self.sanitize_input(texts)]

    def override(self, texts, *args, **kwargs):
        return [[9.0] for _ in getattr(base_cls, method)(self, texts)]

    func = type("Custom", (base_cls,), {method: override, "_embed": embed}).create()
    assert func.compute_query_embeddings("a") == [[9.0]]
    assert func.compute_query_embeddings_with_retry("a") == [[9.0]]
    assert func.compute_source_embeddings_with_retry(["a"]) == [[9.0]]
    assert input_types == ["query", "query", "document"]


def test_bedrock_image_retries_honor_subclass_overrides():
    from lancedb.embeddings.bedrock import BedrockImage

    source_calls = []
    query_calls = []

    class CustomBedrockImage(BedrockImage):
        def compute_source_embeddings(self, images):
            items = list(images) if isinstance(images, list) else [images]
            source_calls.append(items)
            if len(source_calls) == 1:
                raise StatusError(503)
            return [[float(len(item)), 3.0] for item in items]

        def compute_query_embeddings(self, query):
            query_calls.append(query)
            if len(query_calls) == 1:
                raise StatusError(503)
            return [[float(len(query)), 4.0]]

    func = CustomBedrockImage.model_construct(max_retries=2, batch_size=2)
    assert func.compute_source_embeddings_with_retry([b"a", b"bb", b"ccc"]) == [
        [1.0, 3.0],
        [2.0, 3.0],
        [3.0, 3.0],
    ]
    assert source_calls == [[b"a", b"bb"], [b"a", b"bb"], [b"ccc"]]
    assert func.compute_query_embeddings_with_retry("cat") == [[3.0, 4.0]]
    assert query_calls == ["cat", "cat"]


@pytest.mark.parametrize("provider_name", ["open-clip", "siglip"])
def test_image_provider_retries_honor_source_subclass_overrides(provider_name):
    base_cls = get_registry().get(provider_name)
    calls = []

    def override(self, images, *args, **kwargs):
        items = list(images) if isinstance(images, list) else [images]
        calls.append(items)
        if len(calls) == 1:
            raise StatusError(503)
        return [[float(len(item)), 5.0] for item in items]

    custom_cls = type(
        f"Custom{base_cls.__name__}",
        (base_cls,),
        {"compute_source_embeddings": override},
    )
    func = custom_cls.model_construct(max_retries=2, batch_size=2)
    result = func.compute_source_embeddings_with_retry([b"a", b"bb", b"ccc"])
    assert result == [[1.0, 5.0], [2.0, 5.0], [3.0, 5.0]]
    assert calls == [[b"a", b"bb"], [b"a", b"bb"], [b"ccc"]]


@pytest.mark.parametrize(
    "provider", ["base", "open-clip", "siglip", "jina", "voyageai"]
)
def test_chunked_encoder_dictionaries(provider):
    from lancedb.embeddings.voyageai import sanitize_text_input

    chunks = pa.chunked_array(
        [
            pa.DictionaryArray.from_arrays(
                pa.array(range(80), type=pa.int8()),
                [f"text-{i}" for i in range(start, start + 80)],
            )
            for start in (0, 80)
        ]
    )
    if provider == "voyageai":
        result = sanitize_text_input(chunks)
    else:
        cls = BatchingRecorder if provider == "base" else get_registry().get(provider)
        result = cls.model_construct().sanitize_input(chunks)
    assert result == [f"text-{i}" for i in range(160)]


def _make_batching_test_provider(provider: str, monkeypatch, handle_batch, **options):
    if provider == "cohere-v1-sdk-batched":
        from lancedb.embeddings.cohere import CohereEmbeddingFunction

        monkeypatch.setattr(CohereEmbeddingFunction, "_init_client", lambda self: None)
        monkeypatch.setattr(
            CohereEmbeddingFunction,
            "client",
            SimpleNamespace(
                batch_size=96,
                embed=lambda *, texts, model, input_type: SimpleNamespace(
                    embeddings=handle_batch(list(texts))
                ),
            ),
        )
        func = CohereEmbeddingFunction.create(**options)
        return func, ["t0", "t1", "t2"], 2
    if provider == "cohere-v2":
        from lancedb.embeddings.cohere import CohereEmbeddingFunction

        registry = get_registry()
        monkeypatch.setattr(registry, "_variables", {"cohere-key": "secret"})
        func = CohereEmbeddingFunction.create(
            name="embed-v4.0",
            base_url="https://example.invalid/providers/cohere",
            api_key="$var:cohere-key",
            output_dimension=2,
            **options,
        )
        func.__dict__["_v2_client"] = SimpleNamespace(
            embed=lambda *, texts, **kw: SimpleNamespace(
                embeddings=SimpleNamespace(float=handle_batch(list(texts)))
            )
        )
        return func, ["t0", "t1", "t2"], 2
    if provider == "bedrock-cohere":
        import io
        import json

        func = (
            get_registry()
            .get("bedrock-text")
            .create(name="cohere.embed-english-v3", **options)
        )

        def invoke_model(**kwargs):
            payload = json.loads(kwargs["body"])
            vectors = handle_batch(list(payload["texts"]))
            return {"body": io.BytesIO(json.dumps({"embeddings": vectors}).encode())}

        func.__dict__["client"] = SimpleNamespace(invoke_model=invoke_model)
        return func, ["t0", "t1", "t2"], 2
    if provider == "gemini-multimodal-arrow-binary":
        func = _make_fake_provider(
            "gemini-multimodal", monkeypatch, handle_batch, **options
        )
        return func, pa.array([b"a", b"b", b"c"], type=pa.binary()), 128
    if provider == "voyageai-multimodal":
        pytest.importorskip("PIL.Image")
    make_item, _, dims = _provider_inputs_and_limit(provider)
    func = _make_fake_provider(provider, monkeypatch, handle_batch, **options)
    return func, [make_item(0), make_item(1), make_item(2)], dims


@pytest.mark.parametrize(
    "bad_batch_size, expected_match",
    [
        (0, "batch_size must be greater than 0"),
        (-1, "batch_size must be greater than 0"),
        (False, "batch_size must be an integer, not bool"),
        (True, "batch_size must be an integer, not bool"),
        (np.bool_(False), "batch_size must be an integer, not bool"),
        (np.bool_(True), "batch_size must be an integer, not bool"),
        (1.5, "batch_size must be an integer"),
        (2.0, "batch_size must be an integer"),
        (np.float64(1.5), "batch_size must be an integer"),
        (np.timedelta64(2, "s"), "batch_size must be an integer"),
    ],
    ids=[
        "zero",
        "negative",
        "false",
        "true",
        "np-false",
        "np-true",
        "float-frac",
        "float-whole",
        "np-float64",
        "np-timedelta64",
    ],
)
def test_slice_bounds_rejects_invalid_batch_size_types(bad_batch_size, expected_match):
    from lancedb.embeddings.base import _slice_bounds

    for inputs in ("single", ["a"], ["a", "b"]):
        with pytest.raises(ValueError, match=expected_match):
            _slice_bounds(inputs, bad_batch_size)


def test_slice_bounds_accepts_numpy_integer():
    from lancedb.embeddings.base import _slice_bounds

    assert _slice_bounds(["a", "b", "c"], np.int64(2)) == [(0, 2), (2, 3)]
    assert _slice_bounds(["a"], np.int64(2)) is None


@pytest.mark.parametrize(
    "provider",
    [
        "cohere-v1",
        "cohere-v1-sdk-batched",
        "cohere-v2",
        "bedrock-cohere",
        "gemini-text",
        "gemini-multimodal",
        "gemini-multimodal-arrow-binary",
        "oci-genai",
        "voyageai-text",
        "voyageai-multimodal",
    ],
)
@pytest.mark.parametrize(
    "bad_batch_size, expected_match",
    [
        (0, "batch_size must be greater than 0"),
        (-1, "batch_size must be greater than 0"),
        (False, "batch_size must be an integer, not bool"),
        (True, "batch_size must be an integer, not bool"),
        (np.bool_(False), "batch_size must be an integer, not bool"),
        (np.bool_(True), "batch_size must be an integer, not bool"),
        (1.5, "batch_size must be an integer"),
        (2.0, "batch_size must be an integer"),
        (np.float64(1.5), "batch_size must be an integer"),
        (np.timedelta64(2, "s"), "batch_size must be an integer"),
    ],
    ids=[
        "zero",
        "negative",
        "false",
        "true",
        "np-false",
        "np-true",
        "float-frac",
        "float-whole",
        "np-float64",
        "np-timedelta64",
    ],
)
def test_multi_batch_provider_rejects_invalid_batch_size(
    provider, bad_batch_size, expected_match, monkeypatch
):
    calls = []

    def handle_batch(labels):
        calls.append(list(labels))
        return [[1.0, 2.0] for _ in labels]

    func, items, _ = _make_batching_test_provider(
        provider, monkeypatch, handle_batch, max_retries=0
    )
    func.batch_size = bad_batch_size

    single_row = items.slice(0, 1) if isinstance(items, pa.Array) else items[:1]
    two_rows = items.slice(0, 2) if isinstance(items, pa.Array) else items[:2]

    for batch_input in (single_row, two_rows):
        with pytest.raises(ValueError, match=expected_match):
            func.compute_source_embeddings_with_retry(batch_input)
    assert calls == []


@pytest.mark.parametrize(
    "provider",
    [
        "cohere-v1",
        "cohere-v2",
        "bedrock-cohere",
        "gemini-text",
        "gemini-multimodal",
        "gemini-multimodal-arrow-binary",
        "oci-genai",
        "voyageai-text",
        "voyageai-multimodal",
    ],
)
def test_multi_batch_provider_accepts_numpy_int_batch_size(provider, monkeypatch):
    calls = []
    dims = 2

    def handle_batch(labels):
        calls.append(list(labels))
        return [[1.0] * dims for _ in labels]

    func, items, dims = _make_batching_test_provider(
        provider, monkeypatch, handle_batch, max_retries=0
    )
    func.batch_size = np.int64(2)

    single_row = items.slice(0, 1) if isinstance(items, pa.Array) else items[:1]
    two_rows = items.slice(0, 2) if isinstance(items, pa.Array) else items[:2]

    assert len(func.compute_source_embeddings_with_retry(single_row)) == 1
    assert len(func.compute_source_embeddings_with_retry(two_rows)) == 2
    assert len(func.compute_source_embeddings_with_retry(items)) == 3
    assert [len(batch) for batch in calls] == [1, 2, 2, 1]


@pytest.mark.parametrize(
    "provider, spy_method",
    [
        ("gemini-text", "compute_query_embeddings"),
        ("oci-genai", "compute_query_embeddings"),
        ("gemini-multimodal", "compute_query_embeddings"),
        ("cohere-v1", "compute_query_embeddings"),
        ("cohere-v2", "_embed_v2"),
        ("bedrock-cohere", "generate_embeddings"),
        ("voyageai-text", "compute_query_embeddings"),
        ("voyageai-multimodal", "compute_query_embeddings"),
    ],
)
@pytest.mark.parametrize(
    "bad_batch_size, expected_match",
    [
        (0, "batch_size must be greater than 0"),
        (False, "batch_size must be an integer"),
        (1.5, "batch_size must be an integer"),
        (np.timedelta64(1, "s"), "batch_size must be an integer"),
    ],
    ids=["zero", "bool-false", "float-frac", "timedelta"],
)
def test_query_with_retry_does_not_retry_invalid_batch_size(
    provider, spy_method, bad_batch_size, expected_match, monkeypatch
):
    sleeps = []
    api_calls = []
    attempts = 0

    monkeypatch.setattr(
        utils, "_wait_for_retry", lambda delay, stop=None: sleeps.append(delay)
    )

    def handle_batch(labels):
        api_calls.append(list(labels))
        return [[1.0, 2.0] for _ in labels]

    func, _, _ = _make_batching_test_provider(
        provider, monkeypatch, handle_batch, max_retries=3
    )
    original = getattr(type(func), spy_method)

    def counted(self, *args, **kwargs):
        nonlocal attempts
        attempts += 1
        return original(self, *args, **kwargs)

    monkeypatch.setattr(type(func), spy_method, counted)
    func.batch_size = bad_batch_size

    with pytest.raises(ValueError, match=expected_match):
        func.compute_query_embeddings_with_retry("hello")

    assert attempts == 1
    assert sleeps == []
    assert api_calls == []
