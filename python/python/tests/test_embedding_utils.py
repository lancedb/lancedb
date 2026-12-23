# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import gc
import time
import weakref

import pytest
from lancedb.embeddings.utils import RateLimiter, weak_lru


def test_default_wrapper_batch():
    import numpy as np
    from lancedb.embeddings.utils import FunctionWrapper

    calls = []

    def encode(batch):
        calls.append(batch)
        return batch

    wrapper = FunctionWrapper(encode)
    assert wrapper(np.array([])) == []
    assert wrapper(np.array([1, 2])) == [1, 2]
    assert calls == [[1, 2]]
    for size in (-1, 0, 1.5, True):
        with pytest.raises(ValueError, match="batch_size"):
            wrapper.batch_size(size)
    calls.clear()
    assert wrapper.batch_size(2)(np.array([1, 2, 3])) == [1, 2, 3]
    assert calls == [[1, 2], [3]]
    assert wrapper.batch_size(None)(np.array([4])) == [4]

    import pyarrow as pa

    calls.clear()
    assert wrapper.batch_size(2)(["a", "b", "c"]) == ["a", "b", "c"]
    assert wrapper.batch_size(2)(("d", "e")) == ["d", "e"]
    assert wrapper.batch_size(2)(pa.array(["f", "g", "h"])) == ["f", "g", "h"]
    assert calls == [["a", "b"], ["c"], ["d", "e"], ["f", "g"], ["h"]]


class FakeClock:
    def __init__(self, initial: float = 1000.0, oversleep: float = 0.0):
        self.now = initial
        self.oversleep = oversleep
        self.sleep_calls: list[float] = []
        self.fail_on_sleep: BaseException | None = None

    def monotonic(self) -> float:
        return self.now

    def sleep(self, duration: float) -> None:
        self.sleep_calls.append(duration)
        if self.fail_on_sleep is not None:
            exc = self.fail_on_sleep
            self.fail_on_sleep = None
            raise exc
        self.now += duration + self.oversleep


def _install_fake_clock(
    monkeypatch: pytest.MonkeyPatch, initial: float = 1000.0, oversleep: float = 0.0
) -> FakeClock:
    clock = FakeClock(initial=initial, oversleep=oversleep)
    monkeypatch.setattr(time, "monotonic", clock.monotonic)
    monkeypatch.setattr(time, "sleep", clock.sleep)
    return clock


def test_rate_limiter_uses_monotonic_clock(monkeypatch: pytest.MonkeyPatch):
    clock = _install_fake_clock(monkeypatch, initial=500.0)
    monkeypatch.setattr(
        time,
        "time",
        lambda: pytest.fail("RateLimiter must use time.monotonic(), not time.time()"),
    )

    limiter = RateLimiter(max_calls=1, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    record()
    record()

    assert call_times == [500.0, 501.0]
    assert clock.sleep_calls == [1.0]


def test_rate_limiter_single_call_per_period_no_rollover_burst(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0)
    limiter = RateLimiter(max_calls=1, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    for _ in range(5):
        record()

    assert call_times == [1000.0, 1001.0, 1002.0, 1003.0, 1004.0]
    for prev, curr in zip(call_times, call_times[1:]):
        assert curr - prev >= 1.0


def test_rate_limiter_multiple_calls_per_period_sliding_window(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0)
    limiter = RateLimiter(max_calls=2, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    for _ in range(6):
        record()

    assert call_times == [1000.0, 1000.0, 1001.0, 1001.0, 1002.0, 1002.0]
    for start in call_times:
        in_window = [t for t in call_times if start <= t < start + 1.0]
        assert len(in_window) <= 2


def test_rate_limiter_oversleep_jitter_no_premature_burst(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0, oversleep=0.25)
    limiter = RateLimiter(max_calls=2, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    for _ in range(6):
        record()

    assert call_times == [1000.0, 1000.0, 1001.25, 1001.25, 1002.5, 1002.5]
    for start in call_times:
        in_window = [t for t in call_times if start <= t < start + 1.0]
        assert len(in_window) <= 2


def test_rate_limiter_partial_elapsed_time_in_window(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0)
    limiter = RateLimiter(max_calls=2, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    record()
    clock.now += 0.4
    record()
    record()
    record()
    record()

    assert clock.sleep_calls == [pytest.approx(0.6), pytest.approx(1.0)]
    assert call_times == pytest.approx([1000.0, 1000.4, 1001.0, 1001.0, 1002.0])


@pytest.mark.parametrize("period", [0.0, -1.0])
def test_rate_limiter_non_positive_period_never_sleeps(
    monkeypatch: pytest.MonkeyPatch, period: float
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0)
    limiter = RateLimiter(max_calls=1, period=period)
    calls = 0

    @limiter
    def record() -> None:
        nonlocal calls
        calls += 1

    for _ in range(5):
        record()

    assert calls == 5
    assert clock.sleep_calls == []


def test_rate_limiter_keyboard_interrupt_in_sleep_does_not_wedge_or_consume_slot(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0)
    limiter = RateLimiter(max_calls=2, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    record()
    record()

    clock.fail_on_sleep = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        record()

    # Interrupt occurred mid-window; next call finishes remaining 0.7s wait and
    # starts the new window with a full allowance of 2 calls.
    clock.now += 0.3
    record()
    record()
    record()

    assert clock.sleep_calls == [
        pytest.approx(1.0),
        pytest.approx(0.7),
        pytest.approx(1.0),
    ]
    assert call_times == pytest.approx([1000.0, 1000.0, 1001.0, 1001.0, 1002.0])


def test_rate_limiter_keyboard_interrupt_after_window_elapsed_keeps_full_window(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0)
    limiter = RateLimiter(max_calls=2, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    record()
    record()

    clock.fail_on_sleep = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        record()

    # Window elapses before retry; neither slot in the new window was consumed.
    clock.now = 1001.0
    record()
    record()
    record()

    assert clock.sleep_calls == [pytest.approx(1.0), pytest.approx(1.0)]
    assert call_times == [1000.0, 1000.0, 1001.0, 1001.0, 1002.0]


def test_rate_limiter_rejects_nan_period(monkeypatch: pytest.MonkeyPatch):
    _install_fake_clock(monkeypatch, initial=1000.0)
    with pytest.raises(ValueError, match="NaN"):
        RateLimiter(max_calls=1, period=float("nan"))

    limiter = RateLimiter(max_calls=1, period=1.0)
    limiter.period = float("nan")

    @limiter
    def record() -> None:
        pass

    with pytest.raises(ValueError, match="NaN"):
        record()


def test_rate_limiter_rechecks_deadline_after_early_wakeup(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = FakeClock(initial=1000.0)
    sleeps: list[float] = []

    def early_wake_sleep(duration: float) -> None:
        sleeps.append(duration)
        if len(sleeps) == 1:
            clock.now += duration * 0.75
        else:
            clock.now += duration

    monkeypatch.setattr(time, "monotonic", clock.monotonic)
    monkeypatch.setattr(time, "sleep", early_wake_sleep)

    limiter = RateLimiter(max_calls=2, period=1.0)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    for _ in range(3):
        record()

    assert sleeps == [pytest.approx(1.0), pytest.approx(0.25)]
    assert call_times == pytest.approx([1000.0, 1000.0, 1001.0])


def test_rate_limiter_reentrant_signal_and_interrupt_preserves_window(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = FakeClock(initial=1000.0)
    sleep_calls: list[float] = []

    outer_sleep_entered = False

    def reentrant_sleep(duration: float) -> None:
        nonlocal outer_sleep_entered
        sleep_calls.append(duration)
        if not outer_sleep_entered:
            outer_sleep_entered = True
            clock.now += 0.035
            # Nested call while outer caller is waiting must still wait out the window.
            record()
            raise KeyboardInterrupt()
        clock.now += duration

    monkeypatch.setattr(time, "monotonic", clock.monotonic)
    monkeypatch.setattr(time, "sleep", reentrant_sleep)

    limiter = RateLimiter(max_calls=2, period=0.3)
    call_times: list[float] = []

    @limiter
    def record() -> None:
        call_times.append(clock.monotonic())

    record()
    record()
    with pytest.raises(KeyboardInterrupt):
        record()

    # After the nested call consumed 1 slot at t=1000.3, only 1 slot remains in
    # [1000.3, 1000.6); the next call runs immediately and the following sleeps.
    record()
    record()

    assert sleep_calls == [
        pytest.approx(0.3),
        pytest.approx(0.265),
        pytest.approx(0.3),
    ]
    assert call_times == pytest.approx([1000.0, 1000.0, 1000.3, 1000.3, 1000.6])
    for start in call_times:
        in_window = [t for t in call_times if start - 1e-12 <= t < start + 0.3 - 1e-12]
        assert len(in_window) <= 2


def test_rate_limiter_check_sleep_idempotent_while_window_exhausted(
    monkeypatch: pytest.MonkeyPatch,
):
    clock = _install_fake_clock(monkeypatch, initial=1000.0)
    limiter = RateLimiter(max_calls=2, period=1.0)

    results = [limiter._check_sleep() for _ in range(5)]
    assert results == [0.0, 0.0, 1.0, 1.0, 1.0]

    clock.now += 1.0
    assert [limiter._check_sleep() for _ in range(3)] == [0.0, 0.0, 1.0]


def test_weak_lru_caches_per_instance():
    calls = []

    class Model:
        def __init__(self, name):
            self.name = name

        @weak_lru(maxsize=1)
        def m(self):
            calls.append(self.name)
            return object()

    a, b = Model("a"), Model("b")
    for model in (a, b, a, b):
        model.m()

    assert calls == ["a", "b"]


def test_weak_lru_releases_instance():
    class Payload:
        pass

    class Model:
        @weak_lru(maxsize=1)
        def m(self):
            return Payload()

    a = Model()
    instance_ref = weakref.ref(a)
    payload_ref = weakref.ref(a.m())
    assert payload_ref() is not None

    del a
    gc.collect()

    assert instance_ref() is None
    assert payload_ref() is None


def test_weak_lru_equal_instances_share_and_survive_gc():
    calls = []

    class Model:
        def __init__(self, key):
            self.key = key

        def __eq__(self, other):
            return isinstance(other, Model) and self.key == other.key

        def __hash__(self):
            return hash(self.key)

        @weak_lru(maxsize=2)
        def m(self, x=0):
            calls.append(x)
            return [x]

    a, b = Model("k"), Model("k")
    assert a == b
    first = a.m()
    assert b.m() is first
    assert calls == [0]

    del a
    gc.collect()

    assert b.m(1) == [1]
    assert b.m(1) == [1]
    assert calls == [0, 1]


def test_weak_lru_respects_maxsize_per_instance():
    calls = []

    class Model:
        @weak_lru(maxsize=1)
        def m(self, x):
            calls.append(x)
            return x

    a = Model()
    a.m(1)
    a.m(2)
    a.m(1)

    assert calls == [1, 2, 1]


def test_weak_lru_preserves_shared_models_while_an_equal_instance_is_alive():
    calls = []

    class Payload:
        pass

    class Model:
        def __init__(self, key):
            self.key = key

        def __eq__(self, other):
            return isinstance(other, Model) and self.key == other.key

        def __hash__(self):
            return 1  # force a hash collision with a different model

        @weak_lru(maxsize=2)
        def load(self, revision):
            calls.append((self.key, revision))
            return Payload()

    a, b, c = Model("same"), Model("same"), Model("same")
    different = Model("different")
    first = a.load("first")
    second = a.load("second")
    independent = different.load("first")
    assert b.load("first") is first
    assert c.load("second") is second
    assert independent is not first
    first_ref, second_ref = weakref.ref(first), weakref.ref(second)
    a_ref, b_ref = weakref.ref(a), weakref.ref(b)
    del a, b
    gc.collect()
    assert a_ref() is None and b_ref() is None
    assert c.load("first") is first
    assert c.load("second") is second
    assert different.load("first") is independent
    assert calls == [("same", "first"), ("same", "second"), ("different", "first")]
    del c, first, second
    gc.collect()
    assert first_ref() is None and second_ref() is None
    assert different.load("first") is independent


def test_retry_backoff_is_interrupted_when_other_slice_fails(monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    from lancedb.embeddings import utils

    waiting = threading.Event()
    attempts = []

    class ObservedStop(threading.Event):
        def wait(self, timeout=None):
            waiting.set()
            return super().wait(timeout)

    stop = ObservedStop()
    monkeypatch.setattr(
        utils,
        "time",
        SimpleNamespace(sleep=lambda _: pytest.fail("uninterruptible sleep")),
    )

    def request():
        attempts.append(1)
        raise TimeoutError("transient failure")

    retry = utils.retry_with_exponential_backoff(
        request, initial_delay=30, jitter=False, stop=stop
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(retry)
        try:
            assert waiting.wait(5)
        finally:
            stop.set()
        with pytest.raises(utils.RetryStopped):
            future.result(timeout=5)
    assert attempts == [1]


@pytest.mark.parametrize("field", ["ResponseMetadata", "Error"])
@pytest.mark.parametrize("value", [None, "unavailable", []])
def test_retry_malformed_metadata_preserves_error(field, value):
    from lancedb.embeddings.utils import retry_with_exponential_backoff

    class ProviderError(Exception):
        status_code = 400
        response = {field: value}

    def fail():
        raise ProviderError("invalid request")

    with pytest.raises(ProviderError, match="invalid request"):
        retry_with_exponential_backoff(fail, max_retries=1, initial_delay=0)()


def test_retry_malformed_metadata_allows_transient_error():
    from lancedb.embeddings.utils import retry_with_exponential_backoff

    class ProviderError(Exception):
        response = {"ResponseMetadata": None}

    attempts = iter([False, True])

    def request():
        if not next(attempts):
            raise ProviderError()
        return "ok"

    assert (
        retry_with_exponential_backoff(request, initial_delay=0, max_retries=1)()
        == "ok"
    )


@pytest.mark.parametrize("period", [float("inf"), float("-inf")])
def test_rate_limiter_infinite_period(period):
    with pytest.raises(ValueError, match="finite"):
        RateLimiter(period=period)
    limiter = RateLimiter()
    limiter.period = period
    with pytest.raises(ValueError, match="finite"):
        limiter(lambda: None)()


def test_wrapper_quota_across_calls(monkeypatch):
    import numpy as np
    from lancedb.embeddings.utils import FunctionWrapper

    clock = _install_fake_clock(monkeypatch)
    wrapper = FunctionWrapper(list).batch_size(1).rate_limit(max_calls=2, period=5)
    assert wrapper(np.array([1, 2])) == [1, 2]
    assert clock.sleep_calls == []
    assert wrapper(np.array([3])) == [3]
    assert clock.sleep_calls == [5]
    wrapper.rate_limit(max_calls=1, period=3)
    assert wrapper(np.array([4, 5])) == [4, 5]
    assert clock.sleep_calls == [5, 3]

    import pickle

    restored = pickle.loads(pickle.dumps(wrapper))
    assert restored(np.array([6, 7])) == [6, 7]
    assert clock.sleep_calls == [5, 3, 3]
