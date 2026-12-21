# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import asyncio
import time

import pyarrow as pa
import pytest

from lancedb._function_adapter import (
    ExecutionError,
    InfrastructureError,
    MODE_ARROW_ARRAYS,
    MODE_RECORD_BATCH,
    InvalidOutputError,
    InvocationCancelled,
    ManagedRetryPolicy,
    Udf,
)

_INPUT = pa.schema([pa.field("count", pa.int64(), nullable=False)])
_ROW = pa.struct([pa.field("n", pa.int64(), nullable=False), ("label", pa.string())])
_OUTPUT = pa.schema([pa.field("result", _ROW, nullable=False)])


def _numbers(count):
    for n in range(count):
        yield {"n": n, "label": None if n % 2 else str(n)}


class _Numbers:
    def __call__(self, count):
        yield from _numbers(count)


def _rows(chunks):
    return [
        (input_row, row["n"])
        for chunk in chunks
        for input_row, row in zip(*(column.to_pylist() for column in chunk.columns))
    ]


def _batch(*counts):
    return pa.record_batch([pa.array(counts, pa.int64())], schema=_INPUT)


@pytest.mark.parametrize("entry", [_numbers, _Numbers])
def test_table_function_streams_rows_tagged_with_their_input_row(entry):
    udf = Udf(entry, _INPUT, _OUTPUT)
    chunks = list(udf.apply_table(_batch(2, 0, 3), chunk_rows=2))
    assert [chunk.num_rows for chunk in chunks] == [2, 2, 1]
    assert all(chunk.schema == udf.table_schema() for chunk in chunks)
    assert _rows(chunks) == [(0, 0), (0, 1), (2, 0), (2, 1), (2, 2)]
    with pytest.raises(ExecutionError, match="called in FROM"):
        udf.apply(_batch(1))


def test_classified_table_stream_propagates_control_after_emitting_a_row():
    def stream(count):
        yield {"n": count, "label": None}
        try:
            raise InfrastructureError("worker unavailable")
        except InfrastructureError:
            raise ValueError("invalid") from None

    udf = Udf(stream, _INPUT, _OUTPUT, error_classification={})
    chunks = udf.apply_table(_batch(1), chunk_rows=1)
    assert _rows([next(chunks)]) == [(0, 1)]
    with pytest.raises(InfrastructureError, match="worker unavailable"):
        next(chunks)


def test_table_function_never_holds_one_input_row_whole():
    udf = Udf(_numbers, _INPUT, _OUTPUT)
    stream = udf.apply_table(_batch(10**12), chunk_rows=4)
    assert _rows([next(stream), next(stream)]) == [(0, n) for n in range(8)]
    stream.close()


def test_oversized_chunk_halves_the_chunks_after_it():
    udf = Udf(_numbers, _INPUT, _OUTPUT)
    chunks = list(udf.apply_table(_batch(14), chunk_rows=8, chunk_bytes=1))
    assert [chunk.num_rows for chunk in chunks] == [8, 4, 2]


def test_table_function_error_names_its_input_row():
    def failing(count):
        yield {"n": 0, "label": None}
        if count:
            raise ValueError("boom")

    udf = Udf(failing, _INPUT, _OUTPUT)
    with pytest.raises(ExecutionError, match="boom") as error:
        list(udf.apply_table(_batch(0, 1)))
    assert error.value.row == 1


def test_table_function_rejects_a_row_outside_its_schema():
    def wrong(count):
        yield {"n": None, "label": "x"}

    udf = Udf(wrong, _INPUT, _OUTPUT)
    with pytest.raises(InvalidOutputError) as error:
        list(udf.apply_table(_batch(1, 1)))
    assert error.value.row == 0


def test_scalar_function_has_no_table():
    udf = Udf(lambda count: {"n": count, "label": None}, _INPUT, _OUTPUT)
    assert not udf.is_table
    with pytest.raises(ExecutionError, match="does not return a table"):
        next(udf.apply_table(_batch(1)))


class _Refused(Udf):
    def _attempt(self, call):
        raise InvocationCancelled("admission denied")


class _Deadline(Udf):
    def _attempt(self, call):
        started = time.monotonic()
        value = call()
        if time.monotonic() - started > 0.02:
            raise InvocationCancelled("deadline exceeded")
        return value


def test_table_iteration_obeys_admission():
    udf = _Refused(_numbers, _INPUT, _OUTPUT)
    with pytest.raises(InvocationCancelled, match="admission denied"):
        list(udf.apply_table(_batch(1)))


def test_attempt_hook_covers_every_generator_advancement():
    def slow_second_row(count):
        yield {"n": 0, "label": None}
        time.sleep(0.2)
        yield {"n": 1, "label": None}

    stream = _Deadline(slow_second_row, _INPUT, _OUTPUT).apply_table(
        _batch(1), chunk_rows=1
    )
    assert _rows([next(stream)]) == [(0, 0)]
    with pytest.raises(InvocationCancelled, match="deadline exceeded"):
        next(stream)


def test_cancellation_stops_before_the_next_advancement():
    advanced = []

    def counting(count):
        for n in range(count):
            advanced.append(n)
            yield {"n": n, "label": None}

    udf = Udf(counting, _INPUT, _OUTPUT)
    stream = udf.apply_table(_batch(3), chunk_rows=1)
    next(stream)
    udf.cancelled = lambda: True
    with pytest.raises(InvocationCancelled):
        next(stream)
    assert advanced == [0]


@pytest.mark.parametrize("mode", [MODE_ARROW_ARRAYS, MODE_RECORD_BATCH])
def test_batch_generator_is_not_a_table(mode):
    def doubled(count):
        column = count.column("count") if mode == MODE_RECORD_BATCH else count
        for value in column:
            yield value.as_py() * 2

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(doubled, _INPUT, output, mode)
    assert not udf.is_table
    assert udf.apply(_batch(1, 2)).column(0).to_pylist() == [2, 4]
    assert udf.apply_skipping(_batch(3))[0].column(0).to_pylist() == [6]


def test_classification_vetoes_outer_retry_match_without_replaying_lazy_output():
    calls = []

    def generate(count):
        calls.append(len(count))
        yield 1
        try:
            raise ValueError("quota exhausted")
        except ValueError as cause:
            raise RuntimeError("provider unavailable") from cause

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    options = {
        "retryable": [{"message_contains": "provider unavailable"}],
        "non_retryable": [
            {"exception_type": "builtins.ValueError", "message_contains": "quota"}
        ],
    }
    udf = Udf(generate, _INPUT, output, MODE_ARROW_ARRAYS, error_classification=options)
    result, errors = udf.apply_skipping(_batch(1, 2))

    assert calls == [2]
    assert result.column(0).to_pylist() == [None, None]
    assert [error[0] for error in errors] == [0, 1]
    assert [error[3] for error in errors] == [1, 1]
    assert "provider unavailable" in errors[0][1]
    assert "quota exhausted" in errors[0][2]


def test_classification_matches_group_on_cause_chain_and_leaves_its_members_out():
    permanent = ValueError("permanent")
    timeout = TimeoutError("provider timed out")
    rule = ManagedRetryPolicy(
        {"non_retryable": [{"exception_type": "builtins.ValueError"}]}
    )
    timeout.__cause__ = permanent
    assert not rule.matches(timeout)

    timeout.__cause__ = ExceptionGroup("provider errors", [permanent])
    assert rule.matches(timeout)

    group_rule = ManagedRetryPolicy(
        {"non_retryable": [{"exception_type": "builtins.ExceptionGroup"}]}
    )
    assert not group_rule.matches(timeout)


@pytest.mark.parametrize("return_marker", [False, True])
def test_classified_batch_skip_uses_the_failed_call_or_returned_row(return_marker):
    calls = []

    def apply(count):
        rows = count.to_pylist()
        calls.append(rows)
        if return_marker:
            return [ValueError("invalid") if row == 3 else row for row in rows]
        if 3 in rows:
            raise ValueError("invalid")
        return rows

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(apply, _INPUT, output, MODE_ARROW_ARRAYS, error_classification={})
    result, errors = udf.apply_skipping(_batch(1, 2, 3, 4))

    assert calls == [[1, 2, 3, 4]]
    if return_marker:
        assert result.column(0).to_pylist() == [1, 2, None, 4]
        assert [(error[0], error[3]) for error in errors] == [(2, 1)]
    else:
        assert result.column(0).to_pylist() == [None, None, None, None]
        assert [(error[0], error[3]) for error in errors] == [
            (0, 1),
            (1, 1),
            (2, 1),
            (3, 1),
        ]


def test_classification_preserves_successful_rows_and_shared_marker_budget(monkeypatch):
    calls = []

    def apply(count):
        rows = count.to_pylist()
        calls.append(rows)
        if len(calls) == 1:
            raise RuntimeError("busy upstream")
        if len(rows) > 1:
            return [rows[0], RuntimeError("busy upstream"), ValueError("invalid")]
        return [RuntimeError("busy upstream")]

    monkeypatch.setattr("lancedb._function_adapter.random.uniform", lambda *_: 0)
    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(
        apply,
        _INPUT,
        output,
        MODE_ARROW_ARRAYS,
        error_classification={
            "retryable": [{"message_contains": "busy upstream"}],
            "non_retryable": [{"exception_type": "builtins.ValueError"}],
        },
    )
    result, errors = udf.apply_skipping(_batch(1, 2, 3))

    assert calls == [[1, 2, 3], [1, 2, 3], [2]]
    assert result.column(0).to_pylist() == [1, None, None]
    assert [(error[0], error[3]) for error in errors] == [(1, 3), (2, 2)]


@pytest.mark.parametrize(
    "control",
    [InfrastructureError, MemoryError, InvocationCancelled, asyncio.CancelledError],
)
@pytest.mark.parametrize("marker_retry", [False, True])
def test_partial_vectorized_output_propagates_control_markers(
    monkeypatch, control, marker_retry
):
    calls = []

    def partial():
        yield control("worker unavailable")
        raise ValueError("invalid")

    def apply(count):
        calls.append(len(count))
        if marker_retry and len(count) == 2:
            return [RuntimeError("busy upstream"), 2]
        return partial()

    monkeypatch.setattr("lancedb._function_adapter.random.uniform", lambda *_: 0)
    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(
        apply,
        _INPUT,
        output,
        MODE_ARROW_ARRAYS,
        error_classification={"retryable": [{"message_contains": "busy upstream"}]},
    )
    with pytest.raises(control, match="worker unavailable"):
        udf.apply_skipping(_batch(1, 2))
    assert calls == ([2, 1] if marker_retry else [2])


@pytest.mark.parametrize("cause", [None, ValueError("separate cause")])
def test_classification_propagates_infrastructure_in_hidden_context(cause):
    calls = []

    def apply(count):
        calls.append(len(count))
        try:
            raise MemoryError("worker memory unavailable")
        except MemoryError:
            raise RuntimeError("busy upstream") from cause

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(
        apply,
        _INPUT,
        output,
        MODE_ARROW_ARRAYS,
        error_classification={"retryable": [{"message_contains": "busy upstream"}]},
    )
    with pytest.raises(MemoryError, match="worker memory unavailable"):
        udf.apply_skipping(_batch(1, 2))
    assert calls == [2]


def test_classified_async_timeout_can_retry(monkeypatch):
    calls = []

    async def apply(count):
        calls.append(count)
        if len(calls) == 1:
            async with asyncio.timeout(0):
                await asyncio.sleep(0)
        return count

    monkeypatch.setattr("lancedb._function_adapter.random.uniform", lambda *_: 0)
    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(apply, _INPUT, output, error_classification={})
    result, errors = udf.apply_skipping(_batch(1))
    assert result.column(0).to_pylist() == [1]
    assert errors == []
    assert calls == [1, 1]


@pytest.mark.parametrize("deadline", ["timeout", "wait_for", "task_group"])
@pytest.mark.parametrize("explicit_cause", [False, True])
def test_classified_async_cleanup_error_is_a_row_failure(deadline, explicit_cause):
    async def apply(count):
        if count == 2:
            return count
        started = asyncio.Event()

        async def cleanup():
            try:
                started.set()
                await asyncio.sleep(5)
            except asyncio.CancelledError as cancel:
                if explicit_cause:
                    raise OSError("cleanup failed") from cancel
                raise OSError("cleanup failed")

        async def fail_sibling():
            await started.wait()
            raise ValueError("sibling failed")

        if deadline == "timeout":
            async with asyncio.timeout(0.01):
                return await cleanup()
        if deadline == "wait_for":
            return await asyncio.wait_for(cleanup(), timeout=0.01)
        async with asyncio.TaskGroup() as group:
            group.create_task(cleanup())
            group.create_task(fail_sibling())

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(
        apply,
        _INPUT,
        output,
        error_classification={
            "non_retryable": [{"exception_type": "builtins.OSError"}]
        },
    )
    result, errors = udf.apply_skipping(_batch(1, 2))
    assert result.column(0).to_pylist() == [None, 2]
    ((row, _, traceback, attempts),) = errors
    assert row == 0 and attempts == 1
    assert "cleanup failed" in traceback


@pytest.mark.parametrize("cleanup_error", [None, OSError, TimeoutError])
def test_classified_async_timeout_after_handled_task_group_failure(
    monkeypatch, cleanup_error
):
    attempts = []

    async def bad_child():
        raise ValueError("child failed")

    async def apply(count):
        attempts.append(count)
        if len(attempts) == 1:
            try:
                async with asyncio.TaskGroup() as group:
                    group.create_task(bad_child())
            except* ValueError:
                pass
            async with asyncio.timeout(0):
                try:
                    await asyncio.sleep(0)
                except asyncio.CancelledError as cancel:
                    if cleanup_error is not None:
                        raise cleanup_error("cleanup failed") from cancel
                    raise
        return count

    monkeypatch.setattr("lancedb._function_adapter.random.uniform", lambda *_: 0)
    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    classification = (
        {}
        if cleanup_error is None
        else {"non_retryable": [{"exception_type": "builtins.OSError"}]}
    )
    udf = Udf(apply, _INPUT, output, error_classification=classification)
    result, errors = udf.apply_skipping(_batch(1))
    if cleanup_error is None:
        assert result.column(0).to_pylist() == [1]
        assert errors == []
        assert attempts == [1, 1]
    else:
        assert result.column(0).to_pylist() == [None]
        assert len(errors) == 1
        assert "cleanup failed" in errors[0][1]
        assert attempts == [1]


@pytest.mark.parametrize("control", [MemoryError, InfrastructureError])
def test_classified_async_task_group_propagates_nested_infrastructure(control):
    calls = []

    async def apply(count):
        calls.append(count)
        if count == 1:

            async def fail():
                raise ExceptionGroup(
                    "worker failures",
                    [ValueError("invalid"), control("worker unavailable")],
                )

            async with asyncio.TaskGroup() as group:
                group.create_task(fail())
        return count

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(apply, _INPUT, output, error_classification={})
    with pytest.raises(control, match="worker unavailable"):
        udf.apply_skipping(_batch(1, 2))
    assert calls.count(1) == 1


@pytest.mark.parametrize("mode", ["direct", "grouped", "runtime"])
def test_classified_async_propagates_genuine_cancellation(mode):
    runtime_cancelled = False

    async def apply(count):
        nonlocal runtime_cancelled
        if mode == "grouped":
            cancelled = asyncio.CancelledError()
            timeout = TimeoutError()
            timeout.__cause__ = cancelled
            raise BaseExceptionGroup("cancelled", [timeout, cancelled])
        asyncio.current_task().cancel()
        try:
            await asyncio.sleep(0)
        except asyncio.CancelledError as cancelled:
            if mode == "runtime":
                runtime_cancelled = True
                raise TimeoutError from cancelled
            raise

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(apply, _INPUT, output, error_classification={})
    udf.cancelled = lambda: runtime_cancelled
    with pytest.raises(InvocationCancelled, match="cancelled"):
        udf.apply_skipping(_batch(1))


@pytest.mark.parametrize(
    ("skip", "abort", "expected"),
    [
        (False, ValueError, ExecutionError),
        (True, InfrastructureError, InfrastructureError),
        (True, asyncio.CancelledError, InvocationCancelled),
        (True, InvocationCancelled, InvocationCancelled),
    ],
)
def test_classified_async_peer_cancellation_prevents_retry(
    monkeypatch, skip, abort, expected
):
    calls = []
    peer_started = asyncio.Event()
    cleaned_up = []

    async def apply(count):
        calls.append(count)
        if count == 1:
            await peer_started.wait()
            raise abort("batch stopped")
        if calls.count(count) == 1:
            peer_started.set()
            try:
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                cleaned_up.append(count)
                raise TimeoutError("cleanup timed out")
        return count

    monkeypatch.setattr("lancedb._function_adapter.random.uniform", lambda *_: 0)
    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(apply, _INPUT, output, call_limit=2, error_classification={})
    execute = udf.apply_skipping if skip else udf.apply
    with pytest.raises(expected) as failure:
        execute(_batch(1, 2))
    if abort is asyncio.CancelledError:
        assert isinstance(failure.value.__cause__, asyncio.CancelledError)
    else:
        assert "batch stopped" in str(failure.value)
    assert cleaned_up == [2]
    assert sorted(calls) == [1, 2]


@pytest.mark.parametrize("error_type", [InfrastructureError, MemoryError])
def test_classification_cannot_turn_wrapped_infrastructure_failure_into_a_row_error(
    error_type,
):
    def apply(count):
        try:
            raise error_type("worker resource unavailable")
        except error_type as cause:
            raise RuntimeError("busy upstream") from cause

    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(
        apply,
        _INPUT,
        output,
        MODE_ARROW_ARRAYS,
        error_classification={"non_retryable": [{"message_contains": "busy upstream"}]},
    )
    with pytest.raises(error_type, match="worker resource unavailable"):
        udf.apply_skipping(_batch(1, 2))


def test_async_classification_matches_subclasses_and_respects_suppressed_context(
    monkeypatch,
):
    class TemporaryError(LookupError):
        pass

    calls = []

    async def apply(count):
        calls.append(count)
        if len(calls) == 1:
            try:
                raise ValueError("secret quota")
            except ValueError:
                raise TemporaryError("temporary") from None
        return count * 2

    monkeypatch.setattr("lancedb._function_adapter.random.uniform", lambda *_: 0)
    output = pa.schema([pa.field("result", pa.int64(), nullable=False)])
    udf = Udf(
        apply,
        _INPUT,
        output,
        error_classification={
            "retryable": [{"exception_type": "builtins.LookupError"}],
            "non_retryable": [{"message_contains": "secret quota"}],
        },
    )
    assert udf.apply(_batch(2)).column(0).to_pylist() == [4]
    assert calls == [2, 2]
