# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import time

import pyarrow as pa
import pytest

from lancedb._function_adapter import (
    ExecutionError,
    MODE_ARROW_ARRAYS,
    MODE_RECORD_BATCH,
    InvalidOutputError,
    InvocationCancelled,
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
