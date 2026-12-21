# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import threading
from types import SimpleNamespace
from typing import Any, Iterator, Optional, cast

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset
import pytest

from lancedb.integrations.pyarrow import PyarrowScannerAdapter


class SpyRecordBatchReader:
    """Offline RecordBatchReader spy that tracks deterministic close() calls."""

    def __init__(
        self,
        schema: pa.Schema,
        batches: list[pa.RecordBatch],
        *,
        error_on_read_all: Optional[BaseException] = None,
        error_on_close: Optional[BaseException] = None,
    ):
        self._schema = schema
        self._batches = list(batches)
        self._index = 0
        self._error_on_read_all = error_on_read_all
        self._error_on_close = error_on_close
        self.close_calls = 0
        self.closed = False

    @property
    def schema(self) -> pa.Schema:
        return self._schema

    def __iter__(self) -> "SpyRecordBatchReader":
        return self

    def __next__(self) -> pa.RecordBatch:
        if self.closed:
            raise RuntimeError("source_reader was closed prematurely")
        if self._index >= len(self._batches):
            raise StopIteration
        batch = self._batches[self._index]
        self._index += 1
        return batch

    def read_next_batch(self) -> pa.RecordBatch:
        return next(self)

    def read_all(self) -> pa.Table:
        if self._error_on_read_all is not None:
            raise self._error_on_read_all
        return pa.Table.from_batches(list(self), schema=self._schema)

    def __arrow_c_stream__(self, requested_schema=None):
        return pa.RecordBatchReader.from_batches(self._schema, self).__arrow_c_stream__(
            requested_schema=requested_schema
        )

    def close(self) -> None:
        self.close_calls += 1
        self.closed = True
        if self._error_on_close is not None:
            raise self._error_on_close

    def __enter__(self) -> "SpyRecordBatchReader":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False


def _slice_batches(
    batches: list[pa.RecordBatch], limit: Optional[int]
) -> list[pa.RecordBatch]:
    if limit is None:
        return list(batches)
    remaining = limit
    limited: list[pa.RecordBatch] = []
    for batch in batches:
        if remaining <= 0:
            break
        if batch.num_rows > remaining:
            limited.append(batch.slice(0, remaining))
            remaining = 0
        else:
            limited.append(batch)
            remaining -= batch.num_rows
    return limited


def _make_stub_table(
    schema: pa.Schema,
    batches: list[pa.RecordBatch],
    *,
    error_on_read_all: Optional[BaseException] = None,
    error_on_close: Optional[BaseException] = None,
) -> tuple[Any, list[SpyRecordBatchReader]]:
    readers: list[SpyRecordBatchReader] = []

    class StubQuery:
        def __init__(self) -> None:
            self._limit: Optional[int] = None

        def limit(self, n: Optional[int]) -> "StubQuery":
            self._limit = n
            return self

        def select(self, _columns: Any) -> "StubQuery":
            return self

        def where(self, *_args: Any, **_kwargs: Any) -> "StubQuery":
            return self

        def to_batches(self, **_kwargs: Any) -> SpyRecordBatchReader:
            reader = SpyRecordBatchReader(
                schema,
                _slice_batches(batches, self._limit),
                error_on_read_all=error_on_read_all,
                error_on_close=error_on_close,
            )
            readers.append(reader)
            return reader

    table = cast(
        Any,
        SimpleNamespace(
            search=StubQuery,
            schema=schema,
            count_rows=lambda *_args, **_kwargs: sum(b.num_rows for b in batches),
            _table=SimpleNamespace(_inner=SimpleNamespace(_is_native=lambda: True)),
        ),
    )
    return table, readers


def _make_real_reader_table(
    schema: pa.Schema,
    batches: list[pa.RecordBatch],
    *,
    use_c_stream: bool = False,
    error_on_batch_index: Optional[int] = None,
    batch_error: Optional[BaseException] = None,
    release_tail: Optional[threading.Event] = None,
) -> tuple[Any, list[dict[str, int]]]:
    reader_states: list[dict[str, int]] = []

    class StubQuery:
        def __init__(self) -> None:
            self._limit: Optional[int] = None

        def limit(self, n: Optional[int]) -> "StubQuery":
            self._limit = n
            return self

        def select(self, _columns: Any) -> "StubQuery":
            return self

        def where(self, *_args: Any, **_kwargs: Any) -> "StubQuery":
            return self

        def to_batches(self, **_kwargs: Any) -> pa.RecordBatchReader:
            selected = _slice_batches(batches, self._limit)
            state = {"close_calls": 0}
            reader_states.append(state)

            def gen() -> Iterator[pa.RecordBatch]:
                try:
                    for idx, batch in enumerate(selected):
                        if (
                            error_on_batch_index is not None
                            and idx == error_on_batch_index
                            and batch_error is not None
                        ):
                            raise batch_error
                        yield batch
                        if idx == 0 and release_tail is not None:
                            # Hold the background prefetch thread after batch 0 so
                            # callers can deterministically observe open state.
                            release_tail.wait()
                finally:
                    state["close_calls"] += 1

            reader = pa.RecordBatchReader.from_batches(schema, gen())
            if use_c_stream:
                reader = pa.RecordBatchReader.from_stream(reader)
            return reader

    table = cast(
        Any,
        SimpleNamespace(
            search=StubQuery,
            schema=schema,
            count_rows=lambda *_args, **_kwargs: sum(b.num_rows for b in batches),
            _table=SimpleNamespace(_inner=SimpleNamespace(_is_native=lambda: True)),
        ),
    )
    return table, reader_states


def _sample_data() -> tuple[pa.Schema, list[pa.RecordBatch]]:
    schema = pa.schema([("x", pa.int64()), ("raw", pa.string())])
    batches = [
        pa.record_batch({"x": [1, 2], "raw": ["10", "20"]}, schema=schema),
        pa.record_batch({"x": [3, 4], "raw": ["30", "40"]}, schema=schema),
    ]
    return schema, batches


@pytest.mark.parametrize("filt", [None, "x > 0", pc.field("x") > 0])
def test_head_and_projected_schema_close_source_reader(filt):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(schema, batches)
    scanner = PyarrowScannerAdapter(table, filter=filt)

    head_tbl = scanner.head(1)
    assert head_tbl.num_rows == 1
    assert len(readers) == 1
    assert readers[0].close_calls == 1

    proj = scanner.projected_schema
    assert proj == schema
    if isinstance(filt, pc.Expression):
        assert len(readers) == 1
    else:
        assert len(readers) == 2
        assert readers[1].close_calls == 1


@pytest.mark.parametrize("filt", [None, "x > 0"])
def test_head_zero_non_expression_closes_source_reader(filt):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(schema, batches)
    scanner = PyarrowScannerAdapter(table, filter=filt)

    empty = scanner.head(0)
    assert empty.num_rows == 0
    assert empty.schema == schema
    assert len(readers) == 1
    assert readers[0].close_calls == 1


@pytest.mark.parametrize("filt", [None, "x > 0"])
def test_to_table_non_expression_closes_source_reader(filt):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(schema, batches)
    scanner = PyarrowScannerAdapter(table, filter=filt)

    out = scanner.to_table()
    assert out.num_rows == 4
    assert len(readers) == 1
    assert readers[0].close_calls == 1


@pytest.mark.parametrize("use_c_stream", [False, True])
def test_to_table_expression_closes_real_source_reader(use_c_stream):
    schema, batches = _sample_data()
    table, states = _make_real_reader_table(schema, batches, use_c_stream=use_c_stream)
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 0)

    out = scanner.to_table()
    assert out.num_rows == 4
    assert len(states) == 1
    assert states[0]["close_calls"] == 1


@pytest.mark.parametrize("method", ["head", "to_table"])
def test_non_expression_read_all_error_closes_source_reader(method):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(
        schema, batches, error_on_read_all=RuntimeError("boom")
    )
    scanner = PyarrowScannerAdapter(table, filter="x > 0")

    with pytest.raises(RuntimeError, match="boom"):
        if method == "head":
            scanner.head(1)
        else:
            scanner.to_table()

    assert len(readers) == 1
    assert readers[0].close_calls == 1


@pytest.mark.parametrize("use_c_stream", [False, True])
def test_count_rows_expression_closes_real_source_reader(use_c_stream):
    schema, batches = _sample_data()
    table, states = _make_real_reader_table(schema, batches, use_c_stream=use_c_stream)
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 1)

    assert scanner.count_rows() == 3
    assert len(states) == 1
    assert states[0]["close_calls"] == 1


def test_to_reader_limit_with_expression_closes_source_reader_immediately():
    schema, batches = _sample_data()
    table, readers = _make_stub_table(schema, batches)
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 1)

    reader = scanner.to_reader(limit=2)
    assert len(readers) == 1
    # scanner.head(limit) already materialized the result into an in-memory table,
    # so source_reader must be closed immediately before returning.
    assert readers[0].close_calls == 1

    try:
        out = reader.read_all()
        assert out["x"].to_pylist() == [2, 3]
    finally:
        reader.close()


@pytest.mark.parametrize("use_c_stream", [False, True])
def test_to_reader_expression_streams_lazily_without_premature_close(use_c_stream):
    schema, batches = _sample_data()
    release_tail = threading.Event()
    table, states = _make_real_reader_table(
        schema, batches, use_c_stream=use_c_stream, release_tail=release_tail
    )
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 0)

    reader = None
    collected: list[Any] = []
    try:
        reader = scanner.to_reader()
        assert len(states) == 1
        assert states[0]["close_calls"] == 0

        release_tail.set()
        for batch in reader:
            collected.extend(batch["x"].to_pylist())
    finally:
        release_tail.set()
        if reader is not None:
            reader.close()

    assert collected == [1, 2, 3, 4]
    assert states[0]["close_calls"] == 1


@pytest.mark.parametrize("use_c_stream", [False, True])
def test_to_reader_expression_early_close_closes_real_source_reader(use_c_stream):
    schema, batches = _sample_data()
    many_batches = [
        pa.record_batch({"x": [i], "raw": [str(i)]}, schema=schema)
        for i in range(1, 21)
    ]
    table, states = _make_real_reader_table(
        schema, many_batches, use_c_stream=use_c_stream
    )
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 0)

    with scanner.to_reader() as reader:
        first_batch = next(reader)
        assert first_batch.num_rows > 0
        assert len(states) == 1

    assert states[0]["close_calls"] == 1


@pytest.mark.parametrize("use_c_stream", [False, True])
def test_to_reader_expression_c_stream_consumer_closes_real_source_reader(
    use_c_stream,
):
    schema, batches = _sample_data()
    release_tail = threading.Event()
    table, states = _make_real_reader_table(
        schema, batches, use_c_stream=use_c_stream, release_tail=release_tail
    )
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 1)

    reader = None
    try:
        reader = scanner.to_reader()
        assert len(states) == 1
        assert states[0]["close_calls"] == 0

        release_tail.set()
        with pa.RecordBatchReader.from_stream(reader) as stream_reader:
            out = stream_reader.read_all()
    finally:
        release_tail.set()
        if reader is not None:
            reader.close()

    assert out["x"].to_pylist() == [2, 3, 4]
    assert states[0]["close_calls"] == 1


@pytest.mark.parametrize("use_c_stream", [False, True])
def test_to_reader_expression_c_stream_early_release_closes_source_reader(
    use_c_stream,
):
    schema, _ = _sample_data()
    many_batches = [
        pa.record_batch({"x": [i], "raw": [str(i)]}, schema=schema)
        for i in range(1, 50)
    ]
    table, states = _make_real_reader_table(
        schema, many_batches, use_c_stream=use_c_stream
    )
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 0)

    with scanner.to_reader() as reader:
        with pa.RecordBatchReader.from_stream(reader) as stream_reader:
            first_batch = next(stream_reader)
            assert first_batch.num_rows > 0

    assert len(states) == 1
    assert states[0]["close_calls"] == 1


def test_expression_scanner_construction_error_closes_source_reader():
    schema, batches = _sample_data()
    table, readers = _make_stub_table(schema, batches)

    for columns, filt in [
        (["missing"], pc.field("x") > 0),
        (None, pc.field("missing") > 0),
    ]:
        readers.clear()
        scanner = PyarrowScannerAdapter(table, columns=columns, filter=filt)
        with pytest.raises(pa.ArrowInvalid):
            scanner.to_reader()
        assert len(readers) == 1
        assert readers[0].close_calls == 1


def test_expression_evaluation_error_closes_real_source_reader_across_paths():
    schema = pa.schema([("x", pa.int64()), ("raw", pa.string())])
    batches = [
        pa.record_batch({"x": [1], "raw": ["10"]}, schema=schema),
        pa.record_batch({"x": [2], "raw": ["bad"]}, schema=schema),
    ]
    filt = pc.field("raw").cast(pa.int64()) > 0

    def read_via_to_reader(s: PyarrowScannerAdapter) -> pa.Table:
        with s.to_reader() as reader:
            return reader.read_all()

    for action in [
        lambda s: s.to_table(),
        lambda s: s.count_rows(),
        read_via_to_reader,
    ]:
        table, states = _make_real_reader_table(schema, batches)
        scanner = PyarrowScannerAdapter(table, filter=filt)
        with pytest.raises(pa.ArrowInvalid):
            action(scanner)
        assert len(states) == 1
        assert states[0]["close_calls"] == 1

    for action in [lambda s: s.to_reader(limit=2), lambda s: s.head(2)]:
        table, readers = _make_stub_table(schema, batches)
        scanner = PyarrowScannerAdapter(table, filter=filt)
        with pytest.raises(pa.ArrowInvalid):
            action(scanner)
        assert len(readers) == 1
        assert readers[0].close_calls == 1

    # A bad first row still raises and closes the source reader for head(1).
    bad_first_batches = [pa.record_batch({"x": [1], "raw": ["bad"]}, schema=schema)]
    table, readers = _make_stub_table(schema, bad_first_batches)
    scanner = PyarrowScannerAdapter(table, filter=filt)
    with pytest.raises(pa.ArrowInvalid):
        scanner.head(1)
    assert len(readers) == 1
    assert readers[0].close_calls == 1

    # Schema discovery should neither evaluate the row nor open another reader.
    assert scanner.projected_schema == schema
    assert len(readers) == 1


def test_expression_to_reader_creation_error_closes_source_reader(monkeypatch):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(schema, batches)
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 0)

    class FailingScanner:
        def to_reader(self):
            raise RuntimeError("to_reader failed")

    monkeypatch.setattr(
        pyarrow.dataset,
        "Scanner",
        SimpleNamespace(from_batches=lambda *_args, **_kwargs: FailingScanner()),
    )

    with pytest.raises(RuntimeError, match="to_reader failed"):
        scanner.to_reader()

    assert len(readers) == 1
    assert readers[0].close_calls == 1


@pytest.mark.parametrize("exc_cls", [KeyboardInterrupt, RuntimeError, TypeError])
def test_expression_streaming_preserves_primary_exception_type(exc_cls):
    schema, batches = _sample_data()

    def run_to_reader(s: PyarrowScannerAdapter) -> pa.Table:
        with s.to_reader() as reader:
            return reader.read_all()

    for action in [lambda s: s.to_table(), lambda s: s.count_rows(), run_to_reader]:
        table, states = _make_real_reader_table(
            schema,
            batches,
            use_c_stream=False,
            error_on_batch_index=1,
            batch_error=exc_cls("primary"),
        )
        scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 0)
        with pytest.raises(exc_cls, match="primary"):
            action(scanner)
        assert len(states) == 1
        assert states[0]["close_calls"] == 1


@pytest.mark.parametrize(
    ("method", "primary_error"),
    [
        ("head", KeyboardInterrupt("interrupted")),
        ("head", ValueError("iteration")),
        ("to_table", KeyboardInterrupt("interrupted")),
        ("to_table", ValueError("iteration")),
    ],
)
def test_non_expression_close_failure_does_not_mask_primary_error(
    method, primary_error
):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(
        schema,
        batches,
        error_on_read_all=primary_error,
        error_on_close=OSError("source close"),
    )
    scanner = PyarrowScannerAdapter(table, filter="x > 0")

    with pytest.raises(type(primary_error)) as exc_info:
        if method == "head":
            scanner.head(1)
        else:
            scanner.to_table()

    assert exc_info.value is primary_error
    assert len(readers) == 1
    assert readers[0].close_calls == 1
    assert any(
        "source close" in note for note in getattr(exc_info.value, "__notes__", ())
    )


def test_expression_head_close_failure_does_not_mask_cast_error():
    schema = pa.schema([("x", pa.int64()), ("raw", pa.string())])
    batches = [
        pa.record_batch({"x": [1], "raw": ["10"]}, schema=schema),
        pa.record_batch({"x": [2], "raw": ["bad"]}, schema=schema),
    ]
    filt = pc.field("raw").cast(pa.int64()) > 0
    table, readers = _make_stub_table(
        schema, batches, error_on_close=OSError("source close")
    )
    scanner = PyarrowScannerAdapter(table, filter=filt)

    with pytest.raises(pa.ArrowInvalid) as exc_info:
        scanner.head(2)

    assert len(readers) == 1
    assert readers[0].close_calls == 1
    assert any(
        "source close" in note for note in getattr(exc_info.value, "__notes__", ())
    )


def test_expression_scanner_construction_close_failure_does_not_mask_primary_error():
    schema, batches = _sample_data()
    table, readers = _make_stub_table(
        schema, batches, error_on_close=OSError("source close")
    )
    scanner = PyarrowScannerAdapter(
        table, columns=["missing"], filter=pc.field("x") > 0
    )

    with pytest.raises(pa.ArrowInvalid) as exc_info:
        scanner.to_reader()

    assert len(readers) == 1
    assert readers[0].close_calls == 1
    assert any(
        "source close" in note for note in getattr(exc_info.value, "__notes__", ())
    )


def test_expression_to_reader_close_failure_does_not_mask_primary_error(monkeypatch):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(
        schema, batches, error_on_close=OSError("source close")
    )
    scanner = PyarrowScannerAdapter(table, filter=pc.field("x") > 0)

    class FailingScanner:
        def to_reader(self):
            raise RuntimeError("to_reader failed")

    monkeypatch.setattr(
        pyarrow.dataset,
        "Scanner",
        SimpleNamespace(from_batches=lambda *_args, **_kwargs: FailingScanner()),
    )

    with pytest.raises(RuntimeError, match="to_reader failed") as exc_info:
        scanner.to_reader()

    assert len(readers) == 1
    assert readers[0].close_calls == 1
    assert any(
        "source close" in note for note in getattr(exc_info.value, "__notes__", ())
    )


@pytest.mark.parametrize("method", ["head", "to_table"])
def test_happy_path_close_failure_propagates(method):
    schema, batches = _sample_data()
    table, readers = _make_stub_table(
        schema, batches, error_on_close=OSError("close failed")
    )
    scanner = PyarrowScannerAdapter(table, filter="x > 0")

    with pytest.raises(OSError, match="close failed"):
        if method == "head":
            scanner.head(1)
        else:
            scanner.to_table()

    assert len(readers) == 1
    assert readers[0].close_calls == 1
