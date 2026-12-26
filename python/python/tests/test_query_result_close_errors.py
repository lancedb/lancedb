# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

import asyncio

import lancedb
import pyarrow as pa
import pytest

from lancedb.arrow import AsyncRecordBatchReader
from lancedb.exceptions import MetadataCancelled
from lancedb.query_result import AsyncQueryResult, QueryResult


class _FailingNativeResult:
    def __init__(
        self,
        *,
        batches: list[pa.RecordBatch] | None = None,
        next_error: BaseException | None = None,
        close_error: BaseException | None = None,
        block_on: asyncio.Event | None = None,
        started: asyncio.Event | None = None,
    ):
        self._batches = list(batches or [])
        self._next_error = next_error
        self._close_error = close_error
        self._block_on = block_on
        self._started = started
        self.close_calls = 0

    async def next_batch(self) -> pa.RecordBatch | None:
        if self._batches:
            return self._batches.pop(0)
        if self._started is not None:
            self._started.set()
        if self._block_on is not None:
            await self._block_on.wait()
        if self._next_error is not None:
            raise self._next_error
        return None

    def total_hits(self):
        return None

    def next_page_token(self):
        return None

    def schema(self) -> pa.Schema:
        return pa.schema([("id", pa.int64())])

    async def close(self) -> None:
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


class _FailingLegacyReader:
    def __init__(
        self,
        next_error: BaseException,
        close_error: BaseException | None = None,
    ):
        self._next_error = next_error
        self._close_error = close_error
        self.schema = pa.schema([("id", pa.int64())])
        self.close_calls = 0

    def __aiter__(self):
        return self

    async def __anext__(self) -> pa.RecordBatch:
        raise self._next_error

    async def _close(self) -> None:
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


class _FailingSyncReader:
    def __init__(
        self,
        *,
        batches: list[pa.RecordBatch] | None = None,
        next_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ):
        self._batches = list(batches or [])
        self._next_error = next_error
        self._close_error = close_error
        self.schema = pa.schema([("id", pa.int64())])
        self.close_calls = 0

    def __iter__(self):
        return self

    def __next__(self) -> pa.RecordBatch:
        if self._batches:
            return self._batches.pop(0)
        if self._next_error is not None:
            raise self._next_error
        raise StopIteration

    def close(self) -> None:
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


@pytest.mark.asyncio
async def test_async_query_result_anext_preserves_primary_error_when_close_fails():
    primary = RuntimeError("native read failed")
    native = _FailingNativeResult(
        next_error=primary,
        close_error=OSError("native close failed"),
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="native read failed") as exc_info:
        await anext(result)

    assert exc_info.value is primary
    assert native.close_calls == 1

    with pytest.raises(RuntimeError, match="native read failed") as meta_exc:
        result.metadata()
    assert meta_exc.value is primary

    with pytest.raises(RuntimeError, match="native read failed") as next_exc:
        await anext(result)
    assert next_exc.value is primary


@pytest.mark.asyncio
async def test_async_query_result_legacy_anext_preserves_primary_error_when_close_fails(
    monkeypatch,
):
    primary = RuntimeError("legacy read failed")
    legacy = _FailingLegacyReader(primary)
    result = AsyncQueryResult(None, legacy)  # type: ignore[arg-type]
    close_calls = 0

    async def failing_close() -> None:
        nonlocal close_calls
        close_calls += 1
        raise OSError("legacy close failed")

    monkeypatch.setattr(result, "close", failing_close)

    with pytest.raises(RuntimeError, match="legacy read failed") as exc_info:
        await anext(result)

    assert exc_info.value is primary
    assert close_calls == 1

    with pytest.raises(RuntimeError, match="legacy read failed") as meta_exc:
        result.metadata()
    assert meta_exc.value is primary


@pytest.mark.asyncio
async def test_async_query_result_finish_preserves_primary_error_when_close_fails():
    primary = RuntimeError("finish read failed")
    batch = pa.record_batch({"id": [1]})
    native = _FailingNativeResult(
        batches=[batch],
        next_error=primary,
        close_error=OSError("finish close failed"),
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="finish read failed") as exc_info:
        await result.finish()

    assert exc_info.value is primary
    assert native.close_calls == 1

    with pytest.raises(RuntimeError, match="finish read failed") as meta_exc:
        result.metadata()
    assert meta_exc.value is primary


@pytest.mark.asyncio
async def test_async_query_result_anext_cancellation_ignores_close_error():
    started = asyncio.Event()
    block_on = asyncio.Event()
    native = _FailingNativeResult(
        close_error=OSError("close failed on cancel"),
        block_on=block_on,
        started=started,
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    task = asyncio.create_task(anext(result))
    await started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert native.close_calls == 1
    with pytest.raises(MetadataCancelled):
        result.metadata()
    with pytest.raises(MetadataCancelled):
        await anext(result)


@pytest.mark.asyncio
async def test_async_query_result_cancel_sets_metadata_cancelled_before_close(
    monkeypatch,
):
    started = asyncio.Event()
    block_on = asyncio.Event()
    native = _FailingNativeResult(block_on=block_on, started=started)
    result = AsyncQueryResult(native)  # type: ignore[arg-type]
    close_calls = 0

    async def broken_close() -> None:
        nonlocal close_calls
        close_calls += 1
        raise OSError("close failed before setting failure")

    monkeypatch.setattr(result, "close", broken_close)

    task = asyncio.create_task(anext(result))
    await started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert close_calls == 1
    with pytest.raises(MetadataCancelled):
        result.metadata()


@pytest.mark.asyncio
async def test_async_query_result_finish_cancellation_ignores_close_error():
    started = asyncio.Event()
    block_on = asyncio.Event()
    native = _FailingNativeResult(
        close_error=OSError("close failed on finish cancel"),
        block_on=block_on,
        started=started,
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    task = asyncio.create_task(result.finish())
    await started.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert native.close_calls == 1
    with pytest.raises(MetadataCancelled):
        result.metadata()


@pytest.mark.parametrize(
    "primary",
    [
        RuntimeError("sync read failed"),
        asyncio.CancelledError("sync cancelled"),
    ],
)
def test_sync_query_result_next_preserves_primary_error_when_close_fails(
    primary: BaseException,
):
    reader = _FailingSyncReader(
        next_error=primary,
        close_error=OSError("sync close failed"),
    )
    result = QueryResult(reader)  # type: ignore[arg-type]

    with pytest.raises(type(primary)) as exc_info:
        next(result)

    assert exc_info.value is primary
    assert reader.close_calls == 1

    with pytest.raises(type(primary)) as meta_exc:
        result.metadata()
    assert meta_exc.value is primary

    with pytest.raises(type(primary)) as next_exc:
        next(result)
    assert next_exc.value is primary


def test_sync_query_result_over_async_preserves_primary_error_when_close_fails():
    primary = RuntimeError("async-backed sync read failed")
    native = _FailingNativeResult(
        next_error=primary,
        close_error=OSError("async-backed sync close failed"),
    )
    async_result = AsyncQueryResult(native)  # type: ignore[arg-type]
    result = QueryResult(async_result)

    with pytest.raises(RuntimeError, match="async-backed sync read failed") as exc_info:
        next(result)

    assert exc_info.value is primary
    assert native.close_calls == 1

    with pytest.raises(RuntimeError, match="async-backed sync read failed") as meta_exc:
        result.metadata()
    assert meta_exc.value is primary


@pytest.mark.asyncio
@pytest.mark.parametrize("during_read", [False, True])
async def test_async_query_result_closes_legacy_generator(during_read):
    batch = pa.record_batch({"id": [1]})
    started = asyncio.Event()
    unblock = asyncio.Event()
    closed = asyncio.Event()

    async def batches():
        try:
            yield batch
            started.set()
            await unblock.wait()
            yield batch
        finally:
            closed.set()

    generator = batches()
    reader = AsyncRecordBatchReader._from_batches(batch.schema, generator)
    result = AsyncQueryResult(None, reader)
    assert await anext(result) == batch
    if during_read:
        pending = asyncio.create_task(anext(result))
        await started.wait()
        await result.close()
        unblock.set()
        with pytest.raises(MetadataCancelled):
            await pending
    else:
        await result.close()

    assert closed.is_set()
    with pytest.raises(MetadataCancelled):
        result.metadata()
    with pytest.raises(MetadataCancelled):
        await anext(result)
    await result.close()


@pytest.mark.asyncio
async def test_async_query_result_aexit_preserves_primary_read_error_when_close_fails():
    primary = RuntimeError("native read failed")
    native = _FailingNativeResult(
        next_error=primary,
        close_error=OSError("native close failed"),
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="native read failed") as exc_info:
        async with result as r:
            async for _ in r:
                pass

    assert exc_info.value is primary
    assert native.close_calls == 2
    with pytest.raises(RuntimeError, match="native read failed") as meta_exc:
        result.metadata()
    assert meta_exc.value is primary


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["native", "legacy_generator"])
async def test_async_query_result_aexit_preserves_body_error_when_close_fails(
    backend: str,
):
    batch = pa.record_batch({"id": [1]})
    body_error = ValueError("body failed")
    close_called = False
    native: _FailingNativeResult | None = None

    if backend == "native":
        native = _FailingNativeResult(
            batches=[batch],
            close_error=OSError("native body close failed"),
        )
        result = AsyncQueryResult(native)  # type: ignore[arg-type]
    else:

        async def failing_close_gen():
            nonlocal close_called
            try:
                yield batch
                yield batch
            finally:
                close_called = True
                raise OSError("generator aclose failed")

        reader = AsyncRecordBatchReader._from_batches(batch.schema, failing_close_gen())
        result = AsyncQueryResult(None, reader)

    with pytest.raises(ValueError, match="body failed") as exc_info:
        async with result as r:
            assert await anext(r) == batch
            raise body_error

    assert exc_info.value is body_error
    if native is not None:
        assert native.close_calls == 1
    else:
        assert close_called
    with pytest.raises(MetadataCancelled):
        result.metadata()


@pytest.mark.asyncio
async def test_async_query_result_aexit_propagates_close_error_on_normal_exit():
    close_error = OSError("normal async exit close failed")
    native = _FailingNativeResult(
        batches=[pa.record_batch({"id": [1]})],
        close_error=close_error,
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    with pytest.raises(OSError, match="normal async exit close failed") as exc_info:
        async with result as r:
            batches = [batch async for batch in r]
            assert len(batches) == 1

    assert exc_info.value is close_error
    assert native.close_calls == 1


@pytest.mark.parametrize("backend", ["sync_reader", "async_backed"])
def test_sync_query_result_exit_preserves_primary_read_error_when_close_fails(
    backend: str,
):
    primary = RuntimeError("sync context read failed")
    reader: _FailingSyncReader | None = None
    native: _FailingNativeResult | None = None
    if backend == "sync_reader":
        reader = _FailingSyncReader(
            next_error=primary,
            close_error=OSError("sync context close failed"),
        )
        result = QueryResult(reader)  # type: ignore[arg-type]
    else:
        native = _FailingNativeResult(
            next_error=primary,
            close_error=OSError("async-backed context close failed"),
        )
        result = QueryResult(AsyncQueryResult(native))  # type: ignore[arg-type]

    with pytest.raises(RuntimeError, match="sync context read failed") as exc_info:
        with result as r:
            for _ in r:
                pass

    assert exc_info.value is primary
    if reader is not None:
        assert reader.close_calls == 2
    else:
        assert native is not None
        assert native.close_calls == 2
    with pytest.raises(RuntimeError, match="sync context read failed") as meta_exc:
        result.metadata()
    assert meta_exc.value is primary


@pytest.mark.parametrize("backend", ["sync_reader", "async_backed"])
def test_sync_query_result_exit_preserves_body_error_when_close_fails(backend: str):
    batch = pa.record_batch({"id": [1]})
    body_error = ValueError("sync body failed")
    reader: _FailingSyncReader | None = None
    native: _FailingNativeResult | None = None
    if backend == "sync_reader":
        reader = _FailingSyncReader(
            batches=[batch],
            close_error=OSError("sync body close failed"),
        )
        result = QueryResult(reader)  # type: ignore[arg-type]
    else:
        native = _FailingNativeResult(
            batches=[batch],
            close_error=OSError("async-backed body close failed"),
        )
        result = QueryResult(AsyncQueryResult(native))  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="sync body failed") as exc_info:
        with result as r:
            assert next(r) == batch
            raise body_error

    assert exc_info.value is body_error
    if reader is not None:
        assert reader.close_calls == 1
    else:
        assert native is not None
        assert native.close_calls == 1
    with pytest.raises(MetadataCancelled):
        result.metadata()


@pytest.mark.parametrize("backend", ["sync_reader", "async_backed"])
def test_sync_query_result_exit_propagates_close_error_on_normal_exit(backend: str):
    batch = pa.record_batch({"id": [1]})
    close_error = OSError("normal sync exit close failed")
    if backend == "sync_reader":
        reader = _FailingSyncReader(
            batches=[batch],
            close_error=close_error,
        )
        result = QueryResult(reader)  # type: ignore[arg-type]
    else:
        native = _FailingNativeResult(
            batches=[batch],
            close_error=close_error,
        )
        result = QueryResult(AsyncQueryResult(native))  # type: ignore[arg-type]

    with pytest.raises(OSError, match="normal sync exit close failed") as exc_info:
        with result as r:
            assert next(r) == batch

    assert exc_info.value is close_error


@pytest.mark.asyncio
async def test_async_public_to_result_and_to_page_preserve_primary_error(
    tmp_path, monkeypatch
):
    db = await lancedb.connect_async(tmp_path)
    table = await db.create_table("items", [{"id": 1}, {"id": 2}])

    # 1. Public `async with await query.to_result():` with failing close on body error.
    body_error = ValueError("caller body failed")
    result = await table.query().to_result()
    original_close = result.close
    close_calls = 0

    async def failing_close() -> None:
        nonlocal close_calls
        close_calls += 1
        await original_close()
        raise OSError("close failed after body error")

    monkeypatch.setattr(result, "close", failing_close)
    with pytest.raises(ValueError, match="caller body failed") as exc_info:
        async with result:
            raise body_error
    assert exc_info.value is body_error
    assert close_calls == 1
    with pytest.raises(MetadataCancelled):
        result.metadata()

    # 2. Public `await query.paginate(1).to_page()` with failing read and close.
    primary = RuntimeError("page read failed")
    native = _FailingNativeResult(
        next_error=primary,
        close_error=OSError("page close failed"),
    )
    query = table.query().paginate(1)

    async def failing_to_result(*, track_total_hits=False):
        return AsyncQueryResult(native)  # type: ignore[arg-type]

    monkeypatch.setattr(query, "to_result", failing_to_result)
    with pytest.raises(RuntimeError, match="page read failed") as page_exc:
        await query.to_page()
    assert page_exc.value is primary
    assert native.close_calls == 2


def test_sync_public_to_result_and_to_page_preserve_primary_error(
    tmp_path, monkeypatch
):
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", [{"id": 1}, {"id": 2}])

    # 1. Public `with query.to_result() as r:` with failing close on body error.
    body_error = ValueError("sync caller body failed")
    result = table.search().to_result()
    original_close = result.close
    close_calls = 0

    def failing_close() -> None:
        nonlocal close_calls
        close_calls += 1
        original_close()
        raise OSError("sync close failed after body error")

    monkeypatch.setattr(result, "close", failing_close)
    with pytest.raises(ValueError, match="sync caller body failed") as exc_info:
        with result:
            raise body_error
    assert exc_info.value is body_error
    assert close_calls == 1
    with pytest.raises(MetadataCancelled):
        result.metadata()

    # 2. Public `query.paginate(1).to_page()` with failing read and close.
    primary = RuntimeError("sync page read failed")
    reader = _FailingSyncReader(
        next_error=primary,
        close_error=OSError("sync page close failed"),
    )
    query = table.search().paginate(1)

    def failing_to_result(*, track_total_hits=False):
        return QueryResult(reader)  # type: ignore[arg-type]

    monkeypatch.setattr(query, "to_result", failing_to_result)
    with pytest.raises(RuntimeError, match="sync page read failed") as page_exc:
        query.to_page()
    assert page_exc.value is primary
    assert reader.close_calls == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("close_error", [None, OSError("close failed on interrupt")])
async def test_async_query_result_anext_keyboard_interrupt_closes_and_records_failure(
    close_error: BaseException | None,
):
    interrupt = KeyboardInterrupt("ctrl-c")
    native = _FailingNativeResult(
        next_error=interrupt,
        close_error=close_error,
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    with pytest.raises(KeyboardInterrupt, match="ctrl-c") as exc_info:
        await anext(result)

    assert exc_info.value is interrupt
    assert native.close_calls == 1
    with pytest.raises(KeyboardInterrupt, match="ctrl-c") as meta_exc:
        result.metadata()
    assert meta_exc.value is interrupt
    with pytest.raises(KeyboardInterrupt, match="ctrl-c") as next_exc:
        await anext(result)
    assert next_exc.value is interrupt


@pytest.mark.asyncio
@pytest.mark.parametrize("close_error", [None, OSError("legacy close on interrupt")])
async def test_async_query_result_legacy_keyboard_interrupt_closes_and_records_failure(
    close_error: BaseException | None,
):
    interrupt = KeyboardInterrupt("legacy ctrl-c")
    legacy = _FailingLegacyReader(interrupt, close_error=close_error)
    result = AsyncQueryResult(None, legacy)  # type: ignore[arg-type]

    with pytest.raises(KeyboardInterrupt, match="legacy ctrl-c") as exc_info:
        await anext(result)

    assert exc_info.value is interrupt
    assert legacy.close_calls == 1
    with pytest.raises(KeyboardInterrupt, match="legacy ctrl-c") as meta_exc:
        result.metadata()
    assert meta_exc.value is interrupt
    with pytest.raises(KeyboardInterrupt, match="legacy ctrl-c") as next_exc:
        await anext(result)
    assert next_exc.value is interrupt


@pytest.mark.asyncio
async def test_async_query_result_aexit_preserves_keyboard_interrupt_when_close_fails():
    interrupt = KeyboardInterrupt("ctx ctrl-c")
    native = _FailingNativeResult(
        next_error=interrupt,
        close_error=OSError("ctx close failed"),
    )
    result = AsyncQueryResult(native)  # type: ignore[arg-type]

    with pytest.raises(KeyboardInterrupt, match="ctx ctrl-c") as exc_info:
        async with result as r:
            async for _ in r:
                pass

    assert exc_info.value is interrupt
    assert native.close_calls == 2
    with pytest.raises(KeyboardInterrupt, match="ctx ctrl-c") as meta_exc:
        result.metadata()
    assert meta_exc.value is interrupt


class _CustomBaseError(BaseException):
    pass


def test_sync_query_result_over_async_base_exception_closes_and_records_failure():
    # Use a custom BaseException here rather than KeyboardInterrupt because
    # asyncio.Task re-raises KeyboardInterrupt out of background loop.run_forever().
    base_error = _CustomBaseError("sync-over-async base error")
    native = _FailingNativeResult(
        next_error=base_error,
        close_error=OSError("sync-over-async close failed"),
    )
    result = QueryResult(AsyncQueryResult(native))  # type: ignore[arg-type]

    with pytest.raises(
        _CustomBaseError, match="sync-over-async base error"
    ) as exc_info:
        with result as r:
            for _ in r:
                pass

    assert exc_info.value is base_error
    assert native.close_calls == 2
    with pytest.raises(
        _CustomBaseError, match="sync-over-async base error"
    ) as meta_exc:
        result.metadata()
    assert meta_exc.value is base_error
