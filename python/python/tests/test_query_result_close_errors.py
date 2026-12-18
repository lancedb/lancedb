# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

import asyncio

import pyarrow as pa
import pytest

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
    def __init__(self, next_error: BaseException):
        self._next_error = next_error
        self.schema = pa.schema([("id", pa.int64())])

    def __aiter__(self):
        return self

    async def __anext__(self) -> pa.RecordBatch:
        raise self._next_error


class _FailingSyncReader:
    def __init__(
        self,
        *,
        next_error: BaseException,
        close_error: BaseException,
    ):
        self._next_error = next_error
        self._close_error = close_error
        self.schema = pa.schema([("id", pa.int64())])
        self.close_calls = 0

    def __iter__(self):
        return self

    def __next__(self) -> pa.RecordBatch:
        raise self._next_error

    def close(self) -> None:
        self.close_calls += 1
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
    from lancedb.arrow import AsyncRecordBatchReader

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
