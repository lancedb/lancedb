# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import pyarrow as pa

from .background_loop import LOOP
from .exceptions import MetadataCancelled, MetadataPending
from .util import arrow_to_polars

if TYPE_CHECKING:
    from ._lancedb import NativeQueryResult
    from .arrow import AsyncRecordBatchReader


def _track_total_hits(value: bool | int) -> tuple[bool, int | None]:
    if isinstance(value, bool):
        return value, None
    if not isinstance(value, int):
        raise TypeError("track_total_hits must be a bool or a positive integer")
    if not 0 < value < 2**64:
        raise ValueError("track_total_hits must be between 1 and 2**64 - 1")
    return True, value


@dataclass(frozen=True)
class TotalHits:
    """Number of distinct visible rows matched before offset and limit."""

    value: int
    relation: Literal["eq", "gte"]


@dataclass(frozen=True)
class QueryMetadata:
    """Final metadata for one successful execution."""

    total_hits: TotalHits | None
    next_page_token: str | None = None


@dataclass(frozen=True)
class QueryPage:
    """One materialized page returned by a cursor-paginated query.

    Check ``has_more`` or ``next_page_token`` (never ``len(page) < page_size``)
    to detect whether additional pages exist.
    """

    batches: list[pa.RecordBatch]
    schema: pa.Schema
    next_page_token: str | None
    metadata: QueryMetadata

    @property
    def has_more(self) -> bool:
        """Whether another page can be fetched with ``next_page_token``."""
        return self.next_page_token is not None

    def __len__(self) -> int:
        return sum(batch.num_rows for batch in self.batches)

    def to_arrow(self) -> pa.Table:
        """Return this page as a PyArrow Table, preserving schema even when empty."""
        return pa.Table.from_batches(self.batches, schema=self.schema)

    def to_pandas(self, **kwargs):
        """Convert this page to a pandas DataFrame."""
        return self.to_arrow().to_pandas(**kwargs)

    def to_polars(self):
        """Convert this page to a Polars DataFrame."""
        return arrow_to_polars(self.to_arrow())

    def to_list(self) -> list[dict]:
        """Convert this page to a list of row dictionaries."""
        return self.to_arrow().to_pylist()


class AsyncQueryResult:
    """A single-use batch iterator with a nonblocking final metadata accessor."""

    def __init__(
        self,
        native: NativeQueryResult | None,
        legacy: AsyncRecordBatchReader | None = None,
    ):
        self._native = native
        self._legacy = legacy
        self._metadata: QueryMetadata | None = None
        self._failure: BaseException | None = None
        self._reading = False

    @property
    def batches(self) -> AsyncQueryResult:
        """Pull the next available Arrow batch from this execution."""
        return self

    def __aiter__(self):
        return self

    async def __anext__(self) -> pa.RecordBatch:
        if self._failure is not None:
            raise self._failure
        if self._metadata is not None:
            raise StopAsyncIteration
        if self._reading:
            raise RuntimeError("A batch read is already in progress")
        self._reading = True
        try:
            if self._native is not None:
                batch = await self._native.next_batch()
                if self._failure is not None:
                    raise self._failure
                if batch is not None:
                    return batch
                hits = self._native.total_hits()
                next_page_token = self._native.next_page_token()
            else:
                assert self._legacy is not None
                try:
                    batch = await self._legacy.__anext__()
                except StopAsyncIteration:
                    hits = None
                    next_page_token = None
                else:
                    if self._failure is not None:
                        raise self._failure
                    return batch
                if self._failure is not None:
                    raise self._failure
            self._metadata = QueryMetadata(
                TotalHits(*hits) if hits else None,
                next_page_token=next_page_token,
            )
        except BaseException as error:
            if self._failure is None:
                if isinstance(error, asyncio.CancelledError):
                    self._failure = MetadataCancelled(
                        "Query result was closed before EOF"
                    )
                else:
                    self._failure = error
            self._reading = False
            try:
                await self.close()
            except Exception:
                pass
            if isinstance(error, Exception):
                raise self._failure
            raise
        finally:
            self._reading = False
        raise StopAsyncIteration

    def _schema(self) -> pa.Schema:
        if self._native is not None:
            return self._native.schema()
        assert self._legacy is not None
        return self._legacy.schema

    def metadata(self) -> QueryMetadata:
        """Return final metadata, or raise MetadataPending before EOF."""
        if self._failure is not None:
            raise self._failure
        if self._metadata is None:
            raise MetadataPending("Query metadata is pending until EOF")
        return self._metadata

    async def finish(self) -> QueryMetadata:
        """Drain remaining batches and return final metadata."""
        async for _ in self:
            pass
        return self.metadata()

    async def close(self) -> None:
        """Cancel outstanding work and preserve any completed outcome."""
        if self._metadata is None and self._failure is None:
            self._failure = MetadataCancelled("Query result was closed before EOF")
        if self._native is not None:
            await self._native.close()
        elif self._legacy is not None and not self._reading:
            # An active read will close the reader once it has observed the failure.
            # Closing an async generator while it is running raises RuntimeError.
            legacy = self._legacy
            self._legacy = None
            await legacy._close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            try:
                await self.close()
            except Exception:
                pass
        else:
            await self.close()


class QueryResult:
    """A synchronous batch iterator over one execution. Use as a context manager."""

    def __init__(self, result: AsyncQueryResult | pa.RecordBatchReader):
        self._result = result
        self._metadata: QueryMetadata | None = None
        self._failure: BaseException | None = None

    @property
    def batches(self) -> QueryResult:
        """Pull the next available Arrow batch from this execution."""
        return self

    def __iter__(self):
        return self

    def __next__(self) -> pa.RecordBatch:
        if isinstance(self._result, AsyncQueryResult):
            try:
                return LOOP.run(self._result.__anext__())
            except StopAsyncIteration:
                raise StopIteration from None
        if self._failure is not None:
            raise self._failure
        if self._metadata is not None:
            raise StopIteration
        try:
            return next(self._result)
        except StopIteration:
            self._metadata = QueryMetadata(None)
            self._result.close()
            raise
        except BaseException as error:
            self._failure = error
            try:
                self._result.close()
            except Exception:
                pass
            raise

    def _schema(self) -> pa.Schema:
        if isinstance(self._result, AsyncQueryResult):
            return self._result._schema()
        return self._result.schema

    def metadata(self) -> QueryMetadata:
        """Return final metadata, or raise MetadataPending before EOF."""
        if isinstance(self._result, AsyncQueryResult):
            return self._result.metadata()
        if self._failure is not None:
            raise self._failure
        if self._metadata is None:
            raise MetadataPending("Query metadata is pending until EOF")
        return self._metadata

    def finish(self) -> QueryMetadata:
        """Drain remaining batches and return final metadata."""
        if isinstance(self._result, AsyncQueryResult):
            return LOOP.run(self._result.finish())
        for _ in self:
            pass
        return self.metadata()

    def close(self) -> None:
        """Cancel outstanding work and preserve any completed outcome."""
        if isinstance(self._result, AsyncQueryResult):
            LOOP.run(self._result.close())
        else:
            if self._metadata is None and self._failure is None:
                self._failure = MetadataCancelled("Query result was closed before EOF")
            self._result.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            try:
                self.close()
            except Exception:
                pass
        else:
            self.close()
