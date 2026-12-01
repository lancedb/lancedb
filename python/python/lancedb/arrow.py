# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from functools import singledispatch
from typing import AsyncIterator, List, Optional, Tuple, Union

from lancedb.pydantic import LanceModel, model_to_dict
import pyarrow as pa

from ._lancedb import RecordBatchStream


class AsyncRecordBatchReader:
    """
    An async iterator over a stream of RecordBatches.

    Also allows access to the schema of the stream

    After cancelling a batch read, discard this reader and run the query again
    to obtain a new reader. For native query streams, cancellation that
    interrupts an active read closes the stream, and further reads raise
    ``RuntimeError``. Completion can race with cancellation, so later reads
    may still return batches.
    """

    def __init__(
        self,
        inner: Union[RecordBatchStream, pa.Table],
        max_batch_length: Optional[int] = None,
    ):
        """

        Attributes
        ----------
        schema : pa.Schema
            The schema of the batches produced by the stream.
            Accessing the schema does not consume any data from the stream
        """
        self._inner: AsyncIterator[pa.RecordBatch]
        if isinstance(inner, pa.Table):
            self._inner = self._async_iter_from_table(inner, max_batch_length)
            self.schema: pa.Schema = inner.schema
        elif isinstance(inner, RecordBatchStream):
            self._inner = inner
            self.schema: pa.Schema = inner.schema
        else:
            raise TypeError("inner must be a RecordBatchStream or a Table")

    @classmethod
    def _from_batches(
        cls, schema: pa.Schema, batches: AsyncIterator[pa.RecordBatch]
    ) -> "AsyncRecordBatchReader":
        """Wrap a transformed stream without consuming its first batch."""
        reader = cls.__new__(cls)
        reader.schema = schema
        reader._inner = batches
        return reader

    async def read_all(self) -> List[pa.RecordBatch]:
        """
        Read all the record batches from the stream

        This consumes the entire stream and returns a list of record batches

        If there are a lot of results this may consume a lot of memory
        """
        return [batch async for batch in self]

    def __aiter__(self):
        return self

    async def __anext__(self) -> pa.RecordBatch:
        return await self._inner.__anext__()

    @staticmethod
    async def _async_iter_from_table(
        table: pa.Table, max_batch_length: Optional[int] = None
    ):
        """
        Create an AsyncRecordBatchReader from a Table

        This is useful when you have a Table that you want to iterate
        over asynchronously
        """
        batches = table.to_batches(max_chunksize=max_batch_length)
        for batch in batches:
            yield batch


def peek_reader(
    reader: pa.RecordBatchReader,
) -> Tuple[pa.RecordBatch, pa.RecordBatchReader]:
    if not isinstance(reader, pa.RecordBatchReader):
        raise TypeError("reader must be a RecordBatchReader")
    batch = reader.read_next_batch()

    def all_batches():
        yield batch
        yield from reader

    return batch, pa.RecordBatchReader.from_batches(batch.schema, all_batches())


@singledispatch
def to_arrow(data) -> pa.Table:
    """Convert a single data object to a pa.Table."""
    raise NotImplementedError(f"to_arrow not implemented for type {type(data)}")


@to_arrow.register(pa.RecordBatch)
def _arrow_from_batch(data: pa.RecordBatch) -> pa.Table:
    return pa.Table.from_batches([data])


@to_arrow.register(pa.Table)
def _arrow_from_table(data: pa.Table) -> pa.Table:
    return data


def _normalize_dict_rows(data: list) -> list:
    """Ensure every dict row contains the union of keys across all dict rows."""
    first_keys = None
    all_same = True
    for row in data:
        if isinstance(row, dict):
            if first_keys is None:
                first_keys = row.keys()
            elif row.keys() != first_keys:
                all_same = False
                break
    if all_same:
        return data

    all_keys = dict.fromkeys(k for row in data if isinstance(row, dict) for k in row)
    template = {k: None for k in all_keys}
    return [
        row
        if not isinstance(row, dict) or len(row) == len(all_keys)
        else {**template, **row}
        for row in data
    ]


@to_arrow.register(list)
def _arrow_from_list(data: list) -> pa.Table:
    if not data:
        raise ValueError("Cannot create table from empty list without a schema")

    if isinstance(data[0], LanceModel):
        schema = data[0].__class__.to_arrow_schema()
        dicts = [model_to_dict(d) for d in data]
        return pa.Table.from_pylist(dicts, schema=schema)

    return pa.Table.from_pylist(_normalize_dict_rows(data))
