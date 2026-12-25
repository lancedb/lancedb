# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from collections.abc import Mapping
from functools import singledispatch
from typing import AsyncIterator, List, Optional, Tuple, Union

import numpy as np
import pyarrow as pa

from lancedb.pydantic import LanceModel, model_to_dict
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

    async def _close(self) -> None:
        close = getattr(self._inner, "aclose", None)
        if close is not None:
            await close()

    @staticmethod
    async def _async_iter_from_table(
        table: pa.Table, max_batch_length: Optional[int] = None
    ):
        """
        Create an AsyncRecordBatchReader from a Table

        This is useful when you have a Table that you want to iterate
        over asynchronously
        """
        max_chunksize = None if max_batch_length == 0 else max_batch_length
        batches = table.to_batches(max_chunksize=max_chunksize)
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
    from .scannable import _register_optional_converters

    _register_optional_converters()
    converter = to_arrow.dispatch(type(data))
    if converter is not to_arrow.dispatch(object):
        return converter(data)
    raise NotImplementedError(f"to_arrow not implemented for type {type(data)}")


@to_arrow.register(pa.RecordBatch)
def _arrow_from_batch(data: pa.RecordBatch) -> pa.Table:
    return pa.Table.from_batches([data])


@to_arrow.register(pa.Table)
def _arrow_from_table(data: pa.Table) -> pa.Table:
    return data


def _is_multivector(value) -> bool:
    return (
        isinstance(value, np.ndarray)
        and value.ndim == 2
        and value.shape[1] > 0
        and value.dtype.kind in "fiu"
        # Inside a list, PyArrow ignores masks, and version 16 also the byte order.
        and value.dtype.isnative
        and not np.ma.is_masked(value)
    )


def _split_multivector(value):
    if not _is_multivector(value):
        return value
    value = np.asarray(value)
    if value.dtype == np.float16:
        # Beside a list of whole numbers, PyArrow would turn these into integers.
        value = value.astype(np.float32)
    # Arrow accepts a list of 1D arrays as a list value, but not a 2D array.
    return list(value)


def _table_from_pandas(data) -> pa.Table:
    try:
        return pa.Table.from_pandas(data, preserve_index=False)
    except pa.ArrowInvalid:
        names = [
            name
            for name, column in data.items()
            if column.dtype == object and any(map(_is_multivector, column))
        ]
        if not names:
            raise
        data = data.copy(deep=False)
        for name in names:
            data[name] = data[name].map(_split_multivector)
        return pa.Table.from_pandas(data, preserve_index=False)


@to_arrow.register(list)
def _arrow_from_list(data: list) -> pa.Table:
    if not data:
        raise ValueError("Cannot create table from empty list without a schema")

    if isinstance(data[0], LanceModel):
        schema = data[0].__class__.to_arrow_schema()
        # Arrow matches keys to the field names used by _pydantic_model_to_fields.
        dicts = [model_to_dict(d, by_alias=False) for d in data]
        return pa.Table.from_pylist(dicts, schema=schema)

    if isinstance(data[0], pa.RecordBatch):
        return pa.Table.from_batches(data)

    try:
        return pa.Table.from_pylist(data)
    except pa.ArrowInvalid:
        if not (
            all(isinstance(row, Mapping) for row in data)
            and any(_is_multivector(value) for row in data for value in row.values())
        ):
            raise
        return pa.Table.from_pylist(
            [
                {name: _split_multivector(value) for name, value in row.items()}
                for row in data
            ]
        )


def is_columnar_mapping(data: Mapping[object, object]) -> bool:
    return bool(data) and all(
        isinstance(v, (np.ndarray, pa.Array, pa.ChunkedArray)) for v in data.values()
    )


@to_arrow.register(Mapping)
def _arrow_from_mapping(data: Mapping[object, object]) -> pa.Table:
    if not is_columnar_mapping(data):
        raise ValueError(
            "Cannot create or add rows from a single dictionary. "
            "Use a list of dictionaries instead."
        )

    expected_len: Optional[int] = None
    arrays: List[Union[pa.Array, pa.ChunkedArray]] = []
    names: List[str] = []
    for name, col in data.items():
        if not isinstance(name, str):
            raise TypeError(f"Column names must be strings, got {type(name).__name__}")
        # Arrow requires native byte order, including for vector elements.
        if (
            isinstance(col, np.ndarray)
            and col.ndim in (1, 2)
            and not col.dtype.isnative
        ):
            col = col.astype(col.dtype.newbyteorder("="), order="C")
        if isinstance(col, (pa.Array, pa.ChunkedArray)):
            arr: Union[pa.Array, pa.ChunkedArray] = col
        elif isinstance(col, np.ndarray) and col.ndim == 1:
            arr = pa.array(col)
        elif isinstance(col, np.ndarray) and col.ndim == 2:
            _, dim = col.shape
            if dim == 0:
                raise ValueError(
                    f"Column '{name}' has invalid shape {col.shape}; "
                    "second dimension must be positive"
                )
            if isinstance(col, np.ma.MaskedArray):
                values = np.ascontiguousarray(col.data).ravel()
                mask = np.ascontiguousarray(np.ma.getmaskarray(col)).ravel()
                child = pa.array(values, mask=mask)
            else:
                contiguous = np.ascontiguousarray(col)
                child = pa.array(contiguous.ravel())
            arr = pa.FixedSizeListArray.from_arrays(child, dim)
        elif isinstance(col, np.ndarray):
            raise ValueError(
                f"Column '{name}' has unsupported ndim={col.ndim}; "
                "expected 1D or 2D ndarray"
            )
        else:
            raise TypeError(f"Unsupported column type {type(col).__name__}")

        if expected_len is None:
            expected_len = len(arr)
        elif len(arr) != expected_len:
            raise ValueError(
                f"All columns must have the same length; "
                f"column '{name}' has length {len(arr)}, expected {expected_len}"
            )
        names.append(name)
        arrays.append(arr)

    return pa.Table.from_arrays(arrays, names=names)
