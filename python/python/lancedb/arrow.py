# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import datetime
from collections.abc import Mapping
from functools import singledispatch
from typing import Any, AsyncIterator, List, Optional, Tuple, Union

import numpy as np
import pyarrow as pa

from lancedb.dependencies import _check_for_pandas
from lancedb.dependencies import pandas as pd
from lancedb.pydantic import LanceModel, model_to_dict
from ._lancedb import RecordBatchStream


def _empty_table_for_schema(schema: pa.Schema) -> pa.Table:
    """Like ``schema.empty_table()``, which fails for nested extension types."""
    return pa.Table.from_batches([], schema=schema)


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
    """Whether a value is a 2D array whose rows PyArrow reads correctly in a list."""
    return (
        isinstance(value, np.ndarray)
        and value.ndim == 2
        and value.shape[1] > 0
        and (
            value.dtype.kind in "iu"
            or value.dtype.type in (np.float16, np.float32, np.float64)
        )
        # PyArrow ignores masks, and version 16 also the byte order.
        and value.dtype.isnative
        and not np.ma.is_masked(value)
        # Beside floats, PyArrow reads large uint64 values as negative numbers.
        and not (value.dtype == np.uint64 and (value > np.iinfo(np.int64).max).any())
    )


def _has_multivectors(column) -> bool:
    """Whether a column has 2D arrays, and nothing else but nulls."""
    values = [value for value in column if value is not None]
    return bool(values) and all(map(_is_multivector, values))


def _split_multivector(value):
    # Arrow accepts a list of 1D arrays as a list value, but not a 2D array.
    return list(np.asarray(value)) if isinstance(value, np.ndarray) else value


def _table_from_pandas(data) -> pa.Table:
    try:
        return pa.Table.from_pandas(data, preserve_index=False)
    except pa.ArrowInvalid:
        names = [
            name
            for name, column in data.items()
            if column.dtype == object and _has_multivectors(column.dropna())
        ]
        if not names:
            raise
    data = data.copy(deep=False)
    for name in names:
        data[name] = data[name].map(_split_multivector)
    return pa.Table.from_pandas(data, preserve_index=False)


def _table_from_rows(data: list) -> pa.Table:
    try:
        return pa.Table.from_pylist(data)
    except pa.ArrowInvalid:
        if not all(isinstance(row, Mapping) for row in data):
            raise
        # Read each value once, the way from_pylist does.
        names = list(data[0].keys())
        columns = [[row[n] if n in row else None for row in data] for n in names]
        if not any(map(_has_multivectors, columns)):
            raise
    columns = [
        list(map(_split_multivector, column)) if _has_multivectors(column) else column
        for column in columns
    ]
    return pa.Table.from_arrays(columns, names=names)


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

    table = _table_from_rows(data)
    # The inferred types tell which columns may hold NumPy times.
    rows = _rows_without_unit_multipliers(data, table.schema)
    return table if rows is data else _table_from_rows(rows)


def is_columnar_mapping(data: Mapping[object, object]) -> bool:
    return bool(data) and all(
        isinstance(v, (np.ndarray, pa.Array, pa.ChunkedArray)) for v in data.values()
    )


def _without_unit_multiplier(col: np.ndarray, name: str) -> np.ndarray:
    # A dtype such as datetime64[3ms] counts units of three milliseconds. Arrow
    # has no such unit and pa.array reads each count as one millisecond, so
    # convert to the plain unit first.
    unit, step = np.datetime_data(col.dtype)
    if step == 1:
        return col
    plain_dtype = np.dtype(f"{col.dtype.kind}8[{unit}]")
    counts = np.asarray(col).view(np.int64)
    skip = counts == np.iinfo(np.int64).min  # NaT
    if isinstance(col, np.ma.MaskedArray):
        skip = skip | np.ma.getmaskarray(col)
    counts = np.where(skip, 0, counts)
    if np.any(np.abs(counts) > np.iinfo(np.int64).max // step):
        raise OverflowError(
            f"Column '{name}' has {col.dtype} values that are out of range "
            f"for {plain_dtype}"
        )
    plain = np.where(skip, np.iinfo(np.int64).min, counts * step)
    plain = plain.view(plain_dtype)
    if isinstance(col, np.ma.MaskedArray):
        return np.ma.array(plain, mask=np.ma.getmaskarray(col))
    return plain


def _value_without_unit_multiplier(value: Any, name: str) -> Any:
    # Returns `value` itself when nothing in it changes, so rows are only
    # copied when they hold such a value.
    if isinstance(value, (np.datetime64, np.timedelta64)):
        if np.datetime_data(value.dtype)[1] == 1:
            return value
        return _without_unit_multiplier(np.array([value]), name)[0]
    if isinstance(value, np.ndarray) and value.dtype.kind in "mM":
        # Arrow requires native byte order, as for top-level columns.
        if not value.dtype.isnative:
            value = value.astype(value.dtype.newbyteorder("="))
        return _without_unit_multiplier(value, name)
    if isinstance(value, dict):
        # A map may be given as a dict, so its keys may be NumPy times too.
        items = [
            (
                _value_without_unit_multiplier(k, name),
                _value_without_unit_multiplier(v, name),
            )
            for k, v in value.items()
        ]
        if all(
            new_k is k and new_v is v
            for (new_k, new_v), (k, v) in zip(items, value.items())
        ):
            return value
        return dict(items)
    if isinstance(value, np.ndarray) and value.dtype == object:
        if {type(v) for v in np.asarray(value).flat}.issubset(_PLAIN_TYPES):
            return value
        elements = list(np.asarray(value).flat)
        # A masked cell is written as null, so its value is left as it is.
        masked = np.ma.getmaskarray(value).flat
        items = [
            v if m else _value_without_unit_multiplier(v, name)
            for v, m in zip(elements, masked)
        ]
        if all(new is old for new, old in zip(items, elements)):
            return value
        array = np.empty(value.shape, dtype=object)
        # Assigned one at a time, so a cell holding a list stays one cell.
        for i, item in enumerate(items):
            array.flat[i] = item
        if np.ma.isMaskedArray(value):
            return np.ma.array(array, mask=np.ma.getmaskarray(value))
        return array
    if isinstance(value, (list, tuple, set)):
        items = [_value_without_unit_multiplier(v, name) for v in value]
        if all(new is old for new, old in zip(items, value)):
            return value
        # Arrow reads any of these as a list, so a plain one keeps the meaning.
        return tuple(items) if isinstance(value, tuple) else items
    return value


# Types that cannot hold a NumPy time, so values of these types need no visit.
_PLAIN_TYPES = frozenset(
    {
        type(None),
        bool,
        int,
        float,
        str,
        bytes,
        datetime.datetime,
        datetime.date,
        datetime.time,
        datetime.timedelta,
    }
)


def _has_temporal(data_type: pa.DataType) -> bool:
    if pa.types.is_temporal(data_type):
        return True
    if pa.types.is_struct(data_type):
        return any(_has_temporal(field.type) for field in data_type)
    if pa.types.is_map(data_type):
        return _has_temporal(data_type.key_type) or _has_temporal(data_type.item_type)
    value_type = getattr(data_type, "value_type", None)
    return value_type is not None and _has_temporal(value_type)


def _rows_without_unit_multipliers(data: Any, schema: pa.Schema) -> Any:
    """`data` with NumPy temporal values of a multiplied unit, such as
    datetime64[3ms], converted to the plain unit, as columnar data is.

    Only the columns that `schema` gives a temporal type are visited, so rows
    and DataFrames are returned without a copy when nothing changes.
    """
    names = {field.name for field in schema if _has_temporal(field.type)}
    if not names:
        return data
    if isinstance(data, list) and data and isinstance(data[0], dict):
        names = {
            name
            for name in names
            if not {
                type(row.get(name)) for row in data if isinstance(row, dict)
            }.issubset(_PLAIN_TYPES)
        }
        if not names:
            return data
        rows = None
        for i, row in enumerate(data):
            if not isinstance(row, dict):
                continue
            changed = {
                name: _value_without_unit_multiplier(row[name], str(name))
                for name in names
                if name in row
            }
            if any(changed[name] is not row[name] for name in changed):
                if rows is None:
                    rows = list(data)
                rows[i] = {**row, **changed}
        return data if rows is None else rows
    if _check_for_pandas(data) and isinstance(data, pd.DataFrame):
        copy = None
        for name, column in data.items():
            if name not in names or column.dtype != object:
                continue
            if {type(v) for v in column}.issubset(_PLAIN_TYPES):
                continue
            values = [_value_without_unit_multiplier(v, str(name)) for v in column]
            if all(new is old for new, old in zip(values, column)):
                continue
            if copy is None:
                copy = data.copy(deep=False)
            copy[name] = pd.Series(values, index=column.index, dtype=object)
        return data if copy is None else copy
    return data


def _object_column_without_unit_multiplier(
    col: np.ndarray, name: str
) -> Union[np.ndarray, pa.Array]:
    if col.ndim == 1:
        # The inferred type tells whether the cells may hold NumPy times, so
        # other columns, such as strings, are not walked.
        try:
            inferred = pa.array(col)
        except (pa.ArrowException, TypeError, ValueError):
            inferred = None
        if inferred is not None and not _has_temporal(inferred.type):
            return inferred
        normalized = _value_without_unit_multiplier(col, name)
        # Nothing changed, so the inferred array already holds the values.
        return inferred if inferred is not None and normalized is col else normalized
    return _value_without_unit_multiplier(col, name)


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
        if isinstance(col, np.ndarray) and col.dtype.kind in "mM":
            col = _without_unit_multiplier(col, name)
        elif isinstance(col, np.ndarray) and col.dtype == object:
            col = _object_column_without_unit_multiplier(col, name)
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
