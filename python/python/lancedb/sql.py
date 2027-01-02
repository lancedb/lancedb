# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Handles to SQL queries running on a LanceDB Enterprise database."""

from datetime import datetime, timedelta
from typing import Any, Mapping, Optional, Sequence, Tuple, Union, cast
from uuid import UUID

import numpy as np
import pyarrow as pa

from lancedb.background_loop import LOOP

from . import _lancedb
from ._struct_offsets import remove_struct_offsets
from .arrow import AsyncRecordBatchReader, _value_without_unit_multiplier
from .dependencies import _check_for_pandas
from .dependencies import pandas as pd

QueryDescription = _lancedb.QueryDescription

QueryParameters = Union[pa.RecordBatch, pa.Table, Sequence[Any], Mapping[str, Any]]
"""Values for a statement's ``$1`` / ``$name`` placeholders.

A sequence binds by position (``$1``, ``$2``, ...), a mapping binds by name
(``$name``), and a one-row ``pyarrow.RecordBatch`` or ``pyarrow.Table`` binds
both ways: column ``i`` is ``$<i + 1>`` and, when its name is not a number,
also ``$<name>``.

A ``pyarrow.Scalar`` whose Arrow type contains a nested extension raises
``pyarrow.ArrowNotImplementedError``.
"""


def _validate_scalar_parameter_type(data_type: pa.DataType) -> None:
    # Scalar binding handles a top-level extension through its storage type.
    if isinstance(data_type, pa.BaseExtensionType):
        data_type = data_type.storage_type

    pending_types = [data_type]
    while pending_types:
        child_type = pending_types.pop()
        if isinstance(child_type, pa.BaseExtensionType):
            # PyArrow 16 can produce invalid arrays for nested extensions.
            raise pa.ArrowNotImplementedError(
                "SQL scalar parameters do not support nested Arrow extension types"
            )
        if isinstance(child_type, pa.DictionaryType):
            pending_types.append(child_type.value_type)
        pending_types.extend(
            child_type.field(index).type for index in range(child_type.num_fields)
        )


def _is_pandas_nanoseconds(value: Any) -> bool:
    return (
        _check_for_pandas(value)
        and isinstance(value, (pd.Timestamp, pd.Timedelta))
        # Before pandas 2, every Timestamp and Timedelta is in nanoseconds.
        and getattr(value, "unit", "ns") == "ns"
    )


def _without_coarse_pandas_timedeltas(value: Any) -> Any:
    # pyarrow reads a Timedelta of a coarser unit as nanoseconds on pandas 2
    # (apache/arrow#37291), and a Python timedelta holds it exactly.
    if _check_for_pandas(value):
        if isinstance(value, pd.Timedelta) and not _is_pandas_nanoseconds(value):
            return value.to_pytimedelta()
        return value
    if isinstance(value, dict):
        entries = {k: _without_coarse_pandas_timedeltas(v) for k, v in value.items()}
        if all(new is value[k] for k, new in entries.items()):
            return value
        return entries
    if isinstance(value, (list, tuple, set, frozenset)) or (
        isinstance(value, np.ndarray) and value.dtype == object and value.ndim == 1
    ):
        # pyarrow reads a set as a list, in its iteration order.
        items = [_without_coarse_pandas_timedeltas(v) for v in value]
        if all(new is old for new, old in zip(items, value)):
            return value
        if not isinstance(value, np.ndarray):
            return items
        array = np.empty(len(items), dtype=object)
        for i, item in enumerate(items):
            array[i] = item
        if np.ma.isMaskedArray(value):
            return np.ma.array(array, mask=np.ma.getmaskarray(value))
        return array
    return value


_LIST_TYPES = (pa.ListType, pa.LargeListType, pa.FixedSizeListType)


def _has_times(data_type: pa.DataType) -> bool:
    if pa.types.is_timestamp(data_type) or pa.types.is_duration(data_type):
        return True
    if pa.types.is_struct(data_type):
        return any(_has_times(field.type) for field in data_type)
    if isinstance(data_type, _LIST_TYPES):
        return _has_times(data_type.value_type)
    return False


def _with_list_value_type(data_type: pa.DataType, value_type: pa.DataType):
    if pa.types.is_fixed_size_list(data_type):
        return pa.list_(value_type, data_type.list_size)
    if pa.types.is_large_list(data_type):
        return pa.large_list(value_type)
    return pa.list_(value_type)


# The datetimes and timedeltas a nanosecond count can hold, with a day to spare
# for time zone offsets.
_NANOSECOND_DATETIMES = (datetime(1677, 9, 23), datetime(2262, 4, 10))
_NANOSECOND_TIMEDELTAS = timedelta(days=106750)


def _same_in_nanoseconds(value: Any) -> bool:
    """Whether pyarrow writes ``value`` the same with a nanosecond type."""
    if value is None or value is np.ma.masked:
        return True
    if _check_for_pandas(value) and value is pd.NaT:
        return True
    if isinstance(value, datetime):
        earliest, latest = _NANOSECOND_DATETIMES
        return earliest < value.replace(tzinfo=None) < latest
    if isinstance(value, timedelta):
        return abs(value) < _NANOSECOND_TIMEDELTAS
    # Such as an integer count, which a nanosecond type would read differently.
    return False


Path = Tuple[Optional[str], ...]


def _find_times(
    value: Any, data_type: pa.DataType, path: Path, pandas: set, others: set
) -> None:
    """Record the paths of the times in ``value`` of type ``data_type``.

    ``pandas`` gets those that hold a pandas time with nanoseconds, and
    ``others`` those that hold a value a nanosecond type would change.
    """
    if not _has_times(data_type):
        return
    if pa.types.is_timestamp(data_type) or pa.types.is_duration(data_type):
        if _is_pandas_nanoseconds(value):
            pandas.add(path)
        elif not _same_in_nanoseconds(value):
            others.add(path)
        return
    if isinstance(value, dict) and pa.types.is_struct(data_type):
        # pyarrow names a field after a bytes key decoded as UTF-8.
        entries = {
            k.decode() if isinstance(k, bytes) else k: v for k, v in value.items()
        }
        for field in data_type:
            if field.name in entries:
                _find_times(
                    entries[field.name],
                    field.type,
                    path + (field.name,),
                    pandas,
                    others,
                )
        return
    if isinstance(value, (list, tuple, set, frozenset, np.ndarray)) and isinstance(
        data_type, _LIST_TYPES
    ):
        for item in value:
            _find_times(item, data_type.value_type, path + (None,), pandas, others)


def _with_nanoseconds_at(data_type: pa.DataType, path: Path, paths: set):
    """``data_type`` with nanosecond times at ``paths``."""
    if not _has_times(data_type):
        return data_type
    if pa.types.is_timestamp(data_type):
        return pa.timestamp("ns", tz=data_type.tz) if path in paths else data_type
    if pa.types.is_duration(data_type):
        return pa.duration("ns") if path in paths else data_type
    if pa.types.is_struct(data_type):
        return pa.struct(
            [
                field.with_type(
                    _with_nanoseconds_at(field.type, path + (field.name,), paths)
                )
                for field in data_type
            ]
        )
    if isinstance(data_type, _LIST_TYPES):
        return _with_list_value_type(
            data_type,
            _with_nanoseconds_at(data_type.value_type, path + (None,), paths),
        )
    return data_type


def _infer_array(values: Any) -> pa.Array:
    """``pa.array(values)``, keeping the nanoseconds of pandas times in it.

    pyarrow reads a pandas Timestamp or Timedelta as a Python datetime or
    timedelta and drops its nanoseconds, unless it is given a nanosecond type.
    So a timestamp or duration that holds one gets a nanosecond type, unless it
    also holds a value that type would change, such as an integer count.
    """
    array = pa.array(values)
    if not _has_times(array.type):
        return array
    fixed = _without_coarse_pandas_timedeltas(values)
    pandas: set = set()
    others: set = set()
    for value in fixed:
        _find_times(value, array.type, (), pandas, others)
    data_type = _with_nanoseconds_at(array.type, (), pandas - others)
    if fixed is values and data_type == array.type:
        return array
    return pa.array(fixed, type=data_type)


def _parameter_array(value: Any, name: str) -> pa.Array:
    """One parameter as a one-element array of its own type."""
    # Arrow has no unit such as datetime64[3ms] and would read each count of
    # three milliseconds as one millisecond, so convert to the plain unit.
    value = _value_without_unit_multiplier(value, name)
    if isinstance(value, pa.Scalar):
        _validate_scalar_parameter_type(value.type)
        # Both repeat calls need the generic Scalar overload missing from the stubs.
        if isinstance(value, pa.ExtensionScalar):
            # On PyArrow 16, repeating extension scalars can fail for valid values
            # or omit storage children for null structs.
            if value.is_valid:
                storage = pa.repeat(cast(Any, value.value), 1)
            else:
                # The stubs omit the generic DataType overload for nulls.
                storage = pa.nulls(1, type=cast(Any, value.type.storage_type))
            return pa.ExtensionArray.from_storage(value.type, storage)
        return pa.repeat(cast(Any, value), 1)
    # A 1-D array is a vector: keep its element type and make it the
    # fixed-size list a vector column stores, rather than a list of Python
    # floats that would come back as float64.
    if isinstance(value, pa.ChunkedArray):
        value = value.combine_chunks()
    if isinstance(value, np.ndarray):
        # Arrow only accepts native byte order for both scalars and vectors.
        if value.ndim <= 1 and not value.dtype.isnative:
            value = value.astype(value.dtype.newbyteorder("="))
        if value.ndim == 0:
            return _infer_array(value.reshape(1))
        if value.ndim != 1:
            raise ValueError(
                "a numpy query parameter must be a scalar or a 1-D vector, "
                f"got {value.ndim} dimensions"
            )
        value = _infer_array(value)
    if isinstance(value, pa.Array):
        if len(value) == 0:
            raise ValueError(
                "a vector query parameter must not be empty; "
                "use a pyarrow.Scalar for an empty list parameter"
            )
        return pa.FixedSizeListArray.from_arrays(value, len(value))
    return _infer_array([value])


def to_parameter_batch(
    parameters: Optional[QueryParameters],
) -> Optional[pa.RecordBatch]:
    """Turn ``parameters`` into the one-row batch a parameterized query sends.

    Scalars keep the type pyarrow infers for them (numpy scalars keep their
    dtype), a ``pyarrow.Scalar`` keeps its own type, and a 1-D numpy or
    pyarrow array becomes a ``FixedSizeList`` of its element type, which is
    what a vector column stores. A value holding a pandas ``Timestamp`` or
    ``Timedelta`` with nanoseconds, alone or nested, gets nanosecond
    ``timestamp`` and ``duration`` types where pyarrow would infer microseconds,
    so its nanoseconds are kept, unless such a time also holds a value that a
    nanosecond type would change, such as an integer count.
    """
    if parameters is None:
        return None
    batch: pa.RecordBatch
    if isinstance(parameters, pa.RecordBatch):
        batch = parameters
    elif isinstance(parameters, pa.Table):
        batches = parameters.combine_chunks().to_batches()
        batch = (
            batches[0]
            if len(batches) == 1
            else pa.RecordBatch.from_pylist([], schema=parameters.schema)
        )
    elif isinstance(parameters, Mapping):
        batch = pa.RecordBatch.from_arrays(
            [_parameter_array(value, str(name)) for name, value in parameters.items()],
            names=[str(name) for name in parameters.keys()],
        )
    elif isinstance(parameters, Sequence) and not isinstance(
        parameters, (str, bytes, bytearray, memoryview)
    ):
        batch = pa.RecordBatch.from_arrays(
            [
                _parameter_array(value, str(position + 1))
                for position, value in enumerate(parameters)
            ],
            names=[str(position + 1) for position in range(len(parameters))],
        )
    else:
        raise TypeError(
            "query parameters must be a sequence, a mapping, or a one-row "
            f"pyarrow RecordBatch or Table, not {type(parameters).__name__}"
        )
    if batch.num_rows != 1:
        raise ValueError(
            f"query parameters must be exactly one row, got {batch.num_rows}"
        )
    return remove_struct_offsets(batch)


class AsyncQuery:
    """A handle to a submitted SQL query on an asynchronous connection."""

    def __init__(self, inner: "_lancedb.SqlQuery"):
        self._inner = inner

    @property
    def id(self) -> UUID:
        """The stable identifier scoped to the connection that submitted it."""
        return self._inner.id

    @property
    def job_id(self) -> Optional[str]:
        """The durable Job Registry id once the server reports this query as a job.

        A running query reports it after :meth:`describe` observes the latest
        server status. This is separate from the connection-scoped ``id``.
        """
        return self._inner.job_id

    async def describe(self) -> QueryDescription:
        """Get a point-in-time description of the query."""
        return await self._inner.describe()

    async def reader(self) -> AsyncRecordBatchReader:
        """Wait for the initial result stream and return its Arrow reader.

        Results are single-consumer. Calling this method more than once on the
        same query raises an error. Later batches are streamed as they become
        available without waiting for the full query to finish.
        """
        return AsyncRecordBatchReader(await self._inner.reader())

    async def cancel(self) -> None:
        """Request cancellation of this query's Flight execution.

        This closes unread or active results even when a deferred query reports
        ``finished`` (ready to read). Cancelling after end of stream has no effect.

        A durable server-side job may reject this operation because its Flight
        waiter cannot cancel the registry job. Use ``connection.cancel_job()``
        with ``job_id`` to cancel that job.
        """
        await self._inner.cancel()


class Query:
    """Synchronous counterpart of :class:`AsyncQuery`."""

    def __init__(self, inner: AsyncQuery):
        self._inner = inner

    @property
    def id(self) -> UUID:
        """The stable identifier scoped to the connection that submitted it."""
        return self._inner.id

    @property
    def job_id(self) -> Optional[str]:
        """The durable Job Registry id once the server reports this query as a job.

        A running query reports it after :meth:`describe` observes the latest
        server status. This is separate from the connection-scoped ``id``.
        """
        return self._inner.job_id

    def describe(self) -> QueryDescription:
        """Get a point-in-time description of the query."""
        return LOOP.run(self._inner.describe())

    def reader(self) -> pa.RecordBatchReader:
        """Wait for the initial result stream and return a blocking reader.

        Results are single-consumer. Calling this method more than once on the
        same query raises an error. Later batches block only until they become
        available, without waiting for the full query to finish.
        """
        reader = LOOP.run(self._inner.reader())

        def next_batch():
            try:
                return LOOP.run(reader.__anext__())
            except StopAsyncIteration:
                return None

        def batches():
            while (batch := next_batch()) is not None:
                yield batch

        return pa.RecordBatchReader.from_batches(reader.schema, batches())

    def cancel(self) -> None:
        """Request cancellation of this query's Flight execution.

        This closes unread or active results even when a deferred query reports
        ``finished`` (ready to read). Cancelling after end of stream has no effect.

        A durable server-side job may reject this operation because its Flight
        waiter cannot cancel the registry job. Use ``connection.cancel_job()``
        with ``job_id`` to cancel that job.
        """
        LOOP.run(self._inner.cancel())


__all__ = ["AsyncQuery", "Query", "QueryDescription", "QueryParameters"]
