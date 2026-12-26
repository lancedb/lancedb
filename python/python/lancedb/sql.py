# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Handles to SQL queries running on a LanceDB Enterprise database."""

from typing import Any, Mapping, Optional, Sequence, Union, cast
from uuid import UUID

import numpy as np
import pyarrow as pa

from lancedb.background_loop import LOOP

from . import _lancedb
from ._struct_offsets import remove_struct_offsets
from .arrow import AsyncRecordBatchReader, _value_without_unit_multiplier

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


def _nested_parameter(value: Any, name: str) -> Any:
    # PyArrow honors a top-level mask but can read the backing data
    # directly for a nested ndarray. Keep NumPy scalars for inference
    # (tolist would turn nanosecond timestamps into integers).
    if isinstance(value, np.ma.MaskedArray) and np.ma.is_masked(value):
        if value.ndim == 0:
            return None
        if value.ndim == 1:
            value = [
                None if masked else item
                for item, masked in zip(value.data, np.ma.getmaskarray(value))
            ]
    return _value_without_unit_multiplier(
        value, name, normalize_child=_nested_parameter
    )


def _parameter_array(value: Any, name: str) -> pa.Array:
    """One parameter as a one-element array of its own type."""
    # Arrow has no unit such as datetime64[3ms] and would read each count of
    # three milliseconds as one millisecond, so convert to the plain unit.
    value = _value_without_unit_multiplier(
        value, name, normalize_child=_nested_parameter
    )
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
            return pa.array(value.reshape(1))
        if value.ndim != 1:
            raise ValueError(
                "a numpy query parameter must be a scalar or a 1-D vector, "
                f"got {value.ndim} dimensions"
            )
        value = pa.array(value)
    if isinstance(value, pa.Array):
        if len(value) == 0:
            raise ValueError(
                "a vector query parameter must not be empty; "
                "use a pyarrow.Scalar for an empty list parameter"
            )
        return pa.FixedSizeListArray.from_arrays(value, len(value))
    return pa.array([value])


def to_parameter_batch(
    parameters: Optional[QueryParameters],
) -> Optional[pa.RecordBatch]:
    """Turn ``parameters`` into the one-row batch a parameterized query sends.

    Scalars keep the type pyarrow infers for them (numpy scalars keep their
    dtype), a ``pyarrow.Scalar`` keeps its own type, and a 1-D numpy or
    pyarrow array becomes a ``FixedSizeList`` of its element type, which is
    what a vector column stores. Masked elements in nested NumPy vectors
    bind as nulls. As with a list of only None values, a fully masked nested
    vector may need an explicit Arrow type to specify its element type.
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
