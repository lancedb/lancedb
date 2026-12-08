# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Inputs and results for evaluating one CPU Function batch."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, NamedTuple

import pyarrow as pa

if TYPE_CHECKING:
    from .functions import FunctionRegistrationRequest


class FunctionDryRunError(NamedTuple):
    """A failure during initialization, batch execution, or close.

    ``row`` is the zero-based input row when the runner located the failure.
    """

    code: str
    message: str
    traceback: str | None = None
    row: int | None = None


class FunctionDryRunRowError(NamedTuple):
    """A failure isolated to the zero-based input offset ``row``."""

    row: int
    message: str
    traceback: str | None
    attempts: int


class FunctionDryRunEnvironment(NamedTuple):
    """Interpreter and Arrow versions observed in the process that ran the batch.

    ``source`` describes the environment used for execution, such as ``"author"``
    for the caller's installed Python environment.
    """

    source: str
    python_executable: str
    python_version: str
    pyarrow_version: str


class FunctionDryRunResult(NamedTuple):
    """Typed values and diagnostics for one CPU Function batch.

    ``values`` has one element per input row. A skipped row has a null element
    and a corresponding entry in ``row_errors``. For example, with values
    ``[1203, None, None]`` and ``failed_rows == (2,)``, the second input
    successfully returned null and the third input failed. Offsets start at zero.

    ``values`` is ``None`` when initialization or batch execution failed before
    yielding a result. A batch error may carry a row offset when the runner can
    identify one. A close failure can accompany values that were already produced.
    """

    values: pa.Array | None
    row_errors: tuple[FunctionDryRunRowError, ...]
    environment: FunctionDryRunEnvironment
    initialization_error: FunctionDryRunError | None = None
    batch_error: FunctionDryRunError | None = None
    close_error: FunctionDryRunError | None = None

    @property
    def failed_rows(self) -> tuple[int, ...]:
        """Zero-based offsets of the input rows identified as failures."""
        if self.batch_error is not None and self.batch_error.row is not None:
            return (self.batch_error.row,)
        return tuple(error.row for error in self.row_errors)


def _prepare_dry_run_inputs(
    request: FunctionRegistrationRequest,
    batch: pa.RecordBatch,
    init: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Validate caller-owned inputs and encode initialization as JSON literals."""
    from .functions import _initialization_value

    if not isinstance(batch, pa.RecordBatch):
        raise TypeError("dry_run batch must be a pyarrow.RecordBatch")
    if request.runtime.kind != "python":
        raise ValueError("dry_run requires a CPU Function definition")
    if init is None:
        return {}
    if not isinstance(init, Mapping) or not all(isinstance(name, str) for name in init):
        raise TypeError("dry_run init must be a mapping with string keys")
    # Preserve omitted fields and explicit nulls for the runner's typed binding.
    return {name: _initialization_value(name, value) for name, value in init.items()}
