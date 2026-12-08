# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from types import MappingProxyType

import pyarrow as pa
import pytest

from lancedb import col, function
from lancedb._function_dry_run import (
    FunctionDryRunEnvironment,
    FunctionDryRunError,
    FunctionDryRunResult,
    FunctionDryRunRowError,
    _prepare_dry_run_inputs,
)


@function
class ParseCount:
    def __init__(self, increment: int = 1, offsets: list[int] | None = None):
        self.increment = increment + sum(offsets or [])

    def __call__(self, text: str | None) -> int | None:
        return None if text is None else int(text) + self.increment


def test_prepare_dry_run_inputs_preserves_binding_literals():
    request = ParseCount.registration_request
    batch = pa.record_batch({"text": ["1200", None]})
    init = MappingProxyType({"increment": None, "offsets": (1, 2)})
    assert _prepare_dry_run_inputs(request, batch, init) == {
        "increment": None,
        "offsets": [1, 2],
    }
    assert _prepare_dry_run_inputs(request, batch, None) == {}
    assert init["offsets"] == (1, 2)


def test_prepare_dry_run_inputs_requires_one_record_batch():
    request = ParseCount.registration_request
    with pytest.raises(TypeError, match="pyarrow.RecordBatch"):
        _prepare_dry_run_inputs(request, pa.table({"text": ["1200"]}), None)


@pytest.mark.parametrize("init", [[("increment", 2)], {1: 2}])
def test_prepare_dry_run_inputs_requires_named_literals(init):
    with pytest.raises(TypeError, match="mapping with string keys"):
        _prepare_dry_run_inputs(
            ParseCount.registration_request, pa.record_batch({"text": ["1200"]}), init
        )


def test_prepare_dry_run_inputs_rejects_column_bindings():
    with pytest.raises(TypeError, match="initialization field 'increment'.*constant"):
        _prepare_dry_run_inputs(
            ParseCount.registration_request,
            pa.record_batch({"text": ["1200"]}),
            {"increment": col("increment")},
        )


def test_prepare_dry_run_inputs_requires_a_cpu_definition():
    with pytest.warns(UserWarning, match="uses a scalar callable"):
        gpu = function(gpu=True)(ParseCount.__wrapped__)
    with pytest.raises(ValueError, match="requires a CPU Function"):
        _prepare_dry_run_inputs(
            gpu.registration_request, pa.record_batch({"text": ["1200"]}), None
        )


@pytest.fixture
def environment():
    return FunctionDryRunEnvironment(
        "author", "/example/bin/python", "3.12.16", "26.0.1"
    )


def test_dry_run_result_reports_only_the_failed_row(environment):
    values = pa.array([1203, None, None], type=pa.int64())
    row_error = FunctionDryRunRowError(2, "invalid integer", None, attempts=1)
    result = FunctionDryRunResult(values, (row_error,), environment)

    assert result.values.equals(values)
    assert result.values[1].as_py() is None
    assert result.failed_rows == (2,)  # Third input, using zero-based offsets.


@pytest.mark.parametrize(
    "error, failed_rows",
    [
        (FunctionDryRunError("invalid_output", "returned 1 rows, expected 2"), ()),
        (FunctionDryRunError("execution_failed", "invalid integer", row=2), (2,)),
    ],
)
def test_dry_run_batch_error_preserves_known_row_offsets(
    environment, error, failed_rows
):
    result = FunctionDryRunResult(None, (), environment, batch_error=error)

    assert result.values is None
    assert result.batch_error == error
    assert result.initialization_error is None
    assert result.failed_rows == failed_rows


def test_dry_run_initialization_error_has_no_row_offsets(environment):
    result = FunctionDryRunResult(
        None,
        (),
        environment,
        initialization_error=FunctionDryRunError(
            "initialization_failed", "increment must be nonnegative"
        ),
    )

    assert result.initialization_error.code == "initialization_failed"
    assert result.batch_error is None
    assert result.values is None
    assert result.failed_rows == ()


def test_dry_run_close_error_keeps_completed_values(environment):
    values = pa.array(["1200", None])
    result = FunctionDryRunResult(
        values,
        (),
        environment,
        close_error=FunctionDryRunError("execution_failed", "close failed"),
    )

    assert result.values.equals(values)
    assert result.close_error.message == "close failed"
    assert result.batch_error is None
    assert result.failed_rows == ()
