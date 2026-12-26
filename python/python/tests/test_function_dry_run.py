# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import importlib
import os
import platform
import runpy
import sys
from textwrap import dedent
from types import MappingProxyType

import pyarrow as pa
import pytest

from lancedb import (
    FunctionDryRunResult,
    FunctionErrorClassification,
    FunctionRetryPolicy,
    col,
    function,
)


@function
class ParseCount:
    def __init__(self, increment: int = 1, offsets: list[int] | None = None):
        if increment < 0:
            raise ValueError("increment must be nonnegative")
        self.increment = increment + sum(offsets or [])

    def __call__(self, text: str | None) -> int | None:
        return None if text is None else int(text) + self.increment


@function
class NormalizeText(str):
    def __call__(self, text: str) -> str:
        return self + text.strip().casefold()


@function
class PrefixText(str):
    def __new__(cls, **initialization):
        return super().__new__(cls, "prefix:")

    def __init__(self, strip_whitespace: bool = True):
        self.strip_whitespace = strip_whitespace

    def __call__(self, text: str) -> str:
        return self + (text.strip() if self.strip_whitespace else text)


@function
class CountAndClose:
    def __init__(self, marker: str, close_fails: bool = False):
        self.marker = marker
        self.close_fails = close_fails
        self.count = 0

    def __call__(self, text: str | None) -> str | None:
        self.count += 1
        return text

    def close(self):
        with open(self.marker, "a", encoding="utf-8") as marker:
            marker.write(str(self.count))
        if self.close_fails:
            raise RuntimeError("close failed after producing values")


@function(
    input_schema=pa.schema([pa.field("text", pa.string())]),
    output_schema=pa.field("result", pa.string()),
)
def return_short_array(text: pa.Array) -> pa.Array:
    return text.slice(0, 1)


@pytest.fixture
def sample_batch():
    return pa.record_batch({"text": ["1200", None, "bad"]})


def test_dry_run_skip_preserves_values_and_zero_based_failures(sample_batch):
    init = MappingProxyType({"increment": 3, "offsets": ()})
    result = ParseCount.dry_run(sample_batch, init=init, error_policy="skip")

    assert isinstance(result, FunctionDryRunResult)
    assert result.values.equals(pa.array([1203, None, None], type=pa.int64()))
    assert result.failed_rows == (2,)  # Third input, using zero-based offsets.
    (error,) = result.row_errors
    assert error.row == 2 and error.attempts == 1
    assert "invalid literal" in error.message
    assert "user_function.py" in error.traceback
    assert result.batch_error is None
    assert init["offsets"] == ()


def test_dry_run_fail_reports_terminal_batch_error_with_a_row(sample_batch):
    result = ParseCount.dry_run(sample_batch, init={"increment": 3})

    assert result.values is None and result.row_errors == ()
    assert result.failed_rows == (2,)
    assert result.batch_error.code == "execution_failed"
    assert result.batch_error.row == 2
    assert "invalid literal" in result.batch_error.message
    assert result.initialization_error is None


def test_dry_run_uses_class_defaults_for_missing_and_null_initialization(sample_batch):
    batch = sample_batch.slice(0, 1)
    assert ParseCount.dry_run(batch).values.to_pylist() == [1201]
    assert ParseCount.dry_run(batch, init={"increment": None}).values.to_pylist() == [
        1201
    ]


def test_dry_run_constructs_class_with_no_initialization_fields():
    batch = pa.record_batch(
        {"text": pa.array([" AbC "])},
        schema=pa.schema(
            [
                pa.field("text", pa.string(), nullable=False),
            ]
        ),
    )
    result = NormalizeText.dry_run(batch, init={})

    assert result.initialization_error is None
    assert result.values.to_pylist() == ["abc"]


@pytest.mark.parametrize(
    "init", [{}, {"strip_whitespace": None}], ids=["missing", "null"]
)
def test_dry_run_uses_init_defaults_with_custom_new(init):
    schema = pa.schema([pa.field("text", pa.string(), nullable=False)])
    batch = pa.record_batch([pa.array([" AbC "])], schema=schema)
    result = PrefixText.dry_run(batch, init=init)

    assert result.initialization_error is None
    assert result.values.to_pylist() == ["prefix:AbC"]


@pytest.mark.parametrize("metaclass", ["UnavailableClassSignature", "ForwardingMeta"])
def test_dry_run_uses_init_defaults_with_a_metaclass(tmp_path, metaclass):
    author = tmp_path / "author.py"
    author.write_text(
        dedent(f"""\
        from lancedb import function

        class UnavailableClassSignature(type):
            @property
            def __signature__(cls):
                raise ValueError("class signature is unavailable")

        class ForwardingMeta(type):
            def __call__(cls, *args, **kwargs):
                return super().__call__(*args, **kwargs)

        @function
        class AddOffset(metaclass={metaclass}):
            def __init__(self, adjustment: int | None, offset: int = 7):
                self.offset = offset if adjustment is None else offset + adjustment

            def __call__(self, value: int) -> int:
                return value + self.offset
        """),
        encoding="utf-8",
    )
    add_offset = runpy.run_path(str(author), run_name="__main__")["AddOffset"]
    batch = pa.record_batch(
        {"value": pa.array([10])},
        schema=pa.schema(
            [
                pa.field("value", pa.int64(), nullable=False),
            ]
        ),
    )

    all_null = add_offset.dry_run(batch, init={"adjustment": None, "offset": None})
    assert all_null.initialization_error is None
    assert all_null.batch_error is None
    assert all_null.values.to_pylist() == [17]

    nonempty = add_offset.dry_run(batch, init={"adjustment": 1, "offset": 0})
    assert nonempty.initialization_error is None
    assert nonempty.values.to_pylist() == [11]


def test_dry_run_puts_constructor_failure_in_initialization(sample_batch):
    result = ParseCount.dry_run(sample_batch, init={"increment": -1})

    assert result.initialization_error.code == "initialization_failed"
    assert "increment must be nonnegative" in result.initialization_error.message
    assert result.batch_error is None and result.values is None
    assert result.failed_rows == ()
    assert result.environment.python_executable == sys.executable


@pytest.mark.parametrize("close_fails", [False, True])
def test_dry_run_closes_once_and_keeps_values(tmp_path, sample_batch, close_fails):
    marker = tmp_path / "close.txt"
    result = CountAndClose.dry_run(
        sample_batch.slice(0, 2),
        init={"marker": str(marker), "close_fails": close_fails},
    )

    assert result.values.to_pylist() == ["1200", None]
    assert marker.read_text() == "2"
    assert result.batch_error is None and result.failed_rows == ()
    if close_fails:
        assert result.close_error.code == "execution_failed"
        assert "close failed after producing values" in result.close_error.message
    else:
        assert result.close_error is None


def test_dry_run_keeps_batch_contract_errors_out_of_row_errors(sample_batch):
    result = return_short_array.dry_run(sample_batch, error_policy="skip")

    assert result.values is None
    assert result.batch_error.code == "invalid_output"
    assert "returned 1 rows, expected 3" in result.batch_error.message
    assert result.failed_rows == ()


def test_dry_run_attributes_invalid_scalar_values_under_skip(sample_batch):
    @function
    def always_null(text: str | None) -> int:
        return None

    result = always_null.dry_run(sample_batch.slice(0, 1), error_policy="skip")

    assert result.values.equals(pa.nulls(1, type=pa.int64()))
    assert result.failed_rows == (0,)
    assert "non-nullable" in result.row_errors[0].message
    assert result.batch_error is None


def test_dry_run_keeps_vectorized_markers_at_their_input_offsets(sample_batch):
    @function(
        input_schema=pa.schema([pa.field("text", pa.string())]),
        output_schema=pa.field("result", pa.int64()),
    )
    def parse_batch(text: pa.Array) -> pa.Array:
        return [
            ValueError("bad integer") if value == "bad" else None
            for value in text.to_pylist()
        ]

    result = parse_batch.dry_run(sample_batch, error_policy="skip")

    assert result.values.equals(pa.nulls(3, type=pa.int64()))
    assert result.failed_rows == (2,)
    assert result.row_errors[0].message == "ValueError: bad integer"


@pytest.mark.parametrize(
    "retry_policy, expected",
    [
        (None, [1, None, 1]),
        (FunctionRetryPolicy(max_attempts=1), [3, None, 3]),
    ],
)
def test_dry_run_vectorized_skip_replays_invalid_output_with_default_policy(
    retry_policy, expected
):
    @function(
        input_schema=pa.schema([pa.field("x", pa.int64())]),
        output_schema=pa.int64(),
        retry_policy=retry_policy,
    )
    def batch_size(x: pa.Array) -> pa.Array:
        return [None if value == 2 else len(x) for value in x.to_pylist()]

    result = batch_size.dry_run(pa.record_batch({"x": [1, 2, 3]}), error_policy="skip")

    assert result.values.to_pylist() == expected
    assert result.failed_rows == (1,)
    assert "non-nullable" in result.row_errors[0].message


@function(
    error_classification=FunctionErrorClassification(
        retryable=[{"message_contains": "busy"}],
        non_retryable=[{"exception_type": "builtins.ValueError"}],
    )
)
class _RetryingProvider:
    def __init__(self):
        self.calls = {}

    def __call__(self, value: int) -> int:
        self.calls[value] = self.calls.get(value, 0) + 1
        if value == 1:
            try:
                raise ValueError("invalid key")
            except ValueError as cause:
                raise RuntimeError("busy") from cause
        if self.calls[value] == 1:
            raise RuntimeError("busy")
        return value


def test_dry_run_applies_error_classification_to_wrapped_errors():
    schema = pa.schema([pa.field("value", pa.int64(), nullable=False)])
    result = _RetryingProvider.dry_run(
        pa.record_batch([pa.array([1, 2])], schema=schema), error_policy="skip"
    )
    assert result.batch_error is None
    assert result.values.to_pylist() == [None, 2]
    assert result.failed_rows == (0,)
    assert "invalid key" in result.row_errors[0].traceback
    assert result.row_errors[0].attempts == 1


@pytest.mark.parametrize(
    "batch",
    [
        pa.record_batch({"label": ["1200"]}),
        pa.record_batch([pa.array([1200], type=pa.int32())], names=["text"]),
    ],
)
def test_dry_run_checks_input_names_and_arrow_types(batch):
    result = ParseCount.dry_run(batch, error_policy="skip")

    assert result.values is None and result.failed_rows == ()
    assert "input schema mismatch" in result.batch_error.message


def test_dry_run_validates_full_arrow_output():
    @function(
        input_schema=pa.schema([pa.field("text", pa.string())]),
        output_schema=pa.string(),
    )
    def invalid_utf8(text: pa.Array) -> pa.Array:
        return pa.array([b"\xff"], type=pa.binary()).view(pa.string())

    result = invalid_utf8.dry_run(pa.record_batch({"text": ["valid input"]}))

    assert result.batch_error.code == "invalid_output"
    assert "UTF8" in result.batch_error.message
    assert result.values is None


def test_dry_run_accepts_a_pandas_batch():
    pd = pytest.importorskip("pandas")
    batch = pa.RecordBatch.from_pandas(pd.DataFrame({"count": [1, 2]}))
    assert batch.schema.metadata

    @function
    def double(count: int | None) -> int:
        return count * 2

    assert double.dry_run(batch).values.to_pylist() == [2, 4]


@pytest.mark.parametrize(
    ("make_type", "value"),
    [
        (lambda item, key: item.type, 1),
        (lambda item, key: pa.struct([item]), {"item": 1}),
        (lambda item, key: pa.list_(item), [1]),
        (lambda item, key: pa.large_list(item), [1]),
        (lambda item, key: pa.list_(item, 1), [1]),
        (lambda item, key: pa.map_(key, item), [("a", 1)]),
        (lambda item, key: pa.list_(pa.struct([item])), [{"item": 1}]),
    ],
    ids=["field", "struct", "list", "large-list", "fixed-size", "map", "nested"],
)
def test_dry_run_ignores_field_metadata(make_type, value):
    def schema(metadata):
        item = pa.field("item", pa.int64(), metadata=metadata)
        key = pa.field("key", pa.string(), nullable=False, metadata=metadata)
        return pa.schema(
            [pa.field("value", make_type(item, key), metadata=metadata)],
            metadata=metadata,
        )

    @function(input_schema=schema(None), output_schema=pa.string())
    def show(value: pa.Array) -> pa.Array:
        return pa.array([str(item) for item in value.to_pylist()])

    data = schema({"unit": "m"})
    batch = pa.record_batch([pa.array([value, None], data.field(0).type)], schema=data)

    assert show.dry_run(batch).values.to_pylist() == [str(value), "None"]
    assert batch.schema.equals(data, check_metadata=True)


def test_dry_run_ignores_metadata_of_null_rows_with_required_values():
    items = pa.list_(pa.field("item", pa.int64(), nullable=False), 1)
    schema = pa.schema([("value", items)])

    @function(input_schema=schema, output_schema=pa.string())
    def show(value: pa.Array) -> pa.Array:
        return pa.array([str(item) for item in value.to_pylist()])

    batch = pa.record_batch([pa.array([None, [1]], items)], schema=schema)
    result = show.dry_run(batch.replace_schema_metadata({"unit": "m"}))

    assert result.values.to_pylist() == ["None", "[1]"]


def test_dry_run_rejects_nested_arrow_extension_metadata():
    @function(
        input_schema=pa.schema([("text", pa.list_(pa.string()))]),
        output_schema=pa.int64(),
    )
    def count_characters(text: pa.Array) -> pa.Array:
        return pa.array([len(value) for value in text])

    item = pa.field("item", pa.string(), metadata={b"ARROW:extension:name": b"demo"})
    result = count_characters.dry_run(
        pa.record_batch({"text": pa.array([["a"]], type=pa.list_(item))})
    )

    assert result.batch_error.code == "execution_failed"
    assert "extension types" in result.batch_error.message


def test_dry_run_preserves_exact_nested_type():
    field = pa.field(
        "value",
        pa.struct([pa.field("t", pa.timestamp("ms", "+01:00"), nullable=False)]),
    )

    @function(
        input_schema=pa.schema([field]), output_schema=pa.schema(list(field.type))
    )
    def mirror(value: pa.RecordBatch) -> pa.Array:
        return value.column(0)

    data = pa.array([{"t": 1200}], type=field.type)
    result = mirror.dry_run(pa.record_batch([data], schema=pa.schema([field])))

    assert result.batch_error is None
    assert result.values.equals(data)


def test_dry_run_typed_empty_result(sample_batch):
    result = ParseCount.dry_run(sample_batch.slice(0, 0))
    assert result.values.equals(pa.array([], type=pa.int64()))
    assert result.failed_rows == ()


def test_dry_run_uses_a_new_process_and_the_installed_environment(sample_batch):
    @function
    def report_runtime(text: str | None) -> str:
        # The installed package is available even with PYTHONPATH excluded.
        from packaging.version import Version

        return f"{os.getpid()},{platform.python_version()},{Version(pa.__version__)}"

    result = report_runtime.dry_run(sample_batch.slice(0, 1))

    pid, python, arrow = result.values[0].as_py().split(",")
    assert int(pid) != os.getpid()
    assert python == result.environment.python_version == platform.python_version()
    assert arrow == result.environment.pyarrow_version == pa.__version__
    assert result.environment.python_executable == sys.executable
    assert result.environment.source == "author"


def test_dry_run_artifact_resources_and_omitted_helper(
    tmp_path, monkeypatch, sample_batch
):
    package = tmp_path / "dry_run_test_helper"
    package.mkdir()
    (package / "__init__.py").write_text(
        "from pathlib import Path\n"
        "def parse(text):\n"
        "    raw = Path(__file__).with_name('multiplier.txt').read_text()\n"
        "    return int(text) * int(raw)\n",
        encoding="utf-8",
    )
    (package / "multiplier.txt").write_text("2", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    def use_helper(text: str | None) -> int:
        from dry_run_test_helper import parse

        return parse(text)

    with pytest.warns(UserWarning, match="ship it with code="):
        omitted = function(use_helper)
    helper = importlib.import_module("dry_run_test_helper")
    try:
        bundled = function(code=[helper])(use_helper)
    finally:
        sys.modules.pop("dry_run_test_helper", None)
    assert omitted("1200") == 2400
    batch = sample_batch.slice(0, 1)
    missing = omitted.dry_run(batch, error_policy="skip")
    assert missing.failed_rows == (0,)
    assert "ModuleNotFoundError" in missing.row_errors[0].message
    assert bundled.dry_run(batch).values.to_pylist() == [2400]


def test_dry_run_attributes_child_exit_to_the_batch(sample_batch):
    @function
    def exit_process(text: str | None) -> int:
        os._exit(27)

    result = exit_process.dry_run(sample_batch)
    assert result.batch_error.code == "worker_failed"
    assert "status 27" in result.batch_error.message
    assert result.values is None and result.failed_rows == ()


def test_dry_run_validates_public_arguments(sample_batch):
    with pytest.raises(TypeError, match="pyarrow.RecordBatch"):
        ParseCount.dry_run(pa.Table.from_batches([sample_batch]))
    with pytest.raises(TypeError, match="takes a constant"):
        ParseCount.dry_run(sample_batch, init={"increment": col("increment")})
    with pytest.raises(TypeError, match="requires int64"):
        ParseCount.dry_run(sample_batch, init={"increment": 3.5})
    with pytest.raises(ValueError, match="unknown initialization fields"):
        ParseCount.dry_run(sample_batch, init={"missing": "field"})
    with pytest.raises(ValueError, match="error_policy"):
        ParseCount.dry_run(sample_batch, error_policy="ignore")
    with pytest.warns(UserWarning, match="uses a scalar callable"):
        gpu = function(gpu=True)(ParseCount.__wrapped__)
    with pytest.raises(ValueError, match="requires a CPU Function"):
        gpu.dry_run(sample_batch)
