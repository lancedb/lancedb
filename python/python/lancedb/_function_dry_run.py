# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Inputs and results for evaluating one CPU Function batch."""

from __future__ import annotations

import base64
import hashlib
import importlib
import json
import os
import platform
import re
import subprocess
import sys
import tempfile
from collections.abc import Mapping
from pathlib import Path, PureWindowsPath
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

import pyarrow as pa

from ._function_dry_run_schema import _function_schemas, _initialization_batch

if TYPE_CHECKING:
    from .functions import FunctionArtifactRequest, FunctionRegistrationRequest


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


def _without_field_metadata(field: pa.Field) -> pa.Field:
    data_type = field.type
    if pa.types.is_struct(data_type):
        data_type = pa.struct([_without_field_metadata(child) for child in data_type])
    elif pa.types.is_map(data_type):
        data_type = pa.map_(
            _without_field_metadata(data_type.key_field),
            _without_field_metadata(data_type.item_field),
            keys_sorted=data_type.keys_sorted,
        )
    elif pa.types.is_fixed_size_list(data_type):
        item = _without_field_metadata(data_type.value_field)
        data_type = pa.list_(item, data_type.list_size)
    elif pa.types.is_list(data_type) or pa.types.is_large_list(data_type):
        item = _without_field_metadata(data_type.value_field)
        make = pa.list_ if pa.types.is_list(data_type) else pa.large_list
        data_type = make(item)
    if any(key.startswith(b"ARROW:extension:") for key in field.metadata or ()):
        return field.with_type(data_type)
    return field.with_type(data_type).remove_metadata()


def _without_metadata(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Remove what a Function can't declare, such as the metadata pandas adds.

    Extension types are declared by field metadata, so those fields keep theirs."""
    schema = pa.schema([_without_field_metadata(field) for field in batch.schema])
    if batch.schema.equals(schema, check_metadata=True):
        return batch
    columns = [column.cast(field.type) for column, field in zip(batch.columns, schema)]
    # A batch without columns still has rows.
    return pa.RecordBatch.from_arrays(columns, schema=schema) if columns else batch


_WORKER_START = """
import sys
from lancedb._function_dry_run import _run_worker
_run_worker(sys.argv[1])
"""


def _dry_run(
    request: FunctionRegistrationRequest,
    batch: pa.RecordBatch,
    init: Mapping[str, Any] | None,
    error_policy: Literal["fail", "skip"],
) -> FunctionDryRunResult:
    from .functions import _PYTHON_MODULE_BUNDLE_ARTIFACT

    values = _prepare_dry_run_inputs(request, batch, init)
    if error_policy not in ("fail", "skip"):
        raise ValueError("dry_run error_policy must be 'fail' or 'skip'")
    adapter = request.artifact.adapter
    if (adapter.kind, adapter.version) != ("scalar_to_arrow_batch", 1):
        raise ValueError(
            f"unsupported Function adapter {adapter.kind!r}/{adapter.version}"
        )
    inputs, outputs = _function_schemas(request.signature)
    signature = request.signature
    fixed = signature._fixed_values()
    overrides = fixed.keys() & values.keys()
    if overrides:
        raise ValueError(
            f"cannot override fixed initialization fields: {sorted(overrides)!r}"
        )
    fields = tuple(item.field for item in signature.fixed_initialization)
    initialization = _initialization_batch(
        fields + signature.initialization, fixed | values
    )
    with tempfile.TemporaryDirectory(prefix="lancedb-dry-run-") as temporary:
        root = Path(temporary).resolve()
        artifact = root / "artifact"
        artifact.mkdir()
        _unpack_artifact(request.artifact, artifact)
        work = root / "work"
        work.mkdir()
        (root / "input.schema").write_bytes(inputs.serialize().to_pybytes())
        (root / "output.schema").write_bytes(outputs.serialize().to_pybytes())
        _write_batch(root / "initialization.arrow", initialization)
        _write_batch(root / "batch.arrow", _without_metadata(batch))
        retry = request.retry_policy
        classification = request.error_classification
        _write_json(
            root / "request.json",
            {
                "entrypoint": request.artifact.entrypoint,
                "worker_api": request.artifact.kind == _PYTHON_MODULE_BUNDLE_ARTIFACT,
                "error_policy": error_policy,
                "retry_policy": retry.model_dump(mode="json", exclude_none=True)
                if retry is not None
                else None,
                "error_classification": classification.model_dump(
                    mode="json", exclude_none=True
                )
                if classification is not None
                else None,
                "author_directory": str(Path.cwd().resolve()),
                "sdk_module": str(Path(__file__).resolve()),
            },
        )
        environment = {**os.environ, **(request.runtime.env or {})}
        for name in ("PYTHONPATH", "PYTHONHOME"):
            environment.pop(name, None)
        # Retain the installed environment, including an enabled user site.
        command = [sys.executable, "-E", "-P", "-B"]
        if sys.flags.no_user_site:
            command.append("-s")
        with (root / "worker.log").open("wb") as log:
            worker = subprocess.run(
                [*command, "-c", _WORKER_START, str(root)],
                cwd=work,
                env=environment,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                check=False,
            )
        return _read_worker_result(root, worker.returncode)


def _unpack_artifact(artifact: FunctionArtifactRequest, root: Path) -> None:
    from .functions import (
        _PYTHON_BUNDLE_ARTIFACT,
        _PYTHON_CALLABLE_ARTIFACT,
        _PYTHON_MODULE_BUNDLE_ARTIFACT,
        _RESERVED_SOURCE_MODULES,
        _SOURCE_ENTRY_FILE,
        _SOURCE_PATH_COMPONENT,
    )

    if artifact.content.encoding != "base64":
        raise ValueError("Function artifact content must be base64 encoded")
    payload = base64.b64decode(artifact.content.data, validate=True)
    if artifact.digest != f"sha256:{hashlib.sha256(payload).hexdigest()}":
        raise ValueError("Function artifact content does not match its digest")
    if artifact.kind == _PYTHON_CALLABLE_ARTIFACT:
        (root / _SOURCE_ENTRY_FILE).write_bytes(payload)
        return
    worker_api = artifact.kind == _PYTHON_MODULE_BUNDLE_ARTIFACT
    if artifact.kind != _PYTHON_BUNDLE_ARTIFACT and not worker_api:
        raise ValueError(f"unsupported Function artifact kind {artifact.kind!r}")
    bundle = json.loads(payload)
    if not isinstance(bundle, Mapping):
        raise ValueError("Function bundle must be a JSON object")
    files = bundle.get("files")
    if not isinstance(files, Mapping):
        raise ValueError("Function bundle files must be a mapping")
    resources = bundle.get("resources")
    if resources is None:
        resources = {}
    elif not isinstance(resources, Mapping):
        raise ValueError("Function bundle resources must be a mapping")
    if _SOURCE_ENTRY_FILE not in files:
        raise ValueError("Function bundle has no user_function.py")
    for path, source in files.items():
        if not isinstance(path, str) or not isinstance(source, str):
            raise ValueError(f"invalid Function bundle source entry {path!r}")
        parts = path.removesuffix(".py").split("/")
        if path != _SOURCE_ENTRY_FILE and (
            not path.endswith(".py")
            or parts[0] in _RESERVED_SOURCE_MODULES
            or (worker_api and parts[0] == "lancedb")
            or not all(_SOURCE_PATH_COMPONENT.fullmatch(part) for part in parts)
        ):
            raise ValueError(f"invalid Function bundle source path {path!r}")
        _write_bundle_file(root, path, source.encode("utf-8"))
    for path, data in resources.items():
        if not isinstance(path, str) or not isinstance(data, str):
            raise ValueError(f"invalid Function bundle resource entry {path!r}")
        parts = path.split("/")
        if (
            len(parts) < 2
            or f"{parts[0]}/__init__.py" not in files
            or path.endswith((".py", ".pyc", ".pyo"))
            or not all(
                re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", part) for part in parts
            )
        ):
            raise ValueError(f"invalid Function bundle resource path {path!r}")
        _write_bundle_file(root, path, base64.b64decode(data, validate=True))


def _write_bundle_file(root: Path, path: str, data: bytes) -> None:
    relative = Path(*path.split("/"))
    if os.name == "nt":
        is_reserved = getattr(os.path, "isreserved", None)
        if any(
            is_reserved(part) if is_reserved else PureWindowsPath(part).is_reserved()
            for part in relative.parts
        ):
            raise ValueError(f"invalid Function bundle path {path!r}")
    destination = root / relative
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("xb") as output:
        output.write(data)


def _write_json(path: Path, value: Any) -> None:
    staging = path.with_suffix(".tmp")
    staging.write_text(json.dumps(value, ensure_ascii=True), encoding="utf-8")
    staging.replace(path)


def _write_batch(path: Path, batch: pa.RecordBatch) -> None:
    with path.open("wb") as file, pa.ipc.new_stream(file, batch.schema) as writer:
        writer.write_batch(batch)


def _read_batch(path: Path) -> pa.RecordBatch:
    with path.open("rb") as file, pa.ipc.open_stream(file) as stream:
        (batch,) = stream
    return batch


def _resolve_directory(value: Any) -> Path | None:
    """Resolve a non-empty path string, returning None for invalid paths."""
    if not isinstance(value, str) or not value:
        return None
    try:
        return Path(value).resolve()
    except (OSError, RuntimeError, ValueError):
        return None


def _run_worker(directory: str) -> None:
    from ._function_adapter import (
        ExecutionError,
        InvalidOutputError,
        SourceFunction,
        _format_exception,
        _format_traceback,
        validate_arrow_batch,
        validate_arrow_schema,
    )

    root = Path(directory)
    request = json.loads((root / "request.json").read_text(encoding="utf-8"))
    if Path(request["sdk_module"]) != Path(__file__).resolve():
        raise RuntimeError("dry_run requires the same installed SDK in the subprocess")
    # The artifact can import its helpers and installed packages. The author's
    # working directory and PYTHONPATH do not supply modules to the child.
    author_directory = _resolve_directory(request.get("author_directory"))
    if author_directory is not None:
        sys.path[:] = [
            entry for entry in sys.path if _resolve_directory(entry) != author_directory
        ]
    sys.path.insert(0, str(root / "artifact"))
    response = {
        "environment": FunctionDryRunEnvironment(
            "author", sys.executable, platform.python_version(), pa.__version__
        )._asdict(),
        "stage": "initialization",
    }
    state = root / "response.json"
    _write_json(state, response)
    try:
        inputs = pa.ipc.read_schema(pa.py_buffer((root / "input.schema").read_bytes()))
        outputs = pa.ipc.read_schema(
            pa.py_buffer((root / "output.schema").read_bytes())
        )
        validate_arrow_schema(inputs)
        validate_arrow_schema(outputs)
        initialization = _read_batch(root / "initialization.arrow")
        validate_arrow_batch(initialization)
        if request.get("worker_api"):
            from . import functions

            # The local runner retains authoring types and its existing
            # supported input/output limits.
            functions._WORKER_MODULE_SOURCE = True
        module = importlib.import_module("user_function")
        source = SourceFunction(
            getattr(module, request["entrypoint"]),
            initialization,
            inputs,
            outputs,
            error_policy=request["error_policy"],
            retry_policy=request["retry_policy"],
            error_classification=request.get("error_classification"),
        )
        response["stage"] = "batch"
        _write_json(state, response)
        batch = _read_batch(root / "batch.arrow")
        validate_arrow_batch(batch)
        output, row_errors = source.apply(batch)
        try:
            validate_arrow_batch(output)
        except (pa.ArrowException, ValueError) as exc:
            raise InvalidOutputError(str(exc)) from exc
        _write_batch(root / "result.arrow", output)
        response.update(stage="close", row_errors=row_errors)
        _write_json(state, response)
        source.close()
        response["stage"] = "done"
    except Exception as exc:
        stage = response["stage"]
        code = (
            "initialization_failed" if stage == "initialization" else "execution_failed"
        )
        if stage == "batch" and isinstance(exc, InvalidOutputError):
            code = "invalid_output"
        row = (
            getattr(exc, "row", None)
            if stage == "batch"
            and isinstance(exc, (ExecutionError, InvalidOutputError))
            else None
        )
        response["error"] = FunctionDryRunError(
            code, _format_exception(exc), _format_traceback(exc), row
        )._asdict()
    _write_json(state, response)


def _read_worker_result(root: Path, returncode: int) -> FunctionDryRunResult:
    state = root / "response.json"
    if not state.is_file():
        with (root / "worker.log").open("rb") as log:
            diagnostic = log.read(4096).decode("utf-8", errors="replace").strip()
        raise RuntimeError(
            f"failed to start Function dry run (exit {returncode}): {diagnostic}"
        )
    response = json.loads(state.read_text(encoding="utf-8"))
    environment = FunctionDryRunEnvironment(**response["environment"])
    stage = response["stage"]
    error = response.get("error")
    if returncode or (stage != "done" and error is None):
        if stage == "done":
            stage = "close"
        error = FunctionDryRunError(
            "worker_failed", f"Function dry run process exited with status {returncode}"
        )._asdict()
    row_errors = response.get("row_errors")
    values = (
        _read_batch(root / "result.arrow").column(0) if row_errors is not None else None
    )
    return FunctionDryRunResult(
        values,
        tuple(FunctionDryRunRowError(*row) for row in row_errors or ()),
        environment,
        **(
            {f"{stage}_error": FunctionDryRunError(**error)}
            if error is not None
            else {}
        ),
    )
