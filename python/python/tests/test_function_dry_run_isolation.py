# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import base64
import hashlib
import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest

from lancedb import _function_dry_run, function
from lancedb._function_dry_run import (
    _run_worker,
    _unpack_artifact,
    _write_batch,
    _write_json,
)
from lancedb._function_dry_run_schema import _function_schemas, _initialization_batch
from lancedb.functions import (
    FunctionArtifactContent,
    FunctionArtifactRequest,
    PythonAdapterSpec,
)


def _bundle_artifact(bundle: object) -> FunctionArtifactRequest:
    payload = json.dumps(bundle).encode("utf-8")
    return FunctionArtifactRequest(
        kind="python_bundle",
        digest=f"sha256:{hashlib.sha256(payload).hexdigest()}",
        entrypoint="entry",
        content=FunctionArtifactContent(
            encoding="base64",
            data=base64.b64encode(payload).decode("ascii"),
        ),
        adapter=PythonAdapterSpec(kind="scalar_to_arrow_batch", version=1),
    )


def _prepare_worker_root(root: Path, author_directory: str | None) -> None:
    @function
    def add_one(value: int | None) -> int | None:
        return None if value is None else value + 1

    request = add_one.registration_request
    inputs, outputs = _function_schemas(request.signature)
    initialization = _initialization_batch(request.signature.initialization, {})
    batch = pa.record_batch({"value": pa.array([1], type=pa.int64())})

    artifact = root / "artifact"
    artifact.mkdir()
    (artifact / "user_function.py").write_text(
        "def entry(value):\n    return None if value is None else value + 1\n",
        encoding="utf-8",
    )
    (root / "work").mkdir()
    (root / "input.schema").write_bytes(inputs.serialize().to_pybytes())
    (root / "output.schema").write_bytes(outputs.serialize().to_pybytes())
    _write_batch(root / "initialization.arrow", initialization)
    _write_batch(root / "batch.arrow", batch)
    _write_json(
        root / "request.json",
        {
            "entrypoint": "entry",
            "error_policy": "fail",
            "retry_policy": None,
            "author_directory": author_directory,
            "sdk_module": str(Path(_function_dry_run.__file__).resolve()),
        },
    )


def test_dry_run_serializes_resolved_author_directory(tmp_path, monkeypatch):
    real_dir = tmp_path / "real_author"
    real_dir.mkdir()
    symlink_dir = tmp_path / "link_author"
    symlink_dir.symlink_to(real_dir, target_is_directory=True)

    @function
    def add_one(value: int | None) -> int | None:
        return None if value is None else value + 1

    captured: dict[str, object] = {}

    def fake_run(command, **kwargs):
        root = Path(command[-1])
        captured.update(json.loads((root / "request.json").read_text(encoding="utf-8")))
        _write_json(
            root / "response.json",
            {
                "environment": {
                    "source": "author",
                    "python_executable": sys.executable,
                    "python_version": "3.14.0",
                    "pyarrow_version": pa.__version__,
                },
                "stage": "initialization",
                "error": {
                    "code": "initialization_failed",
                    "message": "stopped",
                    "traceback": None,
                    "row": None,
                },
            },
        )
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(Path, "cwd", lambda: symlink_dir)
    monkeypatch.setattr(subprocess, "run", fake_run)

    add_one.dry_run(pa.record_batch({"value": pa.array([1], type=pa.int64())}))

    assert captured["author_directory"] == str(real_dir.resolve())


@pytest.mark.parametrize("author_as_symlink", [True, False])
def test_run_worker_strips_symlinked_author_directory_from_sys_path(
    tmp_path, monkeypatch, author_as_symlink
):
    real_dir = tmp_path / "real_author"
    real_dir.mkdir()
    symlink_dir = tmp_path / "link_author"
    symlink_dir.symlink_to(real_dir, target_is_directory=True)
    other_dir = tmp_path / "other_pkg"
    other_dir.mkdir()

    root = tmp_path / "worker"
    root.mkdir()
    author_value = str(symlink_dir if author_as_symlink else real_dir)
    _prepare_worker_root(root, author_value)

    monkeypatch.setattr(sys, "path", [str(real_dir), str(symlink_dir), str(other_dir)])
    try:
        _run_worker(str(root))
        updated_sys_path = list(sys.path)
    finally:
        sys.modules.pop("user_function", None)

    assert updated_sys_path == [str(root / "artifact"), str(other_dir)]
    response = json.loads((root / "response.json").read_text(encoding="utf-8"))
    assert response["stage"] == "done"
    assert "error" not in response


@pytest.mark.parametrize("author_directory", ["", None, "bad\x00author"])
def test_run_worker_handles_empty_and_invalid_paths(
    tmp_path, monkeypatch, author_directory
):
    other_dir = tmp_path / "other_pkg"
    other_dir.mkdir()
    root = tmp_path / "worker"
    root.mkdir()
    _prepare_worker_root(root, author_directory)

    monkeypatch.setattr(sys, "path", ["", "bad\x00entry", str(other_dir)])
    try:
        _run_worker(str(root))
        updated_sys_path = list(sys.path)
    finally:
        sys.modules.pop("user_function", None)

    assert updated_sys_path == [
        str(root / "artifact"),
        "",
        "bad\x00entry",
        str(other_dir),
    ]
    response = json.loads((root / "response.json").read_text(encoding="utf-8"))
    assert response["stage"] == "done"


@pytest.mark.parametrize(
    "bundle",
    [
        {"files": {"user_function.py": "def entry(x):\n    return x\n"}},
        {
            "files": {"user_function.py": "def entry(x):\n    return x\n"},
            "resources": None,
        },
    ],
    ids=["omitted", "null"],
)
def test_unpack_artifact_handles_null_and_omitted_resources(tmp_path, bundle):
    dest = tmp_path / "artifact"
    dest.mkdir()
    _unpack_artifact(_bundle_artifact(bundle), dest)
    assert (dest / "user_function.py").read_text(encoding="utf-8") == (
        "def entry(x):\n    return x\n"
    )


@pytest.mark.parametrize("resources", [["a/b.txt"], "bad", 123, True])
def test_unpack_artifact_rejects_non_mapping_resources(tmp_path, resources):
    dest = tmp_path / "artifact"
    dest.mkdir()
    artifact = _bundle_artifact(
        {
            "files": {"user_function.py": "def entry(x):\n    return x\n"},
            "resources": resources,
        }
    )
    with pytest.raises(ValueError, match="resources"):
        _unpack_artifact(artifact, dest)


@pytest.mark.parametrize("files", [None, ["user_function.py"], "bad"])
def test_unpack_artifact_rejects_non_mapping_files(tmp_path, files):
    dest = tmp_path / "artifact"
    dest.mkdir()
    artifact = _bundle_artifact({"files": files, "resources": None})
    with pytest.raises(ValueError, match="files"):
        _unpack_artifact(artifact, dest)
