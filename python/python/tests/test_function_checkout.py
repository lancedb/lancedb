# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import base64
import io
import json
import shutil
import subprocess
import sys
import zipfile

import pytest

from lancedb import CheckoutProject
from lancedb import _function_checkout
from lancedb._function_checkout import _export_checkout, _normalize_wheel
from lancedb.db import AsyncConnection
from lancedb.functions import FunctionDefinition


def increment(value: int) -> int:
    return value + 1


def _git(checkout, *args):
    return subprocess.check_output(["git", *args], cwd=checkout, text=True).strip()


def _init_checkout(checkout):
    checkout.mkdir()
    _git(checkout, "init", "--quiet")
    _git(checkout, "config", "user.email", "test@example.invalid")
    _git(checkout, "config", "user.name", "Checkout Test")


def test_checkout_projects_export_the_selected_commit_and_subdirectory(
    tmp_path, monkeypatch
):
    checkout = tmp_path / "checkout"
    _init_checkout(checkout)
    (checkout / "unrelated.txt").write_text("outside the project")
    project = checkout / "project"
    project.mkdir()
    module = project / "score.py"
    module.write_text("def score(x): return x + 1\n")
    _git(checkout, "add", ".")
    _git(checkout, "commit", "--quiet", "-m", "first")
    with monkeypatch.context() as env:
        env.setenv("GIT_DIR", str(tmp_path / "missing-git-dir"))
        env.setenv("GIT_WORK_TREE", str(tmp_path / "missing-work-tree"))
        selected = CheckoutProject.from_checkout(project)

    module.write_text("def score(x): return x + 2\n")
    with pytest.raises(ValueError, match="Commit checkout project changes"):
        CheckoutProject.from_checkout(project)
    _git(checkout, "commit", "--quiet", "-am", "second")
    export = tmp_path / "export"
    export.mkdir()
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "missing-git-dir"))
    _export_checkout(selected, export)

    assert sorted(path.name for path in export.iterdir()) == ["score.py"]
    assert (export / "score.py").read_text() == "def score(x): return x + 1\n"


def test_checkout_build_uses_selected_project_with_stale_uv_paths(
    tmp_path, monkeypatch
):
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("uv is required to build the checkout wheel")

    checkout = tmp_path / "checkout"
    _init_checkout(checkout)
    pyproject = """\
[project]
name = "checkout_demo"
version = "1.0"
requires-python = ">=3.10"

[build-system]
requires = ["uv_build"]
build-backend = "uv_build"
"""
    (checkout / "pyproject.toml").write_text(pyproject)
    package = checkout / "src" / "checkout_demo"
    package.mkdir(parents=True)
    (package / "__init__.py").write_text("from .scoring import score\n")
    scoring = "def score(value):\n    return value + 1\n"
    (package / "scoring.py").write_text(scoring)
    monkeypatch.delenv("UV_PROJECT", raising=False)
    monkeypatch.delenv("UV_WORKING_DIR", raising=False)
    subprocess.run(
        [uv, "lock", "--offline", "--python", sys.executable],
        cwd=checkout,
        check=True,
    )
    _git(checkout, "add", ".")
    _git(checkout, "commit", "--quiet", "-m", "fixture")
    selected = CheckoutProject.from_checkout(checkout)

    # Exercise the real uv commands without installing an authoring SDK in the fixture.
    request = FunctionDefinition.from_module(increment).registration_request
    result = json.dumps([request.to_canonical_json(), "checkout_demo", "score"])
    monkeypatch.setattr(
        _function_checkout,
        "_AUTHOR",
        "from pathlib import Path\n"
        "import sys\n"
        "from checkout_demo import score\n"
        "assert score(3) == 4\n"
        f"Path(sys.argv[-1]).write_text({result!r}, encoding='utf-8')",
    )
    monkeypatch.setenv("UV_PYTHON", sys.executable)
    monkeypatch.setenv("UV_PROJECT", str(tmp_path / "missing-project"))
    monkeypatch.setenv("UV_WORKING_DIR", str(tmp_path / "missing-working-dir"))
    prepared, lock = selected._prepare("checkout_demo", "score")

    assert lock == (pyproject, (checkout / "uv.lock").read_text())
    artifact = json.loads(base64.b64decode(prepared.artifact.content.data))
    with zipfile.ZipFile(io.BytesIO(base64.b64decode(artifact["wheel"]))) as wheel:
        with io.TextIOWrapper(
            wheel.open("checkout_demo/scoring.py"), encoding="utf-8"
        ) as source:
            assert source.read() == scoring

    _git(checkout, "commit", "--allow-empty", "--quiet", "-m", "same source")
    same, _ = CheckoutProject.from_checkout(checkout)._prepare("checkout_demo", "score")
    assert same.artifact.digest == prepared.artifact.digest

    (package / "scoring.py").write_text(scoring + "# updated source\n")
    _git(checkout, "commit", "--quiet", "-am", "change source")
    changed, _ = CheckoutProject.from_checkout(checkout)._prepare(
        "checkout_demo", "score"
    )
    assert changed.artifact.digest != prepared.artifact.digest


def test_wheel_normalization_is_independent_of_archive_metadata(tmp_path):
    paths = [tmp_path / folder / "demo-1.0-py3-none-any.whl" for folder in ("a", "b")]
    for year, path in zip((2025, 2026), paths):
        path.parent.mkdir()
        with zipfile.ZipFile(path, "w") as wheel:
            info = zipfile.ZipInfo("demo/__init__.py", (year, 1, 1, 12, 0, 0))
            wheel.writestr(info, b"a = 1\n", compress_type=zipfile.ZIP_DEFLATED)
    assert _normalize_wheel(paths[0]) == _normalize_wheel(paths[1])
    with zipfile.ZipFile(paths[1], "w") as wheel:
        wheel.writestr("demo/../__init__.py", b"a = 1\n")
    with pytest.raises(ValueError, match="unsupported member"):
        _normalize_wheel(paths[1])


@pytest.mark.asyncio
async def test_checkout_submission_keeps_lock_outside_the_base_sdk_request(
    tmp_path, monkeypatch
):
    calls = []
    project = CheckoutProject(tmp_path, "a" * 40, "")
    request = FunctionDefinition.from_module(increment).registration_request
    lock = ("project text", "lock text")

    def prepare(self, module, export):
        assert (self, module, export) == (project, "demo.registration", "score")
        return request, lock

    class Inner:
        async def create_function_async(
            self, request_json, namespace_path, *, checkout_project, git_commit
        ):
            assert git_commit is None
            calls.append((json.loads(request_json), namespace_path, checkout_project))
            return object()

    monkeypatch.setattr(CheckoutProject, "_prepare", prepare)
    connection = object.__new__(AsyncConnection)
    connection._inner = Inner()
    await connection.create_function_from_checkout_async(
        project, "demo.registration", "score", namespace_path=["team"]
    )
    assert calls == [(json.loads(request.to_canonical_json()), ["team"], lock)]
