# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import subprocess
import zipfile

import pytest

from lancedb import CheckoutProject
from lancedb._function_checkout import _export_checkout, _normalize_wheel
from lancedb.db import AsyncConnection
from lancedb.functions import FunctionDefinition


def increment(value: int) -> int:
    return value + 1


def _git(checkout, *args):
    return subprocess.check_output(["git", *args], cwd=checkout, text=True).strip()


def test_checkout_projects_export_the_selected_commit_and_subdirectory(tmp_path):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    _git(checkout, "init", "--quiet")
    _git(checkout, "config", "user.email", "test@example.invalid")
    _git(checkout, "config", "user.name", "Checkout Test")
    (checkout / "unrelated.txt").write_text("outside the project")
    project = checkout / "project"
    project.mkdir()
    module = project / "score.py"
    module.write_text("def score(x): return x + 1\n")
    _git(checkout, "add", ".")
    _git(checkout, "commit", "--quiet", "-m", "first")
    selected = CheckoutProject.from_checkout(project)

    module.write_text("def score(x): return x + 2\n")
    with pytest.raises(ValueError, match="Commit checkout project changes"):
        CheckoutProject.from_checkout(project)
    _git(checkout, "commit", "--quiet", "-am", "second")
    export = tmp_path / "export"
    export.mkdir()
    _export_checkout(selected, export)

    assert sorted(path.name for path in export.iterdir()) == ["score.py"]
    assert (export / "score.py").read_text() == "def score(x): return x + 1\n"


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
            self, request_json, namespace_path, *, checkout_project
        ):
            calls.append((json.loads(request_json), namespace_path, checkout_project))
            return object()

    monkeypatch.setattr(CheckoutProject, "_prepare", prepare)
    connection = object.__new__(AsyncConnection)
    connection._inner = Inner()
    await connection.create_function_from_checkout_async(
        project, "demo.registration", "score", namespace_path=["team"]
    )
    assert calls == [(json.loads(request.to_canonical_json()), ["team"], lock)]
