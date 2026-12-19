# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Prepare a Phase 1 Function definition from an immutable project wheel."""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import tomllib
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

if TYPE_CHECKING:
    from .functions import FunctionRegistrationRequest

_MAX_WHEEL_BYTES = 16 * 1024 * 1024
_MAX_WHEEL_MEMBERS = 8192
_MAX_CHECKOUT_BYTES = 256 * 1024 * 1024
_MAX_CHECKOUT_MEMBERS = 32768
_MAX_REQUEST_BYTES = 64 * 1024 * 1024
_CHECKOUT_BUNDLE = "python_checkout_bundle"
_AUTHOR = r"""
import importlib
import importlib.metadata
import json
import re
import sys
from pathlib import Path
from lancedb import FunctionDefinition

project, selected_module, selected_export, output = sys.argv[1:]
dist = importlib.metadata.distribution(project)
files = {Path(dist.locate_file(path)).resolve() for path in (dist.files or ())}

def load_project_module(name):
    module = importlib.import_module(name)
    origin = getattr(module, '__file__', None)
    if origin is None or Path(origin).resolve() not in files:
        raise ValueError(f'{name!r} was not loaded from the installed checkout wheel')
    return module

definition = vars(load_project_module(selected_module)).get(selected_export)
if not isinstance(definition, FunctionDefinition):
    raise TypeError('The selected export must be a FunctionDefinition')
request = definition.registration_request
if request.artifact.kind != 'python_bundle' or request.artifact.entrypoint != 'entry':
    raise ValueError('Use FunctionDefinition.from_module without worker_api')
from base64 import b64decode
bundle = json.loads(b64decode(request.artifact.content.data, validate=True))
if set(bundle) != {'files'} or set(bundle['files']) != {'user_function.py'}:
    raise ValueError('Omit code= for modules shipped in the checkout wheel')
entry = re.fullmatch(r'from ([A-Za-z_][\w.]*) import ([A-Za-z_]\w*) as entry\n',
                     bundle['files']['user_function.py'], re.ASCII)
if entry is None:
    raise ValueError('Checkout entries must import a top-level callable from the wheel')
entry_module, entry_export = entry.groups()
if not callable(vars(load_project_module(entry_module)).get(entry_export)):
    raise ValueError('The checkout wheel does not export the selected entry callable')
result = [request.to_canonical_json(), entry_module, entry_export]
Path(output).write_text(json.dumps(result), encoding='utf-8')
"""


@dataclass(frozen=True)
class CheckoutProject:
    """A committed, installable pure-Python uv project for Enterprise Functions.

    The project uses the bundled `uv_build` backend with static metadata and
    has a committed `uv.lock`. Put `pyarrow` in the runtime dependencies and
    the authoring LanceDB SDK in the lock's default development environment.
    Only use a trusted project. Loading a Function executes Python imports in
    the local authoring environment.
    """

    _git_root: Path
    _commit: str
    _prefix: str

    @classmethod
    def from_checkout(cls, path: str | os.PathLike[str]) -> CheckoutProject:
        """Select the current commit of a clean checkout or project subdirectory."""
        path = Path(path).resolve(strict=True)
        commit = _git(path, "rev-parse", "--verify", "HEAD^{commit}").strip()
        prefix = (
            _git(path, "rev-parse", "--show-prefix")
            .removesuffix("\n")
            .removesuffix("/")
        )
        git_root = Path(_git(path, "rev-parse", "--show-toplevel").removesuffix("\n"))
        if _git(path, "status", "--porcelain", "--untracked-files=normal", "--", "."):
            raise ValueError("Commit checkout project changes before deployment")
        return cls(git_root, commit, prefix)

    def _prepare(
        self, module: str, export: str
    ) -> tuple[FunctionRegistrationRequest, tuple[str, str]]:
        from .functions import FunctionArtifactRequest, FunctionRegistrationRequest

        if (
            not all(p.isidentifier() for p in module.split("."))
            or not export.isidentifier()
        ):
            raise ValueError("Select an importable module and export name")
        with tempfile.TemporaryDirectory(prefix="lancedb-checkout-") as tmp:
            work = Path(tmp)
            root = work / "project"
            root.mkdir()
            _export_checkout(self, root)
            project = (root / "pyproject.toml").read_text(encoding="utf-8")
            lock = (root / "uv.lock").read_text(encoding="utf-8")
            uv = shutil.which("uv")
            if uv is None:
                raise RuntimeError("Install uv to prepare a checkout Function")
            env = os.environ.copy()
            for key in (
                "VIRTUAL_ENV",
                "UV_WORKING_DIR",
                "UV_PROJECT",
                "UV_PROJECT_ENVIRONMENT",
                "UV_NO_SYNC",
                "UV_FROZEN",
                "UV_NO_DEV",
            ):
                env.pop(key, None)
            env["UV_PROJECT_ENVIRONMENT"] = str(root / ".venv")
            name = _project_name(project, uv, root, env)
            _run(
                [
                    uv,
                    "sync",
                    "--project",
                    str(root),
                    "--locked",
                    "--no-install-project",
                ],
                root,
                env,
            )
            dist = work / "dist"
            _run(
                [
                    uv,
                    "build",
                    "--offline",
                    "--no-sources",
                    "--wheel",
                    "--out-dir",
                    str(dist),
                    str(root),
                ],
                root,
                env,
            )
            candidates = list(dist.glob("*.whl"))
            if len(candidates) != 1:
                raise ValueError("Checkout must build one pure-Python wheel")
            wheel = _normalize_wheel(candidates[0])
            candidates[0].write_bytes(wheel)
            python = (
                root
                / ".venv"
                / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
            )
            _run(
                [
                    uv,
                    "pip",
                    "install",
                    "--python",
                    str(python),
                    "--no-deps",
                    str(candidates[0]),
                ],
                work,
                env,
            )
            output = work / "entry.json"
            import_env = {
                key: os.environ[key]
                for key in ("PATH", "SYSTEMROOT", "LANG", "LC_ALL")
                if key in os.environ
            }
            _run(
                [str(python), "-I", "-c", _AUTHOR, name, module, export, str(output)],
                work,
                import_env,
            )
            if output.stat().st_size > _MAX_REQUEST_BYTES:
                raise ValueError("Checkout registration request exceeds the size limit")
            raw, entry_module, entry_export = json.loads(
                output.read_text(encoding="utf-8")
            )

        request = FunctionRegistrationRequest.model_validate_json(raw)
        if (
            request.runtime.environment is None
            or request.runtime.environment.kind != "pip"
        ):
            raise ValueError("Checkout Functions require a pip environment")
        if request.runtime.environment.packages:
            raise ValueError(
                "Declare checkout dependencies in pyproject.toml instead of pip="
            )
        artifact = json.dumps(
            {
                "module": entry_module,
                "export": entry_export,
                "wheel": base64.b64encode(wheel).decode("ascii"),
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        checkout_artifact = FunctionArtifactRequest.model_validate(
            {
                **request.artifact.model_dump(),
                "kind": _CHECKOUT_BUNDLE,
                "digest": f"sha256:{hashlib.sha256(artifact).hexdigest()}",
                "content": {
                    "encoding": "base64",
                    "data": base64.b64encode(artifact).decode("ascii"),
                },
            }
        )
        return request.model_copy(update={"artifact": checkout_artifact}), (
            project,
            lock,
        )


def _run(argv: list[str], cwd: Path, env: dict[str, str]) -> str:
    completed = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True)
    if completed.returncode:
        detail = completed.stderr.strip()[-2000:]
        raise RuntimeError(f"Checkout preparation failed: {detail}")
    return completed.stdout


def _checkout_git_env() -> dict[str, str]:
    # Git hooks and wrappers can export repository state for a different checkout.
    env = os.environ.copy()
    for key in (
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_COMMON_DIR",
        "GIT_CONFIG",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
        "GIT_DIR",
        "GIT_GRAFT_FILE",
        "GIT_IMPLICIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_NAMESPACE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_PREFIX",
        "GIT_SHALLOW_FILE",
        "GIT_WORK_TREE",
    ):
        env.pop(key, None)
    return env


def _git(path: Path, *args: str) -> str:
    return _run(["git", "--no-replace-objects", *args], path, _checkout_git_env())


def _export_checkout(project: CheckoutProject, root: Path) -> None:
    tree = (
        f"{project._commit}:{project._prefix}" if project._prefix else project._commit
    )
    remaining = _MAX_CHECKOUT_BYTES
    with subprocess.Popen(
        ["git", "--no-replace-objects", "archive", tree],
        cwd=project._git_root,
        env=_checkout_git_env(),
        stdout=subprocess.PIPE,
    ) as git:
        assert git.stdout is not None
        with tarfile.open(fileobj=git.stdout, mode="r|") as archive:
            for index, member in enumerate(archive):
                pieces = member.name.split("/")
                if (
                    index >= _MAX_CHECKOUT_MEMBERS
                    or not all(pieces)
                    or any(part in {".", ".."} for part in pieces)
                    or "\\" in member.name
                    or ":" in member.name
                    or not (member.isfile() or member.isdir())
                    or member.size > remaining
                ):
                    raise ValueError(
                        "Checkout contains an unsupported path or exceeds its limits"
                    )
                out = root.joinpath(*pieces)
                if member.isdir():
                    out.mkdir(parents=True, exist_ok=True)
                    continue
                out.parent.mkdir(parents=True, exist_ok=True)
                source = archive.extractfile(member)
                assert source is not None
                with source, out.open("xb") as dest:
                    shutil.copyfileobj(source, dest)
                remaining -= member.size
        if git.wait():
            raise RuntimeError("Could not export the committed checkout")


def _project_name(project: str, uv: str, root: Path, env: dict[str, str]) -> str:
    document = tomllib.loads(project)
    metadata = document.get("project", {})
    build = document.get("build-system", {})
    if (
        not metadata.get("name")
        or not metadata.get("version")
        or "dynamic" in metadata
        or "workspace" in document.get("tool", {}).get("uv", {})
        or build.get("build-backend") != "uv_build"
        or "backend-path" in build
        or len(build.get("requires", ())) != 1
    ):
        raise ValueError("Checkout requires one uv_build project with static metadata")
    requirement = Requirement(build["requires"][0])
    version = Version(_run([uv, "--version"], root, env).split()[1])
    if (
        canonicalize_name(requirement.name) != "uv-build"
        or requirement.marker
        or requirement.extras
        or requirement.url
        or version not in requirement.specifier
    ):
        raise ValueError(
            "Install a uv version that bundles the required uv_build backend"
        )
    return metadata["name"]


def _normalize_wheel(path: Path) -> bytes:
    if (
        not path.name.endswith("-py3-none-any.whl")
        or path.stat().st_size > _MAX_WHEEL_BYTES
    ):
        raise ValueError("Checkout must build a pure-Python wheel of at most 16 MiB")
    buffer = io.BytesIO()
    with zipfile.ZipFile(path) as source, zipfile.ZipFile(buffer, "w") as target:
        members = [member for member in source.infolist() if not member.is_dir()]
        if (
            len(members) > _MAX_WHEEL_MEMBERS
            or sum(m.file_size for m in members) > _MAX_WHEEL_BYTES
        ):
            raise ValueError("Checkout wheel exceeds the installation bounds")
        names: set[str] = set()
        for member in sorted(members, key=lambda entry: entry.filename):
            name = member.filename
            parts = name.split("/")
            mode = stat.S_IFMT(member.external_attr >> 16)
            if (
                name in names
                or not all(parts)
                or any(p in {".", ".."} for p in parts)
                or "\\" in name
                or ":" in name
                or mode not in {0, stat.S_IFREG}
                or len(name.encode("utf-8")) >= 4096
                or any(len(part.encode("utf-8")) > 255 for part in parts)
                or re.search(r"\.(pth|so|pyd|dylib|dll|pyc)$", name, re.IGNORECASE)
                or parts[0].endswith(".data")
            ):
                raise ValueError("Checkout wheel contains an unsupported member")
            names.add(name)
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = (stat.S_IFREG | 0o644) << 16
            target.writestr(info, source.read(member))
    if buffer.tell() > _MAX_WHEEL_BYTES:
        raise ValueError("Normalized checkout wheel exceeds 16 MiB")
    return buffer.getvalue()
