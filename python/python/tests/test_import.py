# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import os
import re
import shutil
import subprocess
import sys

import lancedb._lancedb as _lancedb
import pytest


@pytest.mark.skipif(sys.platform != "linux", reason="ldd is Linux-specific")
def test_native_extension_does_not_link_openssl():
    """OpenSSL-linked wheels abort when imported on RHEL hosts in FIPS mode."""
    ldd = shutil.which("ldd")
    if ldd is None:
        pytest.skip("ldd is not installed")

    result = subprocess.run(
        [ldd, _lancedb.__file__],
        check=True,
        capture_output=True,
        text=True,
    )
    openssl_libraries = re.findall(
        r"^\s*(lib(?:crypto|ssl)\S*)\s+=>", result.stdout, flags=re.MULTILINE
    )

    assert not openssl_libraries, (
        "the LanceDB native extension must use rustls instead of linking OpenSSL: "
        f"{openssl_libraries}"
    )


@pytest.mark.parametrize(
    "native_version, expected_version",
    [
        ("0.41.0", "0.41.0"),
        ("0.41.0-alpha.1", "0.41.0a1"),
        ("0.41.0-beta.17", "0.41.0b17"),
        ("0.41.0-rc.1", "0.41.0rc1"),
        ("0.41.0-dev.1", "0.41.0.dev1"),
    ],
)
def test_top_level_version_comes_from_native_module(native_version, expected_version):
    child_code = """
import importlib
import importlib.metadata
import sys

from packaging.version import Version

orig_version = importlib.metadata.version

def fail_version_lookup(_: str) -> str:
    if _ in {"lancedb", "lancedb-compat"}:
        raise AssertionError("lancedb import should not query distribution metadata")
    return orig_version(_)

importlib.metadata.version = fail_version_lookup

import lancedb
import lancedb._lancedb as native_module
import lancedb.db

assert lancedb.__version__ == str(Version(native_module.__version__))

native_module.__version__ = sys.argv[1]
importlib.reload(lancedb)
assert lancedb.__version__ == sys.argv[2]
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(path for path in sys.path if path)

    result = subprocess.run(
        [sys.executable, "-c", child_code, native_version, expected_version],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )

    assert result.returncode == 0, result.stderr or result.stdout


def test_import_does_not_load_namespace_client():
    """The namespace REST client is only needed for namespace connections.

    Importing lancedb, or connecting to a local database, must not pay for the
    generated ``lance_namespace_urllib3_client`` package (including its pydantic
    models). It may still be imported lazily when a namespace API is used.
    """
    child_code = """
import sys

import lancedb


def namespace_modules():
    return sorted(
        name
        for name in sys.modules
        if name == "lance_namespace"
        or name.startswith("lance_namespace.")
        or name.startswith("lance_namespace_urllib3_client")
    )


assert not namespace_modules(), namespace_modules()

db = lancedb.connect("memory://")
db.close()
assert not namespace_modules(), namespace_modules()

# The namespace entry points are still available, but resolving them is lazy.
assert callable(lancedb.connect_namespace)
assert callable(lancedb.connect_namespace_async)
"""
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(path for path in sys.path if path)

    result = subprocess.run(
        [sys.executable, "-c", child_code],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )

    assert result.returncode == 0, result.stderr or result.stdout


@pytest.mark.parametrize(
    "expression",
    [
        "lancedb.remote.errors.HttpError",
        "lancedb.namespace.connect_namespace",
    ],
)
def test_lazy_submodules_resolve_after_plain_import(expression):
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(path for path in sys.path if path)

    # A fresh process, so no other test has imported the submodule already.
    result = subprocess.run(
        [sys.executable, "-c", f"import lancedb; assert callable({expression})"],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )

    assert result.returncode == 0, result.stderr or result.stdout
