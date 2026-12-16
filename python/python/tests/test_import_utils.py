# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import importlib

import pytest

from lancedb.util import attempt_import_or_raise


def test_attempt_import_preserves_transitive_dependency_error(monkeypatch):
    error = ModuleNotFoundError(
        "No module named 'transitive_dependency'", name="transitive_dependency"
    )

    def fail_import(_):
        raise error

    monkeypatch.setattr(importlib, "import_module", fail_import)

    with pytest.raises(ModuleNotFoundError) as caught:
        attempt_import_or_raise("optional_provider", "provider-extra")

    assert caught.value is error


def test_attempt_import_reports_missing_requested_package(monkeypatch):
    def fail_import(_):
        raise ModuleNotFoundError(
            "No module named 'optional_provider'", name="optional_provider"
        )

    monkeypatch.setattr(importlib, "import_module", fail_import)

    with pytest.raises(ImportError, match="^Please install provider-extra$"):
        attempt_import_or_raise("optional_provider.client", "provider-extra")
