# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import importlib
import sys
from types import ModuleType

import pytest

import lancedb.dependencies as dependencies
from lancedb.dependencies import _LazyModule, _check_for_ray, _lazy_import, _might_be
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


def test_lazy_import_handles_pep302_none_sentinel(monkeypatch):
    monkeypatch.setitem(sys.modules, "blocked_optional_pkg", None)

    mod, available = _lazy_import("blocked_optional_pkg")

    assert available is False
    assert isinstance(mod, _LazyModule)
    with pytest.raises(
        ModuleNotFoundError,
        match="requires 'blocked_optional_pkg' module to be installed",
    ):
        _ = mod.some_attr

    loaded_mod = ModuleType("loaded_optional_pkg")
    monkeypatch.setitem(sys.modules, "loaded_optional_pkg", loaded_mod)
    returned_mod, loaded_available = _lazy_import("loaded_optional_pkg")
    assert loaded_available is True
    assert returned_mod is loaded_mod


def test_might_be_anchors_module_matching(monkeypatch):
    def make_cls(name: str, module: object, bases: tuple[type, ...] = ()) -> type:
        return type(name, bases, {"__module__": module})

    xarray_dataarray = make_cls("DataArray", "xarray.core.dataarray")
    balance_table = make_cls("Table", "balance.table")
    ray_ext_obj = make_cls("Ext", "ray_ext.core")
    lance_ext_obj = make_cls("Ext", "lance_ext.table")
    none_mod_cls = make_cls("NoMod", None)

    ray_root = make_cls("RayRoot", "ray")
    ray_dataset = make_cls("Dataset", "ray.data.dataset")
    lance_dataset = make_cls("LanceDataset", "lance.dataset")
    lance_subclass = make_cls("SubDataset", "custom.app", (lance_dataset,))

    assert _might_be(xarray_dataarray, "ray") is False
    assert _might_be(balance_table, "lance") is False
    assert _might_be(ray_ext_obj, "ray") is False
    assert _might_be(lance_ext_obj, "lance") is False
    assert _might_be(none_mod_cls, "lance") is False
    assert _might_be(type, "lance") is False

    assert _might_be(ray_root, "ray") is True
    assert _might_be(ray_dataset, "ray") is True
    assert _might_be(lance_dataset, "lance") is True
    assert _might_be(lance_subclass, "lance") is True

    monkeypatch.setattr(dependencies, "_RAY_AVAILABLE", True)
    assert _check_for_ray(xarray_dataarray()) is False
    assert _check_for_ray(ray_dataset()) is True
