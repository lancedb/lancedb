# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from typing import Any, cast

import pytest
from lancedb.materialized_view import (
    AsyncMaterializedView,
    MaterializedView,
    MaterializedViewDefinition,
    _definition_from_json,
    _legacy_ident,
)


class _FakeInnerTable:
    def __init__(self, raw_definition: str):
        self._raw_definition = raw_definition

    async def materialized_view_definition(self) -> str:
        return self._raw_definition


class _FakeAsyncTable:
    def __init__(self, name: str, raw_definition: str):
        self.name = name
        self._inner = _FakeInnerTable(raw_definition)


class _FakeSyncTable:
    def __init__(self, name: str, raw_definition: str):
        self.name = name
        self._table = _FakeAsyncTable(name, raw_definition)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("valid_col_1", "valid_col_1"),
        ("_x", "_x"),
        ("a", "a"),
        ("_", "_"),
        ("1abc", "`1abc`"),
        ("0", "`0`"),
        ("123", "`123`"),
        ("café", "`café`"),
        ("a²", "`a²`"),
        ("²", "`²`"),
        ("MixedCase", "`MixedCase`"),
        ("col name", "`col name`"),
        ('a"b', '`a"b`'),
        ("a`b", "`a``b`"),
        ("", "``"),
        ("abc\n", "`abc\n`"),
    ],
)
def test_legacy_ident_quoting(name: str, expected: str):
    assert _legacy_ident(name) == expected


@pytest.mark.asyncio
async def test_async_and_sync_definition_propagate_view_name(monkeypatch):
    raw = json.dumps(
        {
            "kind": "select",
            "source_table": "1source",
            "projections": [
                {"output": "valid_col_1", "expression": "valid_col_1"},
                {"output": "café", "expression": "upper(x)"},
            ],
            "filter": "id > 0",
            "limit": 5,
        }
    )
    seen_names: list[str] = []
    real_from_json = _definition_from_json

    def spy_from_json(payload: str, name: str = "") -> MaterializedViewDefinition:
        seen_names.append(name)
        return real_from_json(payload, name)

    monkeypatch.setattr(
        "lancedb.materialized_view._definition_from_json", spy_from_json
    )

    async_view = AsyncMaterializedView(cast(Any, _FakeAsyncTable("my_view", raw)))
    sync_view = MaterializedView(cast(Any, _FakeSyncTable("my_view", raw)))

    async_def = await async_view.definition()
    sync_def = sync_view.definition

    expected = MaterializedViewDefinition(
        query=(
            "SELECT valid_col_1, upper(x) AS `café` FROM `1source` WHERE id > 0 LIMIT 5"
        )
    )
    assert async_def == expected
    assert sync_def == expected
    assert seen_names == ["my_view", "my_view"]


@pytest.mark.asyncio
async def test_async_and_sync_definition_include_name_in_unsupported_error():
    raw = json.dumps({"format": 99, "query": "SELECT 1"})
    async_view = AsyncMaterializedView(cast(Any, _FakeAsyncTable("my_view", raw)))
    sync_view = MaterializedView(cast(Any, _FakeSyncTable("my_view", raw)))

    with pytest.raises(NotImplementedError, match="materialized view 'my_view'"):
        await async_view.definition()

    with pytest.raises(NotImplementedError, match="materialized view 'my_view'"):
        _ = sync_view.definition


def test_definition_from_json_versioned_and_legacy():
    assert _definition_from_json(
        json.dumps({"format": 1, "query": "SELECT id FROM t"}), "v"
    ) == MaterializedViewDefinition(query="SELECT id FROM t")
    assert _definition_from_json(
        json.dumps({"format": 2, "query": "SELECT k, count(*) FROM t GROUP BY k"}), "v"
    ) == MaterializedViewDefinition(query="SELECT k, count(*) FROM t GROUP BY k")
    assert _definition_from_json(
        json.dumps(
            {
                "kind": "namespaced_select",
                "source_table": "1tbl",
                "source_namespace": ["ns", "café"],
                "projections": [{"output": "a²", "expression": "a"}],
                "limit": 0,
            }
        ),
        "v",
    ) == MaterializedViewDefinition(
        query="SELECT a AS `a²` FROM ns.`café`.`1tbl` LIMIT 0"
    )


@pytest.mark.parametrize(
    "raw",
    [
        "null",
        "[]",
        "123",
        '"SELECT 1"',
        json.dumps({"format": 1}),
        json.dumps({"format": 1, "query": ""}),
        json.dumps({"format": 1, "query": "   "}),
        json.dumps({"format": 2, "query": " \t\n "}),
        json.dumps({"format": 1, "query": 123}),
        json.dumps({}),
        json.dumps({"kind": 123, "source_table": "t"}),
        json.dumps({"kind": "select"}),
        json.dumps({"kind": "select", "source_table": 123}),
        json.dumps({"kind": "select", "source_table": "t", "source_namespace": "ns"}),
        json.dumps({"kind": "select", "source_table": "t", "source_namespace": None}),
        json.dumps({"kind": "select", "source_table": "t", "source_namespace": [1]}),
        json.dumps({"kind": "select", "source_table": "t", "source_namespace": ["ns"]}),
        json.dumps({"kind": "namespaced_select", "source_table": "t"}),
        json.dumps({"kind": "select", "source_table": "t", "projections": "bad"}),
        json.dumps({"kind": "select", "source_table": "t", "projections": ["bad"]}),
        json.dumps(
            {"kind": "select", "source_table": "t", "projections": [{"output": "a"}]}
        ),
        json.dumps(
            {
                "kind": "select",
                "source_table": "t",
                "projections": [{"output": 1, "expression": "a"}],
            }
        ),
        json.dumps({"kind": "select", "source_table": "t", "filter": 123}),
        json.dumps({"kind": "select", "source_table": "t", "limit": -1}),
        json.dumps({"kind": "select", "source_table": "t", "limit": True}),
        json.dumps({"kind": "select", "source_table": "t", "limit": 1.5}),
        json.dumps({"kind": "select", "source_table": "t", "limit": "10"}),
        json.dumps({"kind": "select", "source_table": "t", "limit": 2**64}),
    ],
)
def test_definition_from_json_rejects_invalid_shapes(raw: str):
    with pytest.raises(ValueError):
        _definition_from_json(raw, "v")


@pytest.mark.parametrize(
    "payload",
    [
        {"format": -1, "query": "SELECT 1"},
        {"format": 0, "query": "SELECT 1"},
        {"format": None, "query": "SELECT 1"},
        {"format": None, "kind": "select", "source_table": "t"},
        {"format": 3, "query": "SELECT 1"},
        {"format": True, "query": "SELECT 1"},
        {"format": "1", "query": "SELECT 1"},
        {"format": 1.5, "query": "SELECT 1"},
        {"kind": "select_v3", "source_table": "t"},
    ],
)
def test_definition_from_json_rejects_unsupported_formats(payload: dict):
    with pytest.raises(NotImplementedError, match="cannot refresh"):
        _definition_from_json(json.dumps(payload), "v")
