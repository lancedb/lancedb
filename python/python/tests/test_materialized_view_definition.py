# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json

import pyarrow as pa
import pytest
from lancedb.materialized_view import (
    DEFINITION_FORMAT,
    DEFINITION_META_KEY,
    _definition_from_json,
    _definition_from_schema,
    _legacy_ident,
)


def _schema_with_raw(raw: str) -> pa.Schema:
    return pa.schema([pa.field("id", pa.int32())]).with_metadata(
        {DEFINITION_META_KEY: raw.encode()}
    )


@pytest.mark.parametrize(
    "name, expected",
    [
        ("people", "people"),
        ("_col", "_col"),
        ("col_1", "col_1"),
        ("123table", "`123table`"),
        ("0", "`0`"),
        ("0_col", "`0_col`"),
        ("café", "`café`"),
        ("²", "`²`"),
        ("col²", "`col²`"),
        ("µ", "`µ`"),
        ("People", "`People`"),
        ("", "``"),
        ("a`b", "`a``b`"),
        ("foo\n", "`foo\n`"),
    ],
)
def test_legacy_ident_ascii_quoting(name, expected):
    assert _legacy_ident(name) == expected


def test_legacy_ident_applied_to_namespace_table_and_alias():
    raw = json.dumps(
        {
            "kind": "namespaced_select",
            "source_namespace": ["123ns", "café"],
            "source_table": "0",
            "projections": [
                {"output": "²", "expression": "a + 1"},
                {"output": "ok_1", "expression": "b"},
            ],
        }
    )
    assert _definition_from_json(raw, "v").query == (
        "SELECT a + 1 AS `²`, b AS ok_1 FROM `123ns`.`café`.`0`"
    )


@pytest.mark.parametrize("raw", ["null", "123", "3.14", "true", '"SELECT 1"', "[]"])
def test_non_object_json_rejected_with_value_error(raw):
    with pytest.raises(ValueError, match="expected a JSON object"):
        _definition_from_json(raw, "v")
    with pytest.raises(ValueError, match="expected a JSON object"):
        _definition_from_schema(_schema_with_raw(raw), "v")


@pytest.mark.parametrize("fmt", [0, -1, -99])
def test_non_positive_format_rejected_with_value_error(fmt):
    raw = json.dumps({"format": fmt, "query": "SELECT 1"})
    with pytest.raises(ValueError, match="invalid format"):
        _definition_from_json(raw, "v")


@pytest.mark.parametrize(
    "fmt", [None, False, True, "1", 1.5, [], {}, DEFINITION_FORMAT + 1]
)
def test_bool_non_int_and_newer_formats_raise_not_implemented(fmt):
    raw = json.dumps({"format": fmt, "query": "SELECT 1"})
    with pytest.raises(NotImplementedError, match="cannot refresh"):
        _definition_from_json(raw, "v")


def test_null_format_does_not_fall_back_to_legacy_reader():
    raw = json.dumps({"format": None, "kind": "select", "source_table": "people"})
    with pytest.raises(NotImplementedError, match="cannot refresh"):
        _definition_from_json(raw, "v")


@pytest.mark.parametrize(
    "payload",
    [
        {"format": 1},
        {"format": 1, "query": None},
        {"format": 1, "query": 123},
        {"format": 2, "query": True},
        {"format": 2, "query": ["SELECT 1"]},
    ],
)
def test_missing_or_non_string_query_rejected_with_value_error(payload):
    with pytest.raises(ValueError, match="missing a string 'query'"):
        _definition_from_json(json.dumps(payload), "v")


@pytest.mark.parametrize(
    "payload, expected",
    [
        (
            {"kind": "select", "source_table": "people", "projections": None},
            "SELECT * FROM people",
        ),
        (
            {"kind": "select", "source_table": "people", "source_namespace": None},
            "SELECT * FROM people",
        ),
        (
            {
                "kind": "namespaced_select",
                "source_table": "123table",
                "source_namespace": None,
                "projections": None,
            },
            "SELECT * FROM `123table`",
        ),
    ],
)
def test_legacy_null_projections_and_source_namespace(payload, expected):
    assert _definition_from_json(json.dumps(payload), "v").query == expected


@pytest.mark.parametrize(
    "payload",
    [
        {"kind": "select"},
        {"kind": "select", "source_table": None},
        {"kind": "select", "source_table": 123},
        {"kind": "select", "source_table": "people", "projections": 123},
        {"kind": "select", "source_table": "people", "projections": ["x"]},
        {
            "kind": "select",
            "source_table": "people",
            "projections": [{"output": 1, "expression": "a"}],
        },
        {"kind": "select", "source_table": "people", "source_namespace": "ns"},
        {"kind": "select", "source_table": "people", "source_namespace": [1]},
        {"kind": "select", "source_table": "people", "filter": 123},
        {"kind": "select", "source_table": "people", "limit": -1},
        {"kind": "select", "source_table": "people", "limit": True},
    ],
)
def test_invalid_legacy_fields_rejected_with_value_error(payload):
    with pytest.raises(ValueError):
        _definition_from_json(json.dumps(payload), "v")
