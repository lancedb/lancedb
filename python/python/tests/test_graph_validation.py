# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from unittest.mock import Mock

import pytest

from lancedb.graph import (
    AsyncPropertyGraph,
    EdgeTable,
    Endpoint,
    NodeTable,
    PropertyGraphDescription,
    _definition_json,
    _description_from_json,
    _endpoint_to_json,
)


@pytest.mark.parametrize("path", ["ns", b"ns", 0, ["ns", 1]])
def test_namespace_path_rejects_invalid_input(path):
    with pytest.raises(TypeError, match="namespace_path"):
        AsyncPropertyGraph(Mock(), "g", path)


@pytest.mark.parametrize(
    ("path", "expected"),
    [(None, []), (("ns", "sub"), ["ns", "sub"]), (["ns"], ["ns"])],
)
def test_namespace_path_accepts_valid_input(path, expected):
    assert AsyncPropertyGraph(Mock(), "g", path).namespace_path == expected


@pytest.mark.parametrize(
    ("references", "error"),
    [
        ("ab", TypeError),
        (b"ab", TypeError),
        (None, TypeError),
        (("nodes", 1), TypeError),
        (("nodes",), ValueError),
        (("nodes", "id", "extra"), ValueError),
    ],
)
def test_endpoint_rejects_invalid_references(references, error):
    with pytest.raises(error, match=r"Endpoint\.references"):
        _endpoint_to_json(Endpoint("src", references))


def test_graph_definition_round_trip():
    nodes = [NodeTable("people", "id", "Person")]
    edges = [
        EdgeTable(
            "follows",
            "Follows",
            Endpoint("src", ("people", "id")),
            Endpoint("dst", ("people", "id")),
        )
    ]
    definition = json.loads(_definition_json(nodes, edges))
    assert definition["edges"][0]["source"] == {
        "column": "src",
        "references": {"table": "people", "column": "id"},
    }
    text = json.dumps({"name": "g", "namespace": ["ns"], **definition})
    assert _description_from_json(text) == PropertyGraphDescription(
        "g", ["ns"], nodes, edges
    )
