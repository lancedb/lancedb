# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""A table's cached embedding functions must follow later trust approvals."""

import json
from typing import Optional

import lancedb
import pyarrow as pa
import pytest
from lancedb.embeddings import (
    TextEmbeddingFunction,
    UntrustedEmbeddingConfigError,
    get_registry,
)


def test_blocked_column_does_not_rebuild_approved_function(tmp_path, monkeypatch):
    registry = get_registry()
    monkeypatch.setattr(registry, "_functions", dict(registry._functions))
    monkeypatch.setattr(registry, "_safe_to_restore", set(registry._safe_to_restore))
    monkeypatch.setattr(registry, "_allowed_endpoints", set())
    endpoint = "https://gateway.example.test/v1"
    created = []

    @registry.register("counting-stub", safe_to_restore=True)
    class CountingStub(TextEmbeddingFunction):
        url: Optional[str] = None

        def model_post_init(self, context):
            created.append(self.url)

        def ndims(self):
            return 2

        def endpoints(self):
            return [self.url] if self.url else []

        def generate_embeddings(self, texts):
            return [[1.0, 2.0] for _ in texts]

    columns = {"approved": {}, "blocked": {"url": endpoint}}
    entries = [
        {
            "name": "counting-stub",
            "model": model,
            "source_column": "text",
            "vector_column": column,
        }
        for column, model in columns.items()
    ]
    vector = pa.list_(pa.float32(), 2)
    schema = pa.schema(
        [pa.field("text", pa.string())] + [pa.field(c, vector) for c in columns],
        metadata={b"embedding_functions": json.dumps(entries).encode()},
    )
    tbl = lancedb.connect(tmp_path).create_table("t", schema=schema)
    tbl.add([{"text": "hi", "approved": [1.0, 2.0], "blocked": [1.0, 2.0]}])

    def search(column):
        return tbl.search("hi", vector_column_name=column).limit(1).to_list()

    search("approved")
    search("approved")
    assert created == [None]
    with pytest.raises(UntrustedEmbeddingConfigError, match="allow_endpoint"):
        search("blocked")

    registry.allow_endpoint(endpoint)

    assert search("blocked")[0]["text"] == "hi"
    search("blocked")
    search("approved")
    assert created == [None, endpoint]
