# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from pathlib import Path
from typing import assert_type

from PIL.Image import Image
from pyarrow import Array, ChunkedArray

import lancedb
from lancedb.query import (
    FullTextQuery,
    LanceEmptyQueryBuilder,
    LanceFtsQueryBuilder,
    LanceHybridQueryBuilder,
    LanceVectorQueryBuilder,
)
from lancedb.remote.table import RemoteTable
from lancedb.table import LanceTable
from lancedb.types import QueryType


def check_public_search_types() -> None:
    table = lancedb.connect("memory://").open_table("table")

    assert_type(table.search(), LanceEmptyQueryBuilder)
    assert_type(table.search(query_type="fts"), LanceEmptyQueryBuilder)
    assert_type(table.search(query_type="hybrid"), LanceHybridQueryBuilder)
    assert_type(table.search([1.0, 2.0]), LanceVectorQueryBuilder)
    assert_type(table.search((1.0, 2.0)), LanceVectorQueryBuilder)
    assert_type(table.search("query"), LanceFtsQueryBuilder | LanceVectorQueryBuilder)
    assert_type(table.search("query", query_type="vector"), LanceVectorQueryBuilder)
    assert_type(table.search("query", None, "vector"), LanceVectorQueryBuilder)
    assert_type(table.search("query", query_type="hybrid"), LanceHybridQueryBuilder)
    assert_type(table.search("query", None, "hybrid"), LanceHybridQueryBuilder)
    assert_type(
        table.search("query", None, "fts", None, ["text"], False, operator="AND"),
        LanceFtsQueryBuilder,
    )
    assert_type(
        table.search(query="query", query_type="fts", fast_search=False, operator="OR"),
        LanceFtsQueryBuilder,
    )


def check_search_input_types(
    image: Image, path: Path, array: Array, chunked_array: ChunkedArray
) -> None:
    table = lancedb.connect("memory://").open_table("table")

    assert_type(table.search(image), LanceVectorQueryBuilder)
    assert_type(table.search(path, query_type="vector"), LanceVectorQueryBuilder)
    assert_type(table.search(array), LanceVectorQueryBuilder)
    assert_type(table.search(chunked_array), LanceVectorQueryBuilder)


def check_nullable_search_types(
    text: str | None,
    structured: FullTextQuery | None,
    vector: list[float] | None,
) -> None:
    table = lancedb.connect("memory://").create_table("table", [{"text": "query"}])

    assert_type(
        table.search(text),
        LanceEmptyQueryBuilder | LanceFtsQueryBuilder | LanceVectorQueryBuilder,
    )
    assert_type(
        table.search(text, query_type="auto"),
        LanceEmptyQueryBuilder | LanceFtsQueryBuilder | LanceVectorQueryBuilder,
    )
    assert_type(
        table.search(text, query_type="vector"),
        LanceEmptyQueryBuilder | LanceVectorQueryBuilder,
    )
    assert_type(
        table.search(text, None, "fts"),
        LanceEmptyQueryBuilder | LanceFtsQueryBuilder,
    )
    assert_type(
        table.search(structured, query_type="auto"),
        LanceEmptyQueryBuilder | LanceFtsQueryBuilder,
    )
    assert_type(
        table.search(structured, query_type="hybrid"),
        LanceFtsQueryBuilder | LanceHybridQueryBuilder,
    )
    assert_type(
        table.search(vector, query_type="vector"),
        LanceEmptyQueryBuilder | LanceVectorQueryBuilder,
    )


def check_structured_search_types(query: FullTextQuery, mode: QueryType) -> None:
    table = lancedb.connect("memory://").open_table("table")

    assert_type(table.search(query), LanceFtsQueryBuilder)
    assert_type(table.search(query, query_type="auto"), LanceFtsQueryBuilder)
    assert_type(table.search(query, query_type="vector"), LanceFtsQueryBuilder)
    assert_type(table.search(query, query_type="fts"), LanceFtsQueryBuilder)
    assert_type(table.search(query, query_type="hybrid"), LanceFtsQueryBuilder)
    assert_type(table.search(query, query_type=mode), LanceFtsQueryBuilder)
    assert_type(
        table.search("query", query_type=mode),
        LanceFtsQueryBuilder | LanceHybridQueryBuilder | LanceVectorQueryBuilder,
    )
    assert_type(
        table.search([1.0, 2.0], query_type=mode),
        LanceHybridQueryBuilder | LanceVectorQueryBuilder,
    )
    assert_type(
        table.search(query_type=mode), LanceEmptyQueryBuilder | LanceHybridQueryBuilder
    )


def check_concrete_search_types(
    lance_table: LanceTable,
    remote_table: RemoteTable,
    query: FullTextQuery,
    nullable_text: str | None,
) -> None:
    assert_type(lance_table.search(query, query_type="hybrid"), LanceFtsQueryBuilder)
    assert_type(
        lance_table.search("query", query_type="vector"), LanceVectorQueryBuilder
    )
    assert_type(remote_table.search(query, query_type="hybrid"), LanceFtsQueryBuilder)
    assert_type(remote_table.search(), LanceEmptyQueryBuilder)
    assert_type(
        remote_table.search(nullable_text, None, "vector", None, None, False),
        LanceEmptyQueryBuilder | LanceVectorQueryBuilder,
    )
    assert_type(
        remote_table.search("query", query_type="fts", operator="AND"),
        LanceFtsQueryBuilder,
    )
