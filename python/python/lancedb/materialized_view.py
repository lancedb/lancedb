# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Materialized views: tables defined by a query over a source table and
maintained by refresh. See ``DBConnection.create_materialized_view``.

LanceDB Embedded creation and refresh require the ``experimental-functions``
Cargo feature in a source build. Published packages disable it. Opening, reading,
listing and dropping existing views and LanceDB Enterprise operations remain
available.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Dict, List, Optional, Sequence, Tuple, Union

import json
import re
from dataclasses import dataclass

from .background_loop import LOOP
from .job import AsyncJob, Job, _typed_job
from .resources import _resource_options

if TYPE_CHECKING:
    import pyarrow as pa

    from ._lancedb import RefreshMaterializedViewResult
    from .table import AsyncTable, LanceTable

DEFINITION_META_KEY = b"mv.definition"

SelectArg = Union[
    str,
    Sequence[Union[str, Tuple[str, str]]],
    Dict[str, str],
    None,
]


MaterializedViewSource = str


DEFINITION_FORMAT = 2
"""The newest stored layout this version reads: ``{"format": N, "query": "<SQL>"}``,
format 2 being a query with ``GROUP BY``. A ``kind`` key beside it is for
readers older than the format number."""


@dataclass
class MaterializedViewDefinition:
    """The query that defines a materialized view, as stored::

        SELECT columns
        FROM [ns.]table [, function(args) AS alias | , UNNEST(column) AS alias]
        [WHERE predicate] [GROUP BY expr, ...] [LIMIT n]

    A Function in ``FROM`` position yields one row per element it returns.
    """

    query: str
    """The defining query, in the canonical spelling the server stores."""


def _definition_from_schema(
    schema: "pa.Schema", name: str
) -> MaterializedViewDefinition:
    metadata = schema.metadata or {}
    raw = metadata.get(DEFINITION_META_KEY)
    if raw is None:
        raise ValueError(f"Table '{name}' is not a materialized view")
    return _definition_from_value(json.loads(raw), name)


def _definition_from_json(raw: str, name: str = "") -> MaterializedViewDefinition:
    """Parse the definition native code hands over, in its stored layout."""
    return _definition_from_value(json.loads(raw), name)


_LEGACY_PLAIN_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$", re.ASCII)

# Keywords reserved by sqlparser/DataFusion as identifiers or aliases so legacy
# definition rendering produces valid Lance SQL matching Rust `ident_sql`.
_LEGACY_RESERVED_KEYWORDS = frozenset(
    {
        "alter",
        "analyze",
        "and",
        "anti",
        "array",
        "as",
        "asof",
        "between",
        "case",
        "cast",
        "cluster",
        "connect",
        "create",
        "cross",
        "delete",
        "distinct",
        "distribute",
        "drop",
        "else",
        "end",
        "except",
        "exclude",
        "exists",
        "explain",
        "false",
        "fetch",
        "for",
        "format",
        "from",
        "full",
        "global",
        "group",
        "having",
        "in",
        "inner",
        "insert",
        "intersect",
        "interval",
        "into",
        "is",
        "join",
        "lateral",
        "left",
        "like",
        "limit",
        "match_condition",
        "match_recognize",
        "minus",
        "natural",
        "not",
        "null",
        "offset",
        "on",
        "open",
        "or",
        "order",
        "outer",
        "output",
        "partition",
        "pivot",
        "prewhere",
        "qualify",
        "returning",
        "right",
        "sample",
        "select",
        "semi",
        "set",
        "settings",
        "sort",
        "start",
        "struct",
        "table",
        "tablesample",
        "then",
        "top",
        "trim",
        "true",
        "union",
        "unpivot",
        "update",
        "using",
        "values",
        "view",
        "where",
        "window",
        "with",
    }
)


def _definition_from_value(value: dict, name: str) -> MaterializedViewDefinition:
    if not isinstance(value, dict):
        raise ValueError(
            f"unreadable materialized view definition for '{name}': expected object"
        )
    fmt = value.get("format")
    if fmt is not None:
        if isinstance(fmt, bool) or not isinstance(fmt, int) or fmt < 1:
            raise ValueError(
                f"unreadable materialized view definition for '{name}': "
                f"invalid format tag {fmt!r}"
            )
        # A newer writer's layout is reported, never guessed at.
        if fmt > DEFINITION_FORMAT:
            raise NotImplementedError(
                f"materialized view '{name}' is stored in format {fmt}, which "
                "this version of lancedb cannot refresh"
            )
        query = value.get("query")
        if not isinstance(query, str):
            raise ValueError(
                f"unreadable materialized view definition for '{name}': missing query"
            )
        return MaterializedViewDefinition(query=query)
    # The structured layout written before the format number.
    kind = value.get("kind")
    if not isinstance(kind, str):
        raise ValueError(
            f"unreadable materialized view definition for '{name}': missing format tag"
        )
    if kind not in ("select", "namespaced_select"):
        raise NotImplementedError(
            f"materialized view '{name}' is stored in format kind '{kind}', "
            "which this version of lancedb cannot refresh"
        )
    return MaterializedViewDefinition(query=_legacy_query(value))


def _legacy_ident(name: str) -> str:
    if (
        _LEGACY_PLAIN_IDENT.match(name) is not None
        and name not in _LEGACY_RESERVED_KEYWORDS
    ):
        return name
    return _quote_identifier(name)


def _legacy_query(value: dict) -> str:
    """Render the pre-format structured layout as the query it described."""
    projections = value.get("projections", [])
    if projections:
        items = []
        for p in projections:
            output, expression = p["output"], p["expression"]
            if expression in (output, _quote_identifier(output)):
                items.append(expression)
            else:
                items.append(f"{expression} AS {_legacy_ident(output)}")
        columns = ", ".join(items)
    else:
        columns = "*"
    table = ".".join(
        _legacy_ident(part)
        for part in [*value.get("source_namespace", []), value["source_table"]]
    )
    query = f"SELECT {columns} FROM {table}"
    if value.get("filter") is not None:
        query += f" WHERE {value['filter']}"
    if value.get("limit") is not None:
        query += f" LIMIT {value['limit']}"
    return query


def _quote_identifier(name: str) -> str:
    """Quote a column name as a Lance SQL identifier (backticks)."""
    escaped = name.replace("`", "``")
    return f"`{escaped}`"


def _validate_create_materialized_view(source, query, select, where, limit):
    if query is not None:
        if any(value is not None for value in (source, select, where, limit)):
            raise ValueError(
                "query cannot be combined with source, select, where or limit"
            )
    elif source is None:
        raise ValueError("either source or query must be provided")


def normalize_select(select: SelectArg) -> Optional[List[Tuple[str, str]]]:
    """``select`` items may be a column name, an ``(alias, expression)`` pair,
    or a dict of the same. A bare name projects itself and is quoted, so any
    valid column name works; dict and pair entries are kept verbatim because
    their right side is an expression.

    A lone string is one column, not a sequence of its characters."""
    if select is None:
        return None
    if isinstance(select, str):
        select = [select]
    if isinstance(select, dict):
        return list(select.items())
    normalized = []
    for item in select:
        if isinstance(item, str):
            normalized.append((item, _quote_identifier(item)))
        else:
            alias, expression = item
            normalized.append((alias, expression))
    return normalized


def _refresh_execution_options(
    total_cpu_millis, total_memory_bytes, total_gpu_count, gpu_class, gpu_count=None
):
    values = _resource_options(
        total_cpu_millis,
        total_memory_bytes,
        total_gpu_count,
        gpu_class=gpu_class,
        gpu_count=gpu_count,
    )
    return {name: value for name, value in values.items() if value is not None}


class AsyncMaterializedView:
    """A handle on a materialized view: its table plus its definition.

    Obtained from ``AsyncConnection.create_materialized_view`` or
    ``AsyncConnection.open_materialized_view``.
    """

    def __init__(self, table: "AsyncTable"):
        self._table = table

    def __repr__(self) -> str:
        return f"AsyncMaterializedView(name={self.name!r})"

    @property
    def name(self) -> str:
        return self._table.name

    @property
    def table(self) -> "AsyncTable":
        """The view, as the table it is. Queries, indexes and search all
        apply; writes are not blocked, but a rebuild replaces them."""
        return self._table

    async def definition(self) -> MaterializedViewDefinition:
        """The query that defines the view."""
        raw = await self._table._inner.materialized_view_definition()
        return _definition_from_json(raw)

    async def refresh(
        self,
        *,
        full: bool = False,
        source_version: Optional[int] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> "RefreshMaterializedViewResult":
        """Recompute the view from its source.

        In LanceDB Enterprise, ``full=True`` forces a rebuild; otherwise the
        server chooses the refresh mode. LanceDB Embedded views always rebuild,
        and ``source_version`` selects a source version instead of the latest.
        LanceDB Enterprise SQL refreshes do not support source-version pinning.

        ``total_cpu_millis`` (1000 = one core), ``total_memory_bytes``, and
        ``total_gpu_count`` cap aggregate resources for this execution,
        including its Function processes. Each resource may be overridden
        independently. Unset values inherit the view defaults, then the sum
        across distinct pinned Functions, then deployment defaults. GPU count
        may be zero for CPU-only views.
        ``gpu_class`` selects an operator-defined GPU class for this execution
        only. Omitted options preserve defaults.
        These options require an Enterprise backend that enforces isolation;
        Embedded refreshes reject them. Other servers may reject the new options.

        LanceDB Enterprise results leave ``mode``, ``rows_written``, and
        ``source_version`` as ``None`` because the SQL job adapter does not expose
        these metrics.
        """
        return await self._table._inner.refresh_materialized_view(
            source_version=source_version,
            full=full,
            **_refresh_execution_options(
                total_cpu_millis,
                total_memory_bytes,
                total_gpu_count,
                gpu_class,
                gpu_count=gpu_count,
            ),
        )

    async def refresh_async(
        self,
        *,
        full: bool = False,
        source_version: Optional[int] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> "AsyncJob[RefreshMaterializedViewResult]":
        """Submit a refresh and return its job without waiting.

        The job may already be complete in LanceDB Embedded. In LanceDB
        Distributed, refreshes are submitted through the SQL service and the
        returned ``id`` is the registry job ID, usable with ``open_job`` for
        progress, events, and cancellation while the refresh runs. Options and
        result metrics follow
        [refresh][lancedb.materialized_view.AsyncMaterializedView.refresh].

        Servers without early registry-handle support return a connection-scoped
        query job instead. Its ID cannot be reopened with ``open_job``.
        """
        from ._lancedb import RefreshMaterializedViewResult

        return _typed_job(
            await self._table._inner.refresh_materialized_view_async(
                source_version=source_version,
                full=full,
                **_refresh_execution_options(
                    total_cpu_millis,
                    total_memory_bytes,
                    total_gpu_count,
                    gpu_class,
                    gpu_count=gpu_count,
                ),
            ),
            RefreshMaterializedViewResult.from_json,
        )


class MaterializedView:
    """Synchronous variant of
    [AsyncMaterializedView][lancedb.materialized_view.AsyncMaterializedView]."""

    def __init__(self, table: "LanceTable"):
        self._table = table
        self._async = AsyncMaterializedView(table._table)

    def __repr__(self) -> str:
        return f"MaterializedView(name={self.name!r})"

    @property
    def name(self) -> str:
        return self._table.name

    @property
    def table(self) -> "LanceTable":
        """The view, as the table it is."""
        return self._table

    @property
    def definition(self) -> MaterializedViewDefinition:
        """The query that defines the view."""
        return LOOP.run(self._async.definition())

    def refresh(
        self,
        *,
        full: bool = False,
        source_version: Optional[int] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> "RefreshMaterializedViewResult":
        """Recompute the view from its source. See
        [AsyncMaterializedView.refresh][lancedb.materialized_view.AsyncMaterializedView.refresh]."""
        return LOOP.run(
            self._async.refresh(
                full=full,
                source_version=source_version,
                **_refresh_execution_options(
                    total_cpu_millis,
                    total_memory_bytes,
                    total_gpu_count,
                    gpu_class,
                    gpu_count=gpu_count,
                ),
            )
        )

    def refresh_async(
        self,
        *,
        full: bool = False,
        source_version: Optional[int] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
    ) -> "Job[RefreshMaterializedViewResult]":
        """Submit a refresh and return its job without waiting.

        See
        [AsyncMaterializedView.refresh_async][lancedb.materialized_view.AsyncMaterializedView.refresh_async].
        """
        return Job(
            LOOP.run(
                self._async.refresh_async(
                    full=full,
                    source_version=source_version,
                    **_refresh_execution_options(
                        total_cpu_millis,
                        total_memory_bytes,
                        total_gpu_count,
                        gpu_class,
                        gpu_count=gpu_count,
                    ),
                )
            )
        )
