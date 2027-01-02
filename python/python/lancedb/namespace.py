# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""
LanceDB Namespace integration module.

This module provides integration with lance_namespace for managing tables
through a namespace abstraction.
"""

from __future__ import annotations

import asyncio
import json
import operator
import sys
import warnings
from typing import Any, Dict, Iterable, List, Optional, Union
from uuid import UUID

if sys.version_info >= (3, 12):
    from typing import override
else:
    from overrides import override

from lancedb.query import Query

from datetime import timedelta
import pyarrow as pa

from lance_namespace_urllib3_client.models.json_arrow_data_type import JsonArrowDataType
from lance_namespace_urllib3_client.models.json_arrow_field import JsonArrowField
from lance_namespace_urllib3_client.models.json_arrow_schema import JsonArrowSchema
from lance_namespace_urllib3_client.models.query_table_request import QueryTableRequest
from lance_namespace_urllib3_client.models.query_table_request_columns import (
    QueryTableRequestColumns,
)
from lance_namespace_urllib3_client.models.query_table_request_full_text_query import (
    QueryTableRequestFullTextQuery,
)
from lance_namespace_urllib3_client.models.query_table_request_vector import (
    QueryTableRequestVector,
)
from lance_namespace_urllib3_client.models.string_fts_query import StringFtsQuery
from lance_namespace_urllib3_client.models.structured_fts_query import (
    StructuredFtsQuery,
)
from lance_namespace.errors import (
    ErrorCode as _NamespaceErrorCode,
    LanceNamespaceError,
    NamespaceNotEmptyError,
    NamespaceNotFoundError,
    TableNotFoundError,
    UnsupportedOperationError,
)
from lancedb._lancedb import (
    connect_namespace as _connect_namespace,
    connect_namespace_client as _connect_namespace_client,
)
from lancedb.background_loop import LOOP
from lancedb.arrow import AsyncRecordBatchReader
from lancedb.db import AsyncConnection, DBConnection
from lancedb.job import AsyncJob, Job
from lancedb.listing import (
    AsyncListing,
    AsyncNamespaceListing,
    AsyncTableListing,
    Listing,
    NamespaceListing,
    TableListing,
)
from lancedb.sql import AsyncQuery as AsyncSqlQuery
from lancedb.sql import QueryDescription, QueryParameters
from lance_namespace import (
    LanceNamespace,
    connect as namespace_connect,
    CreateNamespaceResponse,
    DescribeNamespaceResponse,
    DropNamespaceResponse,
    NamespaceExistsRequest,
    TableExistsRequest,
)
from lancedb.materialized_view import (
    AsyncMaterializedView,
    MaterializedView,
    MaterializedViewSource,
    SelectArg,
)
from lancedb.table import AsyncTable, LanceTable, Table
from lancedb.query import (
    FullTextQuery,
    MatchQuery,
    MultiMatchQuery,
    PhraseQuery,
    _is_single_quoted_phrase,
    _unsupported_namespace_fts_feature,
)
from lancedb.util import validate_table_name
from lancedb.common import DATA
from lancedb.pydantic import LanceModel
from lancedb.embeddings import EmbeddingFunctionConfig
from ._lancedb import Session


_MAX_QUERY_K = 2**31 - 1


def _create_table_storage_options(
    storage_options: Optional[Dict[str, str]],
    data_storage_version: Optional[str],
    enable_v2_manifest_paths: Optional[bool],
) -> Optional[Dict[str, str]]:
    if data_storage_version is None and enable_v2_manifest_paths is None:
        return storage_options
    options = dict(storage_options or {})
    for name, value in (
        ("data_storage_version", data_storage_version),
        ("enable_v2_manifest_paths", enable_v2_manifest_paths),
    ):
        if value is not None:
            warnings.warn(
                f"setting {name} directly on create_table is deprecated. "
                "Use storage_options instead.",
                DeprecationWarning,
                stacklevel=3,
            )
            options[f"new_table_{name}"] = (
                str(value).lower() if isinstance(value, bool) else value
            )
    return options


def _bind_structured_fts_payload_columns(
    payload: Dict[str, Any], columns: List[str]
) -> Dict[str, Any]:
    if not columns:
        return payload
    if "match" in payload:
        match_q = dict(payload["match"])
        existing = match_q.get("column")
        if existing is not None:
            if len(columns) != 1 or columns[0] != existing:
                raise ValueError(
                    f"Conflicting columns {columns!r} for MatchQuery "
                    f"with explicit column {existing!r}."
                )
            return payload
        if len(columns) == 1:
            match_q["column"] = columns[0]
            return {"match": match_q}
        return {
            "multi_match": {
                "match_queries": [{**match_q, "column": col} for col in columns]
            }
        }
    if "phrase" in payload:
        phrase_q = dict(payload["phrase"])
        existing = phrase_q.get("column")
        if existing is not None:
            if len(columns) != 1 or columns[0] != existing:
                raise ValueError(
                    f"Conflicting columns {columns!r} for PhraseQuery "
                    f"with explicit column {existing!r}."
                )
            return payload
        if len(columns) > 1:
            raise ValueError("Phrase queries cannot be used with multiple columns.")
        phrase_q["column"] = columns[0]
        return {"phrase": phrase_q}
    if "boost" in payload:
        boost_q = dict(payload["boost"])
        boost_q["positive"] = _bind_structured_fts_payload_columns(
            boost_q["positive"], columns
        )
        boost_q["negative"] = _bind_structured_fts_payload_columns(
            boost_q["negative"], columns
        )
        return {"boost": boost_q}
    if "boolean" in payload:
        bool_q = dict(payload["boolean"])
        for clause_key in ("must", "should", "must_not"):
            if clause_key in bool_q:
                bool_q[clause_key] = [
                    _bind_structured_fts_payload_columns(sub, columns)
                    for sub in bool_q[clause_key]
                ]
        return {"boolean": bool_q}
    if "multi_match" in payload:
        match_queries = payload["multi_match"].get("match_queries", [])
        existing_cols = [
            q["column"] for q in match_queries if q.get("column") is not None
        ]
        if len(existing_cols) != len(match_queries) or existing_cols != columns:
            raise ValueError(
                f"Conflicting columns {columns!r} for MultiMatchQuery "
                f"with explicit columns {existing_cols!r}."
            )
        return payload
    return payload


def _query_to_namespace_request(
    table_id: List[str],
    query: "Query",
    *,
    branch: Optional[str] = None,
    version: Optional[int] = None,
) -> QueryTableRequest:
    """
    Convert a LanceDB Query object to a QueryTableRequest for server-side query.

    Parameters
    ----------
    table_id : List[str]
        The table identifier (namespace path + table name)
    query : Query
        The LanceDB Query object to convert
    branch : str, optional
        The branch the querying table handle is scoped to. ``None`` selects
        the main branch server-side.
    version : int, optional
        An explicitly pinned table version (from ``checkout``). ``None``
        leaves the version unset so the server reads the branch's latest.

    Returns
    -------
    QueryTableRequest
        The namespace QueryTableRequest
    """
    from lancedb.expr import Expr
    from lancedb.query import Query, _filter_to_sql

    if not isinstance(query, Query):
        raise TypeError(f"Expected Query, got {type(query)}")
    if query.search_effort is not None:
        raise ValueError(
            "namespace QueryTable does not support search_effort; "
            "execute the query locally"
        )
    if query.query_parallelism is not None:
        raise ValueError(
            "namespace QueryTable does not support query_parallelism; "
            "execute the query locally"
        )

    vector_request = None
    if query.vector is not None:
        if isinstance(query.vector, pa.Array):
            vector_list = query.vector.to_pylist()
        elif (
            isinstance(query.vector, list)
            and query.vector
            and isinstance(query.vector[0], pa.Array)
        ):
            vector_list = [v.to_pylist() for v in query.vector]
        else:
            vector_list = query.vector

        if (
            isinstance(vector_list, list)
            and vector_list
            and isinstance(vector_list[0], list)
        ):
            vector_request = QueryTableRequestVector(multi_vector=vector_list)
        else:
            vector_request = QueryTableRequestVector(single_vector=vector_list)

    columns_request = None
    if query.columns is not None:
        if isinstance(query.columns, dict):
            column_aliases = {
                name: expr.to_sql() if isinstance(expr, Expr) else expr
                for name, expr in query.columns.items()
            }
            columns_request = QueryTableRequestColumns(column_aliases=column_aliases)
        elif (
            isinstance(query.columns, list)
            and query.columns
            and all(isinstance(col, tuple) and len(col) == 2 for col in query.columns)
        ):
            column_aliases = {
                name: expr.to_sql() if isinstance(expr, Expr) else expr
                for name, expr in query.columns
            }
            columns_request = QueryTableRequestColumns(column_aliases=column_aliases)
        else:
            columns_request = QueryTableRequestColumns(column_names=query.columns)

    full_text_query_request = None
    if query.full_text_query is not None:
        fts_query = query.full_text_query
        if isinstance(fts_query, str):
            full_text_query_request = QueryTableRequestFullTextQuery(
                string_query=StringFtsQuery(query=fts_query)
            )
        elif isinstance(getattr(fts_query, "query", None), FullTextQuery):
            unsupported = _unsupported_namespace_fts_feature(fts_query.query)
            if unsupported is not None:
                raise ValueError(
                    f"namespace QueryTable does not support {unsupported}; "
                    "execute the query locally"
                )
            payload = json.loads(fts_query.query.to_json())
            columns = getattr(fts_query, "columns", None) or []
            if columns:
                payload = _bind_structured_fts_payload_columns(payload, list(columns))
            full_text_query_request = QueryTableRequestFullTextQuery(
                structured_query=StructuredFtsQuery.from_dict({"query": payload})
            )
        elif fts_query.operator is not None or _is_single_quoted_phrase(
            fts_query.query
        ):
            columns = fts_query.columns or []
            text = fts_query.query
            if _is_single_quoted_phrase(text):
                if len(columns) > 1:
                    raise ValueError(
                        "Phrase queries cannot be used with multiple columns."
                    )
                structured = PhraseQuery(text[1:-1], columns[0] if columns else None)
            elif len(columns) > 1:
                structured = MultiMatchQuery(text, columns, operator=fts_query.operator)
            else:
                structured = MatchQuery(
                    text, columns[0] if columns else None, operator=fts_query.operator
                )
            full_text_query_request = QueryTableRequestFullTextQuery(
                structured_query=StructuredFtsQuery.from_dict(
                    {"query": json.loads(structured.to_json())}
                )
            )
        elif hasattr(fts_query, "query"):
            full_text_query_request = QueryTableRequestFullTextQuery(
                string_query=StringFtsQuery(
                    query=fts_query.query,
                    columns=fts_query.columns
                    if hasattr(fts_query, "columns")
                    else None,
                )
            )

    # A namespace may filter after the search if this is missing, but the default
    # here is to filter before it.
    prefilter = None
    if query.filter is not None or query.postfilter is not None:
        prefilter = not query.postfilter

    if query.limit is not None:
        k = query.limit
    elif query.vector is None and query.full_text_query is None:
        # limit k to max i32 value to avoid client overflows
        k = _MAX_QUERY_K
    else:
        k = 10

    # Build request kwargs, only including non-None values for optional fields
    # that Pydantic doesn't accept as None
    kwargs: dict = {
        "id": table_id,
        "k": k,
        # vector is required in the model but can be empty for non-vector queries
        "vector": vector_request
        if vector_request is not None
        else QueryTableRequestVector(),
    }
    if query.vector_column is not None:
        kwargs["vector_column"] = query.vector_column
    if query.filter is not None:
        kwargs["filter"] = _filter_to_sql(query.filter)
    if prefilter is not None:
        kwargs["prefilter"] = prefilter
    if full_text_query_request is not None:
        kwargs["full_text_query"] = full_text_query_request
    if columns_request is not None:
        kwargs["columns"] = columns_request
    if query.offset is not None:
        kwargs["offset"] = query.offset
    if query.with_row_id is not None:
        kwargs["with_row_id"] = query.with_row_id
    if query.ef is not None:
        kwargs["ef"] = query.ef
    if query.nprobes is not None:
        kwargs["nprobes"] = query.nprobes
    if query.minimum_nprobes is not None:
        kwargs["minimum_nprobes"] = query.minimum_nprobes
    if query.maximum_nprobes is not None:
        kwargs["maximum_nprobes"] = query.maximum_nprobes
    if query.refine_factor is not None:
        kwargs["refine_factor"] = query.refine_factor
    if query.lower_bound is not None:
        kwargs["lower_bound"] = query.lower_bound
    if query.upper_bound is not None:
        kwargs["upper_bound"] = query.upper_bound
    if query.bypass_vector_index is not None:
        kwargs["bypass_vector_index"] = query.bypass_vector_index
    if query.fast_search is not None:
        kwargs["fast_search"] = query.fast_search
    if query.distance_type is not None:
        kwargs["distance_type"] = query.distance_type
    # Carry the handle's snapshot selectors so the server reads the branch
    # and pinned version the caller selected. Live reads leave both unset:
    # branch=None selects main, version=None reads the branch's latest.
    if branch is not None:
        kwargs["branch"] = branch
    if version is not None:
        kwargs["version"] = version

    if kwargs.get("maximum_nprobes") == 0:
        # The generated 0.13 model rejects LanceDB's unbounded sentinel;
        # model_copy preserves direct wire pass-through to the Lance receiver.
        maximum_nprobes = kwargs.pop("maximum_nprobes")
        return QueryTableRequest(**kwargs).model_copy(
            update={"maximum_nprobes": maximum_nprobes}
        )
    return QueryTableRequest(**kwargs)


def _restore_projection_order(
    reader: pa.RecordBatchReader, columns: Any
) -> pa.RecordBatchReader:
    """Put renamed columns in the order the query has them.

    The request holds them in a map, so the server may return any order. Columns that
    the server adds, such as `_distance`, come last.
    """
    if isinstance(columns, list) and all(isinstance(c, tuple) for c in columns):
        columns = dict(columns)
    if not isinstance(columns, dict):
        return reader
    ranks = {name: rank for rank, name in enumerate(columns)}
    names = reader.schema.names
    order = sorted(range(len(names)), key=lambda i: ranks.get(names[i], len(ranks)))
    if order == list(range(len(names))):
        return reader
    schema = pa.schema(
        [reader.schema.field(i) for i in order], metadata=reader.schema.metadata
    )
    batches = (
        pa.RecordBatch.from_arrays([batch.column(i) for i in order], schema=schema)
        for batch in reader
    )
    return pa.RecordBatchReader.from_batches(schema, batches)


def _execute_server_side_query(
    namespace_client: LanceNamespace,
    table_id: List[str],
    query: "Query",
    *,
    branch: Optional[str] = None,
    version: Optional[int] = None,
) -> pa.RecordBatchReader:
    """
    Execute a query on the namespace server and return results as RecordBatchReader.

    Parameters
    ----------
    namespace_client : LanceNamespace
        The namespace client to use
    table_id : List[str]
        The table identifier (namespace path + table name)
    query : Query
        The LanceDB Query object
    branch : str, optional
        The branch the querying table handle is scoped to
    version : int, optional
        An explicitly pinned table version; unset for live reads

    Returns
    -------
    pa.RecordBatchReader
        The query results as a RecordBatchReader

    Raises
    ------
    Exception
        Errors from the namespace client (including authorization denials)
        propagate to the caller; there is no Embedded fallback.
    """
    request = _query_to_namespace_request(
        table_id, query, branch=branch, version=version
    )
    response = namespace_client.query_table(request)
    # ``QueryTableResponse`` holds the bytes in its ``data`` field.
    reader = _arrow_ipc_to_record_batch_reader(getattr(response, "data", response))
    return _restore_projection_order(reader, query.columns)


def _coerce_count_int(value: Any) -> int:
    np = sys.modules.get("numpy")
    if isinstance(value, bool) or (np is not None and isinstance(value, np.bool_)):
        raise TypeError(f"count_table_rows returned a boolean, not a count: {value!r}")
    return operator.index(value)


def _normalize_count_table_rows_response(response: Any) -> int:
    """Return the integer count from a ``count_table_rows`` response.

    The ``lance-namespace`` contract returns a
    ``CountTableRowsResponse`` carrying the count in its ``count``
    field, while some REST transports surface the bare number. Accept
    the response model, a mapping with a ``count`` entry, a model
    whose ``model_dump()`` carries ``count``, and a bare integer, so
    both shapes count identically. Anything else is a malformed
    response and raises ``TypeError`` instead of silently counting.
    """
    if isinstance(response, bool):
        raise TypeError(
            f"count_table_rows returned a boolean, not a count: {response!r}"
        )
    if isinstance(response, int):
        return int(response)
    count = getattr(response, "count", None)
    if count is not None and not callable(count):
        return _coerce_count_int(count)
    if isinstance(response, dict) and response.get("count") is not None:
        return _coerce_count_int(response["count"])
    model_dump = getattr(response, "model_dump", None)
    if callable(model_dump):
        dumped = model_dump()
        if isinstance(dumped, dict) and dumped.get("count") is not None:
            return _coerce_count_int(dumped["count"])
    # Integral scalars (for example numpy integers) convert directly;
    # everything else is malformed and must not fall back silently.
    return _coerce_count_int(response)


def _is_unsupported_count_error(exc: BaseException) -> bool:
    """Whether ``exc`` explicitly reports ``count_table_rows`` unsupported.

    The ``LanceNamespace`` base class raises
    ``UnsupportedOperationError("Not supported: count_table_rows")``
    (error code ``UNSUPPORTED``) for clients that only implement
    QueryTable. Only that explicit unsupported signal is eligible for
    the QueryTable count fallback; authorization failures
    (``PermissionDeniedError``, ``UnauthenticatedError``) and every
    other error propagate.
    """
    if isinstance(exc, UnsupportedOperationError):
        return True
    if isinstance(exc, LanceNamespaceError):
        return exc.code == _NamespaceErrorCode.UNSUPPORTED
    return False


def _count_via_namespace(
    namespace_client: LanceNamespace,
    table_id: List[str],
    filter_sql: Optional[str],
    *,
    branch: Optional[str] = None,
    version: Optional[int] = None,
    bounded_column: Optional[str] = None,
) -> int:
    """Count rows on the namespace server without transferring payloads.

    Uses the scalar ``count_table_rows`` operation with the handle's
    branch/pinned-version selectors and the filter as its predicate,
    so the response is O(1) and the server authorizes the count on
    the selected snapshot. The response is normalized with
    ``_normalize_count_table_rows_response`` so the
    ``CountTableRowsResponse`` model and bare-number REST responses
    both count. Clients that do not implement the operation —
    including QueryTable-only clients whose inherited
    ``count_table_rows`` raises ``UnsupportedOperationError`` — fall
    back to a QueryTable count projecting only the narrowest bounded
    scalar column, whose response does not scale with payload width.
    When the executed snapshot's schema has no bounded column (for
    example only a binary payload or an embedding vector), the
    fallback projects the ``_rowid`` system column instead, whose
    fixed width is independent of user column types. Authorization
    and other errors propagate.
    """
    from lance_namespace_urllib3_client.models.count_table_rows_request import (
        CountTableRowsRequest,
    )

    kwargs: dict = {"id": table_id}
    if branch is not None:
        kwargs["branch"] = branch
    if version is not None:
        kwargs["version"] = version
    if filter_sql is not None:
        kwargs["predicate"] = filter_sql
    # A missing method permits fallback. AttributeError inside a client
    # implementation is a request failure and must reach the caller.
    count_table_rows = getattr(namespace_client, "count_table_rows", None)
    if count_table_rows is not None:
        try:
            response = count_table_rows(CountTableRowsRequest(**kwargs))
        except NotImplementedError:
            pass
        except Exception as exc:
            if not _is_unsupported_count_error(exc):
                raise
        else:
            return _normalize_count_table_rows_response(response)
    from lancedb.query import Query

    query = Query(filter=filter_sql) if filter_sql is not None else Query()
    # Project the narrowest bounded scalar column of the executed
    # snapshot, or the ``_rowid`` system column when the schema has
    # none: either way the response width is bounded independently
    # of user payload columns.
    query.columns = [bounded_column if bounded_column is not None else "_rowid"]
    reader = _execute_server_side_query(
        namespace_client, table_id, query, branch=branch, version=version
    )
    return sum(batch.num_rows for batch in reader)


def _data_to_arrow_ipc(
    data: Optional["DATA"],
    schema: Optional[Union[pa.Schema, LanceModel]],
    embedding_functions: Optional[List[EmbeddingFunctionConfig]] = None,
    on_bad_vectors: str = "error",
    fill_value: float = 0.0,
) -> bytes:
    """
    Convert data to Arrow IPC format (file format) for server-side create_table.

    If data is None but schema is provided, creates an empty IPC stream with
    just the schema in the header (zero batches). This is used to create
    empty tables with just a schema.

    Returns the serialized Arrow IPC bytes.
    """
    from lancedb.embeddings import EmbeddingFunctionRegistry
    from lancedb.table import _sanitize_data

    if isinstance(schema, type) and issubclass(schema, LanceModel):
        schema = schema.to_arrow_schema()

    # Get embedding metadata (same pattern as db.py create_table)
    registry = EmbeddingFunctionRegistry.get_instance()
    if embedding_functions:
        metadata = registry.get_table_metadata(embedding_functions)
    elif schema is not None:
        metadata = schema.metadata
    else:
        metadata = None

    # Handle schema-only table creation (no data)
    if data is None:
        if schema is None:
            raise ValueError(
                "Either data or schema is required for server-side create_table"
            )
        # Create empty IPC stream with just the schema in the header
        if metadata:
            schema = schema.with_metadata(metadata)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, schema) as writer:
            pass  # No batches to write, just schema in header
        return sink.getvalue().to_pybytes()

    reader = _sanitize_data(
        data,
        target_schema=schema,
        metadata=metadata,
        on_bad_vectors=on_bad_vectors,
        fill_value=fill_value,
    )

    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, reader.schema) as writer:
        for batch in reader:
            writer.write_batch(batch)

    return sink.getvalue().to_pybytes()


def _arrow_ipc_to_record_batch_reader(ipc_bytes: bytes) -> pa.RecordBatchReader:
    """
    Convert Arrow IPC bytes to a RecordBatchReader.
    """
    buf = pa.py_buffer(ipc_bytes)
    reader = pa.ipc.open_file(buf)
    batches = [reader.get_batch(i) for i in range(reader.num_record_batches)]
    return pa.RecordBatchReader.from_batches(reader.schema, batches)


def _validate_create_table_mode(mode: Optional[str]) -> str:
    if mode is None:
        return "create"
    if not isinstance(mode, str):
        raise TypeError(f"mode must be a str or None, got {type(mode).__name__}")
    mode_lower = mode.lower()
    if mode_lower not in ("create", "overwrite", "exist_ok"):
        raise ValueError("mode must be 'create', 'overwrite', or 'exist_ok'")
    return mode_lower


def _normalize_create_table_mode(mode: str) -> str:
    """Normalize create table mode string for namespace API."""
    mode_lower = mode.lower()
    if mode_lower == "create":
        return "Create"
    elif mode_lower == "overwrite":
        return "Overwrite"
    else:
        raise ValueError(f"Invalid mode: {mode}. Must be 'create' or 'overwrite'")


def _convert_pyarrow_type_to_json(arrow_type: pa.DataType) -> JsonArrowDataType:
    """Convert PyArrow DataType to JsonArrowDataType."""
    if pa.types.is_null(arrow_type):
        type_name = "null"
    elif pa.types.is_boolean(arrow_type):
        type_name = "bool"
    elif pa.types.is_int8(arrow_type):
        type_name = "int8"
    elif pa.types.is_uint8(arrow_type):
        type_name = "uint8"
    elif pa.types.is_int16(arrow_type):
        type_name = "int16"
    elif pa.types.is_uint16(arrow_type):
        type_name = "uint16"
    elif pa.types.is_int32(arrow_type):
        type_name = "int32"
    elif pa.types.is_uint32(arrow_type):
        type_name = "uint32"
    elif pa.types.is_int64(arrow_type):
        type_name = "int64"
    elif pa.types.is_uint64(arrow_type):
        type_name = "uint64"
    elif pa.types.is_float32(arrow_type):
        type_name = "float32"
    elif pa.types.is_float64(arrow_type):
        type_name = "float64"
    elif pa.types.is_string(arrow_type):
        type_name = "utf8"
    elif pa.types.is_binary(arrow_type):
        type_name = "binary"
    elif pa.types.is_list(arrow_type):
        # For list types, we need more complex handling
        type_name = "list"
    elif pa.types.is_fixed_size_list(arrow_type):
        type_name = "fixed_size_list"
    else:
        # Default to string representation for unsupported types
        type_name = str(arrow_type)

    return JsonArrowDataType(type=type_name)


def _convert_pyarrow_schema_to_json(schema: pa.Schema) -> JsonArrowSchema:
    """Convert PyArrow Schema to JsonArrowSchema."""
    fields = []
    for field in schema:
        json_field = JsonArrowField(
            name=field.name,
            type=_convert_pyarrow_type_to_json(field.type),
            nullable=field.nullable,
            metadata=field.metadata,
        )
        fields.append(json_field)

    # decode binary metadata to strings for JSON
    meta = None
    if schema.metadata:
        meta = {
            k.decode("utf-8"): v.decode("utf-8") for k, v in schema.metadata.items()
        }

    return JsonArrowSchema(fields=fields, metadata=meta)


def _builds_namespace_natively(
    namespace_client_impl: Optional[str],
    namespace_client_properties: Optional[Dict[str, str]],
) -> bool:
    """Whether ``connect_namespace_client`` builds the namespace client natively
    in Rust (installing the read-freshness context provider) rather than wrapping
    the pre-built Python client.

    Must mirror Rust ``build_namespace_natively`` in ``python/src/connection.rs``.
    """
    return namespace_client_impl == "rest" and bool(namespace_client_properties)


def _supports_native_namespace(namespace_client_impl: str) -> bool:
    return namespace_client_impl in {"dir", "rest"}


def _check_namespace_connection_open(inner: AsyncConnection) -> None:
    # Custom existence checks bypass the Rust connection's closed-state check.
    if not inner.is_open():
        raise RuntimeError("Connection is closed")


class LanceNamespaceDBConnection(DBConnection):
    """
    A LanceDB connection that uses a namespace for table management.

    This connection delegates table URI resolution to a lance_namespace instance,
    while using the standard LanceTable for actual table operations. Insert and
    merge pushdown buffer the entire input in memory. See
    [connect_namespace][lancedb.connect_namespace] for input sizing and commit
    behavior.
    """

    def __init__(
        self,
        namespace_client: Optional[LanceNamespace] = None,
        *,
        read_consistency_interval: Optional[timedelta] = None,
        storage_options: Optional[Dict[str, str]] = None,
        session: Optional[Session] = None,
        namespace_client_pushdown_operations: Optional[List[str]] = None,
        namespace_client_impl: Optional[str] = None,
        namespace_client_properties: Optional[Dict[str, str]] = None,
        _inner: Optional[AsyncConnection] = None,
    ):
        """
        Initialize a namespace-based LanceDB connection.

        Parameters
        ----------
        namespace_client : LanceNamespace
            The namespace client to use for table management
        read_consistency_interval : Optional[timedelta]
            The interval at which to check for updates to the table from other
            processes. If None, then consistency is not checked.
        storage_options : Optional[Dict[str, str]]
            Additional options for the storage backend
        session : Optional[Session]
            A session to use for this connection
        namespace_client_pushdown_operations : Optional[List[str]]
            List of namespace operations to push down to the namespace server.
            Supported values:

            - "QueryTable": Execute queries on the namespace server via
              namespace.query_table() instead of locally. The request
              carries the table handle's branch and any explicitly pinned
              version, so branch and checked-out reads run server-side on
              the selected snapshot. Queries with a
              nonempty ``order_by`` or an explicit ``scan_in_order(True)``
              execute on the client and require access to the table storage.
              Configuring ``"QueryTable"`` also enables
              ``count_table_rows`` calls: ``count_rows()`` uses the
              scalar count operation on the selected snapshot, falling
              back to a bounded QueryTable count projecting only the
              narrowest fixed-width scalar column (at most 32 bytes)
              when the server does not implement the scalar operation,
              so the fallback response does not scale with payload
              width. When the executed snapshot's schema has no
              eligible bounded column (for example only a binary
              payload or an embedding vector), the fallback projects
              the ``_rowid`` system column instead, whose fixed
              width is independent of user column types, so the
              count still succeeds without transferring payloads.
              Authorization failures never fall back: they
              propagate. Hybrid queries pin both legs to one
              captured snapshot so they share it even if the handle
              is checked out between the legs;
              refresh the handle with ``checkout_latest()`` (or pin an
              explicit version with ``checkout(version)``) before
              querying to read a fresher snapshot. ``analyze_plan()``
              is rejected on branch and pinned-version handles with
              QueryTable pushdown, because the protocol has no
              plan-analysis operation and Embedded analysis would
              bypass server authorization; use ``explain_plan()`` to
              inspect the plan without executing the query.
            - "CreateTable": Execute table creation on the namespace server via
              namespace.create_table() instead of using declare_table + local write.

            - "InsertIntoTable": Push down appends and overwrites.
            - "DeleteFromTable": Push down deletes with a SQL predicate.
            - "UpdateTable": Push down updates.
            - "MergeInsertIntoTable": Push down merge inserts.
            - "CreateTableIndex": Push down index creation.

            Pushed-down writes target the table handle's branch. Checked-out versions
            are read-only, and unsupported options are rejected before writing.

            Default is None (no pushdown, all operations run locally).
        namespace_client_impl : Optional[str]
            The namespace implementation name used to create this connection.
            Stored for serialization purposes.
        namespace_client_properties : Optional[Dict[str, str]]
            The namespace properties used to create this connection.
            Stored for serialization purposes.
        """
        self._namespace_client = namespace_client
        self.read_consistency_interval = read_consistency_interval
        self.storage_options = storage_options or {}
        self.session = session
        self._namespace_client_pushdown_operations = set(
            namespace_client_pushdown_operations or []
        )
        self._namespace_client_impl = namespace_client_impl
        self._namespace_client_properties = namespace_client_properties
        # When the namespace connection or client is built natively in Rust, the
        # underlying Rust table performs QueryTable pushdown through the
        # read-freshness context provider, which the pure-Python ``query_table``
        # path bypasses.
        self._route_pushdown_to_rust = _inner is not None or _builds_namespace_natively(
            namespace_client_impl, namespace_client_properties
        )
        if _inner is not None:
            self._inner = _inner
        else:
            if namespace_client is None:
                raise ValueError("namespace_client is required without a native _inner")
            self._inner = AsyncConnection(
                _connect_namespace_client(
                    namespace_client,
                    read_consistency_interval=(
                        read_consistency_interval.total_seconds()
                        if read_consistency_interval is not None
                        else None
                    ),
                    storage_options=self.storage_options or None,
                    session=session,
                    namespace_client_pushdown_operations=(
                        list(self._namespace_client_pushdown_operations)
                    ),
                    namespace_client_impl=namespace_client_impl,
                    namespace_client_properties=namespace_client_properties,
                ),
                session=session,
            )
        self._uri = self._inner.uri

    @override
    def is_open(self) -> bool:
        return self._inner.is_open()

    @override
    def close(self) -> None:
        self._inner.close()

    @override
    def serialize(self) -> str:
        import json

        return json.dumps(
            {
                "connection_type": "namespace",
                "namespace_client_impl": self._namespace_client_impl,
                "namespace_client_properties": self._namespace_client_properties,
                "namespace_client_pushdown_operations": sorted(
                    self._namespace_client_pushdown_operations
                ),
                "storage_options": self.storage_options or None,
                "read_consistency_interval_seconds": (
                    self.read_consistency_interval.total_seconds()
                    if self.read_consistency_interval is not None
                    else None
                ),
            }
        )

    @override
    def table_names(
        self,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> Iterable[str]:
        """
        List table names in the database.

        If limit is None, return all table names; zero returns an empty list.

        .. deprecated::
            Iterate over :meth:`list_tables` to get all names, or use
            :meth:`table_exists` to check for a particular table. The listing's
            ``tables`` attribute contains only one page.
        """
        import warnings

        warnings.warn(
            "table_names() is deprecated, iterate list_tables() for all names "
            "or use table_exists([name]) to check existence",
            DeprecationWarning,
            stacklevel=2,
        )
        if namespace_path is None:
            namespace_path = []
        return LOOP.run(
            self._inner.table_names(
                namespace_path=namespace_path, start_after=page_token, limit=limit
            )
        )

    @override
    def create_table(
        self,
        name: str,
        data: Optional[DATA] = None,
        schema: Optional[Union[pa.Schema, LanceModel]] = None,
        mode: str = "create",
        exist_ok: bool = False,
        on_bad_vectors: str = "error",
        fill_value: float = 0.0,
        embedding_functions: Optional[List[EmbeddingFunctionConfig]] = None,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        data_storage_version: Optional[str] = None,
        enable_v2_manifest_paths: Optional[bool] = None,
        initial_bases: Optional[List[Any]] = None,
        allow_external_blob_outside_bases: bool = False,
    ) -> Table:
        if namespace_path is None:
            namespace_path = []
        mode = _validate_create_table_mode(mode)
        validate_table_name(name)
        storage_options = _create_table_storage_options(
            storage_options, data_storage_version, enable_v2_manifest_paths
        )
        async_table = LOOP.run(
            self._inner.create_table(
                name,
                data,
                schema=schema,
                mode=mode,
                exist_ok=exist_ok,
                on_bad_vectors=on_bad_vectors,
                fill_value=fill_value,
                embedding_functions=embedding_functions,
                namespace_path=namespace_path,
                storage_options=storage_options,
                initial_bases=initial_bases,
                allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            )
        )

        return LanceTable(
            self,
            name,
            namespace_path=namespace_path,
            storage_options=storage_options,
            namespace_client=self._namespace_client,
            pushdown_operations=self._namespace_client_pushdown_operations,
            route_pushdown_to_rust=self._route_pushdown_to_rust,
            _async=async_table,
        )

    @override
    def open_table(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        index_cache_size: Optional[int] = None,
        base_store_params: Optional[Dict[str, Dict[str, str]]] = None,
        allow_external_blob_outside_bases: bool = False,
        branch: Optional[str] = None,
        version: Optional[int] = None,
    ) -> Table:
        if namespace_path is None:
            namespace_path = []
        target_branch = branch if (branch is not None and branch != "main") else None
        try:
            async_table = LOOP.run(
                self._inner.open_table(
                    name,
                    namespace_path=namespace_path,
                    storage_options=storage_options,
                    index_cache_size=index_cache_size,
                    base_store_params=base_store_params,
                    allow_external_blob_outside_bases=allow_external_blob_outside_bases,
                    branch=target_branch,
                    version=version,
                )
            )
        except (RuntimeError, ValueError) as e:
            if "Table not found" in str(e) or "was not found" in str(e):
                table_id = namespace_path + [name]
                raise TableNotFoundError(f"Table not found: {'$'.join(table_id)}")
            raise

        tbl = LanceTable(
            self,
            name,
            namespace_path=namespace_path,
            storage_options=storage_options,
            namespace_client=self._namespace_client,
            pushdown_operations=self._namespace_client_pushdown_operations,
            route_pushdown_to_rust=self._route_pushdown_to_rust,
            base_store_params=base_store_params,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
            _async=async_table,
        )
        if version is not None:
            tbl._checkout_version = version
        return tbl

    @override
    def create_materialized_view(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: "SelectArg" = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
        exist_ok: bool = False,
    ) -> "MaterializedView":
        """Define a materialized view over a table in the root namespace.
        See
        [DBConnection.create_materialized_view][lancedb.db.DBConnection.create_materialized_view].
        """
        return MaterializedView(
            self.open_table(
                LOOP.run(
                    self._inner.create_materialized_view(
                        name,
                        source,
                        query=query,
                        select=select,
                        where=where,
                        limit=limit,
                        with_no_data=with_no_data,
                        auto_refresh_enabled=auto_refresh_enabled,
                        auto_refresh_interval_seconds=auto_refresh_interval_seconds,
                        total_cpu_millis=total_cpu_millis,
                        total_memory_bytes=total_memory_bytes,
                        total_gpu_count=total_gpu_count,
                        exist_ok=exist_ok,
                        gpu_class=gpu_class,
                        gpu_count=gpu_count,
                    )
                ).name
            )
        )

    @override
    def create_materialized_view_async(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: "SelectArg" = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
        exist_ok: bool = False,
    ) -> Job[None]:
        job = LOOP.run(
            self._inner.create_materialized_view_async(
                name,
                source,
                query=query,
                select=select,
                where=where,
                limit=limit,
                with_no_data=with_no_data,
                auto_refresh_enabled=auto_refresh_enabled,
                auto_refresh_interval_seconds=auto_refresh_interval_seconds,
                total_cpu_millis=total_cpu_millis,
                total_memory_bytes=total_memory_bytes,
                total_gpu_count=total_gpu_count,
                exist_ok=exist_ok,
                gpu_class=gpu_class,
                gpu_count=gpu_count,
            )
        )
        return Job(job)

    @override
    def open_materialized_view(self, name: str) -> "MaterializedView":
        """Open the materialized view named ``name``."""
        view = MaterializedView(self.open_table(name))
        view.definition
        return view

    @override
    def list_materialized_views(
        self, *, page_token: Optional[str] = None, page_limit: Optional[int] = None
    ) -> Listing[str]:
        """The names of the materialized views in the root namespace.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return Listing(
            self._inner.list_materialized_views(
                page_token=page_token, page_limit=page_limit
            )
        )

    @override
    def drop_materialized_view(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> None:
        if namespace_path is None:
            namespace_path = []
        LOOP.run(
            self._inner.drop_materialized_view(name, namespace_path=namespace_path)
        )

    @override
    def drop_materialized_view_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> Job[None]:
        if namespace_path is None:
            namespace_path = []
        return Job(
            LOOP.run(
                self._inner.drop_materialized_view_async(
                    name, namespace_path=namespace_path
                )
            )
        )

    def clone_table(
        self,
        target_table_name: str,
        source_uri: str,
        *,
        target_namespace_path: Optional[List[str]] = None,
        source_version: Optional[int] = None,
        source_tag: Optional[str] = None,
        is_shallow: bool = True,
        exist_ok: bool = False,
    ) -> LanceTable:
        """Clone a table from a source table into this namespace.

        A shallow clone creates a new table that shares the underlying data files
        with the source table but has its own independent manifest. A deep clone
        copies the data, deletion, index, and managed blob files into an
        independent table.

        Parameters
        ----------
        target_table_name: str
            The name of the target table to create.
        source_uri: str
            The URI of the source table to clone from.
        target_namespace_path: List[str], optional
            The namespace for the target table.
            None or empty list represents root namespace.
        source_version: int, optional
            The version of the source table to clone.
        source_tag: str, optional
            The tag of the source table to clone.
        is_shallow: bool, default True
            Whether to perform a shallow clone (True) or deep clone (False).
        exist_ok: bool, default False
            Return the existing target unchanged instead of cloning over it.

        Returns
        -------
        A LanceTable object representing the cloned table.
        """
        if target_namespace_path is None:
            target_namespace_path = []
        async_table = LOOP.run(
            self._inner.clone_table(
                target_table_name,
                source_uri,
                target_namespace_path=target_namespace_path,
                source_version=source_version,
                source_tag=source_tag,
                is_shallow=is_shallow,
                exist_ok=exist_ok,
            )
        )
        return LanceTable(
            self,
            target_table_name,
            namespace_path=target_namespace_path,
            storage_options=self.storage_options or None,
            namespace_client=self._namespace_client,
            pushdown_operations=self._namespace_client_pushdown_operations,
            route_pushdown_to_rust=self._route_pushdown_to_rust,
            _async=async_table,
        )

    @override
    def drop_table(self, name: str, namespace_path: Optional[List[str]] = None):
        if namespace_path is None:
            namespace_path = []
        LOOP.run(self._inner.drop_table(name, namespace_path=namespace_path))

    @override
    def drop_table_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> Job:
        """Start dropping a table and return its cleanup job."""
        if namespace_path is None:
            namespace_path = []
        job = LOOP.run(
            self._inner.drop_table_async(name, namespace_path=namespace_path)
        )
        return Job(job if isinstance(job, AsyncJob) else AsyncJob(job))

    @override
    def rename_table(
        self,
        cur_name: str,
        new_name: str,
        cur_namespace_path: Optional[List[str]] = None,
        new_namespace_path: Optional[List[str]] = None,
    ):
        if cur_namespace_path is None:
            cur_namespace_path = []
        if new_namespace_path is None:
            new_namespace_path = cur_namespace_path
        try:
            LOOP.run(
                self._inner.rename_table(
                    cur_name,
                    new_name,
                    cur_namespace_path=cur_namespace_path,
                    new_namespace_path=new_namespace_path,
                )
            )
        except RuntimeError as e:
            if "rename_table not implemented" in str(e):
                raise NotImplementedError("rename_table not implemented") from e
            raise

    @override
    def drop_database(self):
        raise NotImplementedError(
            "drop_database is deprecated, use drop_all_tables instead"
        )

    @override
    def drop_all_tables(self, namespace_path: Optional[List[str]] = None):
        if namespace_path is None:
            namespace_path = []
        LOOP.run(self._inner.drop_all_tables(namespace_path=namespace_path))

    @override
    def list_namespaces(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> NamespaceListing:
        """
        List child namespaces under the given namespace.

        Parameters
        ----------
        namespace_path : Optional[List[str]]
            The parent namespace path to list children from.
            If None, lists root-level namespaces.
        page_token : Optional[str]
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit : int, optional
            Maximum number of namespaces to return.

        Returns
        -------
        NamespaceListing
            Response containing namespace names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        return NamespaceListing(
            self._inner.list_namespaces(
                namespace_path=namespace_path, page_token=page_token, limit=limit
            )
        )

    @override
    def create_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> CreateNamespaceResponse:
        """
        Create a new namespace.

        Parameters
        ----------
        namespace_path : List[str]
            The namespace path to create.
        mode : str, optional
            Creation mode - "create" (fail if exists), "exist_ok" (skip if exists),
            or "overwrite" (replace if exists). Case insensitive.
        properties : Dict[str, str], optional
            Properties to set on the namespace.

        Returns
        -------
        CreateNamespaceResponse
            Response containing the properties of the created namespace.
        """
        return LOOP.run(
            self._inner.create_namespace(
                namespace_path=namespace_path,
                mode=mode,
                properties=properties,
            )
        )

    @override
    def drop_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        behavior: Optional[str] = None,
    ) -> DropNamespaceResponse:
        """
        Drop a namespace.

        Parameters
        ----------
        namespace_path : List[str]
            The namespace path to drop.
        mode : str, optional
            Whether to skip if not exists ("SKIP") or fail ("FAIL"). Case insensitive.
        behavior : str, optional
            Whether to restrict drop if not empty ("RESTRICT") or cascade ("CASCADE").
            Case insensitive.

        Returns
        -------
        DropNamespaceResponse
            Response containing properties and transaction_id if applicable.
        """
        try:
            return LOOP.run(
                self._inner.drop_namespace(
                    namespace_path=namespace_path,
                    mode=mode,
                    behavior=behavior,
                )
            )
        except RuntimeError as e:
            if "Namespace not empty" in str(e):
                raise NamespaceNotEmptyError(str(e)) from e
            raise

    @override
    def describe_namespace(
        self, namespace_path: List[str]
    ) -> DescribeNamespaceResponse:
        """
        Describe a namespace.

        Parameters
        ----------
        namespace_path : List[str]
            The namespace identifier to describe.

        Returns
        -------
        DescribeNamespaceResponse
            Response containing the namespace properties.
        """
        return LOOP.run(self._inner.describe_namespace(namespace_path))

    @override
    def namespace_exists(self, namespace_id: List[str]) -> bool:
        """
        Check if a namespace exists.

        Parameters
        ----------
        namespace_id : List[str]
            The namespace identifier to check.

        Returns
        -------
        bool
            True if the namespace exists, False otherwise.
        """
        if self._route_pushdown_to_rust:
            return LOOP.run(self._inner.namespace_exists(namespace_id))
        _check_namespace_connection_open(self._inner)
        request = NamespaceExistsRequest(id=namespace_id)
        try:
            self._namespace_client.namespace_exists(request)
            return True
        except NamespaceNotFoundError:
            return False

    @override
    def table_exists(self, table_id: List[str]) -> bool:
        """
        Check if a table exists.

        Parameters
        ----------
        table_id : List[str]
            The table identifier to check (full path including namespace
            segments and table name).

        Returns
        -------
        bool
            True if the table exists, False otherwise.
        """
        if self._route_pushdown_to_rust:
            return LOOP.run(self._inner.table_exists(table_id))
        _check_namespace_connection_open(self._inner)
        request = TableExistsRequest(id=table_id)
        try:
            self._namespace_client.table_exists(request)
            return True
        except (TableNotFoundError, NamespaceNotFoundError):
            return False

    @override
    def list_tables(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> TableListing:
        """
        Iterate over all tables in this database, fetching pages as needed.

        The ``tables`` attribute contains only the current page (100 names by
        default). Iterate over the listing to visit all pages, or use
        ``table_exists([name])`` to check for a particular table.

        Parameters
        ----------
        namespace_path : List[str], optional
            The namespace to list tables in.
            None or empty list represents root namespace.
        page_token : str, optional
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit : int, optional
            The maximum number of results to return.

        Returns
        -------
        TableListing
            Response containing table names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        return TableListing(
            self._inner.list_tables(
                namespace_path=namespace_path, page_token=page_token, limit=limit
            )
        )

    def _lance_table_from_uri(
        self,
        name: str,
        table_uri: str,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        index_cache_size: Optional[int] = None,
        namespace_client: Optional[Any] = None,
        managed_versioning: Optional[bool] = None,
    ) -> LanceTable:
        # Open a table directly from the namespace-resolved physical location.
        #
        # Open the table through the Rust namespace-backed connection.  The Rust
        # layer keeps the logical namespace path and namespace client intact.
        if namespace_path is None:
            namespace_path = []

        async_table = LOOP.run(
            self._inner.open_table(
                name,
                namespace_path=namespace_path,
                storage_options=storage_options,
                index_cache_size=index_cache_size,
                location=None,
                namespace_client=namespace_client,
                managed_versioning=managed_versioning,
            )
        )

        return LanceTable(
            self,
            name,
            namespace_path=namespace_path,
            storage_options=storage_options,
            location=table_uri,
            namespace_client=namespace_client,
            managed_versioning=managed_versioning,
            pushdown_operations=self._namespace_client_pushdown_operations,
            _async=async_table,
        )

    @override
    def namespace_client(self) -> LanceNamespace:
        """Get the namespace client for this connection.

        For namespace connections, this returns the backing namespace client
        that was provided during construction.

        Returns
        -------
        LanceNamespace
            The namespace client for this connection.
        """
        if self._namespace_client is None:
            if (
                self._namespace_client_impl is None
                or self._namespace_client_properties is None
            ):
                raise ValueError(
                    "Cannot construct a Python namespace client without "
                    "namespace implementation properties"
                )
            self._namespace_client = namespace_connect(
                self._namespace_client_impl, self._namespace_client_properties
            )
        return self._namespace_client


class AsyncLanceNamespaceDBConnection:
    """
    An async LanceDB connection that uses a namespace for table management.

    This connection delegates table URI resolution to a lance_namespace instance,
    while providing async methods for all operations. Insert and merge pushdown
    buffer the entire input in memory. See
    [connect_namespace_async][lancedb.connect_namespace_async] for input sizing
    and commit behavior.
    """

    def __init__(
        self,
        namespace_client: Optional[LanceNamespace] = None,
        *,
        read_consistency_interval: Optional[timedelta] = None,
        storage_options: Optional[Dict[str, str]] = None,
        session: Optional[Session] = None,
        namespace_client_pushdown_operations: Optional[List[str]] = None,
        namespace_client_impl: Optional[str] = None,
        namespace_client_properties: Optional[Dict[str, str]] = None,
        _inner: Optional[AsyncConnection] = None,
    ):
        """
        Initialize an async namespace-based LanceDB connection.

        Parameters
        ----------
        namespace_client : LanceNamespace
            The namespace client to use for table management
        read_consistency_interval : Optional[timedelta]
            The interval at which to check for updates to the table from other
            processes. If None, then consistency is not checked.
        storage_options : Optional[Dict[str, str]]
            Additional options for the storage backend
        session : Optional[Session]
            A session to use for this connection
        namespace_client_pushdown_operations : Optional[List[str]]
            List of namespace operations to push down to the namespace server.
            Supported values:

            - "QueryTable": Execute queries on the namespace server via
              ``namespace.query_table()``. Synchronous Python client calls
              for queries and row counts run on worker threads. Cancelling
              the await does not stop a request already in progress.
              The request
              carries the table handle's branch and any explicitly pinned
              version, so branch and checked-out reads run server-side on
              the selected snapshot. Queries with a
              nonempty ``order_by`` or an explicit ``scan_in_order(True)``
              execute on the client and require access to the table storage.
              Configuring ``"QueryTable"`` also enables
              ``count_table_rows`` calls: ``count_rows()`` uses the
              scalar count operation on the selected snapshot, falling
              back to a bounded QueryTable count projecting only the
              narrowest fixed-width scalar column (at most 32 bytes)
              when the server does not implement the scalar operation,
              so the fallback response does not scale with payload
              width. When the executed snapshot's schema has no
              eligible bounded column (for example only a binary
              payload or an embedding vector), the fallback projects
              the ``_rowid`` system column instead, whose fixed
              width is independent of user column types, so the
              count still succeeds without transferring payloads.
              Authorization failures never fall back: they
              propagate. Hybrid queries pin both legs to one
              captured snapshot so they share it even if the handle
              is checked out between the legs;
              refresh the handle with ``checkout_latest()`` (or pin an
              explicit version with ``checkout(version)``) before
              querying to read a fresher snapshot. ``analyze_plan()``
              is rejected on branch and pinned-version handles with
              QueryTable pushdown, because the protocol has no
              plan-analysis operation and Embedded analysis would
              bypass server authorization; use ``explain_plan()`` to
              inspect the plan without executing the query.
            - "CreateTable": Execute table creation on the namespace server via
              namespace.create_table() instead of using declare_table + local write.

            - "InsertIntoTable": Push down appends and overwrites.
            - "DeleteFromTable": Push down deletes with a SQL predicate.
            - "UpdateTable": Push down updates.
            - "MergeInsertIntoTable": Push down merge inserts.
            - "CreateTableIndex": Push down index creation.

            Pushed-down writes target the table handle's branch. Checked-out versions
            are read-only, and unsupported options are rejected before writing.

            Default is None (no pushdown, all operations run locally).
        namespace_client_impl : Optional[str]
            The namespace implementation name used to create this connection.
            Required (with ``namespace_client_properties``) for the Rust client to
            be built natively and install the read-freshness provider.
        namespace_client_properties : Optional[Dict[str, str]]
            The namespace properties used to create this connection.
        """
        self._namespace_client = namespace_client
        self.read_consistency_interval = read_consistency_interval
        self.storage_options = storage_options or {}
        self.session = session
        self._namespace_client_pushdown_operations = set(
            namespace_client_pushdown_operations or []
        )
        self._namespace_client_impl = namespace_client_impl
        self._namespace_client_properties = namespace_client_properties
        # See LanceNamespaceDBConnection: when Rust owns the namespace
        # connection/client, its table performs QueryTable pushdown through the
        # read-freshness provider, so defer to it rather than the urllib3 client
        # path (which omits x-lancedb-min-timestamp).
        self._route_pushdown_to_rust = _inner is not None or _builds_namespace_natively(
            namespace_client_impl, namespace_client_properties
        )
        if _inner is not None:
            self._inner = _inner
        else:
            if namespace_client is None:
                raise ValueError("namespace_client is required without a native _inner")
            self._inner = AsyncConnection(
                _connect_namespace_client(
                    namespace_client,
                    read_consistency_interval=(
                        read_consistency_interval.total_seconds()
                        if read_consistency_interval is not None
                        else None
                    ),
                    storage_options=self.storage_options or None,
                    session=session,
                    namespace_client_pushdown_operations=(
                        list(self._namespace_client_pushdown_operations)
                    ),
                    namespace_client_impl=namespace_client_impl,
                    namespace_client_properties=namespace_client_properties,
                ),
                session=session,
            )

    async def __aenter__(self) -> AsyncLanceNamespaceDBConnection:
        return self

    async def __aexit__(self, *_) -> None:
        self.close()

    def is_open(self) -> bool:
        """Return True if the connection is open."""
        return self._inner.is_open()

    def close(self) -> None:
        """Close the connection, releasing any underlying resources.

        It is safe to call this method multiple times. The connection also closes
        when an ``async with`` block ends. After closing, attempts to create, open
        or list tables or to check whether a table or namespace exists raise
        ``RuntimeError``.

        Examples
        --------
        >>> import asyncio
        >>> import tempfile
        >>> import lancedb
        >>> async def example(root):
        ...     async with lancedb.connect_namespace_async("dir", {"root": root}) as db:
        ...         assert db.is_open()
        ...     return db.is_open()
        >>> with tempfile.TemporaryDirectory() as root:
        ...     asyncio.run(example(root))
        False
        """
        self._inner.close()

    async def table_names(
        self,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
        *,
        namespace_path: Optional[List[str]] = None,
    ) -> Iterable[str]:
        """
        List table names in the namespace.

        If limit is None, return all table names; zero returns an empty list.

        .. deprecated::
            Iterate over :meth:`list_tables` to get all names, or use
            :meth:`table_exists` to check for a particular table. The listing's
            ``tables`` attribute contains only one page.
        """
        import warnings

        warnings.warn(
            "table_names() is deprecated, iterate list_tables() for all names "
            "or use table_exists([name]) to check existence",
            DeprecationWarning,
            stacklevel=2,
        )
        if namespace_path is None:
            namespace_path = []
        return await self._inner.table_names(
            namespace_path=namespace_path, start_after=page_token, limit=limit
        )

    async def create_table(
        self,
        name: str,
        data: Optional[DATA] = None,
        schema: Optional[Union[pa.Schema, LanceModel]] = None,
        mode: str = "create",
        exist_ok: bool = False,
        on_bad_vectors: str = "error",
        fill_value: float = 0.0,
        embedding_functions: Optional[List[EmbeddingFunctionConfig]] = None,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        data_storage_version: Optional[str] = None,
        enable_v2_manifest_paths: Optional[bool] = None,
        initial_bases: Optional[List[Any]] = None,
        allow_external_blob_outside_bases: bool = False,
    ) -> AsyncTable:
        """Create a new table in the namespace."""
        if namespace_path is None:
            namespace_path = []
        mode = _validate_create_table_mode(mode)
        validate_table_name(name)
        storage_options = _create_table_storage_options(
            storage_options, data_storage_version, enable_v2_manifest_paths
        )
        table = await self._inner.create_table(
            name,
            data,
            schema=schema,
            mode=mode,
            exist_ok=exist_ok,
            on_bad_vectors=on_bad_vectors,
            fill_value=fill_value,
            namespace_path=namespace_path,
            embedding_functions=embedding_functions,
            storage_options=storage_options,
            initial_bases=initial_bases,
            allow_external_blob_outside_bases=allow_external_blob_outside_bases,
        )
        caller_storage_options = {
            **(self.storage_options or {}),
            **(storage_options or {}),
        } or None
        return table._set_namespace_context(
            namespace_path=namespace_path,
            namespace_client=self._namespace_client,
            namespace_conn=self,
            pushdown_operations=self._namespace_client_pushdown_operations,
            route_pushdown_to_rust=self._route_pushdown_to_rust,
            storage_options=caller_storage_options,
        )

    async def open_table(
        self,
        name: str,
        *,
        namespace_path: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
        index_cache_size: Optional[int] = None,
        base_store_params: Optional[Dict[str, Dict[str, str]]] = None,
        allow_external_blob_outside_bases: bool = False,
        branch: Optional[str] = None,
        version: Optional[int] = None,
    ) -> AsyncTable:
        """Open an existing table from the namespace."""
        if namespace_path is None:
            namespace_path = []
        target_branch = branch if (branch is not None and branch != "main") else None
        try:
            table = await self._inner.open_table(
                name,
                namespace_path=namespace_path,
                storage_options=storage_options,
                index_cache_size=index_cache_size,
                base_store_params=base_store_params,
                allow_external_blob_outside_bases=allow_external_blob_outside_bases,
                branch=target_branch,
                version=version,
            )
        except (RuntimeError, ValueError) as e:
            if "Table not found" in str(e) or "was not found" in str(e):
                table_id = namespace_path + [name]
                raise TableNotFoundError(f"Table not found: {'$'.join(table_id)}")
            raise
        caller_storage_options = {
            **(self.storage_options or {}),
            **(storage_options or {}),
        } or None
        return table._set_namespace_context(
            namespace_path=namespace_path,
            namespace_client=self._namespace_client,
            namespace_conn=self,
            pushdown_operations=self._namespace_client_pushdown_operations,
            route_pushdown_to_rust=self._route_pushdown_to_rust,
            storage_options=caller_storage_options,
            checkout_version=version,
        )

    async def create_materialized_view(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: "SelectArg" = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
        exist_ok: bool = False,
    ) -> "AsyncMaterializedView":
        """Define a materialized view over a table in the root namespace."""
        view = await self._inner.create_materialized_view(
            name,
            source,
            query=query,
            select=select,
            where=where,
            limit=limit,
            with_no_data=with_no_data,
            auto_refresh_enabled=auto_refresh_enabled,
            auto_refresh_interval_seconds=auto_refresh_interval_seconds,
            total_cpu_millis=total_cpu_millis,
            total_memory_bytes=total_memory_bytes,
            total_gpu_count=total_gpu_count,
            exist_ok=exist_ok,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )
        # Reopen through the namespace so the view's table carries the
        # namespace client and pushdown configuration a bare inner table lacks.
        return AsyncMaterializedView(await self.open_table(view.name))

    async def create_materialized_view_async(
        self,
        name: str,
        source: Optional[MaterializedViewSource] = None,
        *,
        query: Optional[str] = None,
        select: "SelectArg" = None,
        where: Optional[str] = None,
        limit: Optional[int] = None,
        with_no_data: bool = False,
        auto_refresh_enabled: Optional[bool] = None,
        auto_refresh_interval_seconds: Optional[float] = None,
        total_cpu_millis: Optional[int] = None,
        total_memory_bytes: Optional[int] = None,
        total_gpu_count: Optional[int] = None,
        gpu_class: Optional[str] = None,
        gpu_count: Optional[int] = None,
        exist_ok: bool = False,
    ) -> AsyncJob[None]:
        """Submit materialized-view creation and return its job."""
        return await self._inner.create_materialized_view_async(
            name,
            source,
            query=query,
            select=select,
            where=where,
            limit=limit,
            with_no_data=with_no_data,
            auto_refresh_enabled=auto_refresh_enabled,
            auto_refresh_interval_seconds=auto_refresh_interval_seconds,
            total_cpu_millis=total_cpu_millis,
            total_memory_bytes=total_memory_bytes,
            total_gpu_count=total_gpu_count,
            exist_ok=exist_ok,
            gpu_class=gpu_class,
            gpu_count=gpu_count,
        )

    async def open_materialized_view(self, name: str) -> "AsyncMaterializedView":
        """Open the materialized view named ``name``."""
        view = AsyncMaterializedView(await self.open_table(name))
        await view.definition()
        return view

    def list_materialized_views(
        self, *, page_token: Optional[str] = None, page_limit: Optional[int] = None
    ) -> AsyncListing[str]:
        """The names of the materialized views in the root namespace.

        Returns a lazy iterator. ``page_limit`` limits each request, not the total;
        ``page_token`` resumes from a saved token. Requests and errors occur during
        iteration. See [pagination state][lancedb.listing.AsyncListing].
        """
        return AsyncListing(
            self._inner.list_materialized_views(
                page_token=page_token, page_limit=page_limit
            )
        )

    async def drop_materialized_view(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> None:
        """Drop a materialized view from the namespace."""
        if namespace_path is None:
            namespace_path = []
        await self._inner.drop_materialized_view(name, namespace_path=namespace_path)

    async def drop_materialized_view_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> AsyncJob[None]:
        """Start dropping a materialized view and return its cleanup job."""
        if namespace_path is None:
            namespace_path = []
        return await self._inner.drop_materialized_view_async(
            name, namespace_path=namespace_path
        )

    async def clone_table(
        self,
        target_table_name: str,
        source_uri: str,
        *,
        target_namespace_path: Optional[List[str]] = None,
        source_version: Optional[int] = None,
        source_tag: Optional[str] = None,
        is_shallow: bool = True,
        exist_ok: bool = False,
    ) -> AsyncTable:
        """Clone a table from a source table into this namespace.

        A shallow clone creates a new table that shares the underlying data files
        with the source table but has its own independent manifest. A deep clone
        copies the data, deletion, index, and managed blob files into an
        independent table.

        Parameters
        ----------
        target_table_name: str
            The name of the target table to create.
        source_uri: str
            The URI of the source table to clone from.
        target_namespace_path: List[str], optional
            The namespace for the target table.
            None or empty list represents root namespace.
        source_version: int, optional
            The version of the source table to clone.
        source_tag: str, optional
            The tag of the source table to clone.
        is_shallow: bool, default True
            Whether to perform a shallow clone (True) or deep clone (False).
        exist_ok: bool, default False
            Return the existing target unchanged instead of cloning over it.

        Returns
        -------
        An AsyncTable object representing the cloned table.
        """
        if target_namespace_path is None:
            target_namespace_path = []
        table = await self._inner.clone_table(
            target_table_name,
            source_uri,
            target_namespace_path=target_namespace_path,
            source_version=source_version,
            source_tag=source_tag,
            is_shallow=is_shallow,
            exist_ok=exist_ok,
        )
        return table._set_namespace_context(
            namespace_path=target_namespace_path,
            namespace_client=self._namespace_client,
            namespace_conn=self,
            pushdown_operations=self._namespace_client_pushdown_operations,
            route_pushdown_to_rust=self._route_pushdown_to_rust,
            storage_options=self.storage_options or None,
        )

    async def drop_table(self, name: str, namespace_path: Optional[List[str]] = None):
        """Drop a table from the namespace."""
        if namespace_path is None:
            namespace_path = []
        await self._inner.drop_table(name, namespace_path=namespace_path)

    async def drop_table_async(
        self, name: str, namespace_path: Optional[List[str]] = None
    ) -> AsyncJob:
        """Start dropping a table and return its cleanup job."""
        if namespace_path is None:
            namespace_path = []
        return await self._inner.drop_table_async(name, namespace_path=namespace_path)

    async def rename_table(
        self,
        cur_name: str,
        new_name: str,
        cur_namespace_path: Optional[List[str]] = None,
        new_namespace_path: Optional[List[str]] = None,
    ):
        """Rename a table in the namespace."""
        if cur_namespace_path is None:
            cur_namespace_path = []
        if new_namespace_path is None:
            new_namespace_path = cur_namespace_path
        try:
            await self._inner.rename_table(
                cur_name,
                new_name,
                cur_namespace_path=cur_namespace_path,
                new_namespace_path=new_namespace_path,
            )
        except RuntimeError as e:
            if "rename_table not implemented" in str(e):
                raise NotImplementedError("rename_table not implemented") from e
            raise

    async def drop_database(self):
        """Deprecated method."""
        raise NotImplementedError(
            "drop_database is deprecated, use drop_all_tables instead"
        )

    async def drop_all_tables(self, namespace_path: Optional[List[str]] = None):
        """Drop all tables in the namespace."""
        if namespace_path is None:
            namespace_path = []
        await self._inner.drop_all_tables(namespace_path=namespace_path)

    def list_namespaces(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> AsyncNamespaceListing:
        """
        List child namespaces under the given namespace.

        Parameters
        ----------
        namespace_path : Optional[List[str]]
            The parent namespace path to list children from.
            If None, lists root-level namespaces.
        page_token : Optional[str]
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit : int, optional
            Maximum number of namespaces to return.

        Returns
        -------
        NamespaceListing
            Response containing namespace names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        return self._inner.list_namespaces(
            namespace_path=namespace_path, page_token=page_token, limit=limit
        )

    async def create_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> CreateNamespaceResponse:
        """
        Create a new namespace.

        Parameters
        ----------
        namespace_path : List[str]
            The namespace path to create.
        mode : str, optional
            Creation mode - "create" (fail if exists), "exist_ok" (skip if exists),
            or "overwrite" (replace if exists). Case insensitive.
        properties : Dict[str, str], optional
            Properties to set on the namespace.

        Returns
        -------
        CreateNamespaceResponse
            Response containing the properties of the created namespace.
        """
        return await self._inner.create_namespace(
            namespace_path=namespace_path,
            mode=mode,
            properties=properties,
        )

    async def drop_namespace(
        self,
        namespace_path: List[str],
        mode: Optional[str] = None,
        behavior: Optional[str] = None,
    ) -> DropNamespaceResponse:
        """
        Drop a namespace.

        Parameters
        ----------
        namespace_path : List[str]
            The namespace path to drop.
        mode : str, optional
            Whether to skip if not exists ("SKIP") or fail ("FAIL"). Case insensitive.
        behavior : str, optional
            Whether to restrict drop if not empty ("RESTRICT") or cascade ("CASCADE").
            Case insensitive.

        Returns
        -------
        DropNamespaceResponse
            Response containing properties and transaction_id if applicable.
        """
        try:
            return await self._inner.drop_namespace(
                namespace_path=namespace_path,
                mode=mode,
                behavior=behavior,
            )
        except RuntimeError as e:
            if "Namespace not empty" in str(e):
                raise NamespaceNotEmptyError(str(e)) from e
            raise

    async def describe_namespace(
        self, namespace_path: List[str]
    ) -> DescribeNamespaceResponse:
        """
        Describe a namespace.

        Parameters
        ----------
        namespace_path : List[str]
            The namespace identifier to describe.

        Returns
        -------
        DescribeNamespaceResponse
            Response containing the namespace properties.
        """
        return await self._inner.describe_namespace(namespace_path)

    async def namespace_exists(self, namespace_id: List[str]) -> bool:
        """
        Check if a namespace exists.

        Parameters
        ----------
        namespace_id : List[str]
            The namespace identifier to check.

        Returns
        -------
        bool
            True if the namespace exists, False otherwise.
        """
        if self._route_pushdown_to_rust:
            return await self._inner.namespace_exists(namespace_id)
        _check_namespace_connection_open(self._inner)
        request = NamespaceExistsRequest(id=namespace_id)
        try:
            await asyncio.to_thread(self._namespace_client.namespace_exists, request)
            return True
        except NamespaceNotFoundError:
            return False

    async def table_exists(self, table_id: List[str]) -> bool:
        """
        Check if a table exists.

        Parameters
        ----------
        table_id : List[str]
            The table identifier to check (full path including namespace
            segments and table name).

        Returns
        -------
        bool
            True if the table exists, False otherwise.
        """
        if self._route_pushdown_to_rust:
            return await self._inner.table_exists(table_id)
        _check_namespace_connection_open(self._inner)
        request = TableExistsRequest(id=table_id)
        try:
            await asyncio.to_thread(self._namespace_client.table_exists, request)
            return True
        except (TableNotFoundError, NamespaceNotFoundError):
            return False

    def list_tables(
        self,
        namespace_path: Optional[List[str]] = None,
        page_token: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> AsyncTableListing:
        """
        Iterate over all tables in this database, fetching pages as needed.

        The ``tables`` attribute contains only the current page (100 names by
        default). Iterate over the listing to visit all pages, or use
        ``table_exists([name])`` to check for a particular table.

        Parameters
        ----------
        namespace_path : List[str], optional
            The namespace to list tables in.
            None or empty list represents root namespace.
        page_token : str, optional
            Token for pagination. Use the token from a previous response
            to get the next page of results.
        limit : int, optional
            The maximum number of results to return.

        Returns
        -------
        TableListing
            Response containing table names and optional page_token for pagination.
        """
        if namespace_path is None:
            namespace_path = []
        return self._inner.list_tables(
            namespace_path=namespace_path, page_token=page_token, limit=limit
        )

    async def execute_query(
        self,
        query: str,
        *,
        default_namespace_path: Optional[List[str]] = None,
        parameters: Optional[QueryParameters] = None,
        timeout: Optional[timedelta] = None,
        read_timeout: Optional[timedelta] = None,
        cancel_on_drop: bool = False,
    ) -> AsyncRecordBatchReader:
        """Execute SQL when supported by the underlying connection."""
        return await self._inner.execute_query(
            query,
            default_namespace_path=default_namespace_path,
            parameters=parameters,
            timeout=timeout,
            read_timeout=read_timeout,
            cancel_on_drop=cancel_on_drop,
        )

    async def execute_query_async(
        self,
        query: str,
        *,
        default_namespace_path: Optional[List[str]] = None,
        parameters: Optional[QueryParameters] = None,
        timeout: Optional[timedelta] = None,
        read_timeout: Optional[timedelta] = None,
        cancel_on_drop: bool = False,
    ) -> AsyncSqlQuery:
        """Start executing SQL when supported by the underlying connection.

        Namespace-backed LanceDB Embedded connections do not support SQL.
        """
        return await self._inner.execute_query_async(
            query,
            default_namespace_path=default_namespace_path,
            parameters=parameters,
            timeout=timeout,
            read_timeout=read_timeout,
            cancel_on_drop=cancel_on_drop,
        )

    async def describe_query(self, query_id: Union[UUID, str]) -> QueryDescription:
        """Describe a submitted SQL query when supported."""
        return await self._inner.describe_query(query_id)

    async def namespace_client(self) -> LanceNamespace:
        """Get the namespace client for this connection.

        For namespace connections, this returns the backing namespace client
        that was provided during construction.

        Returns
        -------
        LanceNamespace
            The namespace client for this connection.
        """
        if self._namespace_client is None:
            if (
                self._namespace_client_impl is None
                or self._namespace_client_properties is None
            ):
                raise ValueError(
                    "Cannot construct a Python namespace client without "
                    "namespace implementation properties"
                )
            self._namespace_client = namespace_connect(
                self._namespace_client_impl, self._namespace_client_properties
            )
        return self._namespace_client


def connect_namespace(
    namespace_client_impl: str,
    namespace_client_properties: Dict[str, str],
    *,
    read_consistency_interval: Optional[timedelta] = None,
    storage_options: Optional[Dict[str, str]] = None,
    session: Optional[Session] = None,
    namespace_client_pushdown_operations: Optional[List[str]] = None,
) -> LanceNamespaceDBConnection:
    """
    Connect to a LanceDB database through a namespace.

    Parameters
    ----------
    namespace_client_impl : str
        The namespace client implementation to use. For examples:

        - "dir" for DirectoryNamespace
        - "rest" for REST-based namespace
        - Full module path for custom implementations
    namespace_client_properties : Dict[str, str]
        Configuration properties for the namespace client implementation.
        Different namespace implementations have different config properties.
        For example, use DirectoryNamespace with {"root": "/path/to/directory"}
    read_consistency_interval : Optional[timedelta]
        The interval at which to check for updates to the table from other
        processes. If None, then consistency is not checked.
    storage_options : Optional[Dict[str, str]]
        Additional options for the storage backend
    session : Optional[Session]
        A session to use for this connection
    namespace_client_pushdown_operations : Optional[List[str]]
        List of namespace operations to push down to the namespace server.
        Supported values:

        - "QueryTable": Execute queries on the namespace server via
          namespace.query_table() instead of locally. The request carries
          the table handle's branch and any explicitly pinned version, so
          branch and checked-out reads run server-side on the selected
          snapshot. Queries with a nonempty
          ``order_by`` or an explicit ``scan_in_order(True)`` execute on the
          client and require access to the table storage. Configuring
          ``"QueryTable"`` also enables ``count_table_rows`` calls:
          ``count_rows()`` uses the scalar count operation on the
          selected snapshot, falling back to a bounded QueryTable
          count projecting only the narrowest fixed-width scalar
          column (at most 32 bytes) when the server does not
          implement the scalar operation, so the fallback response
          does not scale with payload width. When the executed
          snapshot's schema has no eligible bounded column (for
          example only a binary payload or an embedding vector), the
          fallback projects the ``_rowid`` system column instead,
          whose fixed width is independent of user column types, so
          the count still succeeds without transferring payloads.
          Authorization failures never fall back: they
          propagate. Hybrid queries pin both legs
          to the handle's currently resolved version so they share one
          snapshot; refresh the handle with ``checkout_latest()`` (or
          pin an explicit version with ``checkout(version)``) before
          querying to read a fresher snapshot. ``analyze_plan()`` is
          rejected on branch and pinned-version handles with QueryTable
          pushdown, because the protocol has no plan-analysis
          operation and Embedded analysis would bypass server
          authorization; use ``explain_plan()`` to inspect the plan
          without executing the query.
        - "CreateTable": Execute table creation on the namespace server via
          namespace.create_table() instead of using declare_table + local write.

        - "InsertIntoTable": Push down appends and overwrites.
        - "DeleteFromTable": Push down deletes with a SQL predicate.
        - "UpdateTable": Push down updates.
        - "MergeInsertIntoTable": Push down merge inserts.
        - "CreateTableIndex": Push down index creation.

        Pushed-down writes target the table handle's branch. Checked-out versions
        are read-only, and unsupported options are rejected before writing.

        ``"InsertIntoTable"`` and ``"MergeInsertIntoTable"`` buffer the complete
        Arrow IPC payload in client memory before sending a single request, even
        with a ``pyarrow.RecordBatchReader``. Use a bounded input whose encoded
        size fits comfortably in client memory and within any server request size
        limit. For larger sources, omit the corresponding pushdown option and use
        direct LanceDB Embedded ingestion on a connection with write access to the
        table storage.

        Splitting an append across calls creates separate commits. Readers can
        see partial results, and earlier appends remain committed if a later call
        fails. Each merge treats its input as the entire source. Splitting it can
        change the result. For example, ``when_not_matched_by_source_delete`` can
        delete a row whose match appears in another call.

        A write can be committed even though it raises, for example when the
        reply is lost. After such an error the table handle tries for up to 10
        seconds to move to the latest version, so its version, schema, indexes
        and reads can show the write. The refresh can fail too, and it does not
        show whose write was committed. Call ``checkout_latest()`` and check
        the affected rows or indexes before writing again.

        Default is None (no pushdown, all operations run locally).

    Returns
    -------
    LanceNamespaceDBConnection
        A namespace-based connection to LanceDB
    """
    if _supports_native_namespace(namespace_client_impl):
        inner = AsyncConnection(
            _connect_namespace(
                namespace_client_impl,
                namespace_client_properties,
                read_consistency_interval=(
                    read_consistency_interval.total_seconds()
                    if read_consistency_interval is not None
                    else None
                ),
                storage_options=storage_options,
                session=session,
                namespace_client_pushdown_operations=namespace_client_pushdown_operations,
            ),
            session=session,
        )
        return LanceNamespaceDBConnection(
            namespace_client=None,
            read_consistency_interval=read_consistency_interval,
            storage_options=storage_options,
            session=session,
            namespace_client_pushdown_operations=namespace_client_pushdown_operations,
            namespace_client_impl=namespace_client_impl,
            namespace_client_properties=namespace_client_properties,
            _inner=inner,
        )

    namespace_client = namespace_connect(
        namespace_client_impl, namespace_client_properties
    )

    return LanceNamespaceDBConnection(
        namespace_client=namespace_client,
        read_consistency_interval=read_consistency_interval,
        storage_options=storage_options,
        session=session,
        namespace_client_pushdown_operations=namespace_client_pushdown_operations,
        namespace_client_impl=namespace_client_impl,
        namespace_client_properties=namespace_client_properties,
    )


def connect_namespace_async(
    namespace_client_impl: str,
    namespace_client_properties: Dict[str, str],
    *,
    read_consistency_interval: Optional[timedelta] = None,
    storage_options: Optional[Dict[str, str]] = None,
    session: Optional[Session] = None,
    namespace_client_pushdown_operations: Optional[List[str]] = None,
) -> AsyncLanceNamespaceDBConnection:
    """
    Connect to a LanceDB database through a namespace (returns async connection).

    This function is synchronous but returns an AsyncLanceNamespaceDBConnection
    that provides async methods for all database operations.

    Parameters
    ----------
    namespace_client_impl : str
        The namespace client implementation to use. For examples:

        - "dir" for DirectoryNamespace
        - "rest" for REST-based namespace
        - Full module path for custom implementations
    namespace_client_properties : Dict[str, str]
        Configuration properties for the namespace client implementation.
        Different namespace implementations have different config properties.
        For example, use DirectoryNamespace with {"root": "/path/to/directory"}
    read_consistency_interval : Optional[timedelta]
        The interval at which to check for updates to the table from other
        processes. If None, then consistency is not checked.
    storage_options : Optional[Dict[str, str]]
        Additional options for the storage backend
    session : Optional[Session]
        A session to use for this connection
    namespace_client_pushdown_operations : Optional[List[str]]
        List of namespace operations to push down to the namespace server.
        Supported values:

        - "QueryTable": Execute queries on the namespace server via
          ``namespace.query_table()``. Synchronous Python client calls
          for queries and row counts run on worker threads. Cancelling
          the await does not stop a request already in progress.
          The request carries
          the table handle's branch and any explicitly pinned version, so
          branch and checked-out reads run server-side on the selected
          snapshot. Queries with a nonempty
          ``order_by`` or an explicit ``scan_in_order(True)`` execute on the
          client and require access to the table storage. Configuring
          ``"QueryTable"`` also enables ``count_table_rows`` calls:
          ``count_rows()`` uses the scalar count operation on the
          selected snapshot, falling back to a bounded QueryTable
          count projecting only the narrowest fixed-width scalar
          column (at most 32 bytes) when the server does not
          implement the scalar operation, so the fallback response
          does not scale with payload width. When the executed
          snapshot's schema has no eligible bounded column (for
          example only a binary payload or an embedding vector), the
          fallback projects the ``_rowid`` system column instead,
          whose fixed width is independent of user column types, so
          the count still succeeds without transferring payloads.
          Authorization failures never fall back: they
          propagate. Hybrid queries pin both legs
          to the handle's currently resolved version so they share one
          snapshot; refresh the handle with ``await
          table.checkout_latest()`` (or pin an explicit version with
          ``await table.checkout(version)``) before querying to read a
          fresher snapshot. ``analyze_plan()`` is rejected on branch
          and pinned-version handles with QueryTable pushdown, because
          the protocol has no plan-analysis operation and Embedded
          analysis would bypass server authorization; use
          ``explain_plan()`` to inspect the plan without executing the
          query.
        - "CreateTable": Execute table creation on the namespace server via
          namespace.create_table() instead of using declare_table + local write.

        - "InsertIntoTable": Push down appends and overwrites.
        - "DeleteFromTable": Push down deletes with a SQL predicate.
        - "UpdateTable": Push down updates.
        - "MergeInsertIntoTable": Push down merge inserts.
        - "CreateTableIndex": Push down index creation.

        Pushed-down writes target the table handle's branch. Checked-out versions
        are read-only, and unsupported options are rejected before writing.

        ``"InsertIntoTable"`` and ``"MergeInsertIntoTable"`` buffer the complete
        Arrow IPC payload in client memory before sending a single request, even
        with a ``pyarrow.RecordBatchReader``. Use a bounded input whose encoded
        size fits comfortably in client memory and within any server request size
        limit. For larger sources, omit the corresponding pushdown option and use
        direct LanceDB Embedded ingestion on a connection with write access to the
        table storage.

        Splitting an append across calls creates separate commits. Readers can
        see partial results, and earlier appends remain committed if a later call
        fails. Each merge treats its input as the entire source. Splitting it can
        change the result. For example, ``when_not_matched_by_source_delete`` can
        delete a row whose match appears in another call.

        A write can be committed even though it raises, for example when the
        reply is lost. After such an error the table handle tries for up to 10
        seconds to move to the latest version, so its version, schema, indexes
        and reads can show the write. The refresh can fail too, and it does not
        show whose write was committed. Cancelling a write skips the refresh.
        Call ``await table.checkout_latest()`` and check the affected rows or
        indexes before writing again.

        Default is None (no pushdown, all operations run locally).

    Returns
    -------
    AsyncLanceNamespaceDBConnection
        An async namespace-based connection to LanceDB

    Examples
    --------
    >>> import lancedb
    >>> # This function is sync, but returns an async connection
    >>> db = lancedb.connect_namespace_async("dir", {"root": "/path/to/db"})
    >>> # Use async methods on the connection
    >>> async def use_db():
    ...     tables = [name async for name in db.list_tables()]
    ...     table = await db.create_table("my_table", schema=schema)
    """
    if _supports_native_namespace(namespace_client_impl):
        inner = AsyncConnection(
            _connect_namespace(
                namespace_client_impl,
                namespace_client_properties,
                read_consistency_interval=(
                    read_consistency_interval.total_seconds()
                    if read_consistency_interval is not None
                    else None
                ),
                storage_options=storage_options,
                session=session,
                namespace_client_pushdown_operations=namespace_client_pushdown_operations,
            ),
            session=session,
        )
        return AsyncLanceNamespaceDBConnection(
            namespace_client=None,
            read_consistency_interval=read_consistency_interval,
            storage_options=storage_options,
            session=session,
            namespace_client_pushdown_operations=namespace_client_pushdown_operations,
            namespace_client_impl=namespace_client_impl,
            namespace_client_properties=namespace_client_properties,
            _inner=inner,
        )

    namespace_client = namespace_connect(
        namespace_client_impl, namespace_client_properties
    )

    return AsyncLanceNamespaceDBConnection(
        namespace_client=namespace_client,
        read_consistency_interval=read_consistency_interval,
        storage_options=storage_options,
        session=session,
        namespace_client_pushdown_operations=namespace_client_pushdown_operations,
        namespace_client_impl=namespace_client_impl,
        namespace_client_properties=namespace_client_properties,
    )
