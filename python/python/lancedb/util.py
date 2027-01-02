# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import binascii
import functools
import importlib
import json
import math
import os
import pathlib
import re
import sys
import warnings
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import singledispatch
from typing import Callable, Tuple, Union, Optional, Any, List
from urllib.parse import urlparse
from uuid import UUID

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.fs as pa_fs
import pydantic
from packaging.version import Version

from ._lancedb import validate_table_name as native_validate_table_name
from .dependencies import (
    _check_for_pandas,
    _check_for_polars,
    pandas as pd,
    polars as pl,
)


def safe_import_adlfs():
    try:
        import adlfs

        return adlfs
    except ImportError:
        return None


adlfs = safe_import_adlfs()


def get_uri_scheme(uri: Union[str, pathlib.Path]) -> str:
    """
    Get the scheme of a URI. If the URI does not have a scheme, assume it is a file URI.

    Parameters
    ----------
    uri : str or pathlib.Path
        The URI to parse.

    Returns
    -------
    str: The scheme of the URI.
    """
    parsed = urlparse(str(uri))
    scheme = parsed.scheme
    if not scheme:
        scheme = "file"
    elif scheme in ["s3a", "s3n"]:
        scheme = "s3"
    elif len(scheme) == 1:
        # Windows drive names are parsed as the scheme
        # e.g. "c:\path" -> ParseResult(scheme="c", netloc="", path="/path", ...)
        # So we add special handling here for schemes that are a single character
        scheme = "file"
    return scheme


def get_uri_location(uri: Union[str, pathlib.Path]) -> str:
    """
    Get the location of a URI. If the parameter is not a url, assumes it is just a path

    Parameters
    ----------
    uri : str or pathlib.Path
        The URI to parse.

    Returns
    -------
    str: Location part of the URL, without scheme
    """
    uri_str = str(uri)
    parsed = urlparse(uri_str)
    if len(parsed.scheme) == 1:
        # Windows drive names are parsed as the scheme
        # e.g. "c:\path" -> ParseResult(scheme="c", netloc="", path="/path", ...)
        # So we add special handling here for schemes that are a single character
        return uri_str

    if not parsed.netloc:
        return parsed.path
    else:
        return parsed.netloc + parsed.path


def fs_from_uri(uri: str) -> Tuple[pa_fs.FileSystem, str]:
    """
    Get a PyArrow FileSystem from a URI, handling extra environment variables.
    """
    if get_uri_scheme(uri) == "s3":
        fs = pa_fs.S3FileSystem(
            endpoint_override=os.environ.get("AWS_ENDPOINT"),
            request_timeout=30,
            connect_timeout=30,
        )
        path = get_uri_location(uri)
        return fs, path

    elif get_uri_scheme(uri) == "az" and adlfs is not None:
        az_blob_fs = adlfs.AzureBlobFileSystem(
            account_name=os.environ.get("AZURE_STORAGE_ACCOUNT_NAME"),
            account_key=os.environ.get("AZURE_STORAGE_ACCOUNT_KEY"),
        )

        fs = pa_fs.PyFileSystem(pa_fs.FSSpecHandler(az_blob_fs))

        path = get_uri_location(uri)
        return fs, path

    return pa_fs.FileSystem.from_uri(uri)


def join_uri(base: Union[str, pathlib.Path], *parts: str) -> str:
    """
    Join a URI with multiple parts, handles both local and remote paths

    Parameters
    ----------
    base : str
        The base URI
    parts : str
        The parts to join to the base URI, each separated by the
        appropriate path separator for the URI scheme and OS
    """
    if isinstance(base, pathlib.Path):
        return base.joinpath(*parts)
    base = str(base)
    if get_uri_scheme(base) == "file":
        # using pathlib for local paths make this windows compatible
        # `get_uri_scheme` returns `file` for windows drive names (e.g. `c:\path`)
        return str(pathlib.Path(base, *parts))
    else:
        # there might be query parameters in the base URI
        url = urlparse(base)
        new_path = "/".join([p.rstrip("/") for p in [url.path, *parts]])
        return url._replace(path=new_path).geturl()


def attempt_import_or_raise(module: str, mitigation=None):
    """
    Import the specified module. If the module is not installed,
    raise an ImportError with a helpful message.

    Parameters
    ----------
    module : str
        The name of the module to import
    mitigation : Optional[str]
        The package(s) to install to mitigate the error.
        If not provided then the module name will be used.
    """
    try:
        return importlib.import_module(module)
    except ModuleNotFoundError as exc:
        missing = exc.name
        if missing == module or (
            missing is not None and module.startswith(f"{missing}.")
        ):
            raise ImportError(f"Please install {mitigation or module}") from None
        raise


def flatten_columns(tbl: pa.Table, flatten: Optional[Union[int, bool]] = None):
    """
    Flatten all struct columns in a table.

    Parameters
    ----------
    flatten: Optional[Union[int, bool]]
        If flatten is True, flatten all nested columns.
        If flatten is an integer, flatten the nested columns up to the
        specified depth.
        If unspecified, do not flatten the nested columns.
    """
    if flatten is True:
        while True:
            tbl = tbl.flatten()
            # loop through all columns to check if there is any struct column
            if any(pa.types.is_struct(col.type) for col in tbl.schema):
                continue
            else:
                break
    # `bool` is a subclass of `int`, so guard against it explicitly: `flatten=False`
    # (and `None`) must mean "do not flatten" rather than falling into the integer
    # branch and raising on the `flatten <= 0` check.
    elif isinstance(flatten, int) and not isinstance(flatten, bool):
        if flatten <= 0:
            raise ValueError(
                "Please specify a positive integer for flatten or the boolean "
                "value `True`"
            )
        while flatten > 0:
            tbl = tbl.flatten()
            flatten -= 1
    return tbl


def _format_field_path(path: List[str]) -> str:
    def format_segment(segment: str) -> str:
        if all(char.isalnum() or char == "_" for char in segment):
            return segment
        return f"`{segment.replace('`', '``')}`"

    return ".".join(format_segment(segment) for segment in path)


def _iter_vector_columns(
    field: pa.Field,
    path: List[str],
    dim: Optional[int],
    is_vector: Callable[[pa.DataType], bool],
) -> List[str]:
    field_path = [*path, field.name]
    if is_vector(field.type):
        vector_dim = infer_vector_column_dim(field.type)
        if dim is None or vector_dim == dim:
            return [_format_field_path(field_path)]
        return []
    if pa.types.is_struct(field.type):
        columns = []
        for idx in range(field.type.num_fields):
            columns.extend(
                _iter_vector_columns(field.type.field(idx), field_path, dim, is_vector)
            )
        return columns
    return []


def _find_vector_columns(schema: pa.Schema, dim: Optional[int] = None) -> List[str]:
    # Int8 columns only count when nothing else matches, so that a table with both
    # a float32 and an int8 column keeps searching the float32 one by default.
    for is_vector in (is_vector_column, _is_int8_vector_column):
        columns = []
        for field in schema:
            columns.extend(_iter_vector_columns(field, [], dim, is_vector))
        if columns:
            return columns
    return []


def inf_vector_column_query(schema: pa.Schema, dim: Optional[int] = None) -> str:
    """
    Get the vector column name

    Parameters
    ----------
    schema : pa.Schema
        The schema of the vector column.

    Returns
    -------
    str: the vector column name.
    """
    vector_col_names = _find_vector_columns(schema, dim)

    if len(vector_col_names) == 0 and dim is not None:
        # The query's dimension matched no column. If the schema is
        # unambiguous without that filter, the single vector column is still
        # the right one to search: a dimension mismatch is a query-execution
        # error, not a missing-column error.
        unfiltered = _find_vector_columns(schema)
        if len(unfiltered) == 1:
            return unfiltered[0]
        vector_col_names = unfiltered

    if len(vector_col_names) > 1:
        raise ValueError(
            "Schema has more than one vector column. "
            "Please specify the vector column name "
            f"for vector search. Candidates: {vector_col_names}"
        )
    if len(vector_col_names) == 0:
        raise ValueError(
            "There is no vector column in the data. "
            "Please specify the vector column name for vector search"
        )
    return vector_col_names[0]


def is_vector_column(data_type: pa.DataType) -> bool:
    """
    Check if the column is a vector column.

    Parameters
    ----------
    data_type : pa.DataType
        The data type of the column.

    Returns
    -------
    bool: True if the column is a vector column.
    """
    data_type = _unwrap_rank1_tensor_type(data_type)
    if pa.types.is_fixed_size_list(data_type) and (
        pa.types.is_floating(data_type.value_type)
        or pa.types.is_uint8(data_type.value_type)
    ):
        return True
    # LargeList can carry a discoverable vector dimension, but Lance does not
    # currently accept it as a vector column for query execution.
    elif pa.types.is_list(data_type):
        return is_vector_column(data_type.value_type)
    return False


def _is_int8_vector_column(data_type: pa.DataType) -> bool:
    data_type = _unwrap_rank1_tensor_type(data_type)
    return pa.types.is_fixed_size_list(data_type) and pa.types.is_int8(
        data_type.value_type
    )


def infer_vector_column_dim(data_type: pa.DataType) -> Optional[int]:
    data_type = _unwrap_rank1_tensor_type(data_type)
    if pa.types.is_fixed_size_list(data_type):
        return data_type.list_size
    if pa.types.is_list(data_type) or pa.types.is_large_list(data_type):
        return infer_vector_column_dim(data_type.value_type)
    return None


def _unwrap_rank1_tensor_type(dtype: pa.DataType) -> pa.DataType:
    if isinstance(dtype, pa.FixedShapeTensorType) and len(dtype.shape) == 1:
        return dtype.storage_type
    return dtype


_VECTOR_QUERY_TYPES = (list, tuple, np.ndarray, pa.Array, pa.ChunkedArray)


def _is_nested_vector_element(value: Any) -> bool:
    if isinstance(value, _VECTOR_QUERY_TYPES):
        return True
    if isinstance(value, (str, bytes, bytearray, int, float, np.generic)):
        return False
    return isinstance(value, Sequence) or (
        _check_for_pandas(value) and getattr(value, "ndim", None) == 1
    )


def _series_to_query_vector(query: Any) -> Any:
    """Convert a pandas or polars Series of numbers or vectors to a NumPy array.

    Indexing a polars List or Array column returns a Series. Anything else,
    including a Series of strings, is returned unchanged.
    """
    if not (
        (_check_for_pandas(query) and isinstance(query, pd.Series))
        or (_check_for_polars(query) and isinstance(query, pl.Series))
    ):
        return query
    # Copy, so that later changes to the Series do not reach the query.
    values = np.array(query.to_numpy())
    if (
        len(values) == 0
        or values.dtype.kind in "biuf"
        or (
            values.dtype == object
            and (
                any(_is_nested_vector_element(v) for v in values)
                or all(
                    isinstance(v, (int, float, np.integer, np.floating, np.bool_))
                    for v in values
                )
            )
        )
    ):
        return values
    return query


_ARROW_LIST_SCALAR_TYPES = tuple(
    t
    for t in (
        pa.ListScalar,
        pa.LargeListScalar,
        pa.FixedSizeListScalar,
        getattr(pa, "ListViewScalar", None),
        getattr(pa, "LargeListViewScalar", None),
    )
    if t is not None
)


def _arrow_scalar_to_query_vector(query: Any) -> Any:
    """Convert a PyArrow list scalar to the Arrow array it holds.

    Indexing a vector column of a PyArrow table or array returns a list scalar,
    such as a ``FixedSizeListScalar``. A list scalar of vectors becomes a batch.
    Anything else, including a map scalar, is returned unchanged.
    """
    if not isinstance(query, _ARROW_LIST_SCALAR_TYPES) or isinstance(
        query, pa.MapScalar
    ):
        return query
    if not query.is_valid:
        raise ValueError("Query vector must not be null")
    return query.values


def _is_variable_vector_list(dtype: pa.DataType) -> bool:
    return (
        pa.types.is_list(dtype)
        or pa.types.is_large_list(dtype)
        or pa.types.is_list_view(dtype)
        or pa.types.is_large_list_view(dtype)
    )


def _validate_query_vector(query: Any) -> None:
    """Reject empty vector inputs before vector-column inference or execution."""
    if isinstance(query, (list, tuple)):
        if not query:
            raise ValueError("Query vector must not be empty")
        if _is_nested_vector_element(query[0]):
            for item in query:
                _validate_query_vector(item)
        return
    if isinstance(query, np.ndarray):
        if query.size == 0:
            raise ValueError("Query vector must not be empty")
        if (
            query.dtype == object
            and query.ndim == 1
            and len(query) > 0
            and _is_nested_vector_element(query[0])
        ):
            for item in query:
                _validate_query_vector(item)
        return
    if isinstance(query, (pa.Array, pa.ChunkedArray)):
        if len(query) == 0:
            raise ValueError("Query vector must not be empty")
        dtype = _unwrap_rank1_tensor_type(query.type)
        if pa.types.is_fixed_size_list(dtype) and dtype.list_size == 0:
            raise ValueError("Query vector must not be empty")
        if pa.types.is_list_view(dtype) or pa.types.is_large_list_view(dtype):
            # PyArrow 16 has no list_value_length kernel for views.
            if any(row.is_valid and len(row) == 0 for row in query):
                raise ValueError("Query vector must not be empty")
        elif pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
            import pyarrow.compute as pc

            if pc.any(pc.equal(pc.list_value_length(query), 0)).as_py():
                raise ValueError("Query vector must not be empty")
    elif _is_nested_vector_element(query):
        try:
            size = len(query)
        except (TypeError, ValueError):
            # Leave invalid or released memoryviews for execution.
            return
        if size == 0:
            raise ValueError("Query vector must not be empty")


def _query_vector_dim(query: Optional[Any]) -> Optional[int]:
    if query is None:
        return None
    if isinstance(query, np.ndarray):
        if query.ndim == 0:
            return None
        if query.dtype == object and query.ndim == 1 and len(query) > 0:
            first = query[0]
            if isinstance(first, np.ndarray):
                return first.shape[-1] if first.ndim > 0 else None
            if isinstance(first, (list, tuple, pa.Array, pa.ChunkedArray)):
                return _query_vector_dim(first)
            if _is_nested_vector_element(first):
                return len(first)
        return query.shape[-1]
    if isinstance(query, (pa.Array, pa.ChunkedArray)):
        if len(query) == 0:
            return None
        dtype = _unwrap_rank1_tensor_type(query.type)
        if pa.types.is_fixed_size_list(dtype):
            return dtype.list_size
        if _is_variable_vector_list(dtype):
            first = query[0].as_py()
            return len(first) if first is not None else None
        return len(query)
    if isinstance(query, (list, tuple)) and query:
        first = query[0]
        if isinstance(first, np.ndarray):
            return first.shape[-1] if first.ndim > 0 else None
        if _is_nested_vector_element(first):
            return len(first)
        return len(query)
    return None


def _with_column_names(config: dict) -> dict:
    """Add the Python names of the columns to a config that Node.js wrote.

    Node.js writes `sourceColumn` and `vectorColumn`. A config that Python wrote
    is returned as is.
    """
    for name, node_name in (
        ("source_column", "sourceColumn"),
        ("vector_column", "vectorColumn"),
    ):
        if name not in config and node_name in config:
            config = {**config, name: config[node_name]}
    return config


def _has_embedding_vector_column(schema: pa.Schema) -> bool:
    """Check for embedding metadata on a vector column without restoring models."""
    metadata = schema.metadata or {}
    serialized = metadata.get(
        b"embedding_functions", metadata.get("embedding_functions")
    )
    if serialized is None:
        return False

    # Metadata uses literal top-level field names. Search uses field paths,
    # which quote names containing punctuation.
    field_names = set(schema.names)
    embedding_paths = set()
    for config in json.loads(serialized):
        name = _with_column_names(config)["vector_column"]
        embedding_paths.add(_format_field_path([name]) if name in field_names else name)
    return any(path in embedding_paths for path in _find_vector_columns(schema))


def infer_vector_column_name(
    schema: Optional[pa.Schema],
    query_type: str,
    query: Optional[Any],  # inferred later in query builder
    vector_column_name: Optional[str],
):
    if query_type != "fts":
        _validate_query_vector(query)

    if vector_column_name is not None:
        return vector_column_name

    if query_type == "fts":
        # FTS queries do not require a vector column
        return None

    if query is None and query_type != "hybrid":
        # No vector search was requested (e.g. a plain scan), so there's
        # nothing to infer.
        return None

    if schema is None:
        raise ValueError("schema is required to infer a vector column")
    if (
        query_type == "auto"
        and isinstance(query, str)
        and not _has_embedding_vector_column(schema)
    ):
        return None

    vector_column_name = inf_vector_column_query(schema, dim=_query_vector_dim(query))

    if vector_column_name is None:
        raise ValueError(
            "No vector column found in the schema. Please specify the "
            "vector column name explicitly via the `vector_column_name` "
            "parameter."
        )

    return vector_column_name


@singledispatch
def value_to_sql(value):
    # pandas.NA (the missing value of nullable dtypes such as Int64) has its own
    # type, which cannot be registered without importing pandas.
    if _check_for_pandas(value) and value is pd.NA:
        return value_to_sql(None)
    raise NotImplementedError("SQL conversion is not implemented for this type")


@value_to_sql.register(str)
def _(value: str):
    value = value.replace("'", "''")
    return f"'{value}'"


@value_to_sql.register(bytes)
@value_to_sql.register(bytearray)
@value_to_sql.register(memoryview)
def _(value: Union[bytes, bytearray, memoryview]):
    """Convert bytes-like values to a hex string literal.

    See https://datafusion.apache.org/user-guide/sql/data_types.html#binary-types
    """
    # bytes() copies a memoryview's raw buffer, as Arrow binary ingestion does.
    return f"X'{binascii.hexlify(bytes(value)).decode()}'"


@value_to_sql.register(UUID)
def _(value: UUID):
    # Ingestion stores a UUID as FixedSizeBinary(16). The cast makes a string column
    # raise instead of storing the raw bytes as text.
    return f"arrow_cast({value_to_sql(value.bytes)}, 'FixedSizeBinary(16)')"


@value_to_sql.register(int)
def _(value: int):
    # int() first: str() of an int-valued Enum member is its name, e.g. "P.HIGH".
    return str(int(value))


@value_to_sql.register(float)
def _(value: float):
    # str() gives "nan" / "inf", which SQL would read as column names.
    if math.isnan(value):
        return "CAST('NaN' AS DOUBLE)"
    if math.isinf(value):
        return (
            "CAST('Infinity' AS DOUBLE)" if value > 0 else "CAST('-Infinity' AS DOUBLE)"
        )
    return str(float(value))


# The largest precision of an Arrow decimal type, Decimal256.
_MAX_DECIMAL_PRECISION = 76


def _decimal_text(value: Decimal) -> str:
    if not value.is_finite():
        raise ValueError("Non-finite Decimal values cannot be converted to SQL")
    return format(value, "f")


def _nested_value_to_sql(value) -> str:
    # A decimal inside a list or struct stays quoted text: the whole value is
    # cast to the column type, and decimals of different types next to each
    # other would need a common type wider than Decimal128.
    if isinstance(value, Enum):
        return _nested_value_to_sql(value.value)
    if isinstance(value, (pa.DictionaryScalar, pa.RunEndEncodedScalar)):
        return _nested_value_to_sql(value.value if value.is_valid else None)
    if isinstance(value, pa.Scalar) and pa.types.is_decimal(value.type):
        value = value.as_py()
    if isinstance(value, Decimal):
        return value_to_sql(_decimal_text(value))
    return value_to_sql(value)


@value_to_sql.register(Decimal)
def _(value: Decimal):
    # Exact decimal text avoids float rounding. A quoted literal alone is a
    # string, which a filter cannot compare with a decimal column, so it is cast
    # to a decimal type that holds it exactly. An update still casts it to the
    # type of the target column.
    text = _decimal_text(value)
    scale = max(-value.as_tuple().exponent, 0)
    whole = text.lstrip("-").split(".")[0].lstrip("0")
    precision = max(len(whole) + scale, 1)
    if precision > _MAX_DECIMAL_PRECISION:
        return value_to_sql(text)
    return f"CAST({value_to_sql(text)} AS DECIMAL({precision}, {scale}))"


@value_to_sql.register(bool)
def _(value: bool):
    return str(value).upper()


@value_to_sql.register(type(None))
def _(value: type(None)):
    return "NULL"


@value_to_sql.register(Enum)
def _(value: Enum):
    # Write the member's value, as model_to_dict does for a LanceModel field.
    return value_to_sql(value.value)


@value_to_sql.register(datetime)
def _(value: datetime):
    # pandas.NaT is a datetime instance, and the only one not equal to itself.
    if value != value:
        return value_to_sql(None)
    offset = value.utcoffset()
    if offset is not None and offset % timedelta(minutes=1):
        # Arrow's timestamp parser accepts offsets only in whole minutes.
        value = value.astimezone(timezone.utc)
    return f"'{value.isoformat()}'"


@value_to_sql.register(date)
def _(value: date):
    return f"'{value.isoformat()}'"


@value_to_sql.register(time)
def _time_to_sql(value: time, *, unit: str = "Microsecond") -> str:
    if value.utcoffset() is not None:
        raise ValueError(
            "time values with a timezone cannot be converted to SQL, "
            "because Arrow time columns do not store one"
        )
    # A plain string literal can be assigned to a time column but not compared with one.
    return f"arrow_cast('{value.isoformat()}', 'Time64({unit})')"


@value_to_sql.register(timedelta)
def _(value: timedelta):
    # Timedelta.value converts to nanoseconds, which can overflow for long spans.
    if _check_for_pandas(value) and isinstance(value, pd.Timedelta):
        return value_to_sql(value.to_timedelta64())
    microseconds = value // timedelta(microseconds=1)
    return f"arrow_cast({microseconds}, 'Duration(Microsecond)')"


# The SQL forms of str, bytes, int, finite float, bool and None values.
_SQL_LITERAL = re.compile(
    r"'(?:[^']|'')*'|X'[0-9a-f]*'|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?|TRUE|FALSE|NULL",
    re.DOTALL,
)
_HEX_LITERAL = re.compile(r"X'[0-9a-f]*'")
_UNSIGNED_INTEGER = re.compile(r"\d+")
_INT64_MAX = 2**63 - 1
_UINT64_MAX = 2**64 - 1
_ARROW_CAST = re.compile(
    r"arrow_cast\("
    r"(?:'(?:[^']|'')*'|X'[0-9a-f]*'|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?), "
    r"'([^']+)'\)"
)


def _sql_arrow_type(element: str) -> Optional[str]:
    if _HEX_LITERAL.fullmatch(element):
        return "Binary"
    match = _ARROW_CAST.fullmatch(element)
    if match is not None:
        return match.group(1)
    return None


@dataclass
class _WrappedTime:
    """A wrapper dispatches its time or typed time list without array casts."""

    value: Union[time, pa.Scalar]


def _is_arrow_time_list(value) -> bool:
    return (
        isinstance(value, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar))
        and value.is_valid
        and _list_of_times(value.type)
    )


def _array_element_to_sql(value) -> str:
    if isinstance(value, _WrappedTime):
        return _nested_value_to_sql(value.value)
    if isinstance(value, (pa.DictionaryScalar, pa.RunEndEncodedScalar)):
        return _array_element_to_sql(value.value if value.is_valid else None)
    # make_array cannot coerce different time units, even across nested lists.
    if isinstance(value, time):
        return _time_to_sql(value, unit="Nanosecond")
    if isinstance(value, (pa.Time32Scalar, pa.Time64Scalar)) and value.is_valid:
        if value.type.unit != "ns":
            value = value.cast(pa.time64("ns"))
    if _is_arrow_time_list(value):
        value = value.cast(_with_nanosecond_times(value.type))
    return _nested_value_to_sql(value)


def _prepare_wrapped_element(value, units, path, in_list):
    prepared = _prepare_struct_element(value, units, path)
    if in_list and (
        isinstance(prepared, (time, pa.Time32Scalar, pa.Time64Scalar))
        or _is_arrow_time_list(prepared)
    ):
        return _WrappedTime(prepared)
    return prepared


def _prepare_struct_element(value, units, path=(), in_list=False):
    """Expand wrappers once and record the time units that survive SQL rendering."""
    if value is None or type(value) in (str, int, float, bool):
        return value
    if isinstance(value, pa.Scalar) and not value.is_valid:
        return None
    if isinstance(value, (pa.DictionaryScalar, pa.RunEndEncodedScalar)):
        return _prepare_struct_element(value.value, units, path, in_list)
    if isinstance(value, (Enum, _WrappedTime)):
        return _prepare_wrapped_element(value.value, units, path, in_list)
    if isinstance(value, pydantic.BaseModel):
        from .pydantic import model_to_dict

        return _prepare_wrapped_element(model_to_dict(value), units, path, in_list)
    if isinstance(value, np.ndarray) and value.dtype == object:
        return _prepare_wrapped_element(value.tolist(), units, path, in_list)
    if isinstance(value, (set, frozenset)):
        value = _set_to_list(value)
    if isinstance(value, (time, pa.Time32Scalar, pa.Time64Scalar)):
        unit = "us" if isinstance(value, time) else value.type.unit
        units.setdefault(path, set()).add("ns" if in_list else unit)
    elif isinstance(value, (dict, pa.StructScalar)):
        return {
            key: _prepare_struct_element(value[key], units, (*path, key))
            for key in value.keys()
        }
    elif isinstance(value, (list, tuple)):
        return [_prepare_struct_element(item, units, path, True) for item in value]
    elif _is_struct_list(value):
        for item in value.values:
            _prepare_struct_element(item, units, path)
    elif _is_arrow_time_list(value) and len(value.values) > 0:
        child_type = value.type.value_type
        if pa.types.is_time(child_type):
            # Even a null child of a non-empty time list gets a typed SQL cast.
            units.setdefault(path, set()).add("ns" if in_list else child_type.unit)
        else:
            for item in value.values:
                _prepare_struct_element(item, units, path, in_list)
    return value


def _unwrap_times(value):
    if isinstance(value, _WrappedTime):
        return value.value
    if isinstance(value, list):
        return [_unwrap_times(item) for item in value]
    return value


def _struct_element_to_sql(value, mixed_fields, path=()) -> str:
    if isinstance(value, (pa.DictionaryScalar, pa.RunEndEncodedScalar)):
        return _struct_element_to_sql(
            value.value if value.is_valid else None, mixed_fields, path
        )
    if path in mixed_fields:
        value = _unwrap_times(value)
        if mixed_fields[path] == "us":
            if isinstance(value, pa.Time32Scalar):
                value = value.cast(pa.time64("us"))
            if isinstance(value, (time, pa.Time64Scalar)):
                return _nested_value_to_sql(value)
        return _array_element_to_sql(value)
    if isinstance(value, pa.StructScalar) and value.is_valid:
        value = {key: value[key] for key in value.keys()}
    if isinstance(value, dict):
        return _struct_to_sql(
            value, lambda k, v: _struct_element_to_sql(v, mixed_fields, (*path, k))
        )
    if _is_struct_list(value) or isinstance(value, (list, tuple)):
        if any(field[: len(path)] == path for field in mixed_fields):
            items = value.values if _is_struct_list(value) else value
            return _array_to_sql(
                [_struct_element_to_sql(item, mixed_fields, path) for item in items]
            )
    return _nested_value_to_sql(value)


@value_to_sql.register(list)
@value_to_sql.register(tuple)
def _(value: Union[list, tuple]):
    # make_array requires matching time units at each field path. Filters
    # also require the original unit wherever the values already agree.
    units = {}
    value = _prepare_struct_element(value, units)
    mixed_fields = {
        path: "ns" if "ns" in seen else "us"
        for path, seen in units.items()
        if len(seen) > 1
    }
    if mixed_fields:
        return _array_to_sql([_struct_element_to_sql(v, mixed_fields) for v in value])
    return _array_to_sql([_array_element_to_sql(v) for v in value])


def _array_to_sql(elements) -> str:
    numbers = [e for e in elements if e != "NULL"]
    if (
        numbers
        and all(_UNSIGNED_INTEGER.fullmatch(e) for e in numbers)
        and any(int(e) > _INT64_MAX for e in numbers)
        and all(int(e) <= _UINT64_MAX for e in numbers)
    ):
        # Lance types an integer literal above the int64 range as UInt64 and the
        # others as Int64, and an array needs one type, so cast them all.
        elements = [
            e if e == "NULL" else f"arrow_cast({e}, 'UInt64')" for e in elements
        ]
    if "NULL" in elements:
        # DataFusion's make_array cannot unify untyped NULL with types outside
        # its union categories (such as Binary and FixedSizeBinary).
        arrow_types = {_sql_arrow_type(e) for e in elements if e != "NULL"}
        if len(arrow_types) == 1:
            arrow_type = next(iter(arrow_types))
            if arrow_type is not None:
                typed_null = f"arrow_cast(NULL, '{arrow_type}')"
                elements = [typed_null if e == "NULL" else e for e in elements]
    if all(_SQL_LITERAL.fullmatch(e) for e in elements):
        return "[" + ", ".join(elements) + "]"
    # Lance accepts only literal values inside [...], so build arrays of casts
    # (NaN, infinity, times, durations), structs or nested lists with make_array.
    return "make_array(" + ", ".join(elements) + ")"


def _set_to_list(value: Union[set, frozenset]):
    # Written as a list, sorted when the elements allow, as model_to_dict does
    # for a LanceModel set field.
    try:
        return sorted(value)
    except TypeError:
        return list(value)


@value_to_sql.register(set)
@value_to_sql.register(frozenset)
def _(value: Union[set, frozenset]):
    return value_to_sql(_set_to_list(value))


@value_to_sql.register(dict)
def _(value: dict):
    return _struct_to_sql(value, lambda k, v: _nested_value_to_sql(v))


def _struct_to_sql(value: dict, render: Callable) -> str:
    # https://datafusion.apache.org/user-guide/sql/scalar_functions.html#named-struct
    # Render the field name through value_to_sql(str(...)) as well so that keys
    # containing characters meaningful in SQL (e.g. a single quote) are escaped
    # the same way string values are. A bare f"'{k}'" would emit invalid SQL for
    # a key like "it's".
    return (
        "named_struct("
        + ", ".join(f"{value_to_sql(str(k))}, {render(k, v)}" for k, v in value.items())
        + ")"
    )


@value_to_sql.register(pydantic.BaseModel)
def _(value: pydantic.BaseModel):
    # A nested model is a struct, written the same way as in add().
    from .pydantic import model_to_dict

    return value_to_sql(model_to_dict(value))


@value_to_sql.register(pa.Scalar)
def _(value: pa.Scalar):
    return value_to_sql(value.as_py())


@value_to_sql.register(pa.Date32Scalar)
@value_to_sql.register(pa.Date64Scalar)
def _(value: Union[pa.Date32Scalar, pa.Date64Scalar]):
    try:
        day = value.as_py()
    except OverflowError:
        # Arrow dates can extend beyond the range of datetime.date.
        return f"arrow_cast({value.value}, 'Date{value.type.bit_width}')"
    return value_to_sql(day)


@value_to_sql.register(pa.TimestampScalar)
def _(value: pa.TimestampScalar):
    if not value.is_valid:
        return value_to_sql(None)
    if value.type.unit != "ns":
        try:
            timestamp = value.as_py()
        except OverflowError:
            # Only bypass Python for out-of-range dates. A numeric cast
            # truncates negative fractions toward zero at lower precision.
            return _timestamp_to_sql(value.value, value.type.unit, value.type.tz)
        return value_to_sql(timestamp)
    # Arrow can format nanoseconds directly, without a pandas Timestamp.
    # Use UTC for zoned values so the literal preserves the instant.
    timestamp = (
        value.cast(pa.timestamp("ns", "UTC")) if value.type.tz is not None else value
    )
    return value_to_sql(timestamp.cast(pa.string()).as_py().replace(" ", "T", 1))


@value_to_sql.register(pa.DictionaryScalar)
@value_to_sql.register(pa.RunEndEncodedScalar)
def _(value: Union[pa.DictionaryScalar, pa.RunEndEncodedScalar]):
    # Decode to an Arrow scalar so the typed serializers keep its precision.
    return value_to_sql(value.value if value.is_valid else None)


@value_to_sql.register(pa.ListScalar)
@value_to_sql.register(pa.LargeListScalar)
@value_to_sql.register(pa.FixedSizeListScalar)
def _(value: pa.ListScalar):
    # Convert the typed children one by one: as_py() would round time64[ns]
    # and duration[ns] children to Python time and timedelta first.
    if not value.is_valid:
        return value_to_sql(None)
    child_type = value.type.value_type
    if (_is_struct_list(value) or _list_of_times(value.type)) and len(value.values) > 0:
        # Arrow children already share a type. Preserve time units, including
        # inside structs, so a filter can compare the list with its column.
        if pa.types.is_time(child_type):
            null = f"arrow_cast(NULL, '{_arrow_time_type_to_sql(child_type)}')"
        else:
            null = "NULL"
        elements = [value_to_sql(v) if v.is_valid else null for v in value.values]
        return "make_array(" + ", ".join(elements) + ")"
    return value_to_sql(list(value.values))


def _is_struct_list(value) -> bool:
    return (
        isinstance(value, (pa.ListScalar, pa.LargeListScalar, pa.FixedSizeListScalar))
        and value.is_valid
        and pa.types.is_struct(_list_leaf_type(value.type))
    )


def _list_of_times(data_type: pa.DataType) -> bool:
    return pa.types.is_time(_list_leaf_type(data_type))


def _list_leaf_type(data_type: pa.DataType) -> pa.DataType:
    while (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        data_type = data_type.value_type
    return data_type


def _with_nanosecond_times(data_type: pa.DataType) -> pa.DataType:
    if pa.types.is_time(data_type):
        return pa.time64("ns")
    value_type = _with_nanosecond_times(data_type.value_type)
    if pa.types.is_fixed_size_list(data_type):
        return pa.list_(value_type, data_type.list_size)
    if pa.types.is_large_list(data_type):
        return pa.large_list(value_type)
    return pa.list_(value_type)


@value_to_sql.register(pa.StructScalar)
def _(value: pa.StructScalar):
    if not value.is_valid:
        return value_to_sql(None)
    return value_to_sql({k: value[k] for k in value.keys()})


_ARROW_TIME_UNITS = {
    "s": "Second",
    "ms": "Millisecond",
    "us": "Microsecond",
    "ns": "Nanosecond",
}
_NANOSECONDS_PER_ARROW_UNIT = {
    "s": 1_000_000_000,
    "ms": 1_000_000,
    "us": 1_000,
    "ns": 1,
}
_SECONDS_PER_NUMPY_UNIT = {"W": 604_800, "D": 86_400, "h": 3600, "m": 60}


def _timestamp_to_sql(count: int, unit: str, tz: Optional[str]) -> str:
    arrow_unit = _ARROW_TIME_UNITS[unit]
    arrow_tz = 'Some("UTC")' if tz is not None else "None"
    return f"arrow_cast({count}, 'Timestamp({arrow_unit}, {arrow_tz})')"


def _arrow_time_type_to_sql(data_type: pa.DataType) -> str:
    return f"Time{data_type.bit_width}({_ARROW_TIME_UNITS[data_type.unit]})"


@value_to_sql.register(pa.DurationScalar)
@value_to_sql.register(pa.Time32Scalar)
@value_to_sql.register(pa.Time64Scalar)
def _(value: Union[pa.DurationScalar, pa.Time32Scalar, pa.Time64Scalar]):
    # Cast the raw count in the scalar's own type: as_py() would round a
    # nanosecond value to the microseconds of a Python timedelta or time, and
    # a Python time is written as Time64, which a Time32 column cannot match.
    if not value.is_valid:
        return value_to_sql(None)
    if pa.types.is_duration(value.type):
        unit = _ARROW_TIME_UNITS[value.type.unit]
        return f"arrow_cast({value.value}, 'Duration({unit})')"
    return f"arrow_cast({value.value}, '{_arrow_time_type_to_sql(value.type)}')"


@value_to_sql.register(pa.MapScalar)
def _(value: pa.MapScalar):
    if not value.is_valid:
        return value_to_sql(None)
    keys = value_to_sql(list(value.values.field(0)))
    values = value_to_sql(list(value.values.field(1)))
    return f"map({keys}, {values})"


@value_to_sql.register(np.ndarray)
def _(value: np.ndarray):
    if value.dtype.type in (np.datetime64, np.timedelta64):
        # Keep NumPy scalars for the unit-aware serializers. tolist() turns
        # nanoseconds into bare integers and other timestamps into naive datetimes.
        return value_to_sql(value[()] if value.ndim == 0 else list(value))
    return value_to_sql(value.tolist())


@value_to_sql.register(np.bool_)
def _(value: np.bool_):
    return value_to_sql(bool(value))


@value_to_sql.register(np.integer)
def _(value: np.integer):
    return value_to_sql(int(value))


@value_to_sql.register(np.floating)
def _(value: np.floating):
    return value_to_sql(float(value))


@value_to_sql.register(np.datetime64)
def _numpy_datetime_to_sql(
    value: np.datetime64,
    *,
    target_type: Optional[pa.DataType] = None,
    typed_literal: bool = False,
) -> str:
    if np.isnat(value):
        return value_to_sql(None)
    unit, step = np.datetime_data(value.dtype)
    if unit in ("ps", "fs", "as"):
        raise ValueError("SQL timestamps cannot preserve sub-nanosecond precision")
    if target_type is None or not typed_literal:
        timestamp = str(np.datetime_as_string(value, unit="ns", timezone="UTC"))
        if target_type is None or len(timestamp.partition("-")[0]) == 4:
            return value_to_sql(timestamp)

    # The date and timestamp parsers require a four-digit year. Use a typed
    # epoch count and floor to the column precision, including before the epoch.
    is_date = pa.types.is_date(target_type)
    kind = "date" if is_date else "timestamp"
    count = int(value.view(np.int64)) * step
    if unit in _SECONDS_PER_NUMPY_UNIT:
        count *= _SECONDS_PER_NUMPY_UNIT[unit]
        unit = "s"
    elif unit in ("Y", "M"):
        seconds = value.astype("datetime64[s]")
        if np.isnat(seconds) or seconds.astype(value.dtype) != value:
            raise ValueError(f"datetime64 value is out of range for a SQL {kind}")
        count = int(seconds.view(np.int64))
        unit = "s"

    if is_date:
        nanos_per_tick = 86_400_000_000_000  # days
    else:
        nanos_per_tick = _NANOSECONDS_PER_ARROW_UNIT[target_type.unit]
    count = count * _NANOSECONDS_PER_ARROW_UNIT[unit] // nanos_per_tick
    if pa.types.is_date64(target_type):
        # Date64 stores whole calendar days as milliseconds.
        count *= 86_400_000
    limit = 1 << (target_type.bit_width - 1)
    if not -limit <= count < limit:
        raise ValueError(f"datetime64 value is out of range for a SQL {kind}")
    if is_date:
        return f"arrow_cast({count}, 'Date{target_type.bit_width}')"
    return _timestamp_to_sql(count, target_type.unit, "UTC")


def _numpy_datetime_array_to_sql(
    value: np.ndarray, target_type: Optional[pa.DataType]
) -> str:
    for _ in range(value.ndim):
        if target_type is None or not (
            pa.types.is_list(target_type)
            or pa.types.is_large_list(target_type)
            or pa.types.is_fixed_size_list(target_type)
        ):
            return value_to_sql(value)
        target_type = target_type.value_type
    if target_type is None or not (
        pa.types.is_timestamp(target_type) or pa.types.is_date(target_type)
    ):
        return value_to_sql(value)

    def render(item: Union[np.ndarray, np.datetime64]) -> str:
        if item is np.ma.masked:
            return value_to_sql(None)
        if isinstance(item, np.datetime64):
            # make_array requires a common type for ordinary and extended years.
            return _numpy_datetime_to_sql(
                item, target_type=target_type, typed_literal=True
            )
        if len(item) == 0:
            return "[]"
        return "make_array(" + ", ".join(render(child) for child in item) + ")"

    return render(value[()] if value.ndim == 0 else value)


@value_to_sql.register(np.timedelta64)
def _(value: np.timedelta64):
    if np.isnat(value):
        return value_to_sql(None)
    unit, step = np.datetime_data(value.dtype)
    # A dtype such as timedelta64[2ms] counts pairs of milliseconds.
    count = int(value.view(np.int64)) * step
    if unit in _SECONDS_PER_NUMPY_UNIT:
        count *= _SECONDS_PER_NUMPY_UNIT[unit]
        unit = "s"
    elif unit not in _ARROW_TIME_UNITS:
        raise ValueError(f"Cannot represent NumPy timedelta64 unit {unit!r} in Arrow")
    if not -(2**63) <= count < 2**63:
        raise ValueError("timedelta64 value is out of range for a SQL duration")
    return value_to_sql(pa.scalar(count, type=pa.duration(unit)))


def deprecated(func):
    """This is a decorator which can be used to mark functions
    as deprecated. It will result in a warning being emitted
    when the function is used."""

    @functools.wraps(func)
    def new_func(*args, **kwargs):
        warnings.simplefilter("always", DeprecationWarning)  # turn off filter
        warnings.warn(
            (
                f"Function {func.__name__} is deprecated and will be "
                "removed in a future version"
            ),
            category=DeprecationWarning,
            stacklevel=2,
        )
        warnings.simplefilter("default", DeprecationWarning)  # reset filter
        return func(*args, **kwargs)

    return new_func


def validate_table_name(name: str):
    """Verify the table name is valid."""
    native_validate_table_name(name)


def add_note(base_exception: BaseException, note: str):
    if hasattr(base_exception, "add_note"):
        base_exception.add_note(note)
    elif isinstance(base_exception.args[0], str):
        base_exception.args = (
            base_exception.args[0] + "\n" + note,
            *base_exception.args[1:],
        )
    else:
        raise ValueError("Cannot add note to exception")


def _polars_field(field: pa.Field) -> pa.Field:
    """Describe a column by types that Polars has.

    Extension types become their storage type, maps become lists of key and value
    structs, dictionaries of anything but strings become their values, and half
    floats become 32-bit floats.
    """
    data_type = field.type
    if isinstance(data_type, pa.BaseExtensionType):
        data_type = data_type.storage_type
    elif _field_extension_name(field) == "lance.json":
        # Tables store JSON as binary, but reads return it as text.
        data_type = pa.string()
    if pa.types.is_struct(data_type):
        data_type = pa.struct([_polars_field(child) for child in data_type])
    elif pa.types.is_map(data_type):
        entry = pa.struct(
            [_polars_field(data_type.key_field), _polars_field(data_type.item_field)]
        )
        data_type = pa.list_(entry)
    elif pa.types.is_fixed_size_list(data_type):
        data_type = pa.list_(_polars_field(data_type.value_field), data_type.list_size)
    elif pa.types.is_large_list(data_type):
        data_type = pa.large_list(_polars_field(data_type.value_field))
    elif pa.types.is_list(data_type):
        data_type = pa.list_(_polars_field(data_type.value_field))
    elif pa.types.is_dictionary(data_type):
        # Polars only has categories of strings.
        value_type = _without_view(data_type.value_type)
        if pa.types.is_string(value_type) or pa.types.is_large_string(value_type):
            data_type = pa.dictionary(
                data_type.index_type, value_type, data_type.ordered
            )
        else:
            data_type = _polars_field(pa.field(field.name, value_type)).type
    elif pa.types.is_float16(data_type):
        data_type = pa.float32()
    metadata = {
        key: value
        for key, value in (field.metadata or {}).items()
        if not key.startswith(b"ARROW:extension:")
    }
    return field.with_type(data_type).with_metadata(metadata or None)


def _without_view(data_type: pa.DataType) -> pa.DataType:
    if pa.types.is_string_view(data_type):
        return pa.string()
    return pa.binary() if pa.types.is_binary_view(data_type) else data_type


def _contains_dictionary(data_type: pa.DataType) -> bool:
    if isinstance(data_type, pa.BaseExtensionType):
        data_type = data_type.storage_type
    return pa.types.is_dictionary(data_type) or any(
        _contains_dictionary(data_type.field(i).type)
        for i in range(data_type.num_fields)
    )


def _plain_dictionaries(array: pa.Array) -> pa.Array:
    """Replace dictionaries of views, and null values in dictionaries.

    PyArrow can't take views out of a dictionary, and older versions of Polars read
    null values in a dictionary as empty strings.
    """
    from .table import _is_list_like, _with_list_values

    data_type = array.type
    if not _contains_dictionary(data_type):
        return array
    if isinstance(data_type, pa.BaseExtensionType):
        # Polars gets the storage of every extension type.
        return _plain_dictionaries(array.storage)
    if pa.types.is_dictionary(data_type):
        indices, values = array.indices, array.dictionary
        value_type = _without_view(values.type)
        if value_type != values.type:
            # PyArrow 16 can't cast views either.
            values = pa.array(values.to_pylist(), value_type)
        if values.null_count:
            missing = values.is_null().take(indices)
            indices = pc.if_else(missing, pa.scalar(None, indices.type), indices)
        return pa.DictionaryArray.from_arrays(
            indices, values, ordered=data_type.ordered
        )
    if pa.types.is_struct(data_type):
        children = [
            _plain_dictionaries(array.field(i)) for i in range(data_type.num_fields)
        ]
        fields = [f.with_type(c.type) for f, c in zip(data_type, children)]
        # PyArrow 16 rejects map entries with a mask, even if nothing is null.
        mask = array.is_null() if array.null_count else None
        return pa.StructArray.from_arrays(children, fields=fields, mask=mask)
    if _is_list_like(data_type) or pa.types.is_map(data_type):
        return _with_list_values(array, _plain_dictionaries(array.values))
    return array


def _without_polars_enum(field: pa.Field) -> pa.Field:
    """Remove the categories that a Polars Enum adds to the metadata of a field."""
    data_type = field.type
    if pa.types.is_struct(data_type):
        data_type = pa.struct([_without_polars_enum(child) for child in data_type])
    elif pa.types.is_fixed_size_list(data_type):
        child = _without_polars_enum(data_type.value_field)
        data_type = pa.list_(child, data_type.list_size)
    elif pa.types.is_large_list(data_type):
        data_type = pa.large_list(_without_polars_enum(data_type.value_field))
    elif pa.types.is_list(data_type):
        data_type = pa.list_(_without_polars_enum(data_type.value_field))
    metadata = {
        key: value
        for key, value in (field.metadata or {}).items()
        if not key.startswith(b"_PL_ENUM_VALUES")
    }
    return field.with_type(data_type).with_metadata(metadata or None)


def _polars_null_count(series: "pl.Series") -> int:
    """Count the nulls of a series at every depth."""
    import polars

    count = series.null_count()
    if series.dtype == polars.Struct:
        fields = series.struct.unnest().get_columns()
        count += sum(_polars_null_count(field) for field in fields)
    elif series.dtype in (polars.List, polars.Array):
        count += _polars_null_count(series.explode())
    return count


def polars_enums_to_widen(
    data: Union[pa.Table, pa.RecordBatch], frame: Optional["pl.DataFrame"] = None
) -> List["pl.Series"]:
    """Read the Enum columns with other values than their categories as Categorical.

    A table keeps the categories of a Polars Enum, but accepts any string. Polars
    1.32 and later reads a string outside the categories as null. ``frame`` is the
    data as Polars reads it, if the caller has it.
    """
    import polars

    if Version(polars.__version__) < Version("1.32"):
        return []

    def read(column, field):
        if not column.type.equals(field.type, check_metadata=True):
            column = column.cast(field.type)
        table = pa.Table.from_arrays([column], schema=pa.schema([field]))
        return polars.from_arrow(table).to_series()

    widened = []
    for index, (column, field) in enumerate(zip(data.columns, data.schema)):
        plain_field = _without_polars_enum(field)
        if plain_field.equals(field, check_metadata=True):
            continue
        enum = read(column, field) if frame is None else frame.to_series(index)
        plain = read(column, plain_field)
        if _polars_null_count(enum) > _polars_null_count(plain):
            # Polars names a column without a name after its position.
            widened.append(plain.alias(enum.name))
    return widened


def _contains_fixed_size_list(data_type: pa.DataType) -> bool:
    return pa.types.is_fixed_size_list(data_type) or any(
        _contains_fixed_size_list(data_type.field(i).type)
        for i in range(data_type.num_fields)
    )


def _has_spare_values(array: pa.Array) -> bool:
    """Whether a fixed-size list at any depth holds values of other rows."""
    from .table import _is_list_like

    if pa.types.is_struct(array.type):
        children = (array.field(i) for i in range(array.type.num_fields))
        return any(_has_spare_values(child) for child in children)
    if not _is_list_like(array.type):
        return False
    if pa.types.is_fixed_size_list(array.type):
        if len(array.values) != len(array) * array.type.list_size:
            return True
    return _has_spare_values(array.values)


def _without_spare_values(
    data: Union[pa.Table, pa.RecordBatch],
) -> Union[pa.Table, pa.RecordBatch]:
    """Copy the columns with fixed-size lists that hold values of other rows.

    Polars before 2.2 fails on them if the rows contain a null, and versions before
    1.0 can read the values of the wrong rows. A slice of a table has such columns,
    and a cast of a sliced struct or list column gives its children such values.
    """
    is_table = isinstance(data, pa.Table)
    batches = None
    for i, field in enumerate(data.schema):
        if not _contains_fixed_size_list(field.type):
            continue
        if not is_table:
            chunks = [data.column(i)]
        elif pa.types.is_fixed_size_list(field.type):
            # Polars reads batches, which slice a column whose chunks are longer.
            batches = data.to_batches() if batches is None else batches
            chunks = [batch.column(i) for batch in batches]
        else:
            # Older Polars versions lose a dictionary column next to a struct column
            # with several chunks, so don't add any here.
            chunks = data.column(i).chunks
        spare = [_has_spare_values(chunk) for chunk in chunks]
        if any(spare):
            chunks = [
                pa.concat_arrays([chunk]) if copy else chunk
                for chunk, copy in zip(chunks, spare)
            ]
            column = pa.chunked_array(chunks, field.type) if is_table else chunks[0]
            data = data.set_column(i, field, column)
    return data


def polars_schema(schema: pa.Schema) -> pa.Schema:
    """Replace the types in a schema that Polars does not have."""
    return pa.schema([_polars_field(f) for f in schema], metadata=schema.metadata)


def to_polars_arrow(data: Any) -> Any:
    """Convert the columns of a table or batch whose types Polars does not have."""
    if not isinstance(data, (pa.Table, pa.RecordBatch)):
        return data
    if any(_contains_dictionary(field.type) for field in data.schema):
        columns = [
            pa.chunked_array(
                [_plain_dictionaries(chunk) for chunk in column.chunks]
                or [_plain_dictionaries(pa.nulls(0, column.type))]
            )
            if isinstance(column, pa.ChunkedArray)
            else _plain_dictionaries(column)
            for column in data.columns
        ]
        fields = [f.with_type(c.type) for f, c in zip(data.schema, columns)]
        data = type(data).from_arrays(
            columns, schema=pa.schema(fields, metadata=data.schema.metadata)
        )
    schema = polars_schema(data.schema)
    if schema.equals(data.schema, check_metadata=True):
        return _without_spare_values(data)
    columns = [
        # Nested extension types can be declared by field metadata alone.
        column
        if column.type.equals(field.type, check_metadata=True)
        else column.cast(field.type)
        for column, field in zip(data.columns, schema)
    ]
    return _without_spare_values(type(data).from_arrays(columns, schema=schema))


def arrow_to_polars(data: Any) -> "pl.DataFrame":
    """Convert Arrow data to a Polars DataFrame."""
    import polars

    data = to_polars_arrow(data)
    frame = polars.from_arrow(data)
    if isinstance(data, (pa.Table, pa.RecordBatch)):
        frame = frame.with_columns(polars_enums_to_widen(data, frame))
    return frame


def tbl_to_tensor(tbl: Union[pa.Table, pa.RecordBatch]):
    """
    Convert a PyArrow Table or RecordBatch to a PyTorch Tensor.

    Each column is converted to a tensor (using zero-copy via DLPack)
    and the columns are then stacked into a single tensor.

    Fails if torch is not installed.
    Fails if any column is more than one chunk.
    Fails if a column's data type is not supported by PyTorch.

    Parameters
    ----------
    tbl : pa.Table or pa.RecordBatch
        The table or record batch to convert to a tensor.

    Returns
    -------
    torch.Tensor: The tensor containing the columns of the table.
    """
    torch = attempt_import_or_raise("torch", "torch")

    def to_tensor(col: Union[pa.Array, pa.ChunkedArray]):
        if isinstance(col, pa.ChunkedArray):
            if col.num_chunks > 1:
                raise Exception(
                    "Single batch was too large to fit into a one-chunk table"
                )
            col = col.chunk(0) if col.num_chunks else pa.array([], type=col.type)
        return torch.from_dlpack(col)

    return torch.stack([to_tensor(tbl.column(i)) for i in range(tbl.num_columns)])


_BFLOAT16_EXTENSION_NAME = "lance.bfloat16"
_ARROW_EXTENSION_NAME_KEY = "ARROW:extension:name"


def _field_metadata_value(field: pa.Field, key: str):
    metadata = field.metadata or {}
    value = metadata.get(key.encode()) or metadata.get(key)
    if isinstance(value, bytes):
        return value.decode()
    return value


def _field_extension_name(field: pa.Field) -> Optional[str]:
    extension_name = _field_metadata_value(field, _ARROW_EXTENSION_NAME_KEY)
    if extension_name is not None:
        return extension_name
    if isinstance(field.type, pa.ExtensionType):
        return field.type.extension_name
    return None


def _field_storage_type(field: pa.Field) -> pa.DataType:
    if isinstance(field.type, pa.ExtensionType):
        return field.type.storage_type
    return field.type


def _is_bfloat16_field(field: pa.Field) -> bool:
    if _field_extension_name(field) != _BFLOAT16_EXTENSION_NAME:
        return False
    storage_type = _field_storage_type(field)
    return pa.types.is_fixed_size_binary(storage_type) and storage_type.byte_width == 2


def _check_torch_nulls(array: pa.Array, column_name: str) -> None:
    if array.null_count:
        raise ValueError(
            f"Cannot convert column `{column_name}` to a torch tensor because it "
            f"contains {array.null_count} null value(s). Drop or fill nulls before "
            "using a torch format."
        )


def _bfloat16_to_tensor(array: pa.Array, torch, column_name: str):
    storage = array.storage if isinstance(array.type, pa.ExtensionType) else array
    storage_type = storage.type
    if not (
        pa.types.is_fixed_size_binary(storage_type) and storage_type.byte_width == 2
    ):
        raise ValueError(
            f"Column `{column_name}` is marked as {_BFLOAT16_EXTENSION_NAME!r} but "
            f"has storage type {storage_type}. The lance.bfloat16 extension requires "
            "fixed_size_binary[2] storage."
        )
    _check_torch_nulls(storage, column_name)
    if len(storage) == 0:
        return torch.empty((0,), dtype=torch.bfloat16)

    buffer = storage.buffers()[1]
    if buffer is None:
        return torch.empty((0,), dtype=torch.bfloat16)
    offset = storage.offset * 2
    byte_length = len(storage) * 2
    if buffer.size < offset + byte_length:
        raise ValueError(
            f"Column `{column_name}` has a truncated bfloat16 value buffer."
        )

    # Arrow stores bfloat16 as two little-endian bytes. Copy only on big-endian
    # hosts before viewing the same bits as torch.bfloat16.
    values = np.frombuffer(
        buffer, dtype=np.dtype("<u2"), count=len(storage), offset=offset
    )
    if sys.byteorder != "little":
        values = values.astype(np.uint16)
    # Older torch releases cannot create a tensor from np.uint16, so view the
    # same bits as signed 16-bit values before interpreting them as bfloat16.
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "ignore",
            message="The given NumPy array is not writable",
            category=UserWarning,
        )
        return torch.from_numpy(values.view(np.int16)).view(torch.bfloat16)


def _leaf_to_tensor(array: pa.Array, field: pa.Field, torch, column_name: str):
    _check_torch_nulls(array, column_name)
    if _is_bfloat16_field(field):
        return _bfloat16_to_tensor(array, torch, column_name)

    data_type = array.type
    if isinstance(data_type, pa.ExtensionType):
        raise ValueError(
            f"Unsupported PyTorch column type {data_type} for column "
            f"`{column_name}`. Supported extension types are "
            f"{_BFLOAT16_EXTENSION_NAME!r} and arrow.fixed_shape_tensor."
        )
    if (
        pa.types.is_boolean(data_type)
        or pa.types.is_integer(data_type)
        or pa.types.is_floating(data_type)
    ):
        # Arrow packs booleans as bits while torch uses one byte per value, so
        # boolean columns always need a copy. Other numeric columns share the
        # Arrow buffer.
        zero_copy_only = not pa.types.is_boolean(data_type)
        try:
            numpy_values = array.to_numpy(zero_copy_only=zero_copy_only)
        except pa.ArrowInvalid as err:
            raise ValueError(
                f"Cannot convert column `{column_name}` of type {data_type} to a "
                f"torch tensor without copying: {err}"
            ) from err
        if pa.types.is_unsigned_integer(data_type) and not hasattr(
            torch, numpy_values.dtype.name
        ):
            signed_dtype = np.dtype(f"int{data_type.bit_width}")
            # Within the signed range, both dtypes have the same bit pattern.
            if int(numpy_values.max(initial=0)) > np.iinfo(signed_dtype).max:
                raise ValueError(
                    f"Column `{column_name}` contains {data_type} values outside "
                    f"the {signed_dtype} range. PyTorch 2.3 or newer is required "
                    f"to convert these values to a {data_type} tensor."
                )
            numpy_values = numpy_values.view(signed_dtype)
        try:
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore",
                    message="The given NumPy array is not writable",
                    category=UserWarning,
                )
                return torch.from_numpy(numpy_values)
        except (TypeError, RuntimeError) as err:
            raise ValueError(
                f"Cannot convert column `{column_name}` of type {data_type} to a "
                f"torch tensor: {err}"
            ) from err
    if pa.types.is_fixed_size_binary(data_type) and data_type.byte_width == 2:
        raise ValueError(
            f"Column `{column_name}` has type fixed_size_binary[2] but is not "
            f"marked with {_ARROW_EXTENSION_NAME_KEY!r} = "
            f"{_BFLOAT16_EXTENSION_NAME!r}. An unmarked binary column is not "
            "treated as bfloat16."
        )
    raise ValueError(
        f"Unsupported PyTorch column type {data_type} for column `{column_name}`. "
        "Supported leaf types are boolean, integer, floating point, and "
        f"{_BFLOAT16_EXTENSION_NAME!r} fixed_size_binary[2] values."
    )


def _fixed_size_list_to_tensor(array: pa.FixedSizeListArray, torch, column_name: str):
    _check_torch_nulls(array, column_name)
    width = array.type.list_size
    values = array.values.slice(array.offset * width, len(array) * width)
    child_tensor = _arrow_column_to_tensor(
        values, array.type.value_field, torch, column_name
    )
    return child_tensor.reshape((len(array), width, *child_tensor.shape[1:]))


def _fixed_shape_tensor_to_tensor(array: pa.Array, torch, column_name: str):
    _check_torch_nulls(array, column_name)
    tensor_type = array.type
    storage = array.storage
    physical_shape = list(tensor_type.shape)
    permutation = list(getattr(tensor_type, "permutation", None) or [])
    storage_tensor = _arrow_column_to_tensor(
        storage, storage.type.value_field, torch, column_name
    )
    tensor = storage_tensor.reshape((len(array), *physical_shape))
    if permutation:
        # Arrow's ``shape`` is the physical row-major shape, and
        # ``permutation`` maps a logical axis to its physical axis. Transposing
        # by it restores the logical shape as a view.
        tensor = tensor.permute([0] + [axis + 1 for axis in permutation])
    return tensor


def _arrow_column_to_tensor(array: pa.Array, field: pa.Field, torch, column_name: str):
    if isinstance(array.type, pa.FixedShapeTensorType):
        return _fixed_shape_tensor_to_tensor(array, torch, column_name)
    if pa.types.is_fixed_size_list(array.type):
        return _fixed_size_list_to_tensor(array, torch, column_name)
    return _leaf_to_tensor(array, field, torch, column_name).reshape((len(array),))


def _is_nullable_numeric_scalar(array: pa.Array) -> bool:
    data_type = array.type
    if isinstance(data_type, pa.ExtensionType) or array.null_count == 0:
        return False
    return pa.types.is_integer(data_type) or pa.types.is_floating(data_type)


def _nullable_numeric_scalar_to_tensor(array: pa.Array, torch, column_name: str):
    try:
        numpy_values = array.to_numpy(zero_copy_only=False)
    except pa.ArrowInvalid as err:
        raise ValueError(
            f"Cannot convert nullable column `{column_name}` of type {array.type} "
            f"to a torch tensor: {err}"
        ) from err
    try:
        return torch.from_numpy(numpy_values)
    except (TypeError, RuntimeError) as err:
        raise ValueError(
            f"Cannot convert nullable column `{column_name}` of type {array.type} "
            f"to a torch tensor: {err}"
        ) from err


def _batch_column_tensors(batch: pa.RecordBatch, allow_scalar_nulls: bool = False):
    torch = attempt_import_or_raise("torch", "torch")
    columns = []
    for field, column in zip(batch.schema, batch.columns):
        if allow_scalar_nulls and _is_nullable_numeric_scalar(column):
            tensor = _nullable_numeric_scalar_to_tensor(column, torch, field.name)
        else:
            tensor = _arrow_column_to_tensor(column, field, torch, field.name)
        columns.append((field.name, tensor))
    return torch, columns


def _uniform_column_tensors(
    batch: pa.RecordBatch, format_name: str, allow_scalar_nulls: bool = False
):
    torch, columns = _batch_column_tensors(batch, allow_scalar_nulls=allow_scalar_nulls)
    if len(columns) <= 1:
        return torch, columns

    first_name, first = columns[0]
    first_shape = tuple(first.shape[1:])
    for name, tensor in columns[1:]:
        shape = tuple(tensor.shape[1:])
        if shape != first_shape:
            raise ValueError(
                f"Cannot use the {format_name!r} format because column `{name}` "
                f"has sample shape {shape} while column `{first_name}` has sample "
                f'shape {first_shape}. Use with_format("torch_dict") for columns '
                'with different shapes, or with_format("torch") for a list of '
                "per-row dicts."
            )
    return torch, columns


def batch_to_tensor(batch: pa.RecordBatch):
    """
    Convert a PyArrow RecordBatch to a PyTorch Tensor.

    Each column is converted to a tensor with shape ``(rows, *sample_shape)``
    and the columns are stacked along a new leading dimension. Scalar columns
    have sample shape ``()`` and fixed-size-list columns contribute each list
    dimension. All columns must have the same sample shape.

    Fails if torch is not installed.
    Fails if a column's data type is not supported by PyTorch.
    Fails if a column contains nulls.

    Parameters
    ----------
    batch : pa.RecordBatch
        The record batch to convert to a tensor.

    Returns
    -------
    torch.Tensor: A tensor with shape ``(columns, rows, *sample_shape)``. A
        one-column batch returns an ``unsqueeze(0)`` view of that column.
    """
    torch, columns = _uniform_column_tensors(batch, "torch_col")
    if not columns:
        return torch.empty((0, batch.num_rows))
    if len(columns) == 1:
        return columns[0][1].unsqueeze(0)
    return torch.stack([tensor for _, tensor in columns], dim=0)


def _check_torch_row_nullable_integer_precision(batch: pa.RecordBatch) -> None:
    # A null in an integer column promotes the whole row to float64 for NaN.
    # Check the other scalar integer columns as well: they share that dtype.
    if not any(
        column.null_count and pa.types.is_integer(column.type)
        for column in batch.columns
    ):
        return

    # Smaller integers are always exact, as are all values in this interval.
    # Beyond it, some values are still exact, so check only the outliers.
    exact_limit = 1 << 53
    for field, column in zip(batch.schema, batch.columns):
        if not pa.types.is_integer(field.type) or field.type.bit_width < 64:
            continue
        bounds = pc.min_max(column).as_py()
        low, high = bounds["min"], bounds["max"]
        if low is None or (-exact_limit <= low and high <= exact_limit):
            continue
        # Use same-type scalars so the bounds test itself remains integer-exact.
        outliers = pc.greater(column, pa.scalar(exact_limit, type=field.type))
        if pa.types.is_signed_integer(field.type):
            outliers = pc.or_(
                outliers, pc.less(column, pa.scalar(-exact_limit, type=field.type))
            )
        for scalar in column.filter(outliers):
            value = scalar.as_py()
            if int(float(value)) != value:
                raise ValueError(
                    f"Cannot use 'torch_row': column `{field.name}` cannot be "
                    "converted to float64 for nullable integers without losing "
                    'precision. Use with_format("arrow") to retain exact values.'
                )


def batch_to_tensor_rows(batch: pa.RecordBatch):
    """
    Convert a PyArrow RecordBatch to a list of PyTorch Tensors, one per row.

    Each row tensor has shape ``(columns, *sample_shape)``. All columns must
    have the same sample shape, so a table mixing scalar and vector columns
    should use ``torch_dict`` or ``torch`` instead. Dtypes are combined with
    ``torch.promote_types``, matching PyTorch's numeric promotion rules.

    Fails if torch is not installed.
    Fails if a column's data type is not supported by PyTorch.
    Nulls in ordinary integer or floating scalar columns become ``NaN``.
    Reject scalar integer values that would lose precision when a null integer
    promotes the row to float64. Nulls in nested fixed-size-list or tensor
    columns are rejected.

    Parameters
    ----------
    batch : pa.RecordBatch
        The record batch to convert.

    Returns
    -------
    list[torch.Tensor]
        One tensor per row, each with shape ``(columns, *sample_shape)``. A
        one-column scalar batch produces ``(1,)`` tensors.
    """
    torch, columns = _uniform_column_tensors(
        batch, "torch_row", allow_scalar_nulls=True
    )
    if not columns:
        return [torch.empty((0,)) for _ in range(batch.num_rows)]

    _check_torch_row_nullable_integer_precision(batch)
    dtype = columns[0][1].dtype
    for _, tensor in columns[1:]:
        dtype = torch.promote_types(dtype, tensor.dtype)
    tensors = [
        tensor if tensor.dtype == dtype else tensor.to(dtype) for _, tensor in columns
    ]
    stacked = torch.stack(tensors, dim=1)
    return list(stacked.unbind(dim=0))


def batch_to_tensor_columns(batch: pa.RecordBatch):
    """
    Convert a PyArrow RecordBatch to a dict of per-column PyTorch Tensors.

    Each tensor has shape ``(rows, *sample_shape)`` and shares Arrow storage
    where the layout allows it. Unlike ``torch_col`` and ``torch_row``, columns
    may have different sample shapes. This is the transform behind
    ``Permutation.with_format("torch_dict")`` and can be consumed directly by
    a ``DataLoader`` with an identity ``collate_fn``.

    Fails if torch is not installed.
    Fails if a column's data type is not supported by PyTorch.
    Fails if a column contains nulls.

    Parameters
    ----------
    batch : pa.RecordBatch
        The record batch to convert.

    Returns
    -------
    dict[str, torch.Tensor]
        A tensor per column, each with shape ``(rows, *sample_shape)``.
    """
    _, columns = _batch_column_tensors(batch)
    return dict(columns)


def batch_to_tensor_dict(batch: pa.RecordBatch):
    """
    Convert a PyArrow RecordBatch to a list of per-row dicts of PyTorch Tensors.

    Each column is converted to a tensor with shape ``(rows, *sample_shape)``,
    then sliced per row. The result is a list whose length is
    ``batch.num_rows`` and whose items are dicts keyed by column name. This
    shape composes directly with PyTorch's default ``DataLoader`` collate,
    which stacks the per-row dicts back into a dict of batched tensors.

    Fails if torch is not installed.
    Fails if a column's data type is not supported by PyTorch.
    Fails if a column contains nulls.

    Parameters
    ----------
    batch : pa.RecordBatch
        The record batch to convert.

    Returns
    -------
    list[dict[str, torch.Tensor]]
        One per-row dict per row in the batch. Each dict maps column name to a
        tensor view into the column.
    """
    _, columns = _batch_column_tensors(batch)
    return [
        {name: tensor[i] for name, tensor in columns} for i in range(batch.num_rows)
    ]
