# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors


import binascii
import collections.abc
import functools
import importlib
import json
import math
import os
import pathlib
import re
import sys
import typing
import warnings
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from functools import singledispatch
from typing import Tuple, Union, Optional, Any, List
from urllib.parse import urlparse

import numpy as np
import pyarrow as pa
import pyarrow.fs as pa_fs
import pydantic

from ._lancedb import validate_table_name as native_validate_table_name
from .dependencies import _check_for_pandas, pandas as pd
from .schema import type_contains_map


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
    field: pa.Field, path: List[str], dim: Optional[int] = None
) -> List[str]:
    field_path = [*path, field.name]
    if is_vector_column(field.type):
        vector_dim = infer_vector_column_dim(field.type)
        if dim is None or vector_dim == dim:
            return [_format_field_path(field_path)]
        return []
    if pa.types.is_struct(field.type):
        columns = []
        for idx in range(field.type.num_fields):
            columns.extend(_iter_vector_columns(field.type.field(idx), field_path, dim))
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
    vector_col_names = []
    for field in schema:
        vector_col_names.extend(_iter_vector_columns(field, [], dim))

    if len(vector_col_names) == 0 and dim is not None:
        # The query's dimension matched no column. If the schema is
        # unambiguous without that filter, the single vector column is still
        # the right one to search: a dimension mismatch is a query-execution
        # error, not a missing-column error.
        unfiltered = []
        for field in schema:
            unfiltered.extend(_iter_vector_columns(field, []))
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


def _validate_query_vector(query: Any) -> None:
    """Reject empty vector inputs before vector-column inference or execution."""
    if isinstance(query, (list, tuple)):
        if not query:
            raise ValueError("Query vector must not be empty")
        if isinstance(query[0], (list, tuple, np.ndarray, pa.Array, pa.ChunkedArray)):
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
            and isinstance(
                query[0], (list, tuple, np.ndarray, pa.Array, pa.ChunkedArray)
            )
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
        if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
            import pyarrow.compute as pc

            if pc.any(pc.equal(pc.list_value_length(query), 0)).as_py():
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
        return query.shape[-1]
    if isinstance(query, (pa.Array, pa.ChunkedArray)):
        if len(query) == 0:
            return None
        dtype = _unwrap_rank1_tensor_type(query.type)
        if pa.types.is_fixed_size_list(dtype):
            return dtype.list_size
        if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
            first = query[0].as_py()
            return len(first) if first is not None else None
        return len(query)
    if isinstance(query, (list, tuple)) and query:
        first = query[0]
        if isinstance(first, np.ndarray):
            return first.shape[-1] if first.ndim > 0 else None
        if isinstance(first, (list, tuple, pa.Array, pa.ChunkedArray)):
            return len(first)
        return len(query)
    return None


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
        name = config["vector_column"]
        embedding_paths.add(_format_field_path([name]) if name in field_names else name)
    return any(
        path in embedding_paths
        for field in schema
        for path in _iter_vector_columns(field, [])
    )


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


@value_to_sql.register(Decimal)
def _(value: Decimal):
    if not value.is_finite():
        raise ValueError("Non-finite Decimal values cannot be converted to SQL")
    # Quote exact decimal text so the target-column cast avoids float rounding.
    return value_to_sql(format(value, "f"))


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
    return f"'{value.isoformat()}'"


@value_to_sql.register(date)
def _(value: date):
    return f"'{value.isoformat()}'"


@value_to_sql.register(time)
def _(value: time):
    if value.utcoffset() is not None:
        raise ValueError(
            "time values with a timezone cannot be converted to SQL, "
            "because Arrow time columns do not store one"
        )
    # A plain string literal can be assigned to a time column but not compared with one.
    return f"arrow_cast('{value.isoformat()}', 'Time64(Microsecond)')"


@value_to_sql.register(timedelta)
def _(value: timedelta):
    # Lance does not accept INTERVAL literals, so cast the exact count of the
    # smallest unit. pandas.Timedelta, a timedelta subclass, keeps nanoseconds.
    nanoseconds = getattr(value, "value", None)
    if isinstance(nanoseconds, int):
        return f"arrow_cast({nanoseconds}, 'Duration(Nanosecond)')"
    microseconds = value // timedelta(microseconds=1)
    return f"arrow_cast({microseconds}, 'Duration(Microsecond)')"


# The SQL forms of str, bytes, int, finite float, bool and None values.
_SQL_LITERAL = re.compile(
    r"'(?:[^']|'')*'|X'[0-9a-f]*'|-?\d+(?:\.\d+)?(?:e[+-]?\d+)?|TRUE|FALSE|NULL",
    re.DOTALL,
)


@value_to_sql.register(list)
@value_to_sql.register(tuple)
def _(value: Union[list, tuple]):
    elements = [value_to_sql(v) for v in value]
    if all(_SQL_LITERAL.fullmatch(e) for e in elements):
        return "[" + ", ".join(elements) + "]"
    # Lance accepts only literal values inside [...], so build arrays of casts
    # (NaN, infinity, times, durations), structs or nested lists with make_array.
    return "make_array(" + ", ".join(elements) + ")"


@value_to_sql.register(set)
@value_to_sql.register(frozenset)
def _(value: Union[set, frozenset]):
    # Written as a list, sorted when the elements allow, as model_to_dict does
    # for a LanceModel set field.
    try:
        elements = sorted(value)
    except TypeError:
        elements = list(value)
    return value_to_sql(elements)


@value_to_sql.register(dict)
def _(value: dict):
    # https://datafusion.apache.org/user-guide/sql/scalar_functions.html#named-struct
    # Render the field name through value_to_sql(str(...)) as well so that keys
    # containing characters meaningful in SQL (e.g. a single quote) are escaped
    # the same way string values are. A bare f"'{k}'" would emit invalid SQL for
    # a key like "it's".
    return (
        "named_struct("
        + ", ".join(
            f"{value_to_sql(str(k))}, {value_to_sql(v)}" for k, v in value.items()
        )
        + ")"
    )


class _SqlMap(dict):
    """A dict that value_to_sql writes as a map, not as a struct."""


@value_to_sql.register(_SqlMap)
def _(value: _SqlMap):
    # https://datafusion.apache.org/user-guide/sql/scalar_functions.html#map
    keys = value_to_sql(list(value.keys()))
    values = value_to_sql(list(value.values()))
    return f"map({keys}, {values})"


def _mark_maps_by_annotation(annotation: Any, value: Any) -> Any:
    """Wrap the dicts that a type annotation says are maps in _SqlMap.

    value is a model dumped to plain Python, and annotation is the type it was
    dumped from. Nested models, lists and map values are followed.
    """
    from .pydantic import _resolve_named_type, _unwrap_optional_annotation

    annotation = _resolve_named_type(annotation)
    inner = _unwrap_optional_annotation(annotation)
    if inner is not None:
        annotation = inner
    if typing.get_origin(annotation) is typing.Annotated:
        annotation = typing.get_args(annotation)[0]
    origin = typing.get_origin(annotation)
    args = typing.get_args(annotation)
    if isinstance(value, dict):
        if origin in (dict, collections.abc.Mapping):
            item = args[1] if len(args) == 2 else Any
            return _SqlMap(
                {k: _mark_maps_by_annotation(item, v) for k, v in value.items()}
            )
        if isinstance(annotation, type) and issubclass(annotation, pydantic.BaseModel):
            fields = {}
            for name, info in annotation.model_fields.items():
                for key in (name, info.alias, info.serialization_alias):
                    if key:
                        fields[key] = info.annotation
            return {
                k: _mark_maps_by_annotation(fields.get(k, Any), v)
                for k, v in value.items()
            }
    elif isinstance(value, (list, tuple)) and origin in (
        list,
        tuple,
        set,
        frozenset,
        collections.abc.Sequence,
    ):
        element = next((arg for arg in args if arg is not Ellipsis), Any)
        return [_mark_maps_by_annotation(element, v) for v in value]
    return value


def _mark_maps_by_type(value: Any, data_type: pa.DataType) -> Any:
    # Models are left alone: value_to_sql reads their annotations.
    if value is None or isinstance(value, pydantic.BaseModel):
        return value
    if pa.types.is_struct(data_type) and isinstance(value, dict):
        types = {field.name: field.type for field in data_type}
        return {
            k: _mark_maps_by_type(v, types[k]) if k in types else v
            for k, v in value.items()
        }
    if pa.types.is_map(data_type) and isinstance(value, dict):
        return _SqlMap(
            {k: _mark_maps_by_type(v, data_type.item_type) for k, v in value.items()}
        )
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ) and isinstance(value, (list, tuple)):
        return [_mark_maps_by_type(v, data_type.value_type) for v in value]
    return value


def mark_maps_by_type(value: Any, data_type: pa.DataType) -> Any:
    """Wrap the dicts that sit at a map in data_type in _SqlMap.

    A plain dict does not say whether it is a struct or a map, so the type of the
    column it is written to does. Structs, lists and map values are followed to
    any depth. Models are returned as they are, value_to_sql marks their maps from
    their annotations.
    """
    if value is None or not type_contains_map(data_type):
        return value
    return _mark_maps_by_type(value, data_type)


def _struct_fields(data_type: pa.StructType) -> dict:
    return {
        data_type.field(i).name: data_type.field(i).type
        for i in range(data_type.num_fields)
    }


def _is_list_type(data_type: pa.DataType) -> bool:
    return (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    )


def _contains_model(value: Any) -> bool:
    if isinstance(value, pydantic.BaseModel):
        return True
    if isinstance(value, dict):
        return any(_contains_model(v) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_model(v) for v in value)
    return False


def _dump_models(value: Any) -> Any:
    """Replace models in value by their dump, the way value_to_sql writes them."""
    from .pydantic import model_to_dict

    if isinstance(value, pydantic.BaseModel):
        dumped = model_to_dict(value)
        return _dump_models(dumped) if isinstance(dumped, (dict, list)) else dumped
    if isinstance(value, dict):
        return {k: _dump_models(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_dump_models(v) for v in value]
    return value


def _model_entries(model: pydantic.BaseModel) -> list:
    """The entries of model_dump(by_alias=False), with the model's own child values.

    Each entry is (name, aliases, value, dumped value). value is what the model
    holds, so a nested model keeps its type even when annotated Any or as a
    union. Entries that are not declared fields, such as extras, have no aliases.
    """
    from .pydantic import model_to_dict

    dumped = model_to_dict(model, by_alias=False)
    fields = type(model).model_fields
    extra = getattr(model, "__pydantic_extra__", None) or {}
    entries = []
    for key, dumped_value in dumped.items():
        if key in fields:
            info = fields[key]
            aliases = [
                a
                for a in (info.serialization_alias, info.alias)
                if isinstance(a, str) and a != key
            ]
            entries.append((key, aliases, getattr(model, key), dumped_value))
        else:
            entries.append((key, [], extra.get(key, dumped_value), dumped_value))
    return entries


def _align_value(value: Any, data_type: pa.DataType) -> Any:
    if value is None:
        return value
    if isinstance(value, pydantic.BaseModel):
        if pa.types.is_struct(data_type):
            return _align_model(value, data_type)
        return _align_value(_dump_models(value), data_type)
    if isinstance(value, dict):
        if pa.types.is_struct(data_type):
            types = _struct_fields(data_type)
            return {
                k: _align_value(v, types[k]) if k in types else _dump_models(v)
                for k, v in value.items()
            }
        if pa.types.is_map(data_type):
            return _SqlMap(
                {k: _align_value(v, data_type.item_type) for k, v in value.items()}
            )
    elif isinstance(value, (list, tuple)) and _is_list_type(data_type):
        return [_align_value(v, data_type.value_type) for v in value]
    return _dump_models(value)


def _align_model(model: pydantic.BaseModel, data_type: pa.StructType) -> dict:
    """Dump a model keyed by the struct fields it is written to.

    A field goes to the struct field with its Python name, which is what a
    LanceModel schema uses. Only when the struct has no field with the Python
    name does it go to its alias, and only if no other entry has that name.
    """
    types = _struct_fields(data_type)
    entries = _model_entries(model)
    names = {name for name, _, _, _ in entries}
    result = {}
    for name, aliases, value, dumped_value in entries:
        key = name
        if name not in types:
            for alias in aliases:
                if alias in types and alias not in names:
                    key = alias
                    break
        if key in types:
            value = _align_value(value, types[key])
        elif _contains_model(value):
            value = _dump_models(value)
        else:
            value = dumped_value
        if key in result:
            raise ValueError(
                f"Two fields of {type(model).__name__} are written to {key!r}"
            )
        result[key] = value
    return result


def prepare_update_value(value: Any, data_type: pa.DataType) -> Any:
    """Prepare a value for update() for the type it is written to.

    A plain dict does not say whether it is a struct or a map, so the type of the
    column or nested field does, and dicts at a map are wrapped in _SqlMap.
    Structs, lists and map values are followed to any depth. A model written to a
    struct is dumped with the struct's field names: its Python names, or the
    alias of a field when the struct has the alias but not the Python name.
    """
    if value is None:
        return value
    if _contains_model(value):
        return _align_value(value, data_type)
    if not type_contains_map(data_type):
        return value
    return _mark_maps_by_type(value, data_type)


@value_to_sql.register(pydantic.BaseModel)
def _(value: pydantic.BaseModel):
    # A nested model is a struct, written the same way as in add(). Its Dict[K, V]
    # fields are maps, which the annotations tell, at any depth.
    from .pydantic import model_to_dict

    return value_to_sql(_mark_maps_by_annotation(type(value), model_to_dict(value)))


@value_to_sql.register(pa.Scalar)
def _(value: pa.Scalar):
    return value_to_sql(value.as_py())


@value_to_sql.register(pa.DictionaryScalar)
def _(value: pa.DictionaryScalar):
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
    return value_to_sql(list(value.values))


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
_SECONDS_PER_NUMPY_UNIT = {"W": 604_800, "D": 86_400, "h": 3600, "m": 60}


@value_to_sql.register(pa.DurationScalar)
@value_to_sql.register(pa.Time64Scalar)
def _(value: Union[pa.DurationScalar, pa.Time64Scalar]):
    # Cast the raw count in the scalar's own unit: as_py() would round a
    # nanosecond value to the microseconds of a Python timedelta or time.
    if not value.is_valid:
        return value_to_sql(None)
    kind = "Duration" if pa.types.is_duration(value.type) else "Time64"
    unit = _ARROW_TIME_UNITS[value.type.unit]
    return f"arrow_cast({value.value}, '{kind}({unit})')"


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
def _(value: np.datetime64):
    if np.isnat(value):
        return value_to_sql(None)
    if np.datetime_data(value.dtype)[0] in ("ps", "fs", "as"):
        raise ValueError("SQL timestamps cannot preserve sub-nanosecond precision")
    return value_to_sql(str(np.datetime_as_string(value, unit="ns", timezone="UTC")))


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
    Nulls in nested fixed-size-list or tensor columns are rejected.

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
