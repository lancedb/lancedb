# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from __future__ import annotations

import asyncio
import inspect
import json
import math
import operator
import sys
from abc import ABC, abstractmethod
from collections.abc import Iterable as AbcIterable, Sequence as AbcSequence
from concurrent.futures import ThreadPoolExecutor
from copy import copy, deepcopy
from datetime import timedelta
from enum import Enum
from itertools import islice
from operator import index as _as_index
from time import monotonic
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    Iterator,
    List,
    Literal,
    Mapping,
    Optional,
    Protocol,
    Tuple,
    Type,
    TypeVar,
    Union,
    runtime_checkable,
)

import deprecation
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pydantic
from pydantic_core import PydanticUndefined, SchemaValidator
from typing_extensions import Annotated

from lancedb._lancedb import (
    _parse_field_path,
    _pin_hybrid_snapshot,
    _share_hybrid_subquery_filter,
    _uses_sql_subquery_filter,
    fts_query_to_json,
)
from lancedb.background_loop import LOOP
from . import __version__
from .arrow import AsyncRecordBatchReader
from .dependencies import pandas as pd
from .embeddings.registry import _embedding_for_column
from .exceptions import PaginationUnsupportedError, UnsupportedMetadata
from .query_result import AsyncQueryResult, QueryPage, QueryResult, _track_total_hits
from .expr import Expr
from .pydantic import (
    _hashable_map_key,
)
from .rerankers.base import Reranker
from .rerankers.rrf import RRFReranker
from .rerankers.util import check_reranker_result
from .schema import (
    _is_json_field,
    blob_column_paths,
    is_blob_like_field,
    schema_has_blob_field,
    type_contains_map,
)
from .util import (
    _VECTOR_QUERY_TYPES,
    _arrow_scalar_to_query_vector,
    _is_nested_vector_element,
    _is_variable_vector_list,
    _series_to_query_vector,
    _unwrap_rank1_tensor_type,
    _validate_query_vector,
    add_note,
    arrow_to_polars,
    flatten_columns,
    get_uri_scheme,
    inf_vector_column_query,
)
from . import _wal_hybrid  # WAL-PK-FUSION: delete.
from ._blob import (
    BLOB_MODE_TO_HANDLING,
    FetchBlobsAsync,
    FetchBlobsSync,
    _has_column_path,
    _remote_blob_snapshot,
    blob_auto_row_id_for_scan,
    blob_projection_sources,
    blob_v2_projection_sources,
    finalize_blob_query_table,
    reject_unfetchable_blob_columns,
    reject_unmatched_blob_outputs,
    replace_blob_columns_with_bytes,
    replace_blob_columns_with_bytes_sync,
    strip_auto_row_ids,
    validate_blob_mode,
)
from .types import BlobMode, QueryProjection, SqlOrExpr

if TYPE_CHECKING:
    from typing import Self

    import PIL
    import polars as pl

    from ._lancedb import FTSQuery as LanceFTSQuery
    from ._lancedb import HybridQuery as LanceHybridQuery
    from ._lancedb import PyQueryRequest
    from ._lancedb import Query as LanceQuery
    from ._lancedb import TakeQuery as LanceTakeQuery
    from ._lancedb import VectorQuery as LanceVectorQuery
    from .common import VEC
    from .embeddings import EmbeddingFunctionConfig
    from .pydantic import LanceModel
    from .table import AsyncTable, Table

T = TypeVar("T", bound="LanceModel")


def _parse_json_value(value: Any, field: pa.Field) -> Any:
    if value is None:
        return None

    if _is_json_field(field):
        if not isinstance(value, str):
            return value
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value

    if pa.types.is_struct(field.type) and isinstance(value, dict):
        child_fields = {child.name: child for child in field.type}
        return {
            name: _parse_json_value(child_value, child_fields[name])
            if name in child_fields
            else child_value
            for name, child_value in value.items()
        }

    if (
        pa.types.is_list(field.type)
        or pa.types.is_large_list(field.type)
        or pa.types.is_fixed_size_list(field.type)
    ) and isinstance(value, list):
        return [_parse_json_value(item, field.type.value_field) for item in value]

    if pa.types.is_map(field.type) and isinstance(value, list):
        entries = []
        for entry in value:
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                return value
            key, item = entry
            entries.append(
                (
                    _parse_json_value(key, field.type.key_field),
                    _parse_json_value(item, field.type.item_field),
                )
            )
        return entries

    return value


def _json_parse_field(field: pa.Field) -> Optional[pa.Field]:
    """Cut `field` down to the branches that reach a JSON field, or return None.

    `_parse_json_value` only descends into what the field it is given describes,
    so passing the result skips vectors and other values that cannot hold JSON.
    """
    if _is_json_field(field):
        return field

    data_type = field.type
    if pa.types.is_struct(data_type):
        children = [c for c in map(_json_parse_field, data_type) if c is not None]
        return field.with_type(pa.struct(children)) if children else None

    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        item = _json_parse_field(data_type.value_field)
        return None if item is None else field.with_type(pa.list_(item))

    if pa.types.is_map(data_type):
        key = _json_parse_field(data_type.key_field)
        item = _json_parse_field(data_type.item_field)
        if key is None and item is None:
            return None
        return field.with_type(
            pa.map_(
                data_type.key_field if key is None else key,
                data_type.item_field if item is None else item,
            )
        )

    return None


def _to_pylist(table: pa.Table, parse_json: bool) -> List[dict]:
    rows = table.to_pylist()
    if not parse_json:
        return rows

    # The last column wins for a repeated name, as it does in `to_pylist`.
    fields = {field.name: field for field in table.schema}
    plan = {name: _json_parse_field(field) for name, field in fields.items()}
    json_fields = [(name, field) for name, field in plan.items() if field is not None]
    for row in rows:
        for name, field in json_fields:
            row[name] = _parse_json_value(row[name], field)
    return rows


def _top_level_alias_key(alias: Any) -> str | None:
    if isinstance(alias, str):
        return alias
    if isinstance(alias, pydantic.AliasPath) and alias.path:
        key = alias.path[0]
        return key if isinstance(key, str) else None
    return None


def _alias_choices(alias: Any) -> tuple[Any, ...]:
    return (
        tuple(alias.choices) if isinstance(alias, pydantic.AliasChoices) else (alias,)
    )


def _single_component_alias(alias: Any) -> str | None:
    if isinstance(alias, pydantic.AliasPath) and len(alias.path) != 1:
        # A nested path needs a structured payload; do not infer one here.
        return None
    return _top_level_alias_key(alias)


def _has_alias_value(alias: Any, row: dict) -> bool:
    if isinstance(alias, pydantic.AliasPath):
        return alias.search_dict_for_path(row) is not PydanticUndefined
    return isinstance(alias, str) and alias in row


def _maps_to_dicts(value: Any, arrow_type: pa.DataType) -> Any:
    """Turn the maps in `value`, which Arrow returns as key-value pairs, into dicts."""
    if value is None:
        return None
    if pa.types.is_map(arrow_type):
        result = {}
        for key, item in value:
            key = _hashable_map_key(_maps_to_dicts(key, arrow_type.key_type))
            if key in result:
                raise ValueError(
                    "Cannot convert Arrow map with a duplicate map key to a dict"
                )
            result[key] = _maps_to_dicts(item, arrow_type.item_type)
        return result
    if pa.types.is_struct(arrow_type):
        return {
            field.name: _maps_to_dicts(value[field.name], field.type)
            for field in arrow_type
        }
    if (
        pa.types.is_list(arrow_type)
        or pa.types.is_large_list(arrow_type)
        or pa.types.is_fixed_size_list(arrow_type)
    ):
        return [_maps_to_dicts(item, arrow_type.value_type) for item in value]
    return value


def _nested_keys(value: Any) -> Iterator[Any]:
    """All keys of the dicts in `value`."""
    if isinstance(value, Mapping):
        yield from value
        value = value.values()
    elif not isinstance(value, (list, tuple)):
        return
    for item in value:
        if not isinstance(item, (float, int, str, bytes)):  # vectors are long
            yield from _nested_keys(item)


def _has_collection_keys(value: Any) -> bool:
    return any(isinstance(key, (tuple, frozenset)) for key in _nested_keys(value))


def _same_result(left: Any, right: Any) -> bool:
    try:
        return type(left) is type(right) and bool(left == right)
    except Exception:
        return True  # it cannot be ruled out


# Schemas that hand their input to another one, and where they keep it.
_WRAPPED_SCHEMAS = {
    "definitions": "schema",
    "nullable": "schema",
    "default": "schema",
    "custom-error": "schema",
    "function-after": "schema",
    "lax-or-strict": "lax_schema",
    "json-or-python": "python_schema",
}


class _MapKeyCheck:
    """Finds map keys that Pydantic makes equal, such as (1, 2) and (2, 1) for a
    frozenset. It would only keep the last of their values.

    This follows a row through the schema of its model instead of looking at the
    result, because a validator can return anything.
    """

    def __init__(self) -> None:
        self._definitions: Dict[str, Any] = {}
        # By the ids of a schema and its configuration, which the model keeps alive.
        self._validators: Dict[Tuple[int, int], SchemaValidator] = {}
        self._recorders: Dict[Tuple[int, int], Tuple[SchemaValidator, list]] = {}
        self._configs: Dict[int, List[Any]] = {}
        self._outer_config: Any = None
        self._checked: Dict[Tuple[int, int, int], Any] = {}

    def check_row(self, row: Dict[str, Any], schema: Any) -> None:
        self._checked.clear()
        self.check(row, schema)

    def check(self, value: Any, schema: Any, config: Any = None) -> None:
        """Raise a ValueError if `schema` loses entries of a map in `value`."""
        key = id(value), id(schema), id(config)
        if key in self._checked or not _has_collection_keys(value):
            return
        self._checked[key] = value  # which also keeps its id in use
        kind = schema["type"]
        if kind == "definitions":
            self._definitions.update({d["ref"]: d for d in schema["definitions"]})
        if kind in _WRAPPED_SCHEMAS:
            self.check(value, schema[_WRAPPED_SCHEMAS[kind]], config)
        elif kind == "definition-ref":
            self.check(value, self._definitions[schema["schema_ref"]], config)
        elif kind == "dict" and isinstance(value, Mapping):
            if "keys_schema" in schema:
                keys = {
                    self._validate(key, schema["keys_schema"], config) for key in value
                }
                if len(keys) < len(value):
                    raise ValueError(
                        "Cannot convert Arrow map with a duplicate map key to a dict"
                    )
            if "values_schema" in schema:
                for item in value.values():
                    self.check(item, schema["values_schema"], config)
        elif kind == "model" and schema.get("custom_init"):
            self._check_init(value, schema)
        elif kind in ("model", "dataclass"):
            for config in self._model_configs(schema.get("config")):
                self.check(value, schema["schema"], config)
        elif kind == "typed-dict" and "config" in schema:
            for config in self._model_configs(schema["config"]):
                self._check_fields(value, schema, config)
        elif kind in ("model-fields", "dataclass-args", "typed-dict"):
            self._check_fields(value, schema, config)
        elif kind in ("list", "generator") and isinstance(value, (list, tuple)):
            if "items_schema" in schema:
                for item in value:
                    self.check(item, schema["items_schema"], config)
        elif kind == "tuple" and isinstance(value, (list, tuple)):
            items = list(schema["items_schema"])
            variadic = schema.get("variadic_item_index")
            if variadic is not None:
                repeat = len(value) - len(items) + 1
                items[variadic : variadic + 1] = [items[variadic]] * repeat
            for item, item_schema in zip(value, items):
                self.check(item, item_schema, config)
        elif kind == "chain":
            *steps, last = schema["steps"]
            for step in steps:
                self.check(value, step, config)
                result = self._validate(value, step, config)
                self._keep_keys(value, result)
                value = result
            self.check(value, last, config)
        elif kind in ("union", "tagged-union"):
            self._check_union(value, schema, config)
        elif kind in ("function-before", "function-wrap"):
            self._check_function(value, schema, config)
        elif kind not in ("any", "is-instance"):
            raise self._unchecked()

    def _model_configs(self, config: Any) -> List[Any]:
        """The settings that can apply inside a model. For types that several fields
        share, older versions of Pydantic use those of the outermost model."""
        if self._outer_config is None:
            self._outer_config = config or {}
        if id(config) not in self._configs:
            own = {"title", "validate_by_alias", "validate_by_name", "populate_by_name"}
            inner = config or {}
            outer = {k: v for k, v in self._outer_config.items() if k not in own}
            outer.update({k: v for k, v in inner.items() if k in own})
            same = not self._definitions or outer == inner
            self._configs[id(config)] = [config] if same else [config, outer]
        return self._configs[id(config)]

    def _unchecked(self) -> ValueError:
        return ValueError("Cannot check for a duplicate map key after validation")

    def _keep_keys(self, value: Any, result: Any) -> None:
        """Refuse a result with fewer keys, which can hide those that became equal."""
        before, after = (
            sum(not isinstance(key, str) for key in _nested_keys(item))
            for item in (value, result)
        )
        if after < before:
            raise self._unchecked()

    def _validator(self, schema: Any, config: Any) -> SchemaValidator:
        if self._definitions:
            definitions = list(self._definitions.values())
            schema = {
                "type": "definitions",
                "schema": schema,
                "definitions": definitions,
            }
        return SchemaValidator(schema, config)

    def _validate(self, value: Any, schema: Any, config: Any) -> Any:
        """What Pydantic makes of `value` at this place in the schema of the model."""
        key = id(schema), id(config)
        if key not in self._validators:
            self._validators[key] = self._validator(schema, config)
        return self._run(self._validators[key].validate_python, value)

    def _check_fields(self, value: Any, schema: Any, config: Any) -> None:
        fields = schema["fields"]
        if isinstance(fields, list):
            fields = {field["name"]: field for field in fields}
        options = config or {}
        read = set()
        for name, field in fields.items():
            alias = field.get("validation_alias")
            paths = []
            if alias is not None and options.get("validate_by_alias", True):
                if isinstance(alias, str):
                    paths = [[alias]]
                else:
                    paths = alias if isinstance(alias[0], list) else [alias]
            if not paths or options.get(
                "validate_by_name", options.get("populate_by_name", False)
            ):
                paths = [*paths, [name]]
            read.update(path[0] for path in paths)
            for path in paths:
                item = pydantic.AliasPath(*path).search_dict_for_path(value)
                if item is not PydanticUndefined:
                    self.check(item, field["schema"], config)
                    break
        if "extras_schema" in schema:
            for name in value.keys() - read:
                self.check(value[name], schema["extras_schema"], config)

    def _check_union(self, value: Any, schema: Any, config: Any) -> None:
        """Check the choice that Pydantic takes. If it is not clear which one that is,
        check all that accept the value."""
        choices = schema["choices"]
        choices = choices.values() if isinstance(choices, dict) else choices
        result = self._validate(value, schema, config)
        accepted = []
        for choice in choices:
            choice = choice[0] if isinstance(choice, tuple) else choice
            if not isinstance(choice, dict):
                continue  # another tag for one of the choices
            try:
                accepted.append((choice, self._validate(value, choice, config)))
            except ValueError as error:
                if not isinstance(error.__cause__, pydantic.ValidationError):
                    raise
        if not accepted:
            raise self._unchecked()
        taken = [c for c, parsed in accepted if _same_result(parsed, result)]
        for choice in taken or [choice for choice, _ in accepted]:
            self.check(value, choice, config)

    def _check_function(self, value: Any, schema: Any, config: Any) -> None:
        """Check what a validator hands to the schema that it runs before or around."""
        key = id(schema), id(config)
        if key not in self._recorders:
            inputs: list = []
            inner = self._validator(schema["schema"], config)

            def record(item: Any) -> Any:
                inputs.append(deepcopy(item))
                return inner.validate_python(item)

            function = {"type": "no-info", "function": record}
            recorder = {"type": "function-plain", "function": function}
            validator = self._validator({**schema, "schema": recorder}, config)
            self._recorders[key] = validator, inputs
        validator, inputs = self._recorders[key]
        inputs.clear()
        self._run(validator.validate_python, value)
        self._check_inputs(value, inputs, schema["schema"], config)

    def _check_init(self, value: Any, schema: Any) -> None:
        """Check what the `__init__` of a model hands to Pydantic."""
        cls, inputs = schema["cls"], []

        class Recorder:
            def validate_python(self, item: Any, **options: Any) -> Any:
                inputs.append(deepcopy(item))
                return cls.__pydantic_validator__.validate_python(item, **options)

        instance = cls.__new__(cls)
        object.__setattr__(instance, "__dict__", {"__pydantic_validator__": Recorder()})
        self._run(lambda item: instance.__init__(**item), value)
        for config in self._model_configs(schema.get("config")):
            self._check_inputs(value, inputs, schema["schema"], config)

    def _run(self, function: Any, value: Any) -> Any:
        try:
            return function(deepcopy(value))
        except Exception as error:
            # For example a validator that needs the other fields.
            raise self._unchecked() from error

    def _check_inputs(self, value: Any, inputs: list, schema: Any, config: Any) -> None:
        if not inputs:
            raise self._unchecked()
        for item in list(inputs):
            self._keep_keys(value, item)
            self.check(item, schema, config)


def _table_to_models(model: type[T], table: pa.Table) -> List[T]:
    """Preserve ordered keys until each Pydantic field has validated its input."""
    rows = table.to_pylist()
    map_fields = [field for field in table.schema if type_contains_map(field.type)]
    for row in rows:
        for field in map_fields:
            row[field.name] = _maps_to_dicts(row[field.name], field.type)
    unchecked = [
        row
        for row in rows
        if any(_has_collection_keys(row[field.name]) for field in map_fields)
    ]
    _rename_to_aliases(model, rows)
    unchecked = deepcopy(unchecked)  # validators can change their input
    models = [model(**row) for row in rows]
    if unchecked:
        check = _MapKeyCheck()
        for row in unchecked:
            check.check_row(row, model.__pydantic_core_schema__)
    return models


# Columns a query adds to its results next to the table's own columns.
_GENERATED_COLUMNS = frozenset(
    {
        "_rowid",
        "_rowaddr",
        "_rowoffset",
        "_distance",
        "_score",
        "_relevance_score",
        "query_index",
    }
)


def _is_plain_non_blob_projection(schema: pa.Schema, columns: object) -> bool:
    return (
        isinstance(columns, list)
        and bool(columns)
        and all(
            isinstance(column, str)
            and column != "*"
            and "`" not in column
            and (_has_column_path(schema, column) or column in _GENERATED_COLUMNS)
            for column in columns
        )
    )


def _unread_generated_columns(model: type[T], columns: List[str]) -> set[str]:
    """Generated columns in ``columns`` that a model forbidding extras rejects.

    A search adds _distance or _score to every result, and pydantic cannot
    declare a field under an underscore name, so such a model would reject
    every row unless these columns are dropped.
    """
    if model.model_config.get("extra") != "forbid":
        return set()
    read = set(model.model_fields)
    if model.model_config.get("validate_by_alias", True) is not False:
        read.update(
            _top_level_alias_key(alias)
            for field in model.model_fields.values()
            for alias in _alias_choices(field.validation_alias or field.alias)
        )
    return (_GENERATED_COLUMNS & set(columns)) - read


def _rename_to_aliases(model: type[T], rows: List[dict]) -> None:
    """Give the values in result rows the names that ``model`` reads.

    A table created from a LanceModel stores each field under its name. Use a
    flat validation alias for a stored value when no supplied alias resolves.
    """
    if model.model_config.get("validate_by_alias", True) is False:
        # Name-only validation: pydantic reads field names and ignores aliases.
        return
    # populate_by_name is the pre-2.11 spelling; an explicit new flag wins.
    if model.model_config.get(
        "validate_by_name", model.model_config.get("populate_by_name", False)
    ):
        return

    aliases = {
        name: _alias_choices(field.validation_alias or field.alias)
        for name, field in model.model_fields.items()
    }
    # Every top-level key some field reads, including the first step of an
    # AliasPath and each choice of an AliasChoices.
    readers = {}
    for name, choices in aliases.items():
        keys = {
            key for alias in choices if (key := _top_level_alias_key(alias)) is not None
        }
        for key in keys or {name}:
            readers.setdefault(key, set()).add(name)

    renames = {}
    for name, choices in aliases.items():
        # Do not move a source that another field reads.
        if readers.get(name, set()) - {name}:
            continue
        targets = []
        for index, alias in enumerate(choices):
            target = _single_component_alias(alias)
            if target is None:
                continue
            # Do not add a key that another field accepts.
            if target == name or readers.get(target, set()) - {name}:
                break
            targets.append((target, index))
        if targets:
            renames[name] = targets

    for row in rows:
        for name, targets in renames.items():
            choices = aliases[name]
            if name not in row or any(
                _has_alias_value(alias, row) for alias in choices
            ):
                continue
            for target, index in targets:
                candidate = {target: row[name]}
                # Adding a flat alias can make an earlier path under the same
                # root point inside the stored value instead of to the value.
                if any(_has_alias_value(alias, candidate) for alias in choices[:index]):
                    continue
                row[target] = row.pop(name)
                break


AnalyzePlanDistributedMetrics = Literal["aggregate", "per_worker", "full"]


def _is_nested_arrow_type(dtype: pa.DataType) -> bool:
    while isinstance(dtype, pa.BaseExtensionType):
        dtype = dtype.storage_type
    return pa.types.is_nested(dtype)


def _needs_float32_cast(dtype: pa.DataType) -> bool:
    if pa.types.is_floating(dtype) or pa.types.is_integer(dtype):
        return False
    return (
        pa.types.is_string(dtype)
        or pa.types.is_large_string(dtype)
        or pa.types.is_string_view(dtype)
        or pa.types.is_boolean(dtype)
    )


def _cast_to_float32(arr: pa.Array) -> pa.Array:
    if pa.types.is_string_view(arr.type):
        # PyArrow 16 (`min-deps` CI) lacks utf8_view cast kernels, and
        # Arrow 18+ may lack direct utf8_view -> float32 parsing on some
        # versions; try direct cast first, then utf8, then to_pylist().
        try:
            return arr.cast(pa.float32())
        except pa.ArrowNotImplementedError:
            try:
                arr = arr.cast(pa.string())
            except pa.ArrowNotImplementedError:
                arr = pa.array(arr.to_pylist(), type=pa.string())
    return arr.cast(pa.float32())


def _coerce_non_numeric_arrow_vector(arr: pa.Array) -> pa.Array:
    if _needs_float32_cast(arr.type):
        return _cast_to_float32(arr)
    return arr


def _unwrap_1d_tensor_storage(arr: pa.Array) -> pa.Array:
    if isinstance(arr, pa.ExtensionArray):
        storage = arr.storage
        if isinstance(arr.type, pa.FixedShapeTensorType):
            if (
                len(arr.type.shape) == 1
                and pa.types.is_fixed_size_list(storage.type)
                and not _is_nested_arrow_type(storage.type.value_type)
            ):
                return storage
            raise ValueError("Query vector must be a 1D or 2D array")
        if _is_nested_arrow_type(arr.type):
            raise ValueError("Query vector must be a 1D or 2D array")
    return arr


def _reject_unsupported_numpy_dtype(vec: np.ndarray) -> None:
    if (
        vec.dtype.fields is not None
        or vec.dtype.type is np.void
        or vec.dtype.kind == "c"
    ):
        raise ValueError(f"Unsupported query vector dtype: {vec.dtype}")


def _numpy_to_float32(vec: np.ndarray) -> np.ndarray:
    if vec.dtype == object and any(
        isinstance(item, np.ma.core.MaskedConstant) for item in vec.flat
    ):
        raise ValueError("Invalid input, Query vectors must be non-null")
    try:
        return vec.astype(np.float32, order="C", subok=False)
    except (TypeError, ValueError) as e:
        raise ValueError(
            f"Failed to convert query vector with dtype {vec.dtype} to float32: {e}"
        ) from e


def _is_zero_copy_arrow_numpy_dtype(dtype: np.dtype) -> bool:
    return dtype.kind in ("f", "i", "u") and dtype.isnative


def _has_external_array_protocol(vec: Any) -> bool:
    return (
        hasattr(vec, "__array__")
        or hasattr(vec, "__array_interface__")
        or hasattr(vec, "__arrow_array__")
        or hasattr(vec, "__arrow_c_array__")
        or hasattr(vec, "__arrow_c_device_array__")
    )


def _is_writable_numpy(vec: np.ndarray) -> bool:
    if vec.flags.writeable:  # spellchecker:disable-line
        return True
    cur: Any = vec.base
    if cur is None:
        return False
    # Track ids without pinning ephemeral views; an id() reuse fails closed.
    seen: set[int] = {id(vec)}
    while cur is not None:
        obj_id = id(cur)
        if obj_id in seen:
            return True
        seen.add(obj_id)
        if isinstance(cur, np.ndarray):
            if cur.flags.writeable:  # spellchecker:disable-line
                return True
            cur = cur.base
            continue
        if isinstance(cur, memoryview):
            try:
                if not cur.readonly:
                    return True
                cur = cur.obj
            except ValueError:
                return True
            continue
        if isinstance(cur, (bytes, pa.Array, pa.ChunkedArray)):
            return False
        if isinstance(cur, bytearray):
            return True
        try:
            with memoryview(cur) as mv:
                if not mv.readonly:
                    return True
                next_obj = mv.obj
        except (TypeError, ValueError, BufferError):
            return True
        if next_obj is None or next_obj is cur:
            return False
        cur = next_obj
    return False


def _snapshot_numpy_array(vec: np.ndarray) -> np.ndarray:
    copied = np.array(vec, copy=True, order="C")
    copied.setflags(write=False)
    return copied


def _snapshot_masked_array(vec: np.ma.MaskedArray) -> np.ma.MaskedArray:
    data = np.array(np.ma.getdata(vec), copy=True, order="C")
    data.setflags(write=False)
    mask = np.array(np.ma.getmaskarray(vec), dtype=bool, copy=True, order="C")
    mask.setflags(write=False)
    copied = np.ma.MaskedArray(data, mask=mask, copy=False)
    copied.setflags(write=False)
    return copied


def _unwrap_masked_array(vec: np.ndarray) -> np.ndarray:
    if isinstance(vec, np.ma.MaskedArray):
        if np.ma.is_masked(vec):
            raise ValueError("Invalid input, Query vectors must be non-null")
        return np.ma.getdata(vec)
    return vec


def _snapshot_external_arrow_array(arr: pa.Array) -> pa.Array:
    if _is_nested_arrow_type(arr.type):
        return arr
    if isinstance(arr, pa.ExtensionArray):
        base = arr.storage
        if base.null_count == 0 and (
            pa.types.is_floating(base.type) or pa.types.is_integer(base.type)
        ):
            try:
                copied = _snapshot_numpy_array(base.to_numpy(zero_copy_only=True))
            except pa.ArrowInvalid:
                copied = np.ascontiguousarray(base.to_numpy(zero_copy_only=False))
                copied.setflags(write=False)
            return pa.ExtensionArray.from_storage(arr.type, pa.array(copied))
        return arr
    if arr.null_count == 0 and (
        pa.types.is_floating(arr.type) or pa.types.is_integer(arr.type)
    ):
        try:
            copied = _snapshot_numpy_array(arr.to_numpy(zero_copy_only=True))
        except pa.ArrowInvalid:
            copied = np.ascontiguousarray(arr.to_numpy(zero_copy_only=False))
            copied.setflags(write=False)
        return pa.array(copied)
    return arr


def _snapshot_lazy_vector(
    vec: Any,
    *,
    _depth: int = 0,
    _snapshot_top_level_external: bool = False,
) -> Any:
    """Snapshot mutable vector inputs without eager validation."""
    if _depth >= 2:
        return vec
    if isinstance(vec, np.ndarray):
        if isinstance(vec, np.ma.MaskedArray):
            if (
                (vec.ndim == 1 or (_depth == 0 and vec.ndim == 2))
                and vec.size > 0
                and vec.dtype.fields is None
                and vec.dtype.type is not np.void
                and vec.dtype.kind != "c"
            ):
                if np.ma.is_masked(vec):
                    return _snapshot_masked_array(vec)
                vec = np.ma.getdata(vec)
            else:
                return vec
        if (
            vec.dtype == object
            and vec.ndim == 1
            and vec.size > 0
            and _is_nested_vector_element(vec[0])
        ):
            copied_obj = np.empty(len(vec), dtype=object)
            for i, item in enumerate(vec):
                copied_obj[i] = _snapshot_lazy_vector(item, _depth=_depth + 1)
            copied_obj.setflags(write=False)
            return copied_obj
        if (
            (vec.ndim == 1 or (_depth == 0 and vec.ndim == 2))
            and vec.size > 0
            and vec.dtype.fields is None
            and vec.dtype.type is not np.void
            and vec.dtype.kind != "c"
            and _is_writable_numpy(vec)
        ):
            return _snapshot_numpy_array(vec)
        return vec
    if isinstance(vec, list):
        if not vec:
            return []
        if _is_nested_vector_element(vec[0]):
            return [_snapshot_lazy_vector(item, _depth=_depth + 1) for item in vec]
        return list(vec)
    if isinstance(vec, tuple):
        if vec and _is_nested_vector_element(vec[0]):
            return tuple(_snapshot_lazy_vector(item, _depth=_depth + 1) for item in vec)
        return vec
    if (_depth == 1 or _snapshot_top_level_external) and not isinstance(
        vec,
        (
            int,
            float,
            bool,
            complex,
            type(None),
            np.generic,
            str,
            bytes,
            bytearray,
            dict,
            pa.Array,
            pa.ChunkedArray,
        ),
    ):
        pil_image_cls = getattr(sys.modules.get("PIL.Image"), "Image", None)
        if pil_image_cls is not None and isinstance(vec, pil_image_cls):
            return vec
        if _has_external_array_protocol(vec):
            try:
                arr = pa.array(vec)
            except Exception:
                return vec
            if not _is_nested_arrow_type(arr.type):
                base = arr.storage if isinstance(arr, pa.ExtensionArray) else arr
                if len(base) > 0 and (
                    pa.types.is_floating(base.type)
                    or pa.types.is_integer(base.type)
                    or _needs_float32_cast(base.type)
                ):
                    return (
                        _snapshot_external_arrow_array(arr)
                        if base.null_count == 0
                        else arr
                    )
            return vec
        mmap_cls = getattr(sys.modules.get("mmap"), "mmap", None)
        if isinstance(vec, AbcIterable) and (
            mmap_cls is None or not isinstance(vec, mmap_cls)
        ):
            buf: Any = vec
            try:
                with memoryview(buf):
                    arr_np = np.asarray(vec)
            except (TypeError, ValueError, BufferError):
                arr_np = None
            if arr_np is not None:
                if (
                    arr_np.ndim == 1
                    and arr_np.size > 0
                    and arr_np.dtype.kind in ("f", "i", "u", "b")
                ):
                    return _snapshot_numpy_array(arr_np)
                return vec
        if isinstance(vec, memoryview):
            return vec
        if isinstance(vec, AbcSequence):
            if _depth == 0 and (
                not vec
                or _is_nested_vector_element(vec[0])
                or (
                    vec[0] is None
                    and any(_is_nested_vector_element(v) for v in islice(vec, 1, None))
                )
            ):
                return vec
            return list(vec)
    return vec


def _1d_vector_to_arrow(vec: Any, *, _copy_writable: bool = True) -> pa.Array:
    if isinstance(vec, pa.ChunkedArray):
        arr = vec.combine_chunks()
    elif isinstance(vec, pa.Array):
        arr = vec
    elif isinstance(vec, np.ndarray):
        if vec.ndim != 1:
            raise ValueError("Query vector must be a 1D or 2D array")
        _reject_unsupported_numpy_dtype(vec)
        vec = _unwrap_masked_array(vec)
        if vec.dtype == object:
            vec = _numpy_to_float32(vec)
        elif (
            _copy_writable
            and _is_zero_copy_arrow_numpy_dtype(vec.dtype)
            and _is_writable_numpy(vec)
        ):
            vec = _snapshot_numpy_array(vec)
        try:
            arr = pa.array(vec)
        except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError):
            arr = pa.array(_numpy_to_float32(vec))
    elif isinstance(vec, (list, tuple)):
        try:
            arr = pa.array(vec, type=pa.float32())
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            try:
                arr = pa.array(vec)
            except pa.ArrowTypeError as e:
                raise ValueError(str(e)) from e
    else:
        arr = pa.array(vec)
        if _copy_writable and _has_external_array_protocol(vec):
            arr = _snapshot_external_arrow_array(arr)

    if _is_nested_arrow_type(arr.type):
        raise ValueError("Query vector must be a 1D or 2D array")
    return _coerce_non_numeric_arrow_vector(arr)


def _arrow_list_to_vectors(
    arr: Union[
        pa.ListArray, pa.LargeListArray, pa.ListViewArray, pa.LargeListViewArray
    ],
) -> List[pa.Array]:
    if len(arr) == 0:
        raise ValueError("Query vector must not be empty")
    if arr.null_count > 0:
        raise ValueError("Invalid input, Query vectors must be non-null")
    if _is_nested_arrow_type(arr.values.type):
        raise ValueError("Query vector must be a 1D or 2D array")
    if isinstance(arr, (pa.ListViewArray, pa.LargeListViewArray)):
        # Offsets can be out of order and ranges can overlap.
        if any(len(row) == 0 for row in arr):
            raise ValueError("Query vector must not be empty")
        return [_coerce_non_numeric_arrow_vector(row.values) for row in arr]
    offsets = arr.offsets.to_numpy(zero_copy_only=False)
    lengths = offsets[1:] - offsets[:-1]
    if np.any(lengths == 0):
        raise ValueError("Query vector must not be empty")
    values = arr.values
    if _needs_float32_cast(values.type):
        start = int(offsets[0])
        end = int(offsets[-1])
        casted = _cast_to_float32(values.slice(start, end - start))
        return [
            casted.slice(int(offsets[i]) - start, int(lengths[i]))
            for i in range(len(arr))
        ]
    return [values.slice(int(offsets[i]), int(lengths[i])) for i in range(len(arr))]


def _convert_nested_sequence(seq: Any, *, reject_empty: bool) -> List[pa.Array]:
    result: List[pa.Array] = []
    for item in seq:
        if item is None:
            raise ValueError("Invalid input, Query vectors must be non-null")
        if isinstance(item, (str, bytes, bytearray, dict)) or not isinstance(
            item, AbcIterable
        ):
            raise ValueError("Query vector must be a 1D or 2D array")
        arr = _1d_vector_to_arrow(item)
        if reject_empty and len(arr) == 0:
            raise ValueError("Query vector must not be empty")
        result.append(arr)
    return result


def _query_vector_to_arrow(
    query_vector: Any, *, reject_empty: bool = False
) -> Union[pa.Array, List[pa.Array]]:
    query_vector = _arrow_scalar_to_query_vector(_series_to_query_vector(query_vector))
    if isinstance(query_vector, pa.ChunkedArray):
        query_vector = query_vector.combine_chunks()
    if isinstance(query_vector, pa.Array):
        query_vector = _unwrap_1d_tensor_storage(query_vector)
        if pa.types.is_fixed_size_list(query_vector.type):
            if _is_nested_arrow_type(query_vector.type.value_type):
                raise ValueError("Query vector must be a 1D or 2D array")
            if len(query_vector) == 0 or query_vector.type.list_size == 0:
                raise ValueError("Query vector must not be empty")
            if query_vector.null_count > 0:
                raise ValueError("Invalid input, Query vectors must be non-null")
            if _needs_float32_cast(query_vector.type.value_type):
                dim = query_vector.type.list_size
                flat = query_vector.values.slice(
                    query_vector.offset * dim, len(query_vector) * dim
                )
                return pa.FixedSizeListArray.from_arrays(_cast_to_float32(flat), dim)
            return query_vector
        if _is_variable_vector_list(query_vector.type):
            return _arrow_list_to_vectors(query_vector)
        if _is_nested_arrow_type(query_vector.type):
            raise ValueError("Query vector must be a 1D or 2D array")
        if reject_empty and len(query_vector) == 0:
            raise ValueError("Query vector must not be empty")
        return _coerce_non_numeric_arrow_vector(query_vector)
    if isinstance(query_vector, np.ndarray):
        if query_vector.ndim == 1:
            if query_vector.size == 0:
                if reject_empty:
                    raise ValueError("Query vector must not be empty")
                return pa.array([], type=pa.float32())
            if isinstance(query_vector, np.ma.MaskedArray):
                _reject_unsupported_numpy_dtype(query_vector)
                query_vector = _unwrap_masked_array(query_vector)
            if query_vector.dtype == object:
                first = query_vector[0]
                if first is None and any(
                    _is_nested_vector_element(v) for v in query_vector[1:]
                ):
                    raise ValueError("Invalid input, Query vectors must be non-null")
                if _is_nested_vector_element(first):
                    return _convert_nested_sequence(
                        query_vector, reject_empty=reject_empty
                    )
            return _1d_vector_to_arrow(query_vector)
        if query_vector.ndim == 2:
            if query_vector.size == 0:
                raise ValueError("Query vector must not be empty")
            _reject_unsupported_numpy_dtype(query_vector)
            query_vector = _unwrap_masked_array(query_vector)
            if query_vector.dtype == object:
                contiguous = _numpy_to_float32(query_vector)
            elif not query_vector.flags.c_contiguous:
                contiguous = np.ascontiguousarray(query_vector)
            elif _is_zero_copy_arrow_numpy_dtype(
                query_vector.dtype
            ) and _is_writable_numpy(query_vector):
                contiguous = _snapshot_numpy_array(query_vector)
            else:
                contiguous = np.asarray(query_vector)
            flat = _1d_vector_to_arrow(contiguous.ravel(), _copy_writable=False)
            return pa.FixedSizeListArray.from_arrays(flat, query_vector.shape[1])
        raise ValueError("Query vector must be a 1D or 2D array")
    if isinstance(query_vector, (list, tuple)):
        if len(query_vector) == 0:
            if reject_empty:
                raise ValueError("Query vector must not be empty")
            return pa.array([], type=pa.float32())
        first = query_vector[0]
        if first is None and any(
            _is_nested_vector_element(v) for v in query_vector[1:]
        ):
            raise ValueError("Invalid input, Query vectors must be non-null")
        if _is_nested_vector_element(first):
            if isinstance(query_vector, list) and all(
                isinstance(item, pa.Array)
                and not isinstance(item, pa.ExtensionArray)
                and not pa.types.is_nested(item.type)
                and not _needs_float32_cast(item.type)
                and (not reject_empty or len(item) > 0)
                for item in query_vector
            ):
                return list(query_vector)
            return _convert_nested_sequence(query_vector, reject_empty=reject_empty)
        return _1d_vector_to_arrow(query_vector)
    return _1d_vector_to_arrow(query_vector)


def _arrow_vector_to_json_list(arr: pa.Array) -> List[Any]:
    if isinstance(arr, pa.ExtensionArray) and isinstance(
        arr.type, pa.FixedShapeTensorType
    ):
        arr = arr.storage
    dtype = arr.type
    if pa.types.is_list_view(dtype) or pa.types.is_large_list_view(dtype):
        return [
            _arrow_vector_to_json_list(row.values) if row.is_valid else None
            for row in arr
        ]
    if pa.types.is_float16(dtype):
        arr = arr.cast(pa.float32())
    elif pa.types.is_fixed_size_list(dtype) and pa.types.is_float16(dtype.value_type):
        arr = arr.cast(pa.list_(pa.float32(), dtype.list_size))
    elif pa.types.is_list(dtype) and pa.types.is_float16(dtype.value_type):
        arr = arr.cast(pa.list_(pa.float32()))
    elif pa.types.is_large_list(dtype) and pa.types.is_float16(dtype.value_type):
        arr = arr.cast(pa.large_list(pa.float32()))
    return arr.to_pylist()


def _query_vector_to_pylist(vec: Any) -> Any:
    if isinstance(vec, pa.ChunkedArray):
        return _arrow_vector_to_json_list(vec.combine_chunks())
    if isinstance(vec, pa.Array):
        return _arrow_vector_to_json_list(vec)
    if isinstance(vec, np.ndarray):
        if (
            vec.dtype == object
            and vec.ndim == 1
            and len(vec) > 0
            and _is_nested_vector_element(vec[0])
        ):
            return [_query_vector_to_pylist(v) for v in vec]
        return vec.tolist()
    if isinstance(vec, (list, tuple)):
        if vec and _is_nested_vector_element(vec[0]):
            return [_query_vector_to_pylist(v) for v in vec]
        return list(vec)
    return vec


def _multivector_batch_dim(vectors: Any) -> Optional[int]:
    if isinstance(vectors, pa.Array) and len(vectors) > 1:
        dtype = _unwrap_rank1_tensor_type(vectors.type)
        if pa.types.is_fixed_size_list(dtype):
            return dtype.list_size
        if _is_variable_vector_list(dtype):
            first = vectors[0]
            return len(first) if first.is_valid else None
        return None
    if (
        isinstance(vectors, list)
        and len(vectors) > 1
        and isinstance(vectors[0], (list, pa.Array))
    ):
        return len(vectors[0])
    return None


def _batched_query_count(vectors: Any) -> Optional[int]:
    """Number of query vectors in a batched search, or None for a single vector."""
    if _multivector_batch_dim(vectors) is None:
        return None
    return len(vectors)


def _dispatch_nearest_to(inner: Any, query_vector: Any) -> Any:
    if query_vector is None:
        raise ValueError("query_vector can not be None")
    arrow_vec = _query_vector_to_arrow(query_vector, reject_empty=False)
    if isinstance(arrow_vec, list):
        if len(arrow_vec) == 1:
            return inner.nearest_to(arrow_vec[0])
        return inner.nearest_to_many(arrow_vec)
    return inner.nearest_to(arrow_vec)


def _uses_single_list_rrf(reranker: Optional[Reranker]) -> bool:
    # A subclass can supply its own vector callback with batch semantics.
    return (
        isinstance(reranker, RRFReranker)
        and getattr(reranker.rerank_vector, "__func__", None)
        is RRFReranker.rerank_vector
    )


def _is_multivector_column(
    schema: Optional[pa.Schema], column: Optional[str], dimension: int
) -> bool:
    """Whether several query vectors search a multivector column as one query.

    Otherwise they are independent searches, one per ``query_index``.
    """
    if schema is None:
        return False
    if column is None:
        column = inf_vector_column_query(schema, dim=dimension)
    column_type = schema
    for name in _parse_field_path(column):
        column_type = column_type.field(name).type
    return pa.types.is_list(column_type)


def _check_rrf_multivector_column(
    schema: Optional[pa.Schema], column: Optional[str], dimension: int
) -> None:
    if not _is_multivector_column(schema, column, dimension):
        raise NotImplementedError(
            "RRF does not support batched vector searches. Run one query per vector."
        )


# Number of rows a hybrid query returns when no limit was set on it. This
# mirrors the default the Rust query builder applies to its sub-queries.
DEFAULT_HYBRID_LIMIT = 10

# Minimum number of rows each side of a hybrid query fetches before rank
# fusion. Fusion needs a candidate window larger than the page it returns:
# with only `limit + offset` rows per side, asking for fewer results can
# return a different top result instead of just a shorter list (#4758).
DEFAULT_HYBRID_RANK_WINDOW = 50


def _hybrid_sub_query_limit(
    limit: int, offset: int, reranker: Optional[Reranker]
) -> int:
    """Number of rows each side of a hybrid query fetches before reranking.

    Each side always fetches the skipped prefix plus the page itself. For the
    default RRF reranker the window is raised to DEFAULT_HYBRID_RANK_WINDOW so
    that a smaller page does not change the fused ranking (#4758). Custom and
    model rerankers keep the caller's `limit + offset` budget, since every
    candidate is sent to them, and an empty page never gets the floor. The
    window saturates at ``2**32 - 1``, as the Rust hybrid path does with
    ``saturating_add``, so a page past that many candidates per side comes back
    short.
    """
    window = min(limit + offset, _U32_MAX)
    if limit > 0 and (reranker is None or type(reranker) is RRFReranker):
        return max(window, DEFAULT_HYBRID_RANK_WINDOW)
    return window


def _hybrid_vector_ef(
    limit: int,
    offset: int,
    reranker: Optional[Reranker],
    ef: Optional[int],
    refine_factor: Optional[int],
) -> Optional[int]:
    """The `ef` the vector side of a hybrid query searches with.

    An HNSW search needs `ef` to be at least the number of rows it fetches,
    which is the window times the refine factor. The rank-fusion window
    (DEFAULT_HYBRID_RANK_WINDOW) can be larger than an explicit `ef` that was
    valid for the caller's own page, so raise `ef` to cover the window. Only do
    that when the caller's own `(limit + offset) * refine_factor` already fits in
    `ef`: a page that did not fit still fails, as it did before the window
    existed. This follows the rule the Rust hybrid path uses. `ef` is only ever
    raised, and never set on the full-text side.
    """
    if ef is None or limit <= 0:
        return ef
    refine = max(refine_factor or 1, 1)
    needed = _hybrid_sub_query_limit(limit, offset, reranker) * refine
    requested = min(limit + offset, _U32_MAX) * refine
    if ef < needed and requested <= ef:
        return min(needed, _U32_MAX)
    return ef


# Number of rows a vector or full-text search returns when no limit was set on
# it (`DEFAULT_TOP_K` in the Rust query builder).
_DEFAULT_SEARCH_LIMIT = 10
# Sentinel distinguishing an omitted reranker (fresh RRFReranker per call)
# from explicit None (which disables reranking).
_DEFAULT_RERANKER: Any = object()


def _single_search_rerank_page(
    limit: Optional[int], offset: Optional[int]
) -> Optional[slice]:
    """Rows to keep after reranking, as Rust's prepare_single_search_rerank_candidates.

    None leaves the scan unchanged (no offset, or ``limit == 0``).
    """
    if limit is None:
        limit = _DEFAULT_SEARCH_LIMIT
    if not offset or limit == 0:
        return None
    return slice(offset, min(limit + offset, _U32_MAX))


def _page_before_rerank(
    results: pa.Table, page: Optional[slice], per_query: bool
) -> tuple[pa.Table, Optional[slice]]:
    """Return the rows to rerank and the page to keep after reranking.

    Independent vector searches in one batch (``per_query``) skip their
    offset before reranking, in each search's own order, as the scan would:
    a reranker may drop ``query_index``, so their reranked rows could not be
    paged per search.
    """
    if page is None or not per_query:
        return results, page
    ranks: dict[Any, int] = {}
    keep = []
    for query_index in results["query_index"].to_pylist():
        rank = ranks.get(query_index, 0)
        ranks[query_index] = rank + 1
        keep.append(page.start <= rank < page.stop)
    return results.filter(pa.array(keep, type=pa.bool_())), None


def _reranked_page(results: pa.Table, page: Optional[slice]) -> pa.Table:
    """Keep rows ``page`` of the reranked results."""
    if page is None:
        return results
    return results.slice(page.start, page.stop - page.start)


def _prepare_single_search_rerank_candidates(
    query: "Query", reranker: Optional[Reranker]
) -> Optional[slice]:
    """Widen ``query``, built for one execution, to the rerank candidates."""
    if reranker is None:
        return None
    page = _single_search_rerank_page(query.limit, query.offset)
    if page is not None:
        query.limit = page.stop
        query.offset = None
    return page


@runtime_checkable
class _LanceScanner(Protocol):
    projected_schema: pa.Schema | None
    schema: pa.Schema | None

    def to_pandas(self, blob_mode: BlobMode | None = ..., **kwargs) -> pd.DataFrame: ...

    def to_pyarrow(self): ...

    def to_table(self) -> pa.Table: ...

    def to_reader(self): ...


def _unsupported_blob_pandas_error(reason: str) -> RuntimeError:
    reason = reason.rstrip(".")
    reason = reason[0].upper() + reason[1:]
    return RuntimeError(
        "Blob columns require Lance native scanner conversion for this query's "
        f"to_pandas(). {reason}. For supported blob v2 queries, pass "
        "blob_mode='bytes' or blob_mode='descriptions'. Otherwise, install "
        "pylance for scanner conversion or remove blob columns from the projection."
    )


def _supports_blob_fetch(
    async_table: "AsyncTable", pushdown_operations: Iterable[str]
) -> bool:
    # Remote queries carry their producing snapshot in response metadata.
    # Namespace QueryTable pushdown has no equivalent snapshot contract.
    return (
        not async_table._inner._is_native() or "QueryTable" not in pushdown_operations
    )


def _needs_read_snapshot(async_table: Any) -> bool:
    """Whether one read should run all its steps on a single snapshot.

    With ``read_consistency_interval=0`` each step checks for a new version, so
    the schema and the rows could come from different versions. This does no I/O.
    A snapshot turns off QueryTable pushdown, so tables that use it never need one.
    """
    inner = getattr(async_table, "_inner", None)
    check = getattr(inner, "_checks_version_on_read", None)
    return (
        check is not None
        and check() is True
        and "QueryTable" not in getattr(async_table, "_pushdown_operations", ())
    )


def _merge_query_snapshot(result: pa.Table, *sources: pa.Table) -> pa.Table:
    """Preserve a snapshot only when every query leg used the same identity."""
    keys = (b"lancedb:query_version", b"lancedb:query_snapshot")
    snapshots = {
        tuple((source.schema.metadata or {}).get(key) for key in keys)
        for source in sources
    }
    metadata = dict(result.schema.metadata or {})
    for key in keys:
        metadata.pop(key, None)
    snapshot = next(iter(snapshots)) if len(snapshots) == 1 else None
    if snapshot is not None and all(value is not None for value in snapshot):
        metadata.update(zip(keys, snapshot))
    return result.replace_schema_metadata(metadata)


def _blob_bytes_without_snapshot_error() -> NotImplementedError:
    return NotImplementedError(
        "blob_mode='bytes' cannot safely materialize blob columns without a "
        "stable table snapshot. Namespace QueryTable pushdown does not bind "
        "the query and blob fetches to one table version. "
        "Use blob_mode='descriptions' to inspect descriptors. To read "
        "payloads, select row IDs with with_row_id(True), then call "
        "table.fetch_blobs(column, row_ids) or table.fetch_blob_files(column, "
        "row_ids). Keep the source unchanged between selection and fetching."
    )


def _is_remote_query_table(table: Any) -> bool:
    async_table = getattr(table, "_table", table)
    return not async_table._inner._is_native()


def _plain_scan_bypasses_querytable_pushdown(table: Any) -> bool:
    """Whether a direct dataset scan would bypass QueryTable pushdown.

    True when QueryTable pushdown is configured (Python client or
    Rust-routed) and the handle is scoped to a branch or pinned to a
    version: the scan would read that snapshot in Embedded instead of
    letting the namespace server authorize and execute the query with the
    handle's selectors. Callers return ``None`` so the normal query path
    dispatches instead.
    """
    if table is None:
        return False
    if "QueryTable" not in (getattr(table, "_pushdown_operations", None) or set()):
        return False
    if getattr(table, "_namespace_client", None) is None and not getattr(
        table, "_route_pushdown_to_rust", False
    ):
        return False
    branch = table.current_branch() if hasattr(table, "current_branch") else None
    version = getattr(table, "_checkout_version", None)
    return branch is not None or version is not None


def _ensure_hybrid_query_parallelism_supported(
    table: Any, parallelism: Optional[int]
) -> None:
    # A hybrid search sends its full-text side separately, so reject here,
    # before either side reaches the server. The vector side raises the same
    # error for a plain vector search.
    if parallelism is not None and table is not None and _is_remote_query_table(table):
        raise NotImplementedError(
            "Enterprise vector search does not support query_parallelism"
        )


def _result_tracking(value: bool | int, table: Any) -> tuple[bool, int | None]:
    track, cap = _track_total_hits(value)
    if track and table is not None and _is_remote_query_table(table):
        # Blob projection preparation may fetch the schema over HTTP.
        raise UnsupportedMetadata("total_hits is unavailable on LanceDB Enterprise")
    return track, cap


def _validate_result_scan(query: LanceQueryBuilder | AsyncQueryBase) -> None:
    if query._fragments is not None or query._fragment_ids is not None:
        if query._has_pagination():
            raise PaginationUnsupportedError(
                "cursor pagination does not support fragment selection"
            )
        raise UnsupportedMetadata("to_result does not support fragment selection")
    if query._with_row_address and (
        not isinstance(query, (LanceEmptyQueryBuilder, AsyncQuery))
        or query._table is None
        or _is_remote_query_table(query._table)
    ):
        raise UnsupportedMetadata("row addresses require a plain Embedded scan")


def _query_needs_lance_scanner(builder: Any) -> bool:
    """Whether the query sets options that to_arrow ignores."""
    builder_dict = getattr(builder, "__dict__", {})
    if (
        isinstance(builder, BaseQueryBuilder)
        and "to_query_object" not in builder_dict
        and type(builder).to_query_object is _BUILTIN_BASE_TO_QUERY_OBJECT
    ):
        builder = builder._inner
        builder_dict = getattr(builder, "__dict__", {})
    if "to_query_object" not in builder_dict:
        method = getattr(type(builder), "to_query_object", None)
        if method is _BUILTIN_HYBRID_TO_QUERY_OBJECT:
            return False
        if method in _BUILTIN_DIRECT_SCANNER_TO_QUERY_OBJECT:
            return (
                builder._fragments is not None
                or builder._fragment_ids is not None
                or bool(builder._with_row_address)
            )
    to_query_object = getattr(builder, "to_query_object", None)
    if to_query_object is None:
        return False
    try:
        query = to_query_object()
    except NotImplementedError:
        return False
    return (
        query.fragments is not None
        or query.fragment_ids is not None
        or bool(query.with_row_address)
    )


def _accepts_blob_mode(fn: Any) -> bool:
    """Return whether a custom to_arrow override accepts a blob_mode keyword."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return True
    blob_param = params.get("blob_mode")
    if blob_param is not None and blob_param.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    ):
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())


def _raise_unsupported_fragment_constraints(
    fragments: Optional[Any],
    fragment_ids: Optional[List[int]],
    *,
    operation: str,
) -> None:
    """Reject fragment selection where execution would silently scan everything."""
    if fragments is None and fragment_ids is None:
        return
    raise NotImplementedError(
        "with_fragments() and fragment_ids() are only supported for embedded "
        "plain-scan blob queries executed through to_pandas(). "
        f"{operation} would ignore the fragment selection and scan the full "
        "table. Remove the fragment constraint, or use table.to_lance() with "
        "a Lance scanner for this query shape."
    )


def _query_is_plain_scan(query: Query) -> bool:
    return (
        query.vector is None
        and query.full_text_query is None
        and query.take_offsets is None
        and query.take_row_ids is None
        and not query.postfilter
        and not query.order_by
    )


def _query_is_plain_blob_scan(query: Query) -> bool:
    """Whether native batch conversion can preserve this query's row result."""
    return (
        query.vector is None
        and query.full_text_query is None
        and query.take_offsets is None
        and query.take_row_ids is None
        and not query.postfilter
    )


def _filter_to_sql(filter: Optional[Union[str, Expr]]) -> Optional[str]:
    if filter is None:
        return None
    if isinstance(filter, Expr):
        return filter.to_sql()
    return filter


def _wrap_sql_operand(sql: str) -> str:
    if "--" in sql.rsplit("\n", 1)[-1]:
        return f"({sql}\n)"
    return f"({sql})"


def _combine_where(
    existing: Optional[Union[str, Expr]], new: Union[str, Expr]
) -> Union[str, Expr]:
    """Combine a new filter with an existing one using a logical AND.

    Calling ``where`` more than once composes the filters with AND instead of
    replacing the previous filter. Two :class:`~lancedb.expr.Expr` filters are
    combined as an expression; otherwise both filters are lowered to SQL strings
    and combined as SQL.
    """
    if existing is None:
        return new
    existing_is_expr = isinstance(existing, Expr)
    new_is_expr = isinstance(new, Expr)
    if existing_is_expr and new_is_expr:
        return existing & new
    existing_sql = existing.to_sql() if existing_is_expr else existing
    new_sql = new.to_sql() if new_is_expr else new
    return f"{_wrap_sql_operand(existing_sql)} AND {_wrap_sql_operand(new_sql)}"


def _validate_projection_dict(columns: Mapping[str, Union[str, Expr]]) -> None:
    if not all(isinstance(k, str) for k in columns):
        raise TypeError("dict keys must be str")
    if not all(isinstance(v, (str, Expr)) for v in columns.values()):
        raise TypeError(
            "dict values must be str or Expr, got "
            + str({k: type(v) for k, v in columns.items()})
        )


def _projection_to_scanner_kwargs(columns: QueryProjection) -> Dict[str, Any]:
    if columns is None:
        return {}
    if isinstance(columns, list):
        if all(isinstance(column, str) for column in columns):
            return {"columns": columns}
        if all(isinstance(column, tuple) and len(column) == 2 for column in columns):
            return {
                "columns": {
                    name: expr.to_sql() if isinstance(expr, Expr) else expr
                    for name, expr in columns
                }
            }
        # Let Lance raise the detailed projection validation error.
        return {"columns": columns}

    projection = {}
    for name, expr in columns.items():
        if isinstance(expr, Expr):
            expr = expr.to_sql()
        projection[name] = expr
    return {"columns": projection}


def _query_request_projection(req: "PyQueryRequest") -> QueryProjection:
    # Treat empty map as a calculated select
    if req.select_source_columns:
        return req.select_source_columns
    return req.select


def _projection_selects_row_id(columns: QueryProjection) -> bool:
    """Whether a projection returns the system ``_rowid`` column by name.

    Another expression aliased to ``_rowid`` is not a request for it.
    """
    if not columns:
        return False
    if isinstance(columns, list) and all(isinstance(c, str) for c in columns):
        return "_rowid" in columns
    source = dict(columns).get("_rowid")
    if isinstance(source, Expr):
        return source._column_name() == "_rowid"
    return source is not None and source.strip() in ("_rowid", "`_rowid`")


def _inner_query_projection(inner: Any) -> QueryProjection:
    if hasattr(inner, "_projection"):
        return inner._projection()
    return _query_request_projection(inner.to_query_request())


_U64_MAX = (1 << 64) - 1
_I32_MAX = (1 << 31) - 1
_U32_MAX = (1 << 32) - 1
_USIZE_MAX = min(_U64_MAX, sys.maxsize * 2 + 1)
_REMOTE_SCAN_MEMORY_ERROR = (
    "local scan memory bounds (io_buffer_size, batch_readahead, "
    "fragment_readahead, batch_size_bytes) are not supported on remote tables"
)
_RTE_SCAN_MEMORY_ERROR = (
    "local scan memory bounds (io_buffer_size, batch_readahead, "
    "fragment_readahead, batch_size_bytes) are not supported for "
    "MemWAL LSM / RTE scans; set use_rte(False) to scan the base "
    "table with local scanner memory bounds"
)


def _validate_positive_scan_memory_bound(
    value: Optional[int], name: str, *, max_value: int
) -> Optional[int]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be a positive integer or None")
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    if value > max_value:
        raise OverflowError(f"{name} exceeds maximum supported value ({max_value})")
    return value


def _validate_query_parallelism(parallelism: Optional[int]) -> Optional[int]:
    if parallelism is None:
        return None
    try:
        if isinstance(parallelism, (bool, np.bool_)):
            raise TypeError
        # `__index__` accepts NumPy integers and rejects floats and strings.
        parallelism = operator.index(parallelism)
    except TypeError:
        raise TypeError("query_parallelism must be an integer or None") from None
    if parallelism < -1:
        raise ValueError(f"query_parallelism must be >= -1, got {parallelism}")
    if parallelism > _I32_MAX:
        raise OverflowError(
            f"query_parallelism exceeds maximum supported value ({_I32_MAX})"
        )
    return parallelism


def _validate_page_size(page_size: int) -> int:
    if isinstance(page_size, bool) or not isinstance(page_size, int) or page_size <= 0:
        raise ValueError("page_size must be a positive integer")
    if page_size > _USIZE_MAX:
        raise OverflowError(f"page_size exceeds maximum supported value ({_USIZE_MAX})")
    return page_size


def _validate_page_token(token: Optional[str]) -> Optional[str]:
    if token is not None and not isinstance(token, str):
        raise TypeError("page_token must be a str or None")
    return token


def _validate_max_results(max_results: int) -> int:
    if (
        isinstance(max_results, bool)
        or not isinstance(max_results, int)
        or max_results < 0
    ):
        raise ValueError("max_results must be a non-negative integer")
    if max_results > _USIZE_MAX:
        raise OverflowError(
            f"max_results exceeds maximum supported value ({_USIZE_MAX})"
        )
    return max_results


def _validate_u32_query_option(value: int, name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a non-negative integer")
    try:
        value = _as_index(value)
    except TypeError:
        raise ValueError(f"{name} must be a non-negative integer") from None
    if value < 0:
        raise ValueError(f"{name} must be a non-negative integer")
    if value > _U32_MAX:
        raise OverflowError(f"{name} exceeds maximum supported value ({_U32_MAX})")
    return value


_SYNC_QUERY_INT = pydantic.TypeAdapter(int)


def _normalize_sync_query_window(value: Union[int, float], name: str) -> int:
    """Normalize a positive sync ``limit``/``offset`` argument to an ``int``.

    Values that the query would reject later are rejected here instead.
    Anything the ``Query`` model accepted before (integers, NumPy integers,
    whole-number floats, ...) still works, and negative values keep their
    legacy meaning (handled by the caller).
    """
    if type(value) is int:
        # Plain ints need no conversion; only the range check below applies.
        if value > _U32_MAX:
            raise OverflowError(f"{name} exceeds maximum supported value ({_U32_MAX})")
        return value
    if isinstance(value, (bool, np.bool_)) or (
        isinstance(value, np.ndarray) and value.dtype == np.bool_
    ):
        raise ValueError(f"{name} must be an integer, not a boolean")
    try:
        non_positive = bool(value <= 0)
    except TypeError:
        raise TypeError(
            f"{name} must be an integer, got {type(value).__name__}"
        ) from None
    if non_positive:
        # The caller maps every value <= 0 to its legacy meaning.
        return value
    try:
        normalized = _SYNC_QUERY_INT.validate_python(value)
    except pydantic.ValidationError as error:
        error_types = {detail["type"] for detail in error.errors()}
        if "int_parsing_size" in error_types:
            # Pydantic rejects some whole-number floats before returning an int.
            normalized = int(value)
        else:
            try:
                positive_infinity = math.isinf(value) and value > 0
            except (TypeError, ValueError):
                positive_infinity = False
            if positive_infinity:
                raise OverflowError(
                    f"{name} exceeds maximum supported value ({_U32_MAX})"
                ) from None
            raise ValueError(f"{name} must be a whole number, got {value!r}") from None
    if normalized > _U32_MAX:
        raise OverflowError(f"{name} exceeds maximum supported value ({_U32_MAX})")
    return normalized


def _has_scan_memory_bounds(
    io_buffer_size: Optional[int],
    batch_readahead: Optional[int],
    fragment_readahead: Optional[int],
    batch_size_bytes: Optional[int],
) -> bool:
    return (
        io_buffer_size is not None
        or batch_readahead is not None
        or fragment_readahead is not None
        or batch_size_bytes is not None
    )


def _scanner_kwargs_for_query(
    query: Query,
    blob_mode: BlobMode,
    dataset: Optional[Any] = None,
    *,
    with_row_id: Optional[bool] = None,
) -> Dict[str, Any]:
    fragments = _scanner_fragments_for_query(query, dataset)
    kwargs = {
        **_projection_to_scanner_kwargs(query.columns),
        "filter": _filter_to_sql(query.filter),
        "limit": query.limit,
        "offset": query.offset,
        "with_row_id": with_row_id if with_row_id is not None else query.with_row_id,
        "with_row_address": query.with_row_address,
        "fast_search": query.fast_search,
        "scan_in_order": query.scan_in_order,
        "io_buffer_size": query.io_buffer_size,
        "batch_readahead": query.batch_readahead,
        "fragment_readahead": query.fragment_readahead,
        "batch_size_bytes": query.batch_size_bytes,
        # Legacy scalar-index plans can reorder rows. Explicit storage order
        # evaluates filters over the manifest-ordered scan instead.
        "use_scalar_index": (
            False if query.scan_in_order is True else query.use_scalar_index
        ),
        "blob_handling": BLOB_MODE_TO_HANDLING[blob_mode],
        "fragments": fragments,
    }
    return {key: value for key, value in kwargs.items() if value is not None}


def _scanner_fragments_for_query(query: Query, dataset: Optional[Any]) -> Optional[Any]:
    if query.fragments is not None and query.fragment_ids is not None:
        raise ValueError("fragments and fragment_ids cannot both be set")
    if query.fragments is not None:
        if query.scan_in_order is True:
            raise ValueError(
                "scan_in_order(True) cannot validate with_fragments() against "
                "the scanned dataset version; use fragment_ids() to select "
                "fragments by manifest id"
            )
        return query.fragments
    if query.fragment_ids is None:
        return None
    if dataset is None:
        raise ValueError("fragment_ids require a Lance dataset")

    requested = set(query.fragment_ids)
    fragments = [
        fragment
        for fragment in dataset.get_fragments()
        if fragment.fragment_id in requested
    ]
    found = {fragment.fragment_id for fragment in fragments}
    missing = requested - found
    if missing:
        missing_ids = ", ".join(str(fragment_id) for fragment_id in sorted(missing))
        raise ValueError(f"fragment_ids not found in dataset: {missing_ids}")
    return fragments


def _ensure_lazy_blob_frame(
    df: "pd.DataFrame", schema: pa.Schema, blob_mode: BlobMode
) -> "pd.DataFrame":
    if blob_mode != "lazy" or not schema_has_blob_field(schema) or len(df) == 0:
        return df

    for field in schema:
        if not is_blob_like_field(field) or field.name not in df.columns:
            continue
        value = df[field.name].iloc[0]
        if value is not None and not hasattr(value, "readall"):
            raise _unsupported_blob_pandas_error(
                "the Lance scanner did not return lazy blob files"
            )
    return df


def _scanner_to_table(scanner: _LanceScanner) -> pa.Table:
    if hasattr(scanner, "to_pyarrow"):
        reader = scanner.to_pyarrow()
        return reader.read_all()
    if hasattr(scanner, "to_table"):
        return scanner.to_table()
    reader = scanner.to_reader()
    return reader.read_all()


def _scanner_to_pandas(
    scanner: _LanceScanner, blob_mode: BlobMode, **kwargs
) -> pd.DataFrame:
    schema = getattr(scanner, "projected_schema", None)
    if schema is None:
        schema = getattr(scanner, "schema", None)
    if schema is None:
        schema = getattr(scanner, "dataset_schema", None)
    if callable(schema):
        schema = schema()
    if hasattr(scanner, "to_pandas"):
        try:
            df = scanner.to_pandas(blob_mode=blob_mode, **kwargs)
        except TypeError as err:
            message = str(err)
            if "blob_mode" not in message and "unexpected keyword" not in message:
                raise
            df = scanner.to_pandas(**kwargs)
        if schema is not None:
            return _ensure_lazy_blob_frame(df, schema, blob_mode)
        return df

    tbl = _scanner_to_table(scanner)
    if blob_mode == "lazy" and schema_has_blob_field(tbl.schema):
        raise _unsupported_blob_pandas_error(
            "the Lance scanner does not expose to_pandas"
        )
    return tbl.to_pandas(**kwargs)


def _finish_plain_scan_pandas(
    scanner: _LanceScanner,
    *,
    blob_mode: BlobMode,
    blob_sources: dict[str, str],
    fetch_blobs: FetchBlobsSync,
    strip_auto_row_id: bool,
    flatten: Optional[Union[int, bool]],
    **kwargs,
) -> pd.DataFrame:
    if blob_sources:
        tbl = _scanner_to_table(scanner)
        tbl = replace_blob_columns_with_bytes_sync(tbl, blob_sources, fetch_blobs)
        if strip_auto_row_id and "_rowid" in tbl.column_names:
            tbl = tbl.drop_columns(["_rowid"])
        if flatten is not None:
            tbl = flatten_columns(tbl, flatten)
        return tbl.to_pandas(**kwargs)
    if flatten is not None:
        tbl = flatten_columns(_scanner_to_table(scanner), flatten)
        if strip_auto_row_id and "_rowid" in tbl.column_names:
            tbl = tbl.drop_columns(["_rowid"])
        return tbl.to_pandas(**kwargs)
    df = _scanner_to_pandas(scanner, blob_mode, **kwargs)
    if strip_auto_row_id and "_rowid" in df.columns:
        return df.drop(columns=["_rowid"])
    return df


def _finish_remote_pandas(
    tbl: pa.Table,
    *,
    blob_mode: BlobMode,
    blob_paths: Iterable[str],
    flatten: Optional[Union[int, bool]],
    **kwargs,
) -> pd.DataFrame:
    # A live remote table can be replaced between query and blob fetch.
    # Row ids and version numbers do not identify the producing table.
    if not blob_column_paths(tbl.schema):
        return flatten_columns(tbl, flatten).to_pandas(**kwargs)
    if blob_mode == "descriptions":
        tbl = strip_auto_row_ids(tbl, blob_paths)
        return flatten_columns(tbl, flatten).to_pandas(**kwargs)
    raise NotImplementedError(
        f"remote to_pandas(blob_mode={blob_mode!r}) cannot safely materialize "
        "blob columns without a stable table snapshot; "
        "use blob_mode='descriptions' to inspect descriptors. To read payloads, "
        "select row IDs with with_row_id(True), then call "
        "table.fetch_blobs(column, row_ids) or table.fetch_blob_files(column, "
        "row_ids). Keep the source unchanged between selection and fetching."
    )


async def _finish_plain_scan_pandas_async(
    scanner: _LanceScanner,
    *,
    blob_mode: BlobMode,
    blob_sources: dict[str, str],
    fetch_blobs: FetchBlobsAsync,
    strip_auto_row_id: bool,
    flatten: Optional[Union[int, bool]],
    **kwargs,
) -> pd.DataFrame:
    if blob_sources:
        tbl = _scanner_to_table(scanner)
        tbl = await replace_blob_columns_with_bytes(tbl, blob_sources, fetch_blobs)
        if strip_auto_row_id and "_rowid" in tbl.column_names:
            tbl = tbl.drop_columns(["_rowid"])
        if flatten is not None:
            tbl = flatten_columns(tbl, flatten)
        return tbl.to_pandas(**kwargs)
    if flatten is not None:
        tbl = flatten_columns(_scanner_to_table(scanner), flatten)
        if strip_auto_row_id and "_rowid" in tbl.column_names:
            tbl = tbl.drop_columns(["_rowid"])
        return tbl.to_pandas(**kwargs)
    df = _scanner_to_pandas(scanner, blob_mode, **kwargs)
    if strip_auto_row_id and "_rowid" in df.columns:
        return df.drop(columns=["_rowid"])
    return df


def _is_real_number(val: Any) -> bool:
    return isinstance(val, (int, float, np.integer, np.floating)) and not isinstance(
        val, (bool, np.bool_, np.timedelta64)
    )


# Pydantic validation function for vector queries
def ensure_vector_query(
    val: Any,
) -> Union[List[float], List[List[float]], pa.Array, List[pa.Array]]:
    if isinstance(val, pa.Array):
        return val
    if isinstance(val, np.ndarray):
        if val.size == 0:
            raise ValueError("Vector query must be a non-empty array")
        if val.dtype.kind not in ("i", "u", "f") or val.ndim not in (1, 2):
            raise ValueError(
                "Vector query numpy array must be a 1D or 2D numeric array"
            )
        if np.ma.is_masked(val):
            raise ValueError("Vector query numpy array must not contain masked values")
        return val.astype(float).tolist()
    if isinstance(val, list):
        if len(val) == 0:
            raise ValueError("Vector query must be a non-empty list")
        sample = val[0]
        if isinstance(sample, pa.Array):
            if not all(isinstance(item, pa.Array) for item in val):
                raise ValueError("Vector query list entries must all be pyarrow Arrays")
            return val
        if isinstance(sample, list):
            normalized: List[List[float]] = []
            for row in val:
                if not isinstance(row, list) or len(row) == 0:
                    raise ValueError("Vector query must be a non-empty list")
                if not all(_is_real_number(item) for item in row):
                    raise ValueError(
                        "Vector query must be a list of floats or a list of lists of "
                        "floats"
                    )
                normalized.append(
                    row
                    if all(type(item) is float for item in row)
                    else [float(item) for item in row]
                )
            return (
                val
                if all(orig is norm for orig, norm in zip(val, normalized))
                else normalized
            )
        if _is_real_number(sample):
            if not all(_is_real_number(item) for item in val):
                raise ValueError(
                    "Vector query must be a list of floats or a list of lists of floats"
                )
            if all(type(item) is float for item in val):
                return val
            return [float(item) for item in val]
    raise ValueError(
        "Vector query must be a list of floats, list of lists of floats, numpy array, "
        "or pyarrow Array"
    )


def _validate_query_vector_field(
    val: Any, handler: pydantic.ValidatorFunctionWrapHandler
) -> Any:
    if val is None or isinstance(val, pa.Array):
        return val
    if isinstance(val, list) and val and isinstance(val[0], pa.Array):
        if all(isinstance(item, pa.Array) for item in val):
            return list(val)
    return handler(val)


class ColumnOrdering(pydantic.BaseModel):
    """A single sort key for ``order_by``.

    Attributes
    ----------
    column_name: str
        The column to sort by.
    ascending: bool, default True
        Sort ascending when true, descending otherwise.
    nulls_first: bool, default False
        Place null values before non-null values when true.
    """

    column_name: str
    ascending: bool = True
    nulls_first: bool = False


_OrderingItem = Union[str, Tuple[str, str], ColumnOrdering, Dict[str, Any]]
_OrderingInput = Optional[Union[_OrderingItem, List[_OrderingItem]]]
_COLUMN_ORDERING_KEYS = frozenset({"column_name", "ascending", "nulls_first"})
_ORDERING_EXAMPLE = '[{"column_name": "uris", "ascending": True}]'


def _normalize_ordering(ordering: _OrderingInput) -> Optional[List[ColumnOrdering]]:
    """Normalize the accepted ``order_by`` inputs into ``ColumnOrdering`` models.

    ``None`` and an empty list clear the ordering. A tuple is always a single
    ``(column_name, "asc"|"desc")`` pair, while a list is always a sequence of
    separate orderings, so ``("a", "desc")`` and ``["a", "desc"]`` differ.
    """
    if ordering is None:
        return None
    if isinstance(ordering, tuple):
        items: List[Any] = [ordering]
    elif isinstance(ordering, list):
        items = ordering
    else:
        items = [ordering]

    normalized = [
        _normalize_ordering_item(item, index) for index, item in enumerate(items)
    ]
    return normalized or None


def _normalize_ordering_item(item: Any, index: int) -> ColumnOrdering:
    prefix = f"order_by entry {index}"
    if isinstance(item, ColumnOrdering):
        if not item.column_name:
            raise ValueError(f"{prefix} has an empty column_name")
        return item.model_copy()
    if isinstance(item, str):
        if not item:
            raise ValueError(f"{prefix} is an empty column name")
        return ColumnOrdering(column_name=item)
    if isinstance(item, tuple):
        if len(item) != 2:
            raise ValueError(
                f"{prefix} must be a (column_name, 'asc'|'desc') tuple; got {item!r}"
            )
        column_name, direction = item
        if not isinstance(column_name, str) or not column_name:
            raise ValueError(
                f"{prefix} must start with a non-empty column name; got {item!r}"
            )
        if not isinstance(direction, str) or direction.lower() not in ("asc", "desc"):
            raise ValueError(
                f"{prefix} has invalid direction {direction!r}; "
                "expected 'asc' or 'desc'"
            )
        return ColumnOrdering(
            column_name=column_name, ascending=direction.lower() == "asc"
        )
    if isinstance(item, dict):
        unknown_keys = set(item) - _COLUMN_ORDERING_KEYS
        if unknown_keys:
            raise ValueError(
                f"{prefix} has unsupported key(s) {sorted(map(str, unknown_keys))}; "
                f"expected keys: {sorted(_COLUMN_ORDERING_KEYS)}. "
                f"Example: {_ORDERING_EXAMPLE}"
            )
        if "column_name" not in item:
            raise ValueError(
                f"{prefix} is missing 'column_name'. Example: {_ORDERING_EXAMPLE}"
            )
        try:
            normalized = ColumnOrdering(**item)
        except pydantic.ValidationError as err:
            raise ValueError(
                f"{prefix} is not a valid ordering: {err}. Example: {_ORDERING_EXAMPLE}"
            ) from err
        if not normalized.column_name:
            raise ValueError(f"{prefix} has an empty column_name")
        return normalized
    raise TypeError(
        f"{prefix} must be a column name, a (column_name, 'asc'|'desc') tuple, "
        f"a ColumnOrdering, or a dict with 'column_name'; "
        f"got {type(item).__name__}"
    )


class FullTextQueryType(str, Enum):
    MATCH = "match"
    MATCH_PHRASE = "match_phrase"
    BOOST = "boost"
    MULTI_MATCH = "multi_match"
    COMBINED_FIELDS = "combined_fields"
    BOOLEAN = "boolean"


class FullTextOperator(str, Enum):
    AND = "AND"
    OR = "OR"


class DocumentGranularity(str, Enum):
    """The unit treated as one full-text-search document."""

    ROW = "row"
    LIST_ELEMENT = "list_element"


class Occur(str, Enum):
    SHOULD = "SHOULD"
    MUST = "MUST"
    MUST_NOT = "MUST_NOT"


@pydantic.dataclasses.dataclass
class FullTextQuery(ABC):
    @pydantic.model_serializer(mode="wrap")
    def _serialize(self, handler: pydantic.SerializerFunctionWrapHandler) -> dict:
        return {"query_type": self.query_type().value, **handler(self)}

    @abstractmethod
    def query_type(self) -> FullTextQueryType:
        """
        Get the query type of the query.

        Returns
        -------
        str
            The type of the query.
        """
        pass

    def to_json(self) -> str:
        """
        Convert the query to a JSON string.

        Returns
        -------
        str
            A JSON string representation of the query.

        Examples
        --------
        >>> from lancedb.query import MatchQuery
        >>> query = MatchQuery("puppy", "text", fuzziness=2)
        >>> query.to_json()
        '{"match":{"column":"text","terms":"puppy","boost":1.0,"fuzziness":2,"max_expansions":50,"operator":"Or","prefix_length":0}}'
        """
        return fts_query_to_json(self)

    def __and__(self, other: "FullTextQuery") -> "FullTextQuery":
        """
        Combine two queries with a logical AND operation.

        Parameters
        ----------
        other : FullTextQuery
            The other query to combine with.

        Returns
        -------
        FullTextQuery
            A new query that combines both queries with AND.
        """
        return BooleanQuery([(Occur.MUST, self), (Occur.MUST, other)])

    def __or__(self, other: "FullTextQuery") -> "FullTextQuery":
        """
        Combine two queries with a logical OR operation.

        Parameters
        ----------
        other : FullTextQuery
            The other query to combine with.

        Returns
        -------
        FullTextQuery
            A new query that combines both queries with OR.
        """
        return BooleanQuery([(Occur.SHOULD, self), (Occur.SHOULD, other)])


def _load_full_text_query(query: Any) -> Any:
    if not isinstance(query, dict):
        return query

    fields = query.copy()
    query_type = fields.pop("query_type", None)
    if query_type is None:
        # Older dumps omitted the type. Recover it only when the fields
        # distinguish a variant. Multi-match and combined-fields do not.
        if "queries" in fields:
            query_type = FullTextQueryType.BOOLEAN
        elif "positive" in fields and "negative" in fields:
            query_type = FullTextQueryType.BOOST
        elif "slop" in fields:
            query_type = FullTextQueryType.MATCH_PHRASE
        elif "fuzziness" in fields:
            query_type = FullTextQueryType.MATCH
        else:
            raise ValueError("Serialized full-text query requires a query_type")
    classes = {
        FullTextQueryType.MATCH: MatchQuery,
        FullTextQueryType.MATCH_PHRASE: PhraseQuery,
        FullTextQueryType.BOOST: BoostQuery,
        FullTextQueryType.MULTI_MATCH: MultiMatchQuery,
        FullTextQueryType.COMBINED_FIELDS: CombinedFieldsQuery,
        FullTextQueryType.BOOLEAN: BooleanQuery,
    }
    try:
        query_class = classes[FullTextQueryType(query_type)]
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Unknown full-text query type: {query_type!r}") from exc
    return query_class(**fields)


_FullTextQueryValue = Annotated[
    pydantic.SerializeAsAny[FullTextQuery],
    pydantic.BeforeValidator(_load_full_text_query),
]


@pydantic.dataclasses.dataclass
class MatchQuery(FullTextQuery):
    """
    Match query for full-text search.

    Parameters
    ----------
    query : str
        The query string to match against.
    column : str, optional
        The column to match against. None leaves column selection to query planning.
    boost : float, default 1.0
        The boost factor for the query.
        The score of each matching document is multiplied by this value.
    fuzziness : int or None, default 0
        The maximum edit distance for each term in the match query.
        Defaults to 0 (exact match).
        If None, fuzziness is applied automatically by the rules:
            - 0 for terms with length <= 2
            - 1 for terms with length <= 5
            - 2 for terms with length > 5
    max_expansions : int, optional
        The maximum number of terms to consider for fuzzy matching.
        Defaults to 50.
    operator : FullTextOperator, default OR
        The operator to use for combining the query results.
        Can be either `AND` or `OR`.
        If `AND`, all terms in the query must match.
        If `OR`, at least one term in the query must match.
    prefix_length : int, optional
        The number of beginning characters being unchanged for fuzzy matching.
        This is useful to achieve prefix matching.
    document_granularity : DocumentGranularity, optional
        Explicitly select row or deepest-list-element documents. If omitted,
        the indexed granularity is inferred. When both granularities are indexed
        for the field, this must be specified. With no index, row granularity is used.
    """

    query: str
    column: Optional[str] = None
    boost: float = pydantic.Field(1.0, kw_only=True)
    fuzziness: Optional[int] = pydantic.Field(0, kw_only=True)
    max_expansions: int = pydantic.Field(50, kw_only=True)
    operator: FullTextOperator = pydantic.Field(FullTextOperator.OR, kw_only=True)
    prefix_length: int = pydantic.Field(0, kw_only=True)
    document_granularity: Optional[DocumentGranularity] = pydantic.Field(
        None, kw_only=True
    )

    def query_type(self) -> FullTextQueryType:
        return FullTextQueryType.MATCH


@pydantic.dataclasses.dataclass
class PhraseQuery(FullTextQuery):
    """
    Phrase query for full-text search.

    Parameters
    ----------
    query : str
        The query string to match against.
    column : str, optional
        The column to match against. None leaves column selection to query planning.
    slop : int, default 0
        The maximum number of intervening positions permitted in the phrase.
    document_granularity : DocumentGranularity, optional
        Explicitly select row or deepest-list-element documents. If omitted,
        the indexed granularity is inferred. When both granularities are indexed
        for the field, this must be specified. With no index, row granularity is used.
    """

    query: str
    column: Optional[str] = None
    slop: int = pydantic.Field(0, kw_only=True)
    document_granularity: Optional[DocumentGranularity] = pydantic.Field(
        None, kw_only=True
    )

    def query_type(self) -> FullTextQueryType:
        return FullTextQueryType.MATCH_PHRASE


@pydantic.dataclasses.dataclass
class BoostQuery(FullTextQuery):
    """
    Boost query for full-text search.

    Parameters
    ----------
    positive : dict
        The positive query object.
    negative : dict
        The negative query object.
    negative_boost : float, default 0.5
        The boost factor for the negative query.
    """

    positive: _FullTextQueryValue
    negative: _FullTextQueryValue
    negative_boost: float = pydantic.Field(0.5, kw_only=True)

    def query_type(self) -> FullTextQueryType:
        return FullTextQueryType.BOOST


@pydantic.dataclasses.dataclass
class MultiMatchQuery(FullTextQuery):
    """
    Multi-match query for full-text search.

    Parameters
    ----------
    query : str | list[Query]
        If a string, the query string to match against.
    columns : list[str]
        The list of columns to match against.
    boosts : list[float], optional
        The list of boost factors for each column. If not provided,
        all columns will have the same boost factor.
    operator : FullTextOperator, default OR
        The operator to use for combining the query results.
        Can be either `AND` or `OR`.
        It would be applied to all columns individually.
        For example, if the operator is `AND`,
        then the query "hello world" is equal to
        `match("hello AND world", column1) OR match("hello AND world", column2)`.
    """

    query: str
    columns: list[str]
    boosts: Optional[list[float]] = pydantic.Field(None, kw_only=True)
    operator: FullTextOperator = pydantic.Field(FullTextOperator.OR, kw_only=True)

    def query_type(self) -> FullTextQueryType:
        return FullTextQueryType.MULTI_MATCH


@pydantic.dataclasses.dataclass
class CombinedFieldsQuery(FullTextQuery):
    """
    Combined-fields (BM25F) query for full-text search.

    Unlike `MultiMatchQuery`, which scores each column on its own and keeps
    the best one, this query treats the columns as a single virtual field, so
    term statistics are blended across them. A query term can then match in
    any of the columns, e.g. a first name in one column and a last name in
    another.

    Parameters
    ----------
    query : str
        The query string to match against.
    columns : list[str]
        The columns combined into the virtual field. Every column must have the
        same tokenizer configuration, and at least one must have an FTS index.
    boosts : list[float], optional
        The weight of each column, aligned with `columns`. Each weight must be
        at least 1. If not provided, every column has a weight of 1.
    operator : FullTextOperator, default OR
        The operator to use for combining the query terms.
        If `AND`, every term must appear in at least one of the columns.
        If `OR`, at least one term must match.
    """

    query: str
    columns: list[str]
    boosts: Optional[list[float]] = pydantic.Field(None, kw_only=True)
    operator: FullTextOperator = pydantic.Field(FullTextOperator.OR, kw_only=True)

    def query_type(self) -> FullTextQueryType:
        return FullTextQueryType.COMBINED_FIELDS


@pydantic.dataclasses.dataclass
class BooleanQuery(FullTextQuery):
    """
    Boolean query for full-text search.

    Parameters
    ----------
    queries : list[tuple(Occur, FullTextQuery)]
        The list of queries with their occurrence requirements.
        Each tuple contains an Occur value (MUST, SHOULD, or MUST_NOT)
        and a FullTextQuery to apply.
    """

    queries: list[tuple[Occur, _FullTextQueryValue]]

    def query_type(self) -> FullTextQueryType:
        return FullTextQueryType.BOOLEAN


def _validate_wand_factor(wand_factor: Optional[float]) -> Optional[float]:
    if wand_factor is not None:
        if wand_factor < 0 or not math.isfinite(wand_factor):
            raise ValueError("wand_factor must be finite and non-negative")
        if wand_factor != 1.0:
            raise ValueError(
                f"wand_factor must be None or 1.0 (got {wand_factor}); "
                "non-default factors are currently unsupported "
            )
    return wand_factor


def _fts_query_text(query: Union[str, FullTextQuery]) -> str:
    """Return the text of a full-text query, as passed to rerankers.

    Leaf queries give the same text as the native query (a phrase is quoted).
    A boolean query has no single text, so the texts of its MUST clauses and
    then its SHOULD clauses are joined with spaces. MUST_NOT clauses describe
    what to exclude and are left out.
    """
    if isinstance(query, str):
        return query
    if isinstance(query, PhraseQuery):
        return f'"{query.query}"'
    if isinstance(query, (MatchQuery, MultiMatchQuery, CombinedFieldsQuery)):
        return query.query
    if isinstance(query, BoostQuery):
        return _fts_query_text(query.positive)
    if isinstance(query, BooleanQuery):
        texts = [
            _fts_query_text(clause)
            for occur in (Occur.MUST, Occur.SHOULD)
            for clause_occur, clause in query.queries
            if clause_occur == occur
        ]
        return " ".join(text for text in texts if text)
    raise TypeError(f"Unsupported full-text query type: {type(query).__name__}")


def _is_single_quoted_phrase(text: str) -> bool:
    """Return True only if *text* is wrapped in one outer pair of double quotes."""
    if len(text) < 2 or not text.startswith('"') or not text.endswith('"'):
        return False
    escaped = False
    for ch in text[1:-1]:
        if escaped:
            escaped = False
            continue
        if ch == "\\":
            escaped = True
        elif ch == '"':
            return False
    return not escaped


def _unsupported_namespace_fts_feature(query: FullTextQuery) -> Optional[str]:
    """Return the name of a structured FTS feature not representable by
    namespace QueryTable's FtsQuery schema, or None if pushdown-compatible.
    """
    if isinstance(query, CombinedFieldsQuery):
        return "CombinedFieldsQuery"
    if isinstance(query, MatchQuery):
        if query.document_granularity is not None:
            return "document_granularity"
        if query.fuzziness is None:
            return "automatic fuzziness"
        return None
    if isinstance(query, PhraseQuery):
        if query.document_granularity is not None:
            return "document_granularity"
        return None
    if isinstance(query, BoostQuery):
        return _unsupported_namespace_fts_feature(
            query.positive
        ) or _unsupported_namespace_fts_feature(query.negative)
    if isinstance(query, BooleanQuery):
        for _, clause in query.queries:
            unsupported = _unsupported_namespace_fts_feature(clause)
            if unsupported is not None:
                return unsupported
        return None
    return None


class FullTextSearchQuery(pydantic.BaseModel):
    """A LanceDB Full Text Search Query

    Attributes
    ----------
    columns: List[str]
        The columns to search

        If None, then the table should select the column automatically.
    query: str | FullTextQuery
        If a string, it is treated as a MatchQuery.
        If a FullTextQuery object, it is used directly.
    wand_factor: Optional[float]
        Factor for dynamic pruning in WAND (Weak AND) search.
    operator: FullTextOperator, optional
        Combine terms in a string query using AND or OR (the default).
        Quoted strings keep phrase semantics regardless of the operator.
    """

    model_config = pydantic.ConfigDict(
        arbitrary_types_allowed=True,
        validate_assignment=True,
    )

    columns: Optional[List[str]] = None
    query: Union[str, _FullTextQueryValue]
    wand_factor: Optional[float] = None
    operator: Optional[FullTextOperator] = None

    @pydantic.field_validator("wand_factor")
    @classmethod
    def _validate_wand_factor_field(cls, v: Optional[float]) -> Optional[float]:
        return _validate_wand_factor(v)

    @pydantic.model_validator(mode="after")
    def _validate_operator(self) -> Self:
        if self.operator is not None and not isinstance(self.query, str):
            raise ValueError("operator requires a string full-text query")
        return self


def _add_fts_position_error_note(error: Exception) -> None:
    if "position is not found but required for phrase queries" in str(error):
        add_note(
            error,
            "Phrase queries require an index built with positions. Rebuild it with "
            "table.create_index(column, config=FTS(with_position=True), replace=True).",
        )


class Query(pydantic.BaseModel):
    """A LanceDB Query

    Queries are constructed by the `Table.search` method.  This class is a
    python representation of the query.  Normally you will not need to interact
    with this class directly.  You can build up a query and execute it using
    collection methods such as `to_batches()`, `to_arrow()`, `to_pandas()`,
    etc.

    Use the query builder's `to_query_object()` method to get the underlying query
    object. Save it with `model_dump_json()` and restore it with
    `Query.model_validate_json()`. Serialized structured full-text queries include
    a `query_type` field to identify the concrete query.
    JSON dumps serialize expression filters and projections as SQL strings.
    Python dumps retain the original expression objects.

    Attributes
    ----------
    filter : Optional[str]
        sql filter to refine the query with
    limit : Optional[int]
        The limit on the number of results to return.  If this is a vector or FTS query,
        then this is required.  If this is a plain SQL query, then this is optional.
    offset: Optional[int]
        The offset to start fetching results from

        This is ignored for vector / FTS search (will be None).
    columns : Optional[Union[List[str], Dict[str, str]]]
        which columns to return in the results

        This can be a list of column names or a dictionary.  If it is a dictionary,
        then the keys are the column names and the values are sql expressions to
        use to calculate the result.

        If this is None then all columns are returned.  This can be expensive.
    with_row_id : Optional[bool]
        if True then include the row id in the results
    vector : Optional[Union[List[float], List[List[float]], pa.Array, List[pa.Array]]]
        the vector to search for, if this a vector search or hybrid search.  It will
        be None for full text search and plain SQL filtering.
    vector_column : Optional[str]
        the name of the vector column to use for vector search

        If this is None then a default vector column will be used.
    distance_type : Optional[str]
        the distance type to use for vector search

        This can be l2 (default), cosine and dot.  See
        [metric definitions](https://lancedb.com/docs/search/vector-search/) for
        more details.

        If this is not a vector search this will be None.
    postfilter : bool
        if True then apply the filter after vector / FTS search.  This is ignored for
        plain SQL filtering.
    nprobes : Optional[int]
        The legacy number of IVF partitions to search. Lance sets both probe
        bounds to this value. If this is None then Lance's default probe settings
        will be used.

        - A higher number makes search more accurate but also slower.

        - See discussion in
          [Querying an ANN Index](https://lancedb.com/docs/indexing/)
          for tuning advice.

        Will be None if this is not a vector search.
    refine_factor : Optional[int]
        Refine the results by reading extra elements and re-ranking them in memory.

        - A higher number makes search more accurate but also slower.

        - See discussion in
          [Querying an ANN Index](https://lancedb.com/docs/indexing/)
          for tuning advice.

        Will be None if this is not a vector search.
    lower_bound : Optional[float]
        The lower bound for distance search

        Only results with a distance greater than or equal to this value
        will be returned.

        This will only be set on vector search.
    upper_bound : Optional[float]
        The upper bound for distance search

        Only results with a distance less than or equal to this value
        will be returned.

        This will only be set on vector search.
    ef : Optional[int]
        The size of the nearest neighbor list maintained during HNSW search

        This will only be set on vector search.
    approx_mode : Optional[str]
        The speed / accuracy tradeoff to use for approximate vector search

        One of "fast", "normal" or "accurate".

        This will only be set on vector search.
    full_text_query : Optional[Union[str, dict]]
        The full text search query

        This can be a string or a dictionary.  A dictionary will be used to search
        multiple columns.  The keys are the column names and the values are the
        search queries.

        This will only be set on FTS or hybrid queries.
    fast_search: Optional[bool]
        ``True`` searches only indexed data. ``False`` includes unindexed rows.

        With the default ``None``, Embedded includes unindexed rows and
        Enterprise uses the server's fast search setting. In Python, use
        ``table.search(query_vector, fast_search=False)`` to include unindexed
        rows when the Enterprise server defaults to fast search.
    """

    # Internal: the sync query layer already prepared blob row ids.
    _blob_row_id_prepared: bool = pydantic.PrivateAttr(default=False)

    # Internal: forces namespace-backed queries to execute against the local
    # embedded table instead of using QueryTable pushdown.
    _force_local_namespace: bool = pydantic.PrivateAttr(default=False)
    # Internal: hybrid legs pin both namespace requests to one resolved
    # version so a commit between the leg reads cannot mix generations.
    _namespace_pinned_version: Optional[int] = pydantic.PrivateAttr(default=None)
    _namespace_snapshot_capture: Optional[tuple] = pydantic.PrivateAttr(default=None)

    # Internal: tracks whether limit()/offset() was called explicitly by the user
    # (independent of implicit defaults like _limit = 10 on search builders).
    _explicit_limit: bool = pydantic.PrivateAttr(default=False)
    _explicit_offset: bool = pydantic.PrivateAttr(default=False)

    # The name of the vector column to use for vector search.
    vector_column: Optional[str] = None

    # vector to search for
    #
    # Note: public `to_query_object()` returns Python floats on the sync path
    # and `pa.Array` / `List[pa.Array]` on the async path; internal sync
    # execution passes `pa.Array` / `List[pa.Array]` directly (zero-copy for
    # Arrow and read-only NumPy inputs; snapshotted once for writable NumPy).
    vector: Annotated[
        Optional[Union[pa.Array, List[float], List[List[float]], List[pa.Array]]],
        pydantic.WrapValidator(_validate_query_vector_field),
    ] = None

    # sql filter or type-safe Expr to refine the query with
    filter: Optional[SqlOrExpr] = None

    # if True then apply the filter after vector search
    postfilter: Optional[bool] = None

    # full text search query
    full_text_query: Optional[FullTextSearchQuery] = None

    # top k results to return
    limit: Optional[int] = None

    # distance type to use for vector search
    distance_type: Optional[str] = None

    # legacy number of IVF partitions to search
    #
    # Lance sets both probe bounds to this value. Explicit bounds can override it.
    nprobes: Optional[int] = None

    # which columns to return in the results (dict values may be str or Expr)
    columns: QueryProjection = None

    # minimum number of IVF partitions to search
    #
    # If None then Lance's default will be used.
    minimum_nprobes: Optional[int] = None

    # maximum number of IVF partitions to search
    #
    # If None then Lance's default will be used. If 0 then no limit will be applied
    # and all partitions could be searched if needed to satisfy the limit.
    maximum_nprobes: Optional[int] = None

    # Optional initial IVF effort; None preserves Auto and explicit nprobes.
    search_effort: Optional[float] = None

    # Partition-search concurrency within each Embedded IVF index segment.
    #
    # None preserves Lance's default. See
    # `LanceVectorQueryBuilder.query_parallelism` for the accepted values.
    query_parallelism: Optional[int] = None

    # lower bound for distance search
    lower_bound: Optional[float] = None

    # upper bound for distance search
    upper_bound: Optional[float] = None

    # multiplier for the number of results to inspect for reranking
    refine_factor: Optional[int] = None

    # if true, include the row id in the results
    with_row_id: Optional[bool] = None

    # if true, include the row address in the results
    with_row_address: Optional[bool] = None

    # Lance fragments or fragment ids to scan on scanner-backed plain queries
    fragments: Optional[Any] = None
    fragment_ids: Optional[List[int]] = None

    # offset to start fetching results from
    offset: Optional[int] = None

    # Dataset offsets whose duplicate occurrences must be restored after lookup.
    # This is populated when a take query is converted to this serializable form.
    take_offsets: Optional[List[int]] = None

    # Row IDs whose requested order and duplicate occurrences must be restored.
    take_row_ids: Optional[List[int]] = None

    # Restore take-offset duplicates in the exact input order.
    preserve_order: Optional[bool] = None

    # if true, will only search the indexed data
    fast_search: Optional[bool] = None

    # RTE LSM read routing: None auto-routes when the table carries a write
    # spec, True forces the LSM scanner (errors without a spec), False reads the
    # base table only
    use_rte: Optional[bool] = None

    # scalar index use for the filter: None lets the planner decide, False
    # evaluates the filter by scanning column data
    use_scalar_index: Optional[bool] = None

    # size of the nearest neighbor list maintained during HNSW search
    ef: Optional[int] = None

    # speed / accuracy tradeoff for approximate vector search
    approx_mode: Optional[str] = None

    # Bypass the vector index and use a brute force search
    bypass_vector_index: Optional[bool] = None

    order_by: Optional[List[ColumnOrdering]] = None

    # False allows a vector or full-text result to arrive in any order.
    ordered: Optional[bool] = None

    # Tri-state storage-order requirement: None preserves the backend default,
    # True requires manifest order, False allows an unordered scan.
    scan_in_order: Optional[bool] = None

    # Cursor-based snapshot pagination parameters.
    page_size: Optional[int] = None
    page_token: Optional[str] = None
    max_results: Optional[int] = None

    # Local embedded scanner memory bounds (None preserves Lance defaults).
    io_buffer_size: Optional[int] = None
    batch_readahead: Optional[int] = None
    fragment_readahead: Optional[int] = None
    batch_size_bytes: Optional[int] = None

    @pydantic.field_validator("io_buffer_size", "batch_size_bytes", mode="before")
    @classmethod
    def _validate_u64_scan_memory_bound(
        cls, value: Any, info: pydantic.ValidationInfo
    ) -> Optional[int]:
        try:
            return _validate_positive_scan_memory_bound(
                value, info.field_name or "scan_memory_bound", max_value=_U64_MAX
            )
        except (TypeError, OverflowError) as err:
            raise ValueError(str(err)) from err

    @pydantic.field_validator("batch_readahead", "fragment_readahead", mode="before")
    @classmethod
    def _validate_usize_scan_memory_bound(
        cls, value: Any, info: pydantic.ValidationInfo
    ) -> Optional[int]:
        try:
            return _validate_positive_scan_memory_bound(
                value, info.field_name or "scan_memory_bound", max_value=_USIZE_MAX
            )
        except (TypeError, OverflowError) as err:
            raise ValueError(str(err)) from err

    @pydantic.field_validator("query_parallelism", mode="before")
    @classmethod
    def _validate_query_parallelism(cls, value: Any) -> Optional[int]:
        try:
            return _validate_query_parallelism(value)
        except (TypeError, OverflowError) as err:
            raise ValueError(str(err)) from err

    @classmethod
    def from_inner(cls, req: PyQueryRequest) -> Self:
        query = cls()
        query.limit = req.limit
        query.offset = req.offset
        query.take_offsets = req.take_offsets
        query.take_row_ids = req.take_row_ids
        query.preserve_order = req.preserve_order
        query.filter = req.filter
        query.full_text_query = req.full_text_search
        query.columns = req.select
        query.fast_search = req.fast_search
        query.with_row_id = req.with_row_id
        # use_rte is a genuine tri-state (None / True / False); preserve it as-is
        # so a round-tripped query keeps an explicit False.
        query.use_rte = req.use_rte
        query.use_scalar_index = req.use_scalar_index
        query.vector_column = req.column
        query.vector = req.query_vector
        query.distance_type = req.distance_type
        query.nprobes = req.nprobes
        query.minimum_nprobes = req.minimum_nprobes
        query.maximum_nprobes = req.maximum_nprobes
        query.search_effort = req.search_effort
        query.query_parallelism = req.query_parallelism
        query.lower_bound = req.lower_bound
        query.upper_bound = req.upper_bound
        query.ef = req.ef
        query.approx_mode = req.approx_mode
        query.refine_factor = req.refine_factor
        query.bypass_vector_index = req.bypass_vector_index
        query.postfilter = req.postfilter
        if req.order_by is not None:
            query.order_by = [ColumnOrdering(**o) for o in req.order_by]
        query.ordered = None if req.ordered_results else False
        query.scan_in_order = req.scan_in_order
        query.page_size = req.page_size
        query.page_token = req.page_token
        query.max_results = req.max_results
        query.io_buffer_size = req.io_buffer_size
        query.batch_readahead = req.batch_readahead
        query.fragment_readahead = req.fragment_readahead
        query.batch_size_bytes = req.batch_size_bytes
        if req.full_text_search is not None:
            query.full_text_query = FullTextSearchQuery(
                columns=getattr(req, "full_text_search_columns", None),
                query=req.full_text_search,
                wand_factor=getattr(req, "wand_factor", None),
            )
        return query

    @pydantic.field_serializer("vector", when_used="json-unless-none")
    def _serialize_vector_json(
        self,
        value: Union[pa.Array, List[pa.Array], List[float], List[List[float]]],
    ) -> List[Any]:
        if isinstance(value, pa.Array):
            return _arrow_vector_to_json_list(value)
        if value and isinstance(value[0], pa.Array):
            return [_arrow_vector_to_json_list(v) for v in value]
        return value

    @pydantic.field_serializer("filter", when_used="json-unless-none")
    def _serialize_filter_json(self, value: Union[str, Expr]) -> str:
        return value.to_sql() if isinstance(value, Expr) else value

    @pydantic.field_serializer("columns", when_used="json-unless-none")
    def _serialize_columns_json(self, value: QueryProjection) -> QueryProjection:
        if isinstance(value, dict):
            return {
                name: expr.to_sql() if isinstance(expr, Expr) else expr
                for name, expr in value.items()
            }
        if isinstance(value, list) and value and isinstance(value[0], tuple):
            return [
                (name, expr.to_sql() if isinstance(expr, Expr) else expr)
                for name, expr in value
            ]
        return value

    # This tells pydantic to allow custom types (needed for the `vector` query since
    # pa.Array wouldn't be allowed otherwise)
    model_config = pydantic.ConfigDict(arbitrary_types_allowed=True)


def _normalize_ranked_batch_size(batch_size: Optional[int]) -> Optional[int]:
    if batch_size is None:
        return None
    batch_size = _as_index(batch_size)
    if not 0 <= batch_size <= 2**32 - 1:
        raise OverflowError("batch_size must fit in an unsigned 32-bit integer")
    return batch_size


def _cap_namespace_batches(
    reader: pa.RecordBatchReader, batch_size: int
) -> pa.RecordBatchReader:
    def batches():
        for batch in reader:
            if batch.num_rows <= batch_size:
                yield batch
                continue
            for offset in range(0, batch.num_rows, batch_size):
                yield batch.slice(offset, batch_size)

    return pa.RecordBatchReader.from_batches(reader.schema, batches())


def _table_embedding_functions(
    table: "Table", schema: Optional[pa.Schema]
) -> Dict[str, "EmbeddingFunctionConfig"]:
    # ``schema`` was just read from ``table``. Reading it again would refresh
    # the table under strong consistency and could see a newer version. Only
    # the built-in property derives the functions from schema metadata, so a
    # subclass that overrides it keeps its own lookup.
    if schema is None or not _uses_builtin_embedding_functions(table):
        return table.embedding_functions
    return table._get_embedding_functions(schema)


def _uses_builtin_embedding_functions(table: "Table") -> bool:
    from .remote.table import RemoteTable
    from .table import LanceTable

    # A property is a data descriptor, so an instance attribute cannot shadow
    # it; the class attribute decides which lookup runs.
    prop = getattr(type(table), "embedding_functions", None)
    return prop is LanceTable.embedding_functions or (
        prop is RemoteTable.embedding_functions
    )


class LanceQueryBuilder(ABC):
    """An abstract query builder. Subclasses are defined for vector search,
    full text search, hybrid, and plain SQL filtering.
    """

    @classmethod
    def create(
        cls,
        table: "Table",
        query: Optional[Union[np.ndarray, str, "PIL.Image.Image", Tuple]],
        query_type: str,
        vector_column_name: str,
        ordering_field_name: Optional[str] = None,
        fts_columns: Optional[Union[str, List[str]]] = None,
        fast_search: bool = None,
        operator: Optional[Union[FullTextOperator, Literal["AND", "OR"]]] = None,
    ) -> Self:
        """
        Create a query builder based on the given query and query type.

        Parameters
        ----------
        table: Table
            The table to query.
        query: Optional[Union[np.ndarray, str, "PIL.Image.Image", Tuple]]
            The query to use. If None, an empty query builder is returned
            which performs simple SQL filtering.
        query_type: str
            The type of query to perform. One of "vector", "fts", "hybrid", or "auto".
            If "auto", the query type is inferred based on the query.
        vector_column_name: str
            The name of the vector column to use for vector search.
        ordering_field_name: Optional[str]
            .. deprecated:: 0.27.0
                Use ``order_by()`` method instead.
        fts_columns: Optional[Union[str, List[str]]]
            The columns to search in for full text search.
        fast_search: bool
            Skip flat search of unindexed data.
        """
        return cls._create(
            table,
            query,
            query_type,
            vector_column_name,
            ordering_field_name,
            fts_columns,
            fast_search,
            operator,
            stacklevel=3,
        )

    @classmethod
    def _create(
        cls,
        table: "Table",
        query: Optional[Union[np.ndarray, str, "PIL.Image.Image", Tuple]],
        query_type: str,
        vector_column_name: str,
        ordering_field_name: Optional[str] = None,
        fts_columns: Optional[Union[str, List[str]]] = None,
        fast_search: bool = None,
        operator: Optional[Union[FullTextOperator, Literal["AND", "OR"]]] = None,
        *,
        schema: Optional[pa.Schema] = None,
        stacklevel: int = 2,
    ) -> Self:
        # ``schema`` is one ``Table.search`` already read from ``table``.
        if operator is not None:
            operator = FullTextOperator(operator)
            if not isinstance(query, str) or query_type not in ("auto", "fts"):
                raise ValueError("operator requires a string full-text query")
        if query_type != "fts":
            _validate_query_vector(query)

        if ordering_field_name is not None:
            import warnings

            warnings.warn(
                "ordering_field_name is deprecated, use .order_by() method instead.",
                DeprecationWarning,
                stacklevel=stacklevel,
            )
        # Check hybrid search first as it supports empty query pattern
        if query_type == "hybrid":
            # hybrid fts and vector query
            return LanceHybridQueryBuilder(
                table,
                query,
                vector_column_name,
                fts_columns=fts_columns,
                fast_search=fast_search,
            )

        if query is None:
            builder = LanceEmptyQueryBuilder(table)
            if fast_search is not None and _is_remote_query_table(table):
                builder._fast_search = fast_search
            return builder

        # remember the string query for reranking purpose
        str_query = query if isinstance(query, str) else None

        # convert "auto" query_type to "vector", "fts"
        # or "hybrid" and convert the query to vector if needed
        query, query_type = cls._resolve_query(
            table, query, query_type, vector_column_name, schema=schema
        )

        if operator is not None and query_type != "fts":
            raise ValueError("operator requires a string full-text query")

        if query_type == "hybrid":
            return LanceHybridQueryBuilder(
                table,
                query,
                vector_column_name,
                fts_columns=fts_columns,
                fast_search=fast_search,
            )

        if isinstance(query, (str, FullTextQuery)):
            # fts
            return LanceFtsQueryBuilder(
                table,
                query,
                ordering_field_name=ordering_field_name,
                fts_columns=fts_columns,
                fast_search=fast_search,
            ).operator(operator)

        if isinstance(query, _VECTOR_QUERY_TYPES):
            query = _query_vector_to_arrow(query, reject_empty=True)
        else:
            raise TypeError(f"Unsupported query type: {type(query)}")

        return LanceVectorQueryBuilder(
            table, query, vector_column_name, str_query, fast_search, _normalized=True
        )

    @classmethod
    def _resolve_query(cls, table, query, query_type, vector_column_name, schema=None):
        # If query_type is fts, then query must be a string.
        # otherwise raise TypeError
        if query_type == "fts":
            if not isinstance(query, (str, FullTextQuery)):
                raise TypeError(
                    f"'fts' query must be a string or FullTextQuery: {type(query)}"
                )
            return query, query_type
        elif query_type == "vector":
            query = cls._query_to_vector(table, query, vector_column_name, schema)
            return query, query_type
        elif query_type == "auto":
            if isinstance(query, _VECTOR_QUERY_TYPES):
                return query, "vector"
            if vector_column_name is not None:
                conf = _embedding_for_column(
                    _table_embedding_functions(table, schema), vector_column_name
                )
                if conf is not None:
                    query = conf.function.compute_query_embeddings_with_retry(query)[0]
                    return query, "vector"
            return query, "fts"
        else:
            raise ValueError(
                f"Invalid query_type, must be 'vector', 'fts', or 'auto': {query_type}"
            )

    @classmethod
    def _query_to_vector(cls, table, query, vector_column_name, schema=None):
        if isinstance(query, _VECTOR_QUERY_TYPES):
            return query
        conf = _embedding_for_column(
            _table_embedding_functions(table, schema), vector_column_name
        )
        if conf is not None:
            return conf.function.compute_query_embeddings_with_retry(query)[0]
        else:
            msg = f"No embedding function for {vector_column_name}"
            raise ValueError(msg)

    def __init__(self, table: "Table"):
        self._table = table
        self._limit = None
        self._offset = None
        self._columns = None
        self._where = None
        self._postfilter = None
        self._with_row_id = None
        self._with_row_address = None
        self._fragments = None
        self._fragment_ids = None
        self._use_rte = None
        self._use_scalar_index = None
        self._vector = None
        self._text = None
        self._ef = None
        self._approx_mode = None
        self._bypass_vector_index = None
        self._order_by = None
        self._scan_in_order = None
        self._page_size = None
        self._page_token = None
        self._max_results = None
        self._explicit_limit = False
        self._explicit_offset = False
        self._io_buffer_size: Optional[int] = None
        self._batch_readahead: Optional[int] = None
        self._fragment_readahead: Optional[int] = None
        self._batch_size_bytes: Optional[int] = None

    def _has_pagination(self) -> bool:
        return (
            self._page_size is not None
            or self._page_token is not None
            or self._max_results is not None
        )

    def _reject_paginated_terminal(self) -> None:
        if self._has_pagination():
            raise ValueError(
                "paginated queries require to_page() or to_result() "
                "to receive next_page_token"
            )

    def _attach_pagination(self, query: Query) -> Query:
        if not self._has_pagination():
            return query
        query.page_size = self._page_size
        query.page_token = self._page_token
        query.max_results = self._max_results
        query._explicit_limit = self._explicit_limit
        query._explicit_offset = self._explicit_offset
        return query

    def _has_scan_memory_bounds(self) -> bool:
        return _has_scan_memory_bounds(
            self._io_buffer_size,
            self._batch_readahead,
            self._fragment_readahead,
            self._batch_size_bytes,
        )

    def _ensure_scan_memory_bounds_supported(self) -> None:
        if self._has_scan_memory_bounds() and _is_remote_query_table(self._table):
            raise NotImplementedError(_REMOTE_SCAN_MEMORY_ERROR)

    @deprecation.deprecated(
        deprecated_in="0.3.1",
        removed_in="0.4.0",
        current_version=__version__,
        details="Use to_pandas() instead",
    )
    def to_df(self) -> "pd.DataFrame":
        """
        *Deprecated alias for `to_pandas()`. Please use `to_pandas()` instead.*

        Execute the query and return the results as a pandas DataFrame.
        In addition to the selected columns, LanceDB also returns a vector
        and also the "_distance" column which is the distance between the query
        vector and the returned vector.
        """
        return self.to_pandas()

    def to_pandas(
        self,
        flatten: Optional[Union[int, bool]] = None,
        *,
        blob_mode: BlobMode = "lazy",
        timeout: Optional[timedelta] = None,
        **kwargs,
    ) -> "pd.DataFrame":
        """
        Execute the query and return the results as a pandas DataFrame.
        In addition to the selected columns, LanceDB also returns a vector
        and also the "_distance" column which is the distance between the query
        vector and the returned vector.

        Parameters
        ----------
        flatten: Optional[Union[int, bool]]
            If flatten is True, flatten all nested columns.
            If flatten is an integer, flatten the nested columns up to the
            specified depth.
            If unspecified, do not flatten the nested columns.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
        blob_mode: str, default "lazy"
            Controls how blob columns are returned. Local blob v2 queries support
            ``"bytes"`` and ``"descriptions"`` without pylance. Eligible local
            plain scans also support ``"bytes"`` for row-addressable legacy blob
            columns without pylance. Other local blob v2 queries return
            descriptors in ``"lazy"`` and ``"descriptions"`` modes, or payloads
            in ``"bytes"`` mode, through :meth:`to_arrow`.
            Enterprise queries support ``"bytes"`` at the query response's
            snapshot and ``"descriptions"`` without payload reads. Remote
            ``"lazy"`` handles are not supported.
        **kwargs
            Forwarded to pyarrow.Table.to_pandas after query execution and
            optional flattening.
        """
        self._reject_paginated_terminal()
        validate_blob_mode(blob_mode)
        self._ensure_scan_memory_bounds_supported()
        if _is_remote_query_table(self._table):
            blob_sources = self._validated_blob_sources(blob_mode)
            if blob_mode == "bytes":
                return flatten_columns(
                    self.to_arrow(timeout=timeout, blob_mode=blob_mode), flatten
                ).to_pandas(**kwargs)
            return _finish_remote_pandas(
                self.to_arrow(timeout=timeout),
                blob_mode=blob_mode,
                blob_paths=blob_sources,
                flatten=flatten,
                **kwargs,
            )

        self = self._on_read_snapshot()
        arrow_mode: BlobMode = "descriptions" if blob_mode == "lazy" else blob_mode
        if type(self) is LanceHybridQueryBuilder and self._uses_builtin_to_arrow():
            # Use the execution schema for conversion, including when the
            # candidate searches and payload take run on a pinned handle.
            tbl, table_schema = self._collect_hybrid_arrow(
                timeout=timeout, blob_mode=arrow_mode
            )
        else:
            table_schema = self._table.schema
            output_schema = getattr(self, "output_schema", None)
            if (
                schema_has_blob_field(table_schema)
                and output_schema is not None
                and schema_has_blob_field(output_schema())
            ):
                if (flatten is None or blob_mode != "lazy") and timeout is None:
                    df = self._plain_scan_to_pandas(
                        blob_mode, flatten=flatten, _schema=table_schema, **kwargs
                    )
                    if df is not None:
                        return df
                if _query_needs_lance_scanner(self):
                    raise _unsupported_blob_pandas_error(
                        "this query shape cannot use Lance native pandas conversion"
                    )
            tbl = self._to_arrow_in_mode(timeout, arrow_mode, schema=table_schema)

        if (
            blob_mode == "lazy"
            and schema_has_blob_field(tbl.schema)
            and not blob_v2_projection_sources(
                table_schema
                if schema_has_blob_field(table_schema)
                else self._table.schema,
                self._columns,
            )
        ):
            raise _unsupported_blob_pandas_error(
                "the query has no fetchable blob v2 source"
            )
        return flatten_columns(tbl, flatten).to_pandas(**kwargs)

    def to_result(self, *, track_total_hits: bool | int = False) -> QueryResult:
        """Stream one query and read its pre-pagination count after EOF.

        Use True for an exact count or a positive integer for a capped count.
        Use the result as a context manager to cancel an unfinished read.
        """
        from .table import LanceTable

        self._ensure_scan_memory_bounds_supported()
        track, _ = _result_tracking(track_total_hits, self._table)

        _validate_result_scan(self)
        is_paginated = self._has_pagination()
        if isinstance(self, LanceFtsQueryBuilder) and self._explicit_zero_limit:
            # All result paths, including Python reranking and namespace pushdown,
            # need the empty page. Keep legacy terminals on this builder reusable.
            self = copy(self)
            self._limit = 0
        if (
            isinstance(self, LanceHybridQueryBuilder)
            or getattr(self, "_reranker", None) is not None
        ):
            if is_paginated:
                if self._page_size is None:
                    raise ValueError(
                        "page_token() and max_results() require "
                        "paginate(page_size) to be configured"
                    )
                if self._explicit_limit or self._explicit_offset:
                    raise ValueError(
                        "paginate() cannot be combined with explicit limit() or "
                        "offset(); use max_results() for a total cap"
                    )
                raise PaginationUnsupportedError(
                    "hybrid and reranked queries do not support cursor pagination"
                )
            if track:
                raise UnsupportedMetadata(
                    "total_hits is unavailable for hybrid or rerank"
                )
            if isinstance(self, (LanceHybridQueryBuilder, LanceFtsQueryBuilder)):
                # These rankers already require the complete candidate set.
                return QueryResult(self.to_arrow().to_reader())
            return QueryResult(self.to_batches())

        request = self._execution_query_object()
        if isinstance(
            self._table, LanceTable
        ) and self._table._uses_python_query_pushdown(request):
            if is_paginated:
                raise PaginationUnsupportedError(
                    "namespace query pushdown does not support cursor pagination"
                )
            if track:
                raise UnsupportedMetadata(
                    "total_hits is unavailable for namespace pushdown"
                )
            if isinstance(self, LanceFtsQueryBuilder):
                self._table._ensure_no_legacy_fts_index()
                sources, schema = self._prepare_blob_execution("lazy")
                return QueryResult(
                    self._to_batches_prepared(
                        batch_size=None,
                        timeout=None,
                        blob_mode="lazy",
                        blob_sources=sources,
                        schema=schema,
                    )
                )
            return QueryResult(self.to_batches())
        if isinstance(self, LanceFtsQueryBuilder):
            self._table._ensure_no_legacy_fts_index()
        query = self._table._table._sync_query_to_async(request)
        return QueryResult(LOOP.run(query.to_result(track_total_hits=track_total_hits)))

    def to_page(self, *, track_total_hits: bool | int = False) -> QueryPage:
        """Execute one page of a cursor-paginated query.

        Requires :meth:`paginate` to be configured on the query.
        """
        if not self._has_pagination():
            raise ValueError("to_page() requires paginate(page_size) to be configured")
        with self.to_result(track_total_hits=track_total_hits) as result:
            batches = list(result)
            schema = result._schema()
            metadata = result.metadata()
        return QueryPage(
            batches=batches,
            schema=schema,
            next_page_token=metadata.next_page_token,
            metadata=metadata,
        )

    @abstractmethod
    def to_arrow(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.Table:
        """
        Execute the query and return the results as an
        [Apache Arrow Table](https://arrow.apache.org/docs/python/generated/pyarrow.Table.html#pyarrow.Table).

        In addition to the selected columns, LanceDB also returns a vector
        and also the "_distance" column which is the distance between the query
        vector and the returned vectors.

        This collects all results in memory. To process a large result a batch
        at a time, use [to_batches][lancedb.query.LanceQueryBuilder.to_batches].

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
        blob_mode: str, default "lazy"
            ``"lazy"`` returns blob v2 descriptors that carry the row id
            ``fetch_blobs`` reads. ``"descriptions"`` returns them without it.
            ``"bytes"`` returns payload bytes for supported row-addressable blob
            columns and raises for blobs inside lists.
        """
        raise NotImplementedError

    @abstractmethod
    def to_batches(
        self,
        /,
        batch_size: Optional[int] = None,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.RecordBatchReader:
        """
        Execute the query and return the results as a pyarrow
        [RecordBatchReader](https://arrow.apache.org/docs/python/generated/pyarrow.RecordBatchReader.html)

        For blob v2 projections, the default ``blob_mode="lazy"`` keeps the
        auto ``_rowid`` column visible so batch consumers can call
        ``fetch_blobs``. The ``"bytes"`` and ``"descriptions"`` modes hide
        automatic row ids.

        A remote table decodes batches as they arrive when the server streams
        query results. If the response stops partway, reading raises
        [ResponseInterruptedError][lancedb.remote.errors.ResponseInterruptedError]
        after the batches already returned, which are valid but incomplete.

        Parameters
        ----------
        batch_size: int
            The maximum number of selected records in a RecordBatch object.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
            The timeout also covers reading the batches, so consuming them
            slowly can exceed it.
        blob_mode: str, default "lazy"
            ``"lazy"`` keeps blob v2 descriptors and auto row ids for manual
            fetches. ``"descriptions"`` omits auto row ids. ``"bytes"`` fetches
            supported row-addressable blob payloads one batch at a time, without
            requiring pylance. Bytes mode has the same restrictions as
            :meth:`to_arrow`.

        Examples
        --------
        Stream blob payloads with ``query.to_batches(blob_mode="bytes")`` and
        convert each batch separately with ``batch.to_pandas()``.
        """
        raise NotImplementedError

    def to_list(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        parse_json: bool = False,
    ) -> List[dict]:
        """
        Execute the query and return the results as a list of dictionaries.

        Each list entry is a dictionary with the selected column names as keys,
        or all table columns if `select` is not called. The vector and the "_distance"
        fields are returned whether or not they're explicitly selected.

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
        blob_mode: str, default "lazy"
            Passed through to :meth:`to_arrow`.
        parse_json: bool
            If True, parse values in JSON columns into native Python objects.
            Defaults to False, returning JSON values as strings.

        Examples
        --------
        >>> import lancedb
        >>> import pyarrow as pa
        >>> metadata = {b"ARROW:extension:name": b"arrow.json"}
        >>> field = pa.field("metadata", pa.string(), metadata=metadata)
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table(
        ...     "json_to_list", [{"metadata": '{"source":"api"}'}],
        ...     schema=pa.schema([field]),
        ... )
        >>> query = table.search()
        >>> assert query.to_list() == [{"metadata": '{"source":"api"}'}]
        >>> assert query.to_list(parse_json=True) == [{"metadata": {"source": "api"}}]
        """
        self._reject_paginated_terminal()
        validate_blob_mode(blob_mode)
        return _to_pylist(self._to_arrow_in_mode(timeout, blob_mode), parse_json)

    def __iter__(self):
        """Iterate over the query results as row dictionaries.

        This is equivalent to iterating over :meth:`to_list`.
        """
        return iter(self.to_list())

    def _uses_builtin_to_arrow(self) -> bool:
        return (
            "to_arrow" not in self.__dict__
            and type(self).to_arrow in _BUILTIN_SYNC_TO_ARROW
        )

    def _to_arrow_with_schema(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        return self.to_arrow(timeout=timeout, blob_mode=blob_mode)

    def _to_arrow_in_mode(
        self,
        timeout: Optional[timedelta],
        blob_mode: BlobMode,
        *,
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        self._ensure_scan_memory_bounds_supported()
        self = self._on_read_snapshot()
        # Older subclasses may not accept blob_mode. Omit it when it has no effect.
        if blob_mode == "lazy":
            if schema is not None and self._uses_builtin_to_arrow():
                return self._to_arrow_with_schema(
                    timeout=timeout, blob_mode="lazy", schema=schema
                )
            return self.to_arrow(timeout=timeout)
        if schema is None:
            schema = self._table.schema
        if not schema_has_blob_field(schema):
            if self._uses_builtin_to_arrow():
                tbl = self._to_arrow_with_schema(
                    timeout=timeout, blob_mode="lazy", schema=schema
                )
            else:
                tbl = self.to_arrow(timeout=timeout)
            if blob_mode == "bytes":
                reject_unmatched_blob_outputs(tbl.schema, {})
            return tbl
        if self._uses_builtin_to_arrow():
            return self._to_arrow_with_schema(
                timeout=timeout, blob_mode=blob_mode, schema=schema
            )
        return self.to_arrow(timeout=timeout, blob_mode=blob_mode)

    def to_pydantic(
        self,
        model: type[T],
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> list[T]:
        """Return the table as a list of pydantic models.

        If ``model`` sets ``extra="forbid"``, columns the query adds, such as
        ``_distance`` and ``_score``, are left out unless a field reads them, for
        example ``distance: float = Field(default=0.0, validation_alias="_distance")``.

        Nested models are stored under their field names. A nested model that
        uses aliases needs ``populate_by_name=True`` (or ``validate_by_name=True``)
        in its ``model_config`` to be read back.

        Arrow maps with duplicate keys raise ``ValueError`` when converted
        to dictionaries. Resolve duplicate keys before converting to models,
        or use ``to_arrow()`` to preserve every map entry.

        Models with [Blob][lancedb.pydantic.Blob] fields require
        ``blob_mode="bytes"`` for top-level and struct-nested blob columns.
        Calling ``to_pydantic()`` with ``blob_mode="lazy"`` (the default) or
        ``blob_mode="descriptions"`` raises ``ValueError`` (``ValidationError``)
        when returned rows contain blob descriptors for a ``Blob`` field on
        ``model`` (empty results return ``[]``). Blobs inside lists cannot be
        materialized with ``blob_mode="bytes"``; use ``to_arrow()`` or
        ``to_list()`` to read their descriptors.

        Parameters
        ----------
        model: Type[LanceModel]
            The pydantic model to use.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
        blob_mode: str, default "lazy"
            Controls how blob columns are read before building models. Pass
            ``"bytes"`` to materialize top-level and struct-nested blob columns
            into ``Blob`` fields. ``"lazy"`` and ``"descriptions"`` return blob
            descriptors and raise ``ValueError`` if ``model`` maps them to
            ``Blob`` fields.

        Returns
        -------
        List[LanceModel]
        """
        self._reject_paginated_terminal()
        validate_blob_mode(blob_mode)
        self = self._on_read_snapshot()
        tbl = self._to_arrow_in_mode(timeout, blob_mode)
        generated = _unread_generated_columns(model, tbl.column_names)
        if generated:
            # A table may store its own column under one of these names.
            generated -= set(self._table.schema.names)
        return _table_to_models(model, tbl.drop_columns(list(generated)))

    def to_polars(self, *, timeout: Optional[timedelta] = None) -> "pl.DataFrame":
        """
        Execute the query and return the results as a Polars DataFrame.
        In addition to the selected columns, LanceDB also returns a vector
        and also the "_distance" column which is the distance between the query
        vector and the returned vector.

        JSON columns become strings, UUID columns become binary values and fixed-shape
        tensors become arrays. Maps become lists of ``key`` and ``value`` structs, and
        ``float16`` values become ``float32``. Dictionaries of strings become
        categoricals, and those of other types become plain values.
        An Enum column with values outside its categories becomes categorical.

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
        """
        return arrow_to_polars(self.to_arrow(timeout=timeout))

    def limit(self, limit: Union[int, None]) -> Self:
        """Set the maximum number of results to return.

        Parameters
        ----------
        limit: int or None
            The maximum number of results to return.
            Pass an integer (or an integer-like object such as a NumPy integer,
            or a whole-number float) up to 4294967295 (2**32 - 1). ``None`` and
            values <= 0 keep their existing meaning.
            The default query limit is 10 results.
            For ANN/KNN queries, you must specify a limit.
            For plain searches, all records are returned if limit not set.
            *WARNING* if you have a large dataset, setting
            the limit to a large number, e.g. the table size,
            can potentially result in reading a
            large amount of data into memory and cause
            out of memory issues.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.

        Raises
        ------
        ValueError
            If the value is a boolean or a number that is not a whole number,
            or if the query is a vector query and the value is ``None`` or <= 0.
        TypeError
            If the value cannot be compared with a number, such as a string.
            Pass an ``int`` instead.
        OverflowError
            If the value exceeds 4294967295 (2**32 - 1).
        """
        if limit is not None:
            limit = _normalize_sync_query_window(limit, "limit")
        if limit is None or limit <= 0:
            if isinstance(self, LanceVectorQueryBuilder):
                raise ValueError("Limit is required for ANN/KNN queries")
            else:
                self._limit = None
                if limit is not None:
                    self._explicit_limit = True
        else:
            self._limit = limit
            self._explicit_limit = True
        return self

    def offset(self, offset: Union[int, None]) -> Self:
        """Set the offset for the results.

        Parameters
        ----------
        offset: int or None
            The offset to start fetching results from.
            Pass an integer (or an integer-like object such as a NumPy integer,
            or a whole-number float) up to 4294967295 (2**32 - 1). ``None`` and
            values <= 0 mean no offset.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.

        Raises
        ------
        ValueError
            If the value is a boolean or a number that is not a whole number.
        TypeError
            If the value cannot be compared with a number, such as a string.
            Pass an ``int`` instead.
        OverflowError
            If the value exceeds 4294967295 (2**32 - 1).
        """
        if offset is not None:
            offset = _normalize_sync_query_window(offset, "offset")
        if offset is None or offset <= 0:
            self._offset = 0
            if offset is not None:
                self._explicit_offset = True
        else:
            self._offset = offset
            self._explicit_offset = True
        return self

    def paginate(
        self,
        page_size: int,
        *,
        page_token: Optional[str] = None,
        max_results: Optional[int] = None,
    ) -> Self:
        """Enable snapshot-bound cursor pagination.

        Execute paginated queries with :meth:`to_page` or :meth:`to_result`.
        Cannot be combined with explicit :meth:`limit` or :meth:`offset`;
        use ``max_results`` or :meth:`max_results` for a total cap across pages.
        """
        _validate_page_size(page_size)
        if page_token is not None:
            _validate_page_token(page_token)
        if max_results is not None:
            _validate_max_results(max_results)
        self._page_size = page_size
        if page_token is not None:
            self._page_token = page_token
        if max_results is not None:
            self._max_results = max_results
        return self

    def page_token(self, token: Optional[str]) -> Self:
        """Resume a cursor-paginated query from the previous page's token."""
        _validate_page_token(token)
        self._page_token = token
        return self

    def max_results(self, max_results: int) -> Self:
        """Cap the total number of rows emitted across all pages."""
        _validate_max_results(max_results)
        self._max_results = max_results
        return self

    def select(self, columns: Union[list[str], Mapping[str, Union[str, Expr]]]) -> Self:
        """Set the columns to return.

        Parameters
        ----------
        columns: list of str, or dict of str to str or Expr
            List of column names to be fetched.
            Or a dictionary of column names to SQL expressions or
            :class:`~lancedb.expr.Expr` objects.
            All columns are fetched if ``select()`` is not called.
            Passing an empty list ``[]`` or empty dictionary ``{}`` selects no
            user columns (returning a zero-column result for plain scans, or
            only query-generated columns such as ``_distance``, ``_score``, or
            ``_relevance_score`` for search queries). To fetch all columns,
            omit ``select()`` instead of passing ``[]`` or ``{}``.
            A list is copied, so changing it after this call does not change
            the query's projection; call ``select()`` again with the new list
            instead.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.

        Raises
        ------
        ValueError
            If ``columns`` is neither a list nor a dictionary, or if a list
            contains anything other than column-name strings. The error is
            raised by this call, before the query runs, and the query's
            projection is left unchanged.
        """
        if isinstance(columns, Mapping):
            _validate_projection_dict(columns)
            self._columns = dict(columns)
        elif isinstance(columns, list) and all(
            isinstance(column, str) for column in columns
        ):
            self._columns = list(columns)
        else:
            raise ValueError(
                "columns must be a list of column names (str) or a dictionary"
            )
        return self

    def where(self, where: Union[str, Expr], prefilter: Optional[bool] = None) -> Self:
        """Set the where clause.

        Parameters
        ----------
        where: str or :class:`~lancedb.expr.Expr`
            The filter condition.  Can be a SQL string or a type-safe
            :class:`~lancedb.expr.Expr` built with :func:`~lancedb.expr.col`
            and :func:`~lancedb.expr.lit`.
        prefilter: bool, default True
            If True, apply the filter before vector search, otherwise the
            filter is applied on the result of vector search.
            When omitted, a mode set by an earlier call is kept.
            This feature is **EXPERIMENTAL** and may be removed and modified
            without warning in the future.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.

        Notes
        -----
        Calling this multiple times combines the filters with a logical AND
        rather than replacing the previous filter.

        Spatial predicates such as ``ST_Intersects(geom, ST_GeomFromText(...))``
        work on GeoArrow columns and use an [RTree][lancedb.index.RTree] index
        when one exists.
        """
        self._where = _combine_where(self._where, where)
        if prefilter is not None:
            self._postfilter = not prefilter
        return self

    def with_row_id(self, with_row_id: bool) -> Self:
        """Set whether to return row ids.

        Parameters
        ----------
        with_row_id: bool
            If True, return _rowid column in the results.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.
        """
        self._with_row_id = with_row_id
        return self

    def _user_requested_row_id(self) -> bool:
        # Blob reads and hybrid fusion add row ids of their own and drop them
        # afterwards, so a selected `_rowid` has to count as a request too.
        return self._with_row_id is True or _projection_selects_row_id(self._columns)

    def _blob_auto_row_id_enabled(self, schema: Optional[pa.Schema] = None) -> bool:
        if self._with_row_id is not None:
            return False
        if schema is None:
            schema = self._table.schema
        return blob_auto_row_id_for_scan(
            schema,
            self._columns,
            with_row_id=self._with_row_id,
        )

    def _row_id_schema(self) -> Optional[pa.Schema]:
        if self._with_row_id is not None:
            return None
        return self._table.schema

    def _scan_needs_row_id(self, schema: Optional[pa.Schema] = None) -> bool:
        if self._user_requested_row_id():
            return True
        return self._blob_auto_row_id_enabled(schema)

    def _query_for_scan(
        self,
        blob_sources: Optional[dict[str, str]] = None,
        schema: Optional[pa.Schema] = None,
    ) -> Query:
        self._ensure_fragment_constraints_supported("this query")
        query = self._execution_query_object()
        if schema is None:
            schema = self._row_id_schema()
        # A selected `_rowid` is already in the projection. Setting the flag for it
        # as well would move the column to the end.
        if (
            self._with_row_id is True
            or self._blob_auto_row_id_enabled(schema)
            or blob_sources
        ):
            query.with_row_id = True
        return query

    def _prepare_blob_execution(
        self, blob_mode: BlobMode, schema: Optional[pa.Schema] = None
    ) -> tuple[dict[str, str], Optional[pa.Schema]]:
        validate_blob_mode(blob_mode)
        self._ensure_scan_memory_bounds_supported()
        if schema is None:
            schema = self._table.schema
        if not schema_has_blob_field(schema):
            return {}, schema
        if blob_mode == "lazy":
            # Lazy results hide automatic row ids inside projected blob columns.
            return blob_v2_projection_sources(schema, self._columns), schema
        return self._validated_blob_sources(blob_mode, schema), schema

    def _on_read_snapshot(self) -> Self:
        """Return the query to execute. The caller's builder stays on the live table."""
        # Ask the type: a wrapper that forwards attributes must not be replaced
        # by the table inside it.
        read_snapshot = getattr(type(self._table), "_read_snapshot", None)
        table = self._table if read_snapshot is None else read_snapshot(self._table)
        if table is self._table:
            return self
        query = copy(self)
        query._table = table
        return query

    def _prepare_batch_execution(
        self, blob_mode: BlobMode
    ) -> tuple[Self, dict[str, str], Optional[pa.Schema]]:
        validate_blob_mode(blob_mode)
        self._ensure_scan_memory_bounds_supported()
        query = copy(self._on_read_snapshot())
        table = query._table
        schema = table.schema
        if (
            blob_mode == "bytes"
            and not _is_remote_query_table(table)
            and blob_projection_sources(schema, query._columns, include_legacy=True)
            and _supports_blob_fetch(
                table._table, getattr(table, "_pushdown_operations", ())
            )
        ):
            # A caller can move the original handle while consuming the reader.
            # Run the search and later row-id lookups against one snapshot.
            query._table = table._pin_current_snapshot()
            schema = query._table.schema
        sources, schema = query._prepare_blob_execution(blob_mode, schema=schema)
        return query, sources, schema

    def _to_batches_prepared(
        self,
        *,
        batch_size: Optional[int],
        timeout: Optional[timedelta],
        blob_mode: BlobMode,
        blob_sources: dict[str, str],
        schema: Optional[pa.Schema],
    ) -> pa.RecordBatchReader:
        query = self._query_for_scan(blob_sources, schema)
        reader = self._execute_query_prepared(
            query,
            batch_size=batch_size,
            timeout=timeout,
            pull_reader=(
                blob_mode == "lazy"
                and _query_is_plain_scan(query)
                and not _query_needs_lance_scanner(self)
            ),
        )
        return self._batches_in_mode(reader, blob_mode, blob_sources, schema)

    def _execute_query_prepared(
        self,
        query: Query,
        *,
        batch_size: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        pull_reader: bool = False,
    ) -> pa.RecordBatchReader:
        if not _is_remote_query_table(self._table):
            query._blob_row_id_prepared = True
        if (
            pull_reader
            and not _is_remote_query_table(self._table)
            and not self._table.namespace
            and getattr(self._table, "_namespace_client", None) is None
        ):
            return self._table._execute_pull_query(
                query, batch_size=batch_size, timeout=timeout
            )
        return self._table._execute_query(query, batch_size=batch_size, timeout=timeout)

    def _execute_arrow_prepared(
        self, query: Query, *, timeout: Optional[timedelta] = None
    ) -> pa.Table:
        if not _is_remote_query_table(self._table):
            query._blob_row_id_prepared = True
        return self._table._execute_arrow(query, timeout=timeout)

    def _ensure_fragment_constraints_supported(self, operation: str) -> None:
        _raise_unsupported_fragment_constraints(
            self._fragments,
            self._fragment_ids,
            operation=operation,
        )

    def _can_fetch_plain_legacy_blobs(self, blob_mode: BlobMode) -> bool:
        if blob_mode != "bytes":
            return False
        try:
            query = self.to_query_object()
        except NotImplementedError:
            return False
        return (
            _query_is_plain_blob_scan(query)
            and getattr(self, "_reranker", None) is None
            and not _query_needs_lance_scanner(self)
            and self._table._table._inner._is_native()
            and _supports_blob_fetch(
                self._table._table,
                getattr(self._table, "_pushdown_operations", ()),
            )
        )

    def _validated_blob_sources(
        self, blob_mode: BlobMode, schema: Optional[pa.Schema] = None
    ) -> dict[str, str]:
        """Map projected blob outputs to their source columns.

        Bytes mode is checked here, before the query runs.
        """
        validate_blob_mode(blob_mode)
        if blob_mode == "lazy":
            return {}
        if schema is None:
            schema = self._table.schema
        if not schema_has_blob_field(schema):
            return {}
        blob_sources = blob_projection_sources(
            schema,
            self._columns,
            include_legacy=self._can_fetch_plain_legacy_blobs(blob_mode),
        )
        if blob_mode != "bytes":
            return blob_sources
        reject_unfetchable_blob_columns(schema, self._columns, blob_sources)
        if blob_sources and not _supports_blob_fetch(
            self._table._table, getattr(self._table, "_pushdown_operations", ())
        ):
            raise _blob_bytes_without_snapshot_error()
        if not _is_remote_query_table(self._table) and (
            blob_sources or not _is_plain_non_blob_projection(schema, self._columns)
        ):
            reject_unmatched_blob_outputs(self._blob_output_schema(), blob_sources)
        return blob_sources

    def _blob_output_schema(self) -> pa.Schema:
        return self.output_schema()

    def _apply_arrow_blob_mode(
        self, tbl: pa.Table, blob_mode: BlobMode, blob_sources: dict[str, str]
    ) -> pa.Table:
        if blob_mode == "lazy":
            return tbl
        if blob_mode == "descriptions":
            return strip_auto_row_ids(tbl, blob_sources)
        reject_unmatched_blob_outputs(tbl.schema, blob_sources)
        if not blob_sources:
            return tbl
        if _is_remote_query_table(self._table):
            version, identity = _remote_blob_snapshot(tbl.schema)

            async def fetch_at_version(column, row_ids):
                return await self._table._table._inner.fetch_blobs(
                    column, row_ids, version=version, snapshot_identity=identity
                )

            def fetch_blobs(column, row_ids):
                return LOOP.run(fetch_at_version(column, row_ids))
        else:
            fetch_blobs = self._table.fetch_blobs
        return replace_blob_columns_with_bytes_sync(tbl, blob_sources, fetch_blobs)

    def _finalize_blob_query_table(
        self,
        tbl: pa.Table,
        *,
        blob_mode: BlobMode,
        blob_sources: dict[str, str],
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        blob_auto_row_id = self._blob_auto_row_id_enabled(schema)
        if blob_mode == "bytes" and blob_sources:
            # Bytes conversion reads _rowid directly, including when the
            # projection mixes legacy and v2 columns.
            finalized = tbl
        else:
            finalized = finalize_blob_query_table(
                tbl,
                user_requested_row_id=self._user_requested_row_id(),
                blob_auto_row_id=blob_auto_row_id,
                blob_paths=blob_sources.keys() if blob_auto_row_id else (),
            )
        finalized = self._apply_arrow_blob_mode(finalized, blob_mode, blob_sources)
        # with_row_id(False) does not reach the scan, which adds _rowid anyway.
        # Lazy keeps it because fetch_blobs(hits) reads it there.
        if (
            blob_mode != "lazy"
            and not self._user_requested_row_id()
            and "_rowid" in finalized.column_names
        ):
            finalized = finalized.drop_columns(["_rowid"])
        return finalized

    def _batches_in_mode(
        self,
        reader: pa.RecordBatchReader,
        blob_mode: BlobMode,
        blob_sources: dict[str, str],
        schema: Optional[pa.Schema] = None,
    ) -> pa.RecordBatchReader:
        if blob_mode == "lazy":
            return reader

        def convert(tbl: pa.Table) -> pa.Table:
            return self._finalize_blob_query_table(
                tbl,
                blob_mode=blob_mode,
                blob_sources=blob_sources,
                schema=schema,
            )

        result_schema = convert(pa.Table.from_batches([], schema=reader.schema)).schema

        def batches():
            for batch in reader:
                yield from convert(pa.Table.from_batches([batch])).to_batches()

        return pa.RecordBatchReader.from_batches(result_schema, batches())

    def with_row_address(self, with_row_address: bool = True) -> Self:
        """Set whether to return physical row addresses in Embedded base-table scans.

        Parameters
        ----------
        with_row_address: bool, default True
            If True, include the ``_rowaddr`` column in the results.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.
        """
        self._with_row_address = with_row_address
        return self

    def with_fragments(self, fragments: Any) -> Self:
        """Restrict an embedded plain-scan blob query to the given Lance fragments.

        Fragment selection is supported only when ``to_pandas()`` uses the
        embedded Lance plain-scan path: the table is an embedded, non-memory
        Lance dataset, the query is a plain scan (no vector, full-text, take,
        postfilter, or ordering), and the selected output includes a blob
        column. Other terminals and remote tables raise ``NotImplementedError``
        before scanning instead of silently scanning the full table.
        Blob-specific ``to_pandas()`` fallbacks keep their existing validation
        errors.

        Parameters
        ----------
        fragments : list[lance.Fragment]
            Fragments from ``table.to_lance().get_fragments()``. Pass fragments
            from the same dataset snapshot. Use ``fragment_ids()`` instead when
            ``scan_in_order(True)`` is set; fragment objects cannot be validated
            against the pinned dataset version.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.
        """
        self._fragments = fragments
        return self

    def fragment_ids(self, fragment_ids: List[int]) -> Self:
        """Restrict an embedded plain-scan blob query to the given fragment ids.

        Fragment selection uses the same supported ``to_pandas()`` path as
        ``with_fragments()``. On that path, an empty list selects no rows and
        missing ids raise ``ValueError``. Other terminals and remote tables
        raise ``NotImplementedError`` before scanning instead of silently
        scanning the full table. Blob-specific ``to_pandas()`` fallbacks keep
        their existing validation errors.

        Parameters
        ----------
        fragment_ids : list[int]
            Fragment ids from ``table.to_lance().get_fragments()``.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.
        """
        self._fragment_ids = fragment_ids
        return self

    def use_rte(self, enable: bool) -> Self:
        """Control RTE LSM read routing for this query.

        By default (unset), a query against a table with an RTE write spec is
        routed through the LSM scanner so it also returns data written via the
        ``merge_insert`` LSM path that has not yet been compacted into the base
        table (active/frozen memtables + SSTables); a table without a
        spec reads the base table.

        Parameters
        ----------
        enable : bool
            ``True`` forces the LSM scanner and errors if the table has no RTE
            write spec. ``False`` bypasses the RTE and reads the base table
            only, even when a spec is present.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.
        """
        self._use_rte = enable
        return self

    def use_scalar_index(self, enabled: bool = True) -> Self:
        """Control whether the filter may be evaluated with scalar indexes.

        By default, an Embedded query uses a scalar index on a filtered column
        when one is available. ``use_scalar_index(False)`` evaluates the filter
        by scanning the column data instead, which can be faster for reads
        that select a large share of the table, such as training-data loaders.
        This matches PyLance's ``use_scalar_index=False`` scanner option. The
        query returns the same rows either way, with one exception: with
        ``fast_search()`` on a table that is only partly indexed, the scalar index
        also limits results to indexed rows, so turning it off makes matching
        unindexed rows visible as well. Turn off ``fast_search()`` when comparing the
        index with a scan. Vector and full-text search
        indexes are not affected; use ``bypass_vector_index()`` to skip a
        vector index.

        LanceDB Enterprise tables do not support ``use_scalar_index(False)``
        yet and raise an error. Queries routed through the RTE scanner (see
        ``use_rte``) ignore it.

        Parameters
        ----------
        enabled : bool, default True
            ``False`` evaluates the filter without scalar indexes. ``True``
            keeps the default behavior.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.

        Examples
        --------
        >>> import lancedb
        >>> from lancedb.index import BTree
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table("use_scalar_index", [{"id": i} for i in range(4)])
        >>> table.create_index("id", config=BTree())
        >>> (
        ...     table.search()
        ...     .where("id >= 2")
        ...     .use_scalar_index(False)
        ...     .select(["id"])
        ...     .to_arrow()
        ...     .sort_by("id")
        ...     .to_pylist()
        ... )
        [{'id': 2}, {'id': 3}]
        """
        self._use_scalar_index = enabled
        return self

    def io_buffer_size(self, size: Optional[int]) -> Self:
        """Set the scanner I/O buffer size in bytes for local embedded scans.

        Parameters
        ----------
        size : Optional[int]
            Positive byte budget for Lance's scanner I/O backpressure buffer, or
            ``None`` to restore the Lance default.

        Notes
        -----
        Supported only for local embedded base-table scans. Remote tables and
        active RTE/LSM scans raise ``NotImplementedError`` (set
        ``use_rte(False)`` to scan an RTE base table). Namespace tables with
        ``QueryTable`` pushdown execute locally when this bound is set.
        """
        self._io_buffer_size = _validate_positive_scan_memory_bound(
            size, "io_buffer_size", max_value=_U64_MAX
        )
        return self

    def batch_readahead(self, readahead: Optional[int]) -> Self:
        """Set the number of batches to read ahead for local embedded scans.

        Parameters
        ----------
        readahead : Optional[int]
            Positive number of batches to prefetch concurrently, or ``None`` to
            restore the Lance default.

        Notes
        -----
        Supported only for local embedded base-table scans. Remote tables and
        active RTE/LSM scans raise ``NotImplementedError`` (set
        ``use_rte(False)`` to scan an RTE base table). Namespace tables with
        ``QueryTable`` pushdown execute locally when this bound is set.
        """
        self._batch_readahead = _validate_positive_scan_memory_bound(
            readahead, "batch_readahead", max_value=_USIZE_MAX
        )
        return self

    def fragment_readahead(self, readahead: Optional[int]) -> Self:
        """Set the number of fragments to read ahead for local embedded scans.

        Parameters
        ----------
        readahead : Optional[int]
            Positive number of fragments to open concurrently, or ``None`` to
            restore the Lance default.

        Notes
        -----
        Supported only for local embedded base-table scans. Remote tables and
        active RTE/LSM scans raise ``NotImplementedError`` (set
        ``use_rte(False)`` to scan an RTE base table). Namespace tables with
        ``QueryTable`` pushdown execute locally when this bound is set.
        """
        self._fragment_readahead = _validate_positive_scan_memory_bound(
            readahead, "fragment_readahead", max_value=_USIZE_MAX
        )
        return self

    def batch_size_bytes(self, size: Optional[int]) -> Self:
        """Set the soft target batch size in bytes for local embedded scans.

        Parameters
        ----------
        size : Optional[int]
            Positive target size in bytes per decoded batch, or ``None`` to
            restore the Lance default.

        Notes
        -----
        This is a soft target rather than a hard per-batch cap: individual wide
        rows still make forward progress, Lance V2.0 tables log a warning and
        ignore byte-sized batching, and LanceDB's default 1024-row batch cap on
        :meth:`to_batches` remains in effect unless overridden (for example via
        ``to_batches(batch_size=0)`` or an explicit ``batch_size``). Supported
        only for local embedded base-table scans; remote tables and active
        RTE/LSM scans raise ``NotImplementedError``.
        """
        self._batch_size_bytes = _validate_positive_scan_memory_bound(
            size, "batch_size_bytes", max_value=_U64_MAX
        )
        return self

    def explain_plan(self, verbose: Optional[bool] = False) -> str:
        """Return the execution plan for this query.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("./.lancedb")
        >>> table = db.create_table("my_table", [{"vector": [99.0, 99]}])
        >>> query = [100, 100]
        >>> plan = table.search(query).explain_plan(True)
        >>> print(plan) # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
        ProjectionExec: expr=[vector@0 as vector, _distance@2 as _distance]
          GlobalLimitExec: skip=0, fetch=10
            FilterExec: _distance@2 IS NOT NULL
              SortExec: TopK(fetch=1), expr=[_distance@2 ASC NULLS LAST, _rowid@1 ASC NULLS LAST], preserve_partitioning=[false]
                KNNVectorDistance: metric=l2
                  LanceRead: uri=..., projection=[vector], num_fragments=..., ...
        <BLANKLINE>

        Parameters
        ----------
        verbose : bool, default False
            Use a verbose output format.

        Returns
        -------
        plan : str
        """  # noqa: E501
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("explain_plan()")
        return self._table._explain_plan(
            self._execution_query_object(), verbose=verbose
        )

    def order_by(self, ordering: _OrderingInput = None) -> Self:
        """
        Set the ordering for the results.

        Parameters
        ----------
        ordering: Optional[Union[str, tuple, ColumnOrdering, dict, list]]
            The ordering to use for the results. Each entry can be a column
            name, a ``(column_name, "asc"|"desc")`` tuple, a
            [ColumnOrdering][lancedb.query.ColumnOrdering], or a dict with a
            ``column_name`` key. A bare tuple is a single direction pair, while
            a list contains separate orderings, so ``("a", "desc")`` sorts by
            ``a`` descending and ``["a", "desc"]`` sorts by both columns.
            Pass ``None`` or an empty list to clear the ordering.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table("ordering", [{"name": "b"}, {"name": "a"}])
        >>> table.search().order_by(["name"]).to_list()
        [{'name': 'a'}, {'name': 'b'}]
        >>> table.search().order_by([("name", "desc")]).to_list()
        [{'name': 'b'}, {'name': 'a'}]
        """
        self._order_by = _normalize_ordering(ordering)
        return self

    def analyze_plan(
        self, distributed_metrics: AnalyzePlanDistributedMetrics = "aggregate"
    ) -> str:
        """
        Run the query and return its execution plan with runtime metrics.

        This returns detailed metrics for each step, such as elapsed time,
        rows processed, bytes read, and I/O stats. It is useful for debugging
        and performance tuning.

        On a namespace connection with ``"QueryTable"`` pushdown,
        ``analyze_plan()`` is rejected on branch and pinned-version
        (checked-out) handles: the namespace QueryTable protocol has
        no plan-analysis operation, so analysis could only execute in
        Embedded, bypassing server authorization and auditing for
        that snapshot. Use ``explain_plan()`` to inspect the plan
        without executing the query, disable QueryTable pushdown to
        analyze the snapshot in Embedded, or run ``analyze_plan()``
        on the main branch's latest version.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("./.lancedb")
        >>> table = db.create_table("my_table", [{"vector": [99.0, 99]}])
        >>> query = [100, 100]
        >>> plan = table.search(query).analyze_plan()
        >>> print(plan)  # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
        AnalyzeExec verbose=true, elapsed=..., metrics=...
          TracedExec, elapsed=..., metrics=...
            ProjectionExec: elapsed=..., expr=[...],
            metrics=[output_rows=..., elapsed_compute=..., output_bytes=...]
              GlobalLimitExec: elapsed=..., skip=0, fetch=10,
              metrics=[output_rows=..., elapsed_compute=..., output_bytes=...]
                FilterExec: elapsed=..., _distance@2 IS NOT NULL, metrics=[...]
                  SortExec: elapsed=..., TopK(fetch=1), expr=[...],
                  preserve_partitioning=[...], filter=[...],
                  metrics=[output_rows=..., elapsed_compute=...,
                  output_bytes=..., row_replacements=...]
                    KNNVectorDistance: elapsed=..., metric=l2,
                    metrics=[output_rows=..., elapsed_compute=...,
                    output_bytes=..., output_batches=...]
                      LanceRead: elapsed=..., uri=..., projection=[vector],
                      num_fragments=..., range_before=None, range_after=None,
                      row_id=true, row_addr=false,
                      full_filter=--, refine_filter=--,
                      metrics=[output_rows=..., elapsed_compute=..., output_bytes=...,
                      fragments_scanned=..., ranges_scanned=1, rows_scanned=1,
                      bytes_read=..., iops=..., requests=..., task_wait_time=...]
        <BLANKLINE>

        Parameters
        ----------
        distributed_metrics : Literal["aggregate", "per_worker", "full"]
            Defaults to "aggregate".
            How distributed worker metrics are displayed for remote query plans.
            "aggregate" preserves the legacy summary, "per_worker" shows each
            worker separately, and "full" includes both.

        Returns
        -------
        plan : str
            The physical query execution plan with runtime metrics.
        """
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("analyze_plan()")
        return self._table._analyze_plan(
            self._execution_query_object(), distributed_metrics=distributed_metrics
        )

    def vector(self, vector: Union[VEC, Tuple]) -> Self:
        """Set the vector to search for.

        Parameters
        ----------
        vector: list, tuple, np.ndarray, pa.Array, or pa.ChunkedArray
            The vector to search for.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.
        """
        raise NotImplementedError

    def text(self, text: str | FullTextQuery) -> Self:
        """Set the text to search for.

        Parameters
        ----------
        text: str | FullTextQuery
            If a string, it is treated as a MatchQuery.
            If a FullTextQuery object, it is used directly.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.
        """
        raise NotImplementedError

    @abstractmethod
    def rerank(self, reranker: Reranker) -> Self:
        """Rerank the results using the specified reranker.

        Parameters
        ----------
        reranker: Reranker
            The reranker to use.

        Returns
        -------

        The LanceQueryBuilder object.
        """
        raise NotImplementedError

    def _plain_scan_to_pandas(
        self,
        blob_mode: BlobMode,
        flatten: Optional[Union[int, bool]] = None,
        *,
        _schema: Optional[pa.Schema] = None,
        **kwargs,
    ) -> Optional["pd.DataFrame"]:
        query = self._execution_query_object()
        if not _query_is_plain_scan(query):
            return None
        if _plain_scan_bypasses_querytable_pushdown(self._table):
            return None
        schema = self._table.schema if _schema is None else _schema
        blob_sources = (
            blob_projection_sources(
                schema,
                query.columns,
                include_legacy=self._can_fetch_plain_legacy_blobs(blob_mode),
            )
            if blob_mode == "bytes"
            else {}
        )

        # Remote and in-memory tables have no Lance dataset to scan.
        if not self._table._table._inner._is_native() or (
            get_uri_scheme(self._table._dataset_path) == "memory"
        ):
            return None
        # Bytes conversions use LanceDB's fetch path for both blob versions.
        # Descriptions for v2 do too; lazy handles still need the scanner.
        if not _query_needs_lance_scanner(self) and (
            (blob_mode == "bytes" and blob_sources)
            or (
                blob_mode == "descriptions"
                and blob_v2_projection_sources(schema, query.columns)
            )
        ):
            return None
        try:
            dataset = self._table.to_lance()
        except ImportError as err:
            raise _unsupported_blob_pandas_error(str(err)) from err
        if _has_scan_memory_bounds(
            query.io_buffer_size,
            query.batch_readahead,
            query.fragment_readahead,
            query.batch_size_bytes,
        ):
            # Validate RTE against the exact opened dataset snapshot so a
            # concurrent enable_rte cannot race past this guard.
            has_rte_spec = self._table._table._inner._has_rte_spec_sync(dataset.version)
            if query.use_rte is True and not has_rte_spec:
                raise ValueError(
                    "use_rte(True) was set but the table has no RTE write spec; "
                    "install one with enable_rte or leave use_rte unset"
                )
            if query.use_rte is True or (query.use_rte is None and has_rte_spec):
                raise NotImplementedError(_RTE_SCAN_MEMORY_ERROR)
        blob_auto_row_id = self._blob_auto_row_id_enabled(schema)
        if blob_mode == "bytes":
            reject_unfetchable_blob_columns(schema, query.columns, blob_sources)
        scanner = dataset.scanner(
            **_scanner_kwargs_for_query(
                query,
                "descriptions" if blob_sources else blob_mode,
                dataset,
                with_row_id=query.with_row_id or blob_auto_row_id or bool(blob_sources),
            )
        )
        return _finish_plain_scan_pandas(
            scanner,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            fetch_blobs=self._table.fetch_blobs,
            strip_auto_row_id=not self._user_requested_row_id(),
            flatten=flatten,
            **kwargs,
        )

    @abstractmethod
    def to_query_object(self) -> Query:
        """Return a serializable representation of the query

        Returns
        -------
        Query
            The serializable representation of the query
        """
        raise NotImplementedError

    def _execution_query_object(self) -> Query:
        """Return the Query used for internal execution."""
        return self.to_query_object()


class _RankedResultOrder:
    _ordered_results: bool = True

    def ordered_results(self, ordered: bool) -> Self:
        """Require vector or full-text results in rank order (the default).

        With False, the selected rows and their scores may arrive in any order.
        Explicit sort keys, pagination and rerankers still receive ranked input.

        Example: `table.search([1.0, 2.0]).limit(100).ordered_results(False)`.
        """
        self._ordered_results = ordered
        return self


class LanceVectorQueryBuilder(_RankedResultOrder, LanceQueryBuilder):
    """
    Examples
    --------
    >>> import lancedb
    >>> data = [{"vector": [1.1, 1.2], "b": 2},
    ...         {"vector": [0.5, 1.3], "b": 4},
    ...         {"vector": [0.4, 0.4], "b": 6},
    ...         {"vector": [0.4, 0.4], "b": 10}]
    >>> db = lancedb.connect("./.lancedb")
    >>> table = db.create_table("my_table", data=data)
    >>> (table.search([0.4, 0.4])
    ...       .distance_type("cosine")
    ...       .where("b < 10")
    ...       .select(["b", "vector"])
    ...       .limit(2)
    ...       .to_pandas())
       b      vector  _distance
    0  6  [0.4, 0.4]   0.000000
    1  2  [1.1, 1.2]   0.000944
    """

    def __init__(
        self,
        table: "Table",
        query: Union[
            np.ndarray, list, tuple, pa.Array, pa.ChunkedArray, "PIL.Image.Image"
        ],
        vector_column: str,
        str_query: Optional[str] = None,
        fast_search: bool = None,
        *,
        _normalized: bool = False,
    ):
        if not _normalized:
            _validate_query_vector(query)
            query = _snapshot_lazy_vector(query, _snapshot_top_level_external=True)
        super().__init__(table)
        self._query = query
        self._query_normalized = _normalized
        self._distance_type = None
        self._nprobes = None
        self._minimum_nprobes = None
        self._maximum_nprobes = None
        self._search_effort = None
        self._query_parallelism = None
        self._lower_bound = None
        self._upper_bound = None
        self._refine_factor = None
        self._vector_column = vector_column
        self._postfilter = None
        self._reranker = None
        self._str_query = str_query
        self._fast_search = fast_search
        self._force_local_namespace = False
        self._namespace_pinned_version: Optional[int] = None
        self._namespace_snapshot_capture: Optional[tuple] = None

    def metric(self, metric: Literal["l2", "cosine", "dot"]) -> LanceVectorQueryBuilder:
        """Set the distance metric to use.

        This is an alias for distance_type() and may be deprecated in the future.
        Please use distance_type() instead.

        Parameters
        ----------
        metric: "l2" or "cosine" or "dot"
            The distance metric to use.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        return self.distance_type(metric)

    def _force_local_namespace_execution(self) -> "LanceVectorQueryBuilder":
        """Mark this vector query to always execute locally (never namespace pushdown).

        This is an internal method used by LanceHybridQueryBuilder to ensure the
        vector leg and the FTS leg of a hybrid query share the same local embedded
        table snapshot when an explicit wand_factor is configured.

        Returns
        -------
        LanceVectorQueryBuilder
            self
        """
        self._force_local_namespace = True
        return self

    def distance_type(
        self, distance_type: Literal["l2", "cosine", "dot"]
    ) -> "LanceVectorQueryBuilder":
        """Set the distance metric to use.

        On an Embedded base-table search, Lance selects the first index
        configured for the requested metric. Ordinary queries can fall back to
        an exact scan. With ``fast_search`` and index use enabled, the query
        raises ``ValueError`` if some vector index covers current fragments on
        the column but the selected index is missing or has no coverage. If no
        vector index covers current fragments, fast search returns no rows.

        Omit the metric to select the first index candidate. Set
        ``fast_search(False)`` to allow an exact scan with a metric the column
        supports.

        Parameters
        ----------
        distance_type: "l2" or "cosine" or "dot"
            The distance metric to use.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.

        Raises
        ------
        TypeError
            If distance_type is not a string.
        """
        if not isinstance(distance_type, str):
            raise TypeError(
                f"distance_type must be a str, got {type(distance_type).__name__}"
            )
        self._distance_type = distance_type.lower()
        return self

    def nprobes(self, nprobes: int) -> LanceVectorQueryBuilder:
        """Set the number of probes to use.

        Higher values will yield better recall (more likely to find vectors if
        they exist) at the expense of latency.

        See discussion in [Querying an ANN Index](https://lancedb.com/docs/indexing/)
        for tuning advice.

        The value is retained as `nprobes` through client and server request
        construction. Lance sets both probe bounds to this value. Explicit minimum
        or maximum settings can override their respective bounds.

        Parameters
        ----------
        nprobes: int
            The number of probes to use. Must be greater than 0.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        if nprobes <= 0:
            raise ValueError("Invalid input, nprobes must be greater than 0")
        self._nprobes = nprobes
        return self

    def search_effort(self, search_effort: Optional[float]) -> LanceVectorQueryBuilder:
        """Set the initial IVF search effort to a finite value in [0, 1].

        Efforts 0.1 and 0.25 target empirical mean partition-routing recall of
        80% and 90% for L2, cosine and dot through k=100000. The probe budget
        adapts to the metric and k. Hamming and larger k remain uncalibrated;
        100000 is not an API limit. Remote queries also require server support.

        None (the default) uses Auto, internally 0.5. Zero starts at the caller
        minimum; one searches all partitions within the caller maximum. Later
        probing may continue when too few candidates are found. Any explicit
        effort, including 0.5, overrides nprobes in either call order. Explicit
        minimum and maximum bounds still apply. This is not a recall guarantee
        and does not change refinement or HNSW ef. RTE LSM queries do not
        yet support this option.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table("effort_vectors", [{"vector": [0.1, 0.2]}])
        >>> query = table.search([0.1, 0.2]).search_effort(0.75)
        """
        self._search_effort = search_effort
        return self

    def query_parallelism(self, parallelism: Optional[int]) -> LanceVectorQueryBuilder:
        """Set partition-search concurrency within each Embedded IVF index segment.

        None (the default) preserves Lance's default. 0 selects its automatic
        policy, which may choose sequential execution depending on the index.
        -1 uses the CPU pool size, 1 searches partitions sequentially, and
        values greater than 1 enable partition-parallel search, capped by the
        execution CPU budget. Values below -1 raise ``ValueError``.

        This controls how the selected IVF partitions are searched, not how
        many are probed. It does not set the thread count for a brute-force
        scan without an index. More concurrency may reduce latency but
        increase resource use. Separate index segments can run concurrently.

        LanceDB Enterprise, the shared batch IVF plan (used when searching
        several query vectors at once) and RTE vector search raise
        ``NotImplementedError`` for any explicit value, including 0. Leave the
        option unset, or pass None, to use their default scheduling.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table("parallel_vectors", [{"vector": [0.1, 0.2]}])
        >>> query = table.search([0.1, 0.2]).query_parallelism(4)
        """
        self._query_parallelism = _validate_query_parallelism(parallelism)
        return self

    def minimum_nprobes(self, minimum_nprobes: int) -> LanceVectorQueryBuilder:
        """Set the minimum number of probes to use.

        See `nprobes` for more details.

        These partitions will be searched on every vector query and will increase recall
        at the expense of latency.
        """
        self._minimum_nprobes = minimum_nprobes
        return self

    def maximum_nprobes(self, maximum_nprobes: int) -> LanceVectorQueryBuilder:
        """Set the maximum number of probes to use.

        See `nprobes` for more details.

        If this value is greater than `minimum_nprobes` then the excess partitions
        will be searched only if we have not found enough results.

        This can be useful when there is a narrow filter to allow these queries to
        spend more time searching and avoid potential false negatives.

        If this value is 0 then no limit will be applied and all partitions could be
        searched if needed to satisfy the limit.
        """
        self._maximum_nprobes = maximum_nprobes
        return self

    def distance_range(
        self, lower_bound: Optional[float] = None, upper_bound: Optional[float] = None
    ) -> LanceVectorQueryBuilder:
        """Set the distance range to use.

        Only rows with distances within range [lower_bound, upper_bound)
        will be returned.

        Parameters
        ----------
        lower_bound: Optional[float]
            The lower bound of the distance range.
        upper_bound: Optional[float]
            The upper bound of the distance range.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        self._lower_bound = lower_bound
        self._upper_bound = upper_bound
        return self

    def ef(self, ef: int) -> LanceVectorQueryBuilder:
        """Set the number of candidates to consider during search.

        Higher values will yield better recall (more likely to find vectors if
        they exist) at the expense of latency.

        This only applies to the HNSW-related index.
        The default value is 1.5 * limit.

        Parameters
        ----------
        ef: int
            The number of candidates to consider during search.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        self._ef = ef
        return self

    def approx_mode(
        self, approx_mode: Literal["fast", "normal", "accurate"]
    ) -> LanceVectorQueryBuilder:
        """Set the speed / accuracy tradeoff to use for approximate search.

        This currently affects RQ-quantized indexes, such as IVF_RQ, and
        prefiltered search on HNSW indexes, where "fast" enables the ACORN
        traversal. Other index types ignore this setting.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table("approx_vectors", [{"vector": [0.1, 0.2]}])
        >>> query = table.search([0.1, 0.2]).approx_mode("fast")

        Parameters
        ----------
        approx_mode: "fast" or "normal" or "accurate"
            The tradeoff to use. By default "normal" is used.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        self._approx_mode = approx_mode
        return self

    def refine_factor(self, refine_factor: int) -> LanceVectorQueryBuilder:
        """Set the refine factor to use, increasing the number of vectors sampled.

        As an example, a refine factor of 2 will sample 2x as many vectors as
        requested, re-ranks them, and returns the top half most relevant results.

        See discussion in [Querying an ANN Index](https://lancedb.com/docs/indexing/)
        for tuning advice.

        Parameters
        ----------
        refine_factor: int
            The refine factor to use.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        self._refine_factor = refine_factor
        return self

    def output_schema(self) -> pa.Schema:
        """
        Return the output schema for the query

        This does not execute the query.
        """
        self._ensure_scan_memory_bounds_supported()
        return self._table._output_schema(self._execution_query_object())

    def to_arrow(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.Table:
        """
        Execute the query and return the results as an
        [Apache Arrow Table](https://arrow.apache.org/docs/python/generated/pyarrow.Table.html#pyarrow.Table).

        In addition to the selected columns, LanceDB also returns a vector
        and also the "_distance" column which is the distance between the query
        vector and the returned vectors.

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
        blob_mode: str, default "lazy"
            ``"lazy"`` returns blob v2 descriptors that carry the row id
            ``fetch_blobs`` reads. ``"descriptions"`` returns them without it.
            ``"bytes"`` returns payload bytes for supported row-addressable blob
            columns and raises for blobs inside lists.
        """
        self._reject_paginated_terminal()
        return self._on_read_snapshot()._to_arrow_with_schema(
            timeout=timeout, blob_mode=blob_mode
        )

    def _to_arrow_with_schema(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        self._reject_paginated_terminal()
        blob_sources, schema = self._prepare_blob_execution(blob_mode, schema=schema)
        if blob_mode != "lazy" and (schema is None or schema_has_blob_field(schema)):
            # Materialize in lazy mode so reranking runs once over the full
            # result before the requested aggregate blob conversion.
            return self._finalize_blob_query_table(
                self._to_batches_prepared(
                    batch_size=None,
                    timeout=timeout,
                    blob_mode="lazy",
                    blob_sources=blob_sources,
                    schema=schema,
                ).read_all(),
                blob_mode=blob_mode,
                blob_sources=blob_sources,
                schema=schema,
            )

        self._ensure_fragment_constraints_supported("to_arrow()")
        query = self._query_for_scan(blob_sources, schema)
        page, per_query = self._prepare_rerank_scan(query, schema)
        results = self._execute_arrow_prepared(query, timeout=timeout)
        if self._reranker is not None:
            results, page = _page_before_rerank(results, page, per_query)
            source = results
            results = self._reranker.rerank_vector(self._str_query, results)
            check_reranker_result(results, "rerank_vector")
            results = _merge_query_snapshot(results, source)
            results = _reranked_page(results, page)
        return self._finalize_blob_query_table(
            results,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            schema=schema,
        )

    def _can_fetch_plain_legacy_blobs(self, blob_mode: BlobMode) -> bool:
        return False

    def _plain_scan_to_pandas(
        self,
        blob_mode: BlobMode,
        flatten: Optional[Union[int, bool]] = None,
        *,
        _schema: Optional[pa.Schema] = None,
        **kwargs,
    ) -> Optional["pd.DataFrame"]:
        return None

    def _query_for_scan(
        self,
        blob_sources: Optional[dict[str, str]] = None,
        schema: Optional[pa.Schema] = None,
    ) -> Query:
        query = super()._query_for_scan(blob_sources, schema)
        if _uses_single_list_rrf(self._reranker):
            dimension = _multivector_batch_dim(query.vector)
            if dimension is not None:
                if schema is None:
                    schema = self._table.schema
                _check_rrf_multivector_column(schema, query.vector_column, dimension)
        return query

    def _prepare_rerank_scan(
        self, query: Query, schema: Optional[pa.Schema]
    ) -> tuple[Optional[slice], bool]:
        """Widen ``query`` to the rerank candidates, and return the page to keep.

        Also return whether the searches are independent. Each Enterprise
        request for them asks only for its search's page. Embedded batches
        fetch ``limit + offset`` rows of each search with no offset instead, so
        the searches can share one scan.
        """
        per_query = self._pages_per_query(query, schema)
        if per_query and _is_remote_query_table(self._table):
            return None, per_query
        page = _prepare_single_search_rerank_candidates(query, self._reranker)
        return page, per_query

    def _pages_per_query(self, query: Query, schema: Optional[pa.Schema]) -> bool:
        """Whether ``query`` runs independent searches, each with its own page."""
        if self._reranker is None:
            return False
        if _single_search_rerank_page(query.limit, query.offset) is None:
            return False
        dimension = _multivector_batch_dim(query.vector)
        if dimension is None:
            return False
        if schema is None:
            schema = self._table.schema
        return not _is_multivector_column(schema, query.vector_column, dimension)

    def _uses_builtin_to_query_object(self) -> bool:
        return (
            "to_query_object" not in self.__dict__
            and type(self).to_query_object is _BUILTIN_VECTOR_TO_QUERY_OBJECT
        )

    def _build_query(self, vector: Any) -> Query:
        query = Query(
            vector=vector,
            filter=self._where,
            postfilter=self._postfilter,
            limit=self._limit,
            distance_type=self._distance_type,
            columns=self._columns,
            nprobes=self._nprobes,
            minimum_nprobes=self._minimum_nprobes,
            maximum_nprobes=self._maximum_nprobes,
            search_effort=self._search_effort,
            query_parallelism=self._query_parallelism,
            lower_bound=self._lower_bound,
            upper_bound=self._upper_bound,
            refine_factor=self._refine_factor,
            vector_column=self._vector_column,
            with_row_id=self._with_row_id,
            with_row_address=self._with_row_address,
            fragments=self._fragments,
            fragment_ids=self._fragment_ids,
            use_rte=self._use_rte,
            use_scalar_index=self._use_scalar_index,
            offset=self._offset,
            fast_search=self._fast_search,
            ordered=False
            if not self._ordered_results and self._reranker is None
            else None,
            ef=self._ef,
            approx_mode=self._approx_mode,
            bypass_vector_index=self._bypass_vector_index,
            order_by=self._order_by,
            io_buffer_size=self._io_buffer_size,
            batch_readahead=self._batch_readahead,
            fragment_readahead=self._fragment_readahead,
            batch_size_bytes=self._batch_size_bytes,
        )
        # Preserve the local-execution requirement when converting to a Query.
        if self._force_local_namespace:
            query._force_local_namespace = True
        if self._namespace_pinned_version is not None:
            query._namespace_pinned_version = self._namespace_pinned_version
        if self._namespace_snapshot_capture is not None:
            query._namespace_snapshot_capture = self._namespace_snapshot_capture
        return self._attach_pagination(query)

    def to_query_object(self) -> Query:
        """
        Build a Query object

        This can be used to serialize a query
        """
        return self._build_query(_query_vector_to_pylist(self._query))

    def _execution_query_object(self) -> Query:
        if not self._uses_builtin_to_query_object():
            return self.to_query_object()
        vector = (
            self._query
            if self._query_normalized
            else _query_vector_to_arrow(self._query, reject_empty=True)
        )
        return self._build_query(vector)

    def _to_batches_prepared(
        self,
        *,
        batch_size: Optional[int],
        timeout: Optional[timedelta],
        blob_mode: BlobMode,
        blob_sources: dict[str, str],
        schema: Optional[pa.Schema],
    ) -> pa.RecordBatchReader:
        query = self._query_for_scan(blob_sources, schema)
        page, per_query = self._prepare_rerank_scan(query, schema)
        result_set = self._execute_query_prepared(
            query, batch_size=batch_size, timeout=timeout
        )
        if self._reranker is not None:
            rs_table = result_set.read_all()
            rs_table, page = _page_before_rerank(rs_table, page, per_query)
            result_set = self._reranker.rerank_vector(self._str_query, rs_table)
            check_reranker_result(result_set, "rerank_vector")
            result_set = _merge_query_snapshot(result_set, rs_table)
            result_set = _reranked_page(result_set, page)
            result_set = result_set.to_reader(max_chunksize=batch_size or None)

        return self._batches_in_mode(result_set, blob_mode, blob_sources, schema)

    def to_batches(
        self,
        /,
        batch_size: Optional[int] = None,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.RecordBatchReader:
        """
        Execute the query and return the result as a RecordBatchReader object.

        Parameters
        ----------
        batch_size: int
            The maximum number of selected records in a RecordBatch object.
        timeout: timedelta, default None
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
            The timeout also covers reading the batches, so consuming them
            slowly can exceed it.
        blob_mode: str, default "lazy"
            Controls blob conversion as described in
            :meth:`LanceQueryBuilder.to_batches`.

        Returns
        -------
        pa.RecordBatchReader
        """
        batch_size = _normalize_ranked_batch_size(batch_size)
        self._reject_paginated_terminal()
        builder, blob_sources, schema = self._prepare_batch_execution(blob_mode)
        return builder._to_batches_prepared(
            batch_size=batch_size,
            timeout=timeout,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            schema=schema,
        )

    def where(
        self, where: Union[str, Expr], prefilter: bool = None
    ) -> LanceVectorQueryBuilder:
        """Set the where clause.

        Parameters
        ----------
        where: str or :class:`~lancedb.expr.Expr`
            The filter condition.  Can be a SQL string or a type-safe
            :class:`~lancedb.expr.Expr` built with :func:`~lancedb.expr.col`
            and :func:`~lancedb.expr.lit`.
        prefilter: bool, default True
            If True, apply the filter before vector search, otherwise the
            filter is applied on the result of vector search.

        Returns
        -------
        LanceQueryBuilder
            The LanceQueryBuilder object.

        Notes
        -----
        Calling this multiple times combines the filters with a logical AND
        rather than replacing the previous filter.
        """
        self._where = _combine_where(self._where, where)
        if prefilter is not None:
            self._postfilter = not prefilter
        return self

    def rerank(
        self, reranker: Reranker, query_string: Optional[str] = None
    ) -> LanceVectorQueryBuilder:
        """Rerank the results using the specified reranker.

        With an offset, the search fetches ``limit + offset`` candidates
        (``limit`` defaults to 10), the reranker scores all of them, and the
        first ``offset`` reranked rows are skipped, so ``limit(k).offset(n)``
        returns rows ``n`` to ``n + k`` of the reranked ``limit(k + n)``. A
        reranker that is billed or rate-limited per document therefore scores
        ``limit + offset`` documents for each page: keep ``limit + offset``
        within that budget, or limit how far callers can page. When several
        query vectors run as independent searches, each search skips its first
        ``offset`` rows before reranking, and the reranker scores ``limit``
        rows of each.

        Parameters
        ----------
        reranker: Reranker
            The reranker to use.

        query_string: Optional[str]
            The query to use for reranking. This needs to be specified explicitly here
            as the query used for vector search may already be vectorized and the
            reranker requires a string query.
            This is only required if the query used for vector search is not a string.
            Note: This doesn't yet support the case where the query is multimodal or a
            list of vectors.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        if self._str_query is None and query_string is None:
            raise ValueError(
                """
                The query used for vector search is not a string.
                In this case, the reranker query needs to be specified explicitly.
                """
            )
        if query_string is not None and not isinstance(query_string, str):
            raise ValueError("Reranking currently only supports string queries")
        self._reranker = reranker
        self._str_query = query_string if query_string is not None else self._str_query
        return self

    def bypass_vector_index(self) -> LanceVectorQueryBuilder:
        """
        Skip the vector index.

        On an Embedded base-table search, disable ``fast_search`` to scan
        eligible vectors exhaustively. With fast search enabled, bypassing
        the index returns no rows. An exact scan can provide ground truth
        for measuring index recall.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceVectorQueryBuilder object.
        """
        self._bypass_vector_index = True
        return self

    def fast_search(self, enabled: bool = True) -> LanceVectorQueryBuilder:
        """
        Control whether this query skips unindexed data.

        Skipping unindexed data (``True``) can improve search performance, but
        results will not include rows that have not been indexed yet. Pass
        ``False`` to include unindexed rows when an Enterprise deployment
        enables fast search by default.

        Parameters
        ----------
        enabled : bool, default True
            ``True`` searches only indexed data. ``False`` includes unindexed
            rows.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceVectorQueryBuilder object.
        """
        self._fast_search = enabled
        return self


class LanceFtsQueryBuilder(_RankedResultOrder, LanceQueryBuilder):
    """A builder for full text search for LanceDB."""

    def __init__(
        self,
        table: "Table",
        query: str | FullTextQuery,
        ordering_field_name: Optional[str] = None,
        fts_columns: Optional[Union[str, List[str]]] = None,
        fast_search: bool = None,
    ):
        super().__init__(table)
        self._query = query
        self._explicit_zero_limit = False
        self._phrase_query = False
        self._operator: Optional[FullTextOperator] = None
        # Deprecated compatibility parameter. Native FTS ordering is now
        # configured through order_by(); LanceQueryBuilder.create emits the warning.
        _ = ordering_field_name
        self._reranker = None
        self._fast_search = fast_search
        if isinstance(fts_columns, str):
            fts_columns = [fts_columns]
        self._fts_columns = fts_columns
        self._wand_factor = None
        self._force_local_namespace = False
        self._namespace_pinned_version: Optional[int] = None
        self._namespace_snapshot_capture: Optional[tuple] = None

    def _force_local_namespace_execution(self) -> "LanceFtsQueryBuilder":
        """Mark this FTS query to always execute locally (never namespace pushdown).

        This is an internal method used by LanceHybridQueryBuilder to keep the
        vector and FTS legs on the same local Embedded table snapshot when a
        vector-side option prevents namespace pushdown.

        Returns
        -------
        LanceFtsQueryBuilder
            self
        """
        self._force_local_namespace = True
        return self

    def limit(self, limit: int | None) -> Self:
        # Legacy FTS terminals normalize zero to an unspecified limit. Preserve
        # the explicit empty page for to_result(), where it still has a count.
        if limit is not None:
            limit = _normalize_sync_query_window(limit, "limit")
        self._explicit_zero_limit = limit == 0
        return super().limit(limit)

    def wand_factor(self, wand_factor: Optional[float]) -> LanceFtsQueryBuilder:
        """Set the WAND factor for full text search.

        Parameters
        ----------
        wand_factor: Optional[float]
            The WAND factor to use, or ``None`` to restore the default.

            .. note::
                Only ``None`` and ``1.0`` are currently accepted. Non-default
                values raise ``ValueError`` pending engine support.

        Returns
        -------
        LanceFtsQueryBuilder
            The LanceFtsQueryBuilder object.
        """
        self._wand_factor = _validate_wand_factor(wand_factor)
        return self

    def operator(
        self, operator: Optional[Union[FullTextOperator, Literal["AND", "OR"]]]
    ) -> LanceFtsQueryBuilder:
        """Combine terms in a string query with ``"AND"`` or ``"OR"``.

        The default is OR. AND requires every term to match. For example,
        ``table.search("gripper closed", query_type="fts").operator("AND")``.
        Structured queries specify their own operators. Quoted strings and
        ``phrase_query()`` retain their phrase semantics.
        """
        if operator is not None and not isinstance(self._query, str):
            raise ValueError("operator requires a string full-text query")
        self._operator = FullTextOperator(operator) if operator is not None else None
        return self

    def count_rows(self) -> int:
        """Count all full-text matches satisfying the query's filter.

        Ignores limit, offset, pagination, selection, ordering, and reranking.
        ``fast_search`` still restricts the count to indexed data. This streams
        matching scores without loading document columns and may scan every match.

        For example, ``table.search("gripper closed", query_type="fts",``
        ``operator="AND").where("active = true").count_rows()``.
        """
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("count_rows()")
        self._table._ensure_no_legacy_fts_index()
        query = self._table._table._sync_query_to_async(self.to_query_object())
        assert isinstance(query, AsyncFTSQuery)
        return LOOP.run(query.count_rows())

    def phrase_query(self, phrase_query: bool = True) -> LanceFtsQueryBuilder:
        """Set whether to use phrase query.

        Parameters
        ----------
        phrase_query: bool, default True
            If True, then an unquoted string query will be wrapped in quotes.

        Returns
        -------
        LanceFtsQueryBuilder
            The LanceFtsQueryBuilder object.
        """
        self._phrase_query = phrase_query
        return self

    def _query_with_phrase_semantics(self) -> str | FullTextQuery:
        query = self._query
        if not self._phrase_query:
            return query
        if isinstance(query, str):
            phrase = query[1:-1] if _is_single_quoted_phrase(query) else query
            return PhraseQuery(phrase)
        if isinstance(query, PhraseQuery):
            return query
        raise TypeError(
            "phrase_query() requires a string or PhraseQuery, "
            f"got {type(query).__name__}"
        )

    def fast_search(self, enabled: bool = True) -> LanceFtsQueryBuilder:
        """
        Control whether this query skips unindexed data.

        Skipping unindexed data (``True``) can improve search performance, but
        results will not include rows that have not been indexed yet. Pass
        ``False`` to include unindexed rows when an Enterprise deployment
        enables fast search by default.

        Parameters
        ----------
        enabled : bool, default True
            ``True`` searches only indexed data. ``False`` includes unindexed
            rows.

        Returns
        -------
        LanceFtsQueryBuilder
            The LanceFtsQueryBuilder object.
        """
        self._fast_search = enabled
        return self

    def to_query_object(self) -> Query:
        resolved_fts_query = self._query_with_phrase_semantics()
        query = Query(
            columns=self._columns,
            filter=self._where,
            limit=self._limit,
            postfilter=self._postfilter,
            with_row_id=self._with_row_id,
            with_row_address=self._with_row_address,
            fragments=self._fragments,
            fragment_ids=self._fragment_ids,
            use_rte=self._use_rte,
            use_scalar_index=self._use_scalar_index,
            full_text_query=FullTextSearchQuery(
                query=resolved_fts_query,
                columns=self._fts_columns,
                wand_factor=self._wand_factor,
                operator=(
                    None
                    if isinstance(resolved_fts_query, PhraseQuery)
                    else self._operator
                ),
            ),
            offset=self._offset,
            fast_search=self._fast_search,
            ordered=False
            if not self._ordered_results and self._reranker is None
            else None,
            order_by=self._order_by,
            io_buffer_size=self._io_buffer_size,
            batch_readahead=self._batch_readahead,
            fragment_readahead=self._fragment_readahead,
            batch_size_bytes=self._batch_size_bytes,
        )
        if self._force_local_namespace:
            query._force_local_namespace = True
        if self._namespace_pinned_version is not None:
            query._namespace_pinned_version = self._namespace_pinned_version
        if self._namespace_snapshot_capture is not None:
            query._namespace_snapshot_capture = self._namespace_snapshot_capture
        return self._attach_pagination(query)

    def output_schema(self) -> pa.Schema:
        """
        Return the output schema for the query

        This does not execute the query.
        """
        self._ensure_scan_memory_bounds_supported()
        return self._table._output_schema(self.to_query_object())

    def to_arrow(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.Table:
        self._reject_paginated_terminal()
        return self._on_read_snapshot()._to_arrow_with_schema(
            timeout=timeout, blob_mode=blob_mode
        )

    def _to_arrow_with_schema(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        self._reject_paginated_terminal()
        blob_sources, schema = self._prepare_blob_execution(blob_mode, schema=schema)
        self._table._ensure_no_legacy_fts_index()

        self._ensure_fragment_constraints_supported("to_arrow()")
        results = self._collect_fts_results(
            timeout=timeout,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            schema=schema,
        )
        return self._finalize_blob_query_table(
            results,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            schema=schema,
        )

    def _collect_fts_results(
        self,
        *,
        timeout: Optional[timedelta],
        blob_mode: BlobMode,
        blob_sources: dict[str, str],
        schema: Optional[pa.Schema],
    ) -> pa.Table:
        query = self._query_for_scan(blob_sources, schema)
        page = _prepare_single_search_rerank_candidates(query, self._reranker)
        if blob_mode == "lazy" or (
            schema is not None and not schema_has_blob_field(schema)
        ):
            results = self._execute_arrow_prepared(query, timeout=timeout)
        else:
            results = self._execute_query_prepared(query, timeout=timeout).read_all()
        if self._reranker is not None:
            source = results
            results = self._reranker.rerank_fts(_fts_query_text(self._query), results)
            check_reranker_result(results, "rerank_fts")
            results = _merge_query_snapshot(results, source)
            results = _reranked_page(results, page)
        return results

    def to_batches(
        self,
        /,
        batch_size: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
    ) -> pa.RecordBatchReader:
        """Return full-text search results as an Arrow RecordBatchReader.

        Plain FTS reads from the query stream. With a reranker, LanceDB ranks
        all candidates before returning the reader. Blob payloads in
        ``"bytes"`` mode are fetched as each batch is read.

        See [LanceQueryBuilder.to_batches][lancedb.query.LanceQueryBuilder.to_batches]
        for batch sizing, query timeouts, and blob modes.
        """
        batch_size = _normalize_ranked_batch_size(batch_size)
        self._reject_paginated_terminal()
        builder, sources, schema = self._prepare_batch_execution(blob_mode)
        builder._table._ensure_no_legacy_fts_index()
        builder._ensure_fragment_constraints_supported("to_batches()")
        if builder._reranker is not None:
            results = builder._collect_fts_results(
                timeout=timeout,
                blob_mode=blob_mode,
                blob_sources=sources,
                schema=schema,
            )
            reader = results.to_reader(max_chunksize=batch_size or None)
        else:
            query = builder._query_for_scan(sources, schema)
            reader = builder._execute_query_prepared(
                query, batch_size=batch_size, timeout=timeout
            )
        return builder._batches_in_mode(reader, blob_mode, sources, schema)

    def rerank(self, reranker: Reranker) -> LanceFtsQueryBuilder:
        """Rerank the results using the specified reranker.

        With an offset, the search fetches ``limit + offset`` candidates
        (``limit`` defaults to 10), the reranker scores all of them, and the
        first ``offset`` reranked rows are skipped, so ``limit(k).offset(n)``
        returns rows ``n`` to ``n + k`` of the reranked ``limit(k + n)``. A
        reranker that is billed or rate-limited per document therefore scores
        ``limit + offset`` documents for each page: keep ``limit + offset``
        within that budget, or limit how far callers can page.

        Parameters
        ----------
        reranker: Reranker
            The reranker to use.

        Returns
        -------
        LanceFtsQueryBuilder
            The LanceQueryBuilder object.
        """
        self._reranker = reranker
        return self


class LanceEmptyQueryBuilder(LanceQueryBuilder):
    _fast_search: Optional[bool] = None

    def fast_search(self, enabled: bool = True) -> Self:
        """
        Control whether this query skips unindexed data.

        Skipping unindexed data (``True``) can improve search performance, but
        results will not include rows that have not been indexed yet. Pass
        ``False`` to include unindexed rows when an Enterprise deployment
        enables fast search by default.

        Parameters
        ----------
        enabled : bool, default True
            ``True`` searches only indexed data. ``False`` includes unindexed
            rows.

        Returns
        -------
        LanceEmptyQueryBuilder
            The LanceEmptyQueryBuilder object.
        """
        self._fast_search = enabled
        return self

    def limit(self, limit: Union[int, None]) -> Self:
        """Set the maximum rows for a plain scan. Zero returns no rows.

        Pass ``None`` to scan without a limit.
        """
        if limit is not None:
            limit = _normalize_sync_query_window(limit, "limit")
        if limit == 0:
            self._limit = 0
            self._explicit_limit = True
            return self
        return super().limit(limit)

    def to_arrow(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.Table:
        self._reject_paginated_terminal()
        return self._on_read_snapshot()._to_arrow_with_schema(
            timeout=timeout, blob_mode=blob_mode
        )

    def _to_arrow_with_schema(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        self._reject_paginated_terminal()
        blob_sources, schema = self._prepare_blob_execution(blob_mode, schema=schema)
        if blob_mode == "bytes" and blob_sources:
            return self._to_batches_prepared(
                batch_size=None,
                timeout=timeout,
                blob_mode="bytes",
                blob_sources=blob_sources,
                schema=schema,
            ).read_all()
        if blob_mode != "lazy" and (schema is None or schema_has_blob_field(schema)):
            return self._finalize_blob_query_table(
                self._to_batches_prepared(
                    batch_size=None,
                    timeout=timeout,
                    blob_mode="lazy",
                    blob_sources=blob_sources,
                    schema=schema,
                ).read_all(),
                blob_mode=blob_mode,
                blob_sources=blob_sources,
                schema=schema,
            )

        self._ensure_fragment_constraints_supported("to_arrow()")
        return self._finalize_blob_query_table(
            self._execute_arrow_prepared(
                self._query_for_scan(blob_sources, schema), timeout=timeout
            ),
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            schema=schema,
        )

    def scan_in_order(self, ordered: bool = True) -> Self:
        """Control whether an ordinary scan must preserve storage order.

        Parameters
        ----------
        ordered: bool, default True
            ``True`` requires manifest order: fragments in manifest order, then
            rows in fragment order. ``False`` allows the backend to scan
            unordered. Leave the method uncalled to preserve the backend
            default.

        Notes
        -----
        An unfiltered plain base-only scan of an Embedded table, pinned to one
        dataset version, returns manifest order by default. RTE tables scan the
        LSM by default and do not provide this guarantee unless
        ``use_rte(False)`` selects the base table. Explicit ``True`` also
        disables scalar-index filter planning, because legacy scalar-index plans
        can return a different sequence; default filtered scans can still use
        those plans and may not preserve manifest order. Filters still apply,
        but the scan can read more data. ``with_fragments()`` is not supported
        with ``True`` because fragment objects cannot be validated against the
        pinned dataset version; use ``fragment_ids()`` instead, which resolves
        ids from the manifest and remains ordered. Compaction, updates, or
        opening a newer version can change that order, so pin the table version
        when positions must remain stable across executions. An explicit
        ``order_by()`` replaces manifest order with a global sort, and vector,
        full-text, hybrid, or reranked queries return ranked results; combining
        those with ``scan_in_order(True)`` raises ``ValueError``. Enterprise
        tables and RTE/LSM reads raise ``NotImplementedError`` because they
        cannot uphold the order; set ``use_rte(False)`` to read the RTE base
        table in storage order. When ``QueryTable`` pushdown is enabled, the
        backend default may not preserve order; requesting ``True`` executes
        against Embedded storage instead, because the namespace request has no
        order field.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table("scan_in_order", [{"id": 1}])
        >>> query = table.search().scan_in_order(True).select(["id"])
        >>> query.to_arrow()["id"].to_pylist()
        [1]
        """
        self._scan_in_order = ordered
        return self

    def to_query_object(self) -> Query:
        return self._attach_pagination(
            Query(
                columns=self._columns,
                filter=self._where,
                limit=self._limit,
                postfilter=True if self._postfilter else None,
                with_row_id=self._with_row_id,
                with_row_address=self._with_row_address,
                fragments=self._fragments,
                fragment_ids=self._fragment_ids,
                use_rte=self._use_rte,
                use_scalar_index=self._use_scalar_index,
                offset=self._offset,
                order_by=self._order_by,
                scan_in_order=self._scan_in_order,
                fast_search=self._fast_search,
                io_buffer_size=self._io_buffer_size,
                batch_readahead=self._batch_readahead,
                fragment_readahead=self._fragment_readahead,
                batch_size_bytes=self._batch_size_bytes,
            )
        )

    def output_schema(self) -> pa.Schema:
        self._ensure_scan_memory_bounds_supported()
        query = self.to_query_object()
        return self._table._output_schema(query)

    def to_batches(
        self,
        /,
        batch_size: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
    ) -> pa.RecordBatchReader:
        self._reject_paginated_terminal()
        builder, blob_sources, schema = self._prepare_batch_execution(blob_mode)
        return builder._to_batches_prepared(
            batch_size=batch_size,
            timeout=timeout,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            schema=schema,
        )

    def rerank(self, reranker: Reranker) -> LanceEmptyQueryBuilder:
        """Rerank the results using the specified reranker.

        Parameters
        ----------
        reranker: Reranker
            The reranker to use.

        Returns
        -------
        LanceEmptyQueryBuilder
            The LanceQueryBuilder object.
        """
        raise NotImplementedError("Reranking is not yet supported.")


def _partition_by_query_index(vector_results: pa.Table) -> dict[Any, pa.Table]:
    """Partition batched vector results by ``query_index`` in a single pass.

    Drops ``query_index`` once, omits null ``query_index`` rows, and uses
    zero-copy slices when each key occupies a single contiguous run.
    Non-contiguous runs are stably grouped to preserve intra-query row order.
    """
    if vector_results.num_rows == 0:
        return {}

    query_indices = vector_results.column("query_index").combine_chunks()
    if query_indices.null_count == len(query_indices):
        return {}

    base = vector_results.drop(["query_index"])
    if query_indices.null_count > 0:
        valid_mask = pc.is_valid(query_indices)
        query_indices = pc.filter(query_indices, valid_mask)
        base = base.filter(valid_mask)

    if pa.types.is_integer(query_indices.type):
        arr = query_indices.to_numpy(zero_copy_only=False)
        n = len(arr)
        if n == 1:
            return {arr[0].item(): base}

        change_points = np.flatnonzero(arr[1:] != arr[:-1]) + 1
        starts = np.concatenate(([0], change_points))
        ends = np.concatenate((change_points, [n]))
        run_keys = arr[starts]
        if len(np.unique(run_keys)) == len(run_keys):
            return {
                key.item(): base.slice(int(start), int(end - start))
                for key, start, end in zip(run_keys, starts, ends)
            }

        order = np.argsort(arr, kind="stable")
        sorted_keys = arr[order]
        group_changes = np.flatnonzero(sorted_keys[1:] != sorted_keys[:-1]) + 1
        group_starts = np.concatenate(([0], group_changes))
        group_ends = np.concatenate((group_changes, [n]))
        reordered = base.take(pa.array(order))
        return {
            sorted_keys[start].item(): reordered.slice(int(start), int(end - start))
            for start, end in zip(group_starts, group_ends)
        }

    # Fallback for non-integer query_index Arrow types.
    buckets: dict[Any, list[int]] = {}
    for row_idx, key in enumerate(query_indices.to_pylist()):
        buckets.setdefault(key, []).append(row_idx)
    return {key: base.take(positions) for key, positions in buckets.items()}


def _prepare_fts_results(
    fts_results: pa.Table, norm: str
) -> tuple[pa.Table, Optional[pa.ChunkedArray], Optional[pa.ChunkedArray]]:
    """Capture original FTS scores and row IDs, then rank and normalize once."""
    if fts_results.num_rows == 0:
        return fts_results, None, None

    # In fts higher scores represent relevance. Not inverting them here as
    # rerankers might need to preserve this score to support `return_score="all"`.
    score_i = fts_results.column_names.index("_score")
    original_scores = fts_results.column(score_i)
    original_score_row_ids = fts_results.column("_rowid")
    if norm == "rank":
        fts_results = LanceHybridQueryBuilder._rank(fts_results, "_score")
    fts_results = fts_results.set_column(
        score_i,
        fts_results.field(score_i),
        LanceHybridQueryBuilder._normalize_scores(
            fts_results.column(score_i), tie_value=1.0
        ),
    )
    return fts_results, original_scores, original_score_row_ids


def _empty_hybrid_results(
    fts_results: pa.Table,
    vector_results: pa.Table,
    reranker,
    with_row_ids: bool,
) -> pa.Table:
    # Build a minimal empty table with the _relevance_score column.
    vector_results, fts_results = Reranker._clear_opposite_scores(
        vector_results, fts_results
    )
    combined_schema = pa.unify_schemas(
        [vector_results.schema, fts_results.schema],
    )
    empty = combined_schema.empty_table()
    empty = Reranker._set_relevance_scores(empty, pa.array([], type=pa.float32()))
    if not with_row_ids and "_rowid" in empty.column_names:
        empty = empty.drop(["_rowid"])
    # Match the columns a non-empty result has for this reranker. Call the
    # base method so an override that assumes rows never sees the empty
    # table (#3030).
    return Reranker._keep_relevance_score(reranker, empty)


class LanceHybridQueryBuilder(LanceQueryBuilder):
    """
    A query builder that performs hybrid vector and full text search.
    Results are combined and reranked based on the specified reranker.
    By default, the results are reranked using the RRFReranker, which
    uses reciprocal rank fusion score for reranking.

    To make the vector and fts results comparable, the scores are normalized.
    Instead of normalizing scores, the `normalize` parameter can be set to "rank"
    in the `rerank` method to convert the scores to ranks and then normalize them.

    With several query vectors for a column that holds one vector per row, each
    query vector runs as its own hybrid search. The reranker is called once per
    query vector, with that vector's results and the full-text results, and each
    result row has a `query_index` naming its query vector. A query vector that
    finds no vector matches still gets the full-text matches. As in a batched
    vector search, `limit` and `offset` apply to each query vector, so the
    result has up to `limit` rows per query vector.

    On a namespace connection with ``"QueryTable"`` pushdown, both legs
    read one pinned snapshot: the version the table handle currently
    resolves to (its cached branch version, after any read-consistency
    refresh), or the checked-out version on a pinned handle. Both
    namespace requests carry that version, so a commit landing between
    the two leg reads cannot mix generations in one result, and
    commits after the pin do not affect the query. To read a fresher
    snapshot, refresh the handle before querying: ``checkout_latest()``
    moves it to the branch's latest version, ``checkout(version)``
    pins an explicit version, and reopening the table resolves the
    latest version again.
    """

    def __init__(
        self,
        table: "Table",
        query: Optional[Union[str, FullTextQuery]] = None,
        vector_column: Optional[str] = None,
        fts_columns: Optional[Union[str, List[str]]] = None,
        fast_search: bool = None,
    ):
        super().__init__(table)
        self._query = query
        self._vector_column = vector_column
        self._fts_columns = fts_columns
        self._fast_search = fast_search
        self._norm = None
        self._reranker = None
        self._nprobes = None
        self._minimum_nprobes = None
        self._maximum_nprobes = None
        self._search_effort = None
        self._query_parallelism = None
        self._refine_factor = None
        self._distance_type = None
        self._phrase_query = None
        self._wand_factor = None
        self._lower_bound = None
        self._upper_bound = None
        # WAL-PK-FUSION: delete.
        # Set by `_create_query_builders` when the legs are fused on the key.
        self._pk_fusion: Optional[_wal_hybrid.PkFusion] = None
        # Execution-scoped cache active only during `_execute_hybrid_page`.
        self._hybrid_exec_cache: Optional[dict[str, Any]] = None

    def order_by(self, ordering: _OrderingInput = None) -> Self:
        """
        Set the ordering for the results.

        Hybrid results are fused and reranked, so ordering the two search legs
        does not define the final result order. Order the returned rows after
        reranking instead.

        Parameters
        ----------
        ordering: Optional[Union[str, tuple, ColumnOrdering, dict, list]]
            Must be ``None`` or an empty list. Any non-empty ordering raises
            ``NotImplementedError``.
        """
        normalized = _normalize_ordering(ordering)
        if normalized:
            raise NotImplementedError(
                "order_by is not supported for hybrid queries; "
                "sort the returned results after reranking instead."
            )
        self._order_by = None
        return self

    def _validate_query(self, query, vector=None, text=None):
        if query is not None and (vector is not None or text is not None):
            raise ValueError(
                "You can either provide a string query in search() method "
                "or set `vector()` and `text()` explicitly for hybrid search. "
                "But not both."
            )

        vector_query = _arrow_scalar_to_query_vector(
            _series_to_query_vector(vector if vector is not None else query)
        )
        # Accept the same containers as the vector search path, which
        # normalizes them in `LanceQueryBuilder.create`.
        if isinstance(vector_query, _VECTOR_QUERY_TYPES):
            _validate_query_vector(vector_query)
            vector_query = _query_vector_to_arrow(vector_query, reject_empty=True)
        elif not isinstance(vector_query, str):
            raise ValueError("Vector query must be either a string or a vector")

        text_query = text or query
        if text_query is None:
            raise ValueError("Text query must be provided for hybrid search.")
        if not isinstance(text_query, (str, FullTextQuery)):
            raise ValueError("Text query must be a string or FullTextQuery")

        return vector_query, text_query

    def phrase_query(self, phrase_query: bool = True) -> LanceHybridQueryBuilder:
        """Set whether to use phrase query.

        Parameters
        ----------
        phrase_query: bool, default True
            If True, then an unquoted string query will be wrapped in quotes.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._phrase_query = phrase_query
        return self

    def wand_factor(self, wand_factor: Optional[float]) -> LanceHybridQueryBuilder:
        """Set the WAND factor for the full text search component.

        Parameters
        ----------
        wand_factor: Optional[float]
            The WAND factor to use, or ``None`` to restore the default.

            .. note::
                Only ``None`` and ``1.0`` are currently accepted. Non-default
                values raise ``ValueError`` pending engine support.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._wand_factor = _validate_wand_factor(wand_factor)
        return self

    def to_query_object(self) -> Query:
        raise NotImplementedError("to_query_object not yet supported on a hybrid query")

    def to_arrow(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.Table:
        self._reject_paginated_terminal()
        return self._to_arrow_with_schema(timeout=timeout, blob_mode=blob_mode)

    def _to_arrow_with_schema(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        self._reject_paginated_terminal()
        table, _ = self._collect_hybrid_arrow(
            timeout=timeout, blob_mode=blob_mode, schema=schema
        )
        return table

    def _collect_hybrid_arrow(
        self,
        *,
        timeout: Optional[timedelta],
        blob_mode: BlobMode,
        schema: Optional[pa.Schema] = None,
    ) -> tuple[pa.Table, Optional[pa.Schema]]:
        builder, results, blob_sources, schema = self._execute_hybrid_page(
            timeout=timeout, blob_mode=blob_mode, schema=schema
        )
        table = builder._finish_hybrid_results(
            results, blob_mode=blob_mode, blob_sources=blob_sources, schema=schema
        )
        return table, schema

    def _late_materialization_snapshot(
        self,
    ) -> Optional[tuple[LanceHybridQueryBuilder, pa.Schema]]:
        from .table import LanceTable

        table = self._table
        if (
            type(table) is not LanceTable
            or table._namespace_client is not None
            or "QueryTable" in table._pushdown_operations
            or _is_remote_query_table(table)
            or (self._reranker is not None and type(self._reranker) is not RRFReranker)
            or isinstance(self._columns, dict)
            or self._has_scan_memory_bounds()
            or self._use_rte is True
            or _wal_hybrid.pk_fusion_learned(table, self._use_rte)
        ):
            return None

        pinned = table._pin_current_snapshot()
        # An RTE search must run on the live handle. A pin is a time-travel
        # handle, and IDs synthesized by PK fusion cannot be used for a take.
        if self._use_rte is None and pinned._table._inner._has_rte_spec_sync():
            return None

        schema = pinned.schema
        columns = schema.names if self._columns is None else self._columns
        selected = set(columns)
        if (
            not selected.isdisjoint(_GENERATED_COLUMNS)
            or len(selected) != len(columns)
            or (self._columns is not None and not selected.issubset(schema.names))
        ):
            return None

        vector_input = self._query if self._vector is None else self._vector
        if isinstance(vector_input, str):
            functions = table._get_embedding_functions(schema)
            metadata = (schema.metadata or {}).get(b"embedding_functions")
            pinned._embedding_functions_cache = (metadata, functions)

        builder = copy(self)
        builder._table = pinned
        return builder, schema

    def _prepare_blob_execution(
        self, blob_mode: BlobMode, schema: Optional[pa.Schema] = None
    ) -> tuple[dict[str, str], Optional[pa.Schema]]:
        validate_blob_mode(blob_mode)
        self._ensure_scan_memory_bounds_supported()
        cache = self._hybrid_exec_cache
        if (
            cache is not None
            and blob_mode == "bytes"
            and not _is_remote_query_table(self._table)
        ):
            if schema is None:
                schema = self._table.schema
            cache["schema"] = schema
        return super()._prepare_blob_execution(blob_mode, schema=schema)

    def _execute_hybrid_page(
        self,
        *,
        timeout: Optional[timedelta],
        blob_mode: BlobMode,
        schema: Optional[pa.Schema] = None,
        for_batches: bool = False,
    ) -> tuple[LanceHybridQueryBuilder, pa.Table, dict[str, str], Optional[pa.Schema]]:
        validate_blob_mode(blob_mode)
        exec_cache: dict[str, Any] = {}
        pinned: Optional[LanceHybridQueryBuilder] = None
        builder: Optional[LanceHybridQueryBuilder] = None
        self = self._on_read_snapshot()
        prev_cache = self._hybrid_exec_cache
        self._hybrid_exec_cache = exec_cache
        try:
            snapshot = self._late_materialization_snapshot()
            if snapshot is not None:
                pinned, pinned_schema = snapshot
                sources, _ = pinned._prepare_blob_execution(
                    blob_mode, schema=pinned_schema
                )
                try:
                    results = pinned._run_hybrid(
                        timeout=timeout, schema=pinned_schema, late_materialize=True
                    )
                except Exception as error:
                    if not _wal_hybrid._is_wal_row_id_refusal(error):
                        raise
                    # The original eager path handles the refusal and any PK retry.
                else:
                    return pinned, results, sources, pinned_schema

            if for_batches:
                builder, sources, schema = self._prepare_batch_execution(blob_mode)
            else:
                builder = self
                sources, schema = self._prepare_blob_execution(blob_mode, schema=schema)
            results = builder._rank_hybrid(timeout=timeout, schema=schema)
            return builder, results, sources, schema
        finally:
            self._hybrid_exec_cache = prev_cache
            if pinned is not None:
                pinned._hybrid_exec_cache = None
            if builder is not None and builder is not self:
                builder._hybrid_exec_cache = None

    def _rank_hybrid(
        self, *, timeout: Optional[timedelta], schema: Optional[pa.Schema]
    ) -> pa.Table:
        # WAL-PK-FUSION: without the fallback, call _run_hybrid directly.
        return _wal_hybrid.with_pk_fallback(
            lambda force_pk_fusion: self._run_hybrid(
                timeout=timeout, schema=schema, force_pk_fusion=force_pk_fusion
            ),
            self._table,
            fused=lambda: self._pk_fusion is not None,
            caller_requested_row_id=self._user_requested_row_id(),
        )

    def _reuse_prepared_builders(
        self, *, schema: Optional[pa.Schema], force_pk_fusion: bool
    ) -> bool:
        cache = self._hybrid_exec_cache
        if cache is None:
            return False
        cached = cache.pop("builders", None)
        if cached is None:
            return False
        cached_owner, cached_table, cached_schema, cached_force_pk = cached
        return (
            cached_owner is self
            and cached_table is self._table
            and cached_schema is schema
            and cached_force_pk == force_pk_fusion
        )

    def _prepare_hybrid_legs(
        self,
        *,
        schema: Optional[pa.Schema],
        late_materialize: bool,
        force_pk_fusion: bool = False,
    ) -> tuple[bool, bool]:
        if not self._reuse_prepared_builders(
            schema=schema, force_pk_fusion=force_pk_fusion
        ):
            self._create_query_builders(schema=schema, force_pk_fusion=force_pk_fusion)
        fts_query, vector_query = self._fts_query, self._vector_query
        batched_vector_query = (
            _multivector_batch_dim(vector_query._execution_query_object().vector)
            is not None
        )
        late_materialize = (
            late_materialize and self._pk_fusion is None and not batched_vector_query
        )
        if late_materialize:
            fts_query.select(["_score"]).with_row_id(True)
            vector_query.select(["_distance"]).with_row_id(True)
        self._pin_hybrid_legs_to_one_snapshot(fts_query, vector_query)
        return late_materialize, batched_vector_query

    def _pin_hybrid_legs_to_one_snapshot(
        self,
        fts_query: "LanceFtsQueryBuilder",
        vector_query: "LanceVectorQueryBuilder",
    ) -> None:
        """Pin both legs' namespace requests to one captured snapshot.

        When both legs push down, each request would otherwise
        capture the handle's snapshot at its own moment, and a commit
        or a checkout between the FTS and vector reads could mix
        generations or branches in one result. The pin therefore
        captures one snapshot (branch, version, and branch guard)
        before either leg executes and carries it on both requests,
        so the legs share that snapshot even if the handle is
        checked out between them; commits after the pin do not
        affect the query. This applies to checked-out handles too:
        their pin lives in the same mutable state a checkout
        rewrites. Callers who need a fresher snapshot refresh the
        handle first (``checkout_latest()`` for the branch's latest
        version, ``checkout(version)`` for an explicit version, or
        reopening the table). Legs forced to Embedded execution need
        no pin: they share the snapshot handling of the Embedded
        path.
        """
        table = self._table
        if table is None:
            return
        operations = getattr(table, "_pushdown_operations", None)
        if (
            not isinstance(operations, (set, frozenset))
            or "QueryTable" not in operations
        ):
            return
        if fts_query._force_local_namespace or vector_query._force_local_namespace:
            return
        capture = table._capture_pinned_snapshot()
        version = capture[1]
        for leg in (fts_query, vector_query):
            leg._namespace_pinned_version = version
            leg._namespace_snapshot_capture = capture

    def _run_hybrid(
        self,
        *,
        timeout: Optional[timedelta] = None,
        schema: Optional[pa.Schema],
        late_materialize: bool = False,
        force_pk_fusion: bool = False,
    ) -> pa.Table:
        late_materialize, batched_vector_query = self._prepare_hybrid_legs(
            schema=schema,
            late_materialize=late_materialize,
            force_pk_fusion=force_pk_fusion,
        )
        fts_query, vector_query = self._fts_query, self._vector_query
        # Eager execution still needs the fusion key even when its plan does
        # not request row IDs. PK fusion provides its own keys on RTE tables.
        if self._pk_fusion is None and not late_materialize:
            fts_query.with_row_id(True)
            vector_query.with_row_id(True)
        start = monotonic() if late_materialize and timeout is not None else None
        if (
            isinstance(self._where, str)
            and _uses_sql_subquery_filter(self._where)
            and not _is_remote_query_table(self._table)
        ):
            # Keep the existing Python reranker, but prepare the two native
            # legs together so they use the same snapshot and eligibility mask.
            self._table._ensure_no_legacy_fts_index()
            async_table = self._table._table
            fts = async_table._sync_query_to_async(fts_query.to_query_object())
            vec = async_table._sync_query_to_async(
                vector_query._execution_query_object()
            )
            fts_results, vector_results = LOOP.run(
                _execute_hybrid_subquery_legs(fts, vec, timeout, schema=schema)
            )
        else:
            with ThreadPoolExecutor() as executor:
                fts_future = executor.submit(
                    fts_query._to_arrow_in_mode, timeout, "lazy", schema=schema
                )
                vector_future = executor.submit(
                    vector_query._to_arrow_in_mode, timeout, "lazy", schema=schema
                )
                fts_results = fts_future.result()
                vector_results = vector_future.result()
        if self._pk_fusion is not None:  # WAL-PK-FUSION: delete.
            vector_results, fts_results = self._pk_fusion.stamp(
                vector_results, fts_results
            )

        results = self._combine_hybrid_results(
            fts_results=fts_results,
            vector_results=vector_results,
            norm=self._norm,
            fts_query=_fts_query_text(self._fts_query._query),
            reranker=self._reranker,
            limit=self._limit or DEFAULT_HYBRID_LIMIT,
            with_row_ids=True,
            offset=self._offset,
            batched_vector_query=batched_vector_query,
            num_query_vectors=_batched_query_count(
                vector_query._execution_query_object().vector
            ),
        )
        if late_materialize:
            if start is not None and timeout is not None:
                timeout = max(
                    timedelta(0), timeout - timedelta(seconds=monotonic() - start)
                )
            results = self._materialize_hybrid_page(results, timeout)
        return _merge_query_snapshot(results, fts_results, vector_results)

    def _materialize_hybrid_page(
        self, ranked: pa.Table, timeout: Optional[timedelta]
    ) -> pa.Table:
        row_ids = ranked["_rowid"].to_pylist()
        take = self._table.take_row_ids(row_ids, with_row_id=True)
        if self._columns is not None:
            take.select(self._columns)
        if self._use_rte is False:
            take.use_rte(False)
        if row_ids:
            payload = take.to_arrow(timeout=timeout)
            if payload["_rowid"].to_pylist() != row_ids:
                raise RuntimeError("Hybrid search could not fetch the ranked rows")
        else:
            payload = take.output_schema().empty_table()

        result = payload.drop(["_rowid"])
        for field, column in zip(ranked.schema, ranked.columns):
            result = result.append_column(field, column)
        return result

    def _finish_hybrid_results(
        self,
        results: pa.Table,
        *,
        blob_mode: BlobMode,
        blob_sources: dict[str, str],
        schema: Optional[pa.Schema],
    ) -> pa.Table:
        if self._pk_fusion is not None:  # WAL-PK-FUSION: delete.
            return self._apply_arrow_blob_mode(
                self._pk_fusion.strip(results), blob_mode, blob_sources
            )
        if self._user_requested_row_id():
            return self._apply_arrow_blob_mode(results, blob_mode, blob_sources)
        if self._blob_auto_row_id_enabled(schema):
            return self._finalize_blob_query_table(
                results,
                blob_mode=blob_mode,
                blob_sources=blob_sources,
                schema=schema,
            )
        if "_rowid" in results.column_names:
            # Fetch bytes before dropping _rowid.
            return self._apply_arrow_blob_mode(results, blob_mode, blob_sources).drop(
                ["_rowid"]
            )
        return self._apply_arrow_blob_mode(results, blob_mode, blob_sources)

    @staticmethod
    def _combine_hybrid_results(
        fts_results: pa.Table,
        vector_results: pa.Table,
        norm: str,
        fts_query: str,
        reranker,
        limit: int,
        with_row_ids: bool,
        offset: Optional[int] = None,
        batched_vector_query: Optional[bool] = None,
        num_query_vectors: Optional[int] = None,
    ) -> pa.Table:
        # If both result sets are empty (e.g. after hard filtering),
        # return early to avoid errors in reranking or score restoration.
        if vector_results.num_rows == 0 and fts_results.num_rows == 0:
            return _empty_hybrid_results(
                fts_results, vector_results, reranker, with_row_ids
            )

        if (
            batched_vector_query is not False
            and "query_index" in vector_results.column_names
            and "query_index" not in fts_results.column_names
        ):
            # Independent vector searches: fuse each one with the text search
            # on its own, as if it had been run alone. A query whose vector
            # search found nothing still gets the text matches.
            query_index_field = vector_results.schema.field("query_index")
            query_index_type = query_index_field.type
            partitioned = _partition_by_query_index(vector_results)
            if partitioned:
                empty_vector_results = next(iter(partitioned.values())).slice(0, 0)
            else:
                empty_vector_results = vector_results.drop(["query_index"]).slice(0, 0)
            if num_query_vectors is None:
                batch = sorted(partitioned)
            else:
                batch = range(num_query_vectors)
            if partitioned and fts_results.num_rows == 0:
                # A query without any hits is not reranked, so its empty page can
                # have other columns and types than the ones the reranker returns.
                batch = [index for index in batch if index in partitioned]
            prepared_fts = _prepare_fts_results(fts_results, norm) if batch else None
            pages = []
            for query_index in batch:
                page = LanceHybridQueryBuilder._combine_single_hybrid_results(
                    fts_results=fts_results,
                    vector_results=partitioned.get(query_index, empty_vector_results),
                    norm=norm,
                    fts_query=fts_query,
                    reranker=reranker,
                    limit=limit,
                    with_row_ids=with_row_ids,
                    offset=offset,
                    prepared_fts=prepared_fts,
                )
                pages.append(
                    page.add_column(
                        0,
                        query_index_field,
                        pa.array([query_index] * page.num_rows, query_index_type),
                    )
                )
            return pa.concat_tables(pages, promote_options="default")

        return LanceHybridQueryBuilder._combine_single_hybrid_results(
            fts_results=fts_results,
            vector_results=vector_results,
            norm=norm,
            fts_query=fts_query,
            reranker=reranker,
            limit=limit,
            with_row_ids=with_row_ids,
            offset=offset,
            prepared_fts=None,
        )

    @staticmethod
    def _combine_single_hybrid_results(
        fts_results: pa.Table,
        vector_results: pa.Table,
        norm: str,
        fts_query: str,
        reranker,
        limit: int,
        with_row_ids: bool,
        offset: Optional[int] = None,
        prepared_fts: Optional[
            tuple[pa.Table, Optional[pa.ChunkedArray], Optional[pa.ChunkedArray]]
        ] = None,
    ) -> pa.Table:
        if vector_results.num_rows == 0 and fts_results.num_rows == 0:
            return _empty_hybrid_results(
                fts_results, vector_results, reranker, with_row_ids
            )

        original_distances = None
        original_distance_row_ids = None
        # normalize the scores to be between 0 and 1, 0 being most relevant
        # We check whether the results (vector and FTS) are empty, because when
        # they are, they often are missing the _rowid column, which causes an error.
        # The original values are captured before any rank conversion so that
        # they can be restored after reranking.
        if vector_results.num_rows > 0:
            distance_i = vector_results.column_names.index("_distance")
            original_distances = vector_results.column(distance_i)
            original_distance_row_ids = vector_results.column("_rowid")
            if norm == "rank":
                vector_results = LanceHybridQueryBuilder._rank(
                    vector_results, "_distance"
                )
            vector_results = vector_results.set_column(
                distance_i,
                vector_results.field(distance_i),
                LanceHybridQueryBuilder._normalize_scores(
                    vector_results.column(distance_i)
                ),
            )

        if prepared_fts is None:
            fts_results, original_scores, original_score_row_ids = _prepare_fts_results(
                fts_results, norm
            )
        else:
            fts_results, original_scores, original_score_row_ids = prepared_fts

        results = reranker.rerank_hybrid(fts_query, vector_results, fts_results)

        check_reranker_result(results)

        if (
            "_distance" in results.column_names
            and original_distances is not None
            and original_distance_row_ids is not None
        ):
            # restore the original distances
            indices = pc.index_in(
                results["_rowid"], original_distance_row_ids, skip_nulls=True
            )
            original_distances = pc.take(original_distances, indices)
            distance_i = results.column_names.index("_distance")
            results = results.set_column(distance_i, "_distance", original_distances)

        if "_score" in results.column_names and original_scores is not None:
            # restore the original scores
            indices = pc.index_in(
                results["_rowid"], original_score_row_ids, skip_nulls=True
            )
            original_scores = pc.take(original_scores, indices)
            score_i = results.column_names.index("_score")
            results = results.set_column(score_i, "_score", original_scores)

        results = results.slice(offset=offset or 0, length=limit)

        if not with_row_ids:
            results = results.drop(["_rowid"])

        return results

    def to_batches(
        self,
        /,
        batch_size: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
    ) -> pa.RecordBatchReader:
        """Return hybrid search results as an Arrow RecordBatchReader.

        LanceDB collects and ranks candidates from both searches before
        returning the reader. Blob payloads in ``"bytes"`` mode are fetched as each
        batch is read.

        See [LanceQueryBuilder.to_batches][lancedb.query.LanceQueryBuilder.to_batches]
        for batch sizing, query timeouts, and blob modes.
        """
        batch_size = _normalize_ranked_batch_size(batch_size)
        self._reject_paginated_terminal()
        builder, results, sources, schema = self._execute_hybrid_page(
            timeout=timeout, blob_mode=blob_mode, for_batches=True
        )
        if builder._pk_fusion is not None:
            results = builder._pk_fusion.strip(results)
        elif (
            blob_mode == "lazy"
            and not builder._scan_needs_row_id(schema)
            and "_rowid" in results.column_names
        ):
            results = results.drop(["_rowid"])
        reader = results.to_reader(max_chunksize=batch_size or None)
        return builder._batches_in_mode(reader, blob_mode, sources, schema)

    @staticmethod
    def _rank(results: pa.Table, column: str, ascending: bool = True):
        if len(results) == 0:
            return results
        values = results.column(column)
        scores = (
            values.drop_null().to_numpy() if values.null_count else values.to_numpy()
        )
        # Equal scores share the average of their ranks, so the order a sort
        # happens to put them in does not decide which one counts as better.
        # np.unique already sorts once, so the average rank of each group of
        # equal scores follows from the cumulative group sizes.
        _, groups, counts = np.unique(scores, return_inverse=True, return_counts=True)
        ends = np.cumsum(counts)
        if ascending:
            group_ranks = ends - (counts - 1) / 2
        else:
            group_ranks = (len(scores) - ends) + (counts + 1) / 2
        ranked = pa.array(group_ranks[groups.reshape(-1)], type=pa.float32())
        if values.null_count:
            ranked = pc.replace_with_mask(
                pa.nulls(len(values), pa.float32()),
                values.is_valid().combine_chunks(),
                ranked,
            )
        return results.set_column(results.column_names.index(column), column, ranked)

    @staticmethod
    def _bound_infinite_scores(scores: pa.Array) -> pa.Array:
        """Scale scores between 0 and 1 when their range is not finite.

        Distances between large vectors can overflow to infinity. Those scores are
        placed just outside the range of the finite ones, so they keep their order.
        """
        values = pc.cast(scores, pa.float64())
        finite = pc.filter(values, pc.is_finite(values))
        low, high = (v.as_py() or 0.0 for v in pc.min_max(finite).values())
        step = (high - low) or max(abs(high), 1.0)
        low, high = low - step, high + step
        values = pc.if_else(pc.equal(values, float("inf")), high, values)
        values = pc.if_else(pc.equal(values, float("-inf")), low, values)
        scaled = pc.divide(pc.subtract(values, low), high - low)
        return pc.cast(scaled, scores.type, safe=False)

    @staticmethod
    def _normalize_scores(
        scores: pa.Array, invert=False, tie_value: float = 0.0
    ) -> pa.Array:
        if len(scores) == 0:
            return scores
        # normalize the scores by subtracting the min and dividing by the max
        min, max = pc.min_max(scores).values()
        rng = pc.subtract(max, min)
        if rng.is_valid and not math.isfinite(rng.as_py()):
            scores = LanceHybridQueryBuilder._bound_infinite_scores(scores)
            min, max = pc.min_max(scores).values()
            rng = pc.subtract(max, min)

        if not pc.equal(rng, pa.scalar(0.0)).as_py():
            scores = pc.divide(pc.subtract(scores, min), rng)
        else:
            # All scores are equal, so they are equally relevant. Distances
            # tie at 0 (best), while higher-is-better scores tie at 1.
            scores = pc.add(pc.subtract(scores, min), pa.scalar(tie_value, scores.type))

        if invert:
            scores = pc.subtract(1, scores)

        return scores

    def rerank(
        self,
        reranker: Optional[Reranker] = None,
        normalize: str = "score",
    ) -> LanceHybridQueryBuilder:
        """
        Rerank the hybrid search results using the specified reranker. The reranker
        must be an instance of Reranker class.

        Parameters
        ----------
        reranker: Optional[Reranker], default RRFReranker()
            The reranker to use. Must be an instance of Reranker class. Passing
            ``None`` uses the default ``RRFReranker()``.
        normalize: str, default "score"
            The method to normalize the scores. Can be "rank" or "score". If "rank",
            the scores are converted to ranks and then normalized. If "score", the
            scores are normalized directly.
            Both methods preserve null scores. Rank normalization excludes them
            when assigning ranks. Custom rerankers should check for nulls in
            `_distance` and `_score` before combining scores.
        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        if normalize not in ["rank", "score"]:
            raise ValueError("normalize must be 'rank' or 'score'.")
        if reranker is not None and not isinstance(reranker, Reranker):
            raise ValueError("reranker must be an instance of Reranker class.")

        self._norm = normalize
        self._reranker = RRFReranker() if reranker is None else reranker

        return self

    def nprobes(self, nprobes: int) -> LanceHybridQueryBuilder:
        """
        Set the number of probes to use for vector search.

        Higher values will yield better recall (more likely to find vectors if
        they exist) at the expense of latency.

        The value is retained as `nprobes` until Lance sets both probe bounds to it.
        Explicit minimum or maximum settings can override their respective bounds.

        Parameters
        ----------
        nprobes: int
            The number of probes to use. Must be greater than 0.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        if nprobes <= 0:
            raise ValueError("Invalid input, nprobes must be greater than 0")
        self._nprobes = nprobes
        return self

    def search_effort(self, search_effort: Optional[float]) -> LanceHybridQueryBuilder:
        """Set the initial IVF search effort to a finite value in [0, 1].

        Efforts 0.1 and 0.25 target empirical mean partition-routing recall of
        80% and 90% for L2, cosine and dot through k=100000. The probe budget
        adapts to the metric and k. Hamming and larger k remain uncalibrated;
        100000 is not an API limit. Remote queries also require server support.

        None (the default) uses Auto, internally 0.5. Zero starts at the caller
        minimum; one searches all partitions within the caller maximum. Later
        probing may continue when too few candidates are found. Any explicit
        effort, including 0.5, overrides nprobes in either call order. Explicit
        minimum and maximum bounds still apply. This is not a recall guarantee
        and does not change refinement or HNSW ef. RTE LSM queries do not
        yet support this option.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table(
        ...     "effort_hybrid", [{"vector": [0.1, 0.2], "text": "dog"}]
        ... )
        >>> query = (
        ...     table.search(query_type="hybrid").vector([0.1, 0.2])
        ...     .text("dog").search_effort(0.75)
        ... )
        """
        self._search_effort = search_effort
        return self

    def query_parallelism(self, parallelism: Optional[int]) -> LanceHybridQueryBuilder:
        """Set partition-search concurrency for the vector side of the search.

        The setting applies within each Embedded IVF index segment.

        None (the default) preserves Lance's default. 0 selects its automatic
        policy, which may choose sequential execution depending on the index.
        -1 uses the CPU pool size, 1 searches partitions sequentially, and
        values greater than 1 enable partition-parallel search, capped by the
        execution CPU budget. Values below -1 raise ``ValueError``.

        This controls how the selected IVF partitions are searched, not how
        many are probed. It does not set the thread count for a brute-force
        scan without an index. More concurrency may reduce latency but
        increase resource use. Separate index segments can run concurrently.

        LanceDB Enterprise, the shared batch IVF plan (used when searching
        several query vectors at once) and RTE vector search raise
        ``NotImplementedError`` for any explicit value, including 0. Leave the
        option unset, or pass None, to use their default scheduling.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table(
        ...     "parallel_hybrid", [{"vector": [0.1, 0.2], "text": "dog"}]
        ... )
        >>> query = (
        ...     table.search(query_type="hybrid").vector([0.1, 0.2])
        ...     .text("dog").query_parallelism(4)
        ... )
        """
        self._query_parallelism = _validate_query_parallelism(parallelism)
        return self

    def minimum_nprobes(self, minimum_nprobes: int) -> LanceHybridQueryBuilder:
        """Set the minimum number of probes to use.

        See `nprobes` for more details.
        """
        self._minimum_nprobes = minimum_nprobes
        return self

    def maximum_nprobes(self, maximum_nprobes: int) -> LanceHybridQueryBuilder:
        """Set the maximum number of probes to use.

        See `nprobes` for more details.
        """
        self._maximum_nprobes = maximum_nprobes
        return self

    def distance_range(
        self, lower_bound: Optional[float] = None, upper_bound: Optional[float] = None
    ) -> LanceHybridQueryBuilder:
        """
        Set the distance range to use.

        Only rows with distances within range [lower_bound, upper_bound)
        will be returned.

        Parameters
        ----------
        lower_bound: Optional[float]
            The lower bound of the distance range.
        upper_bound: Optional[float]
            The upper bound of the distance range.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._lower_bound = lower_bound
        self._upper_bound = upper_bound
        return self

    def ef(self, ef: int) -> LanceHybridQueryBuilder:
        """
        Set the number of candidates to consider during search.

        Higher values will yield better recall (more likely to find vectors if
        they exist) at the expense of latency.

        This only applies to the HNSW-related index.
        The default value is 1.5 * limit.

        Parameters
        ----------
        ef: int
            The number of candidates to consider during search.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._ef = ef
        return self

    def approx_mode(
        self, approx_mode: Literal["fast", "normal", "accurate"]
    ) -> LanceHybridQueryBuilder:
        """
        Set the speed / accuracy tradeoff to use for approximate search.

        This currently affects RQ-quantized indexes, such as IVF_RQ, and
        prefiltered search on HNSW indexes, where "fast" enables the ACORN
        traversal. Other index types ignore this setting.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table(
        ...     "approx_hybrid", [{"vector": [0.1, 0.2], "text": "dog"}]
        ... )
        >>> query = (
        ...     table.search(query_type="hybrid")
        ...     .vector([0.1, 0.2])
        ...     .text("dog")
        ...     .approx_mode("accurate")
        ... )

        Parameters
        ----------
        approx_mode: "fast" or "normal" or "accurate"
            The tradeoff to use. By default "normal" is used.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._approx_mode = approx_mode
        return self

    def metric(self, metric: Literal["l2", "cosine", "dot"]) -> LanceHybridQueryBuilder:
        """Set the distance metric to use.

        This is an alias for distance_type() and may be deprecated in the future.
        Please use distance_type() instead.

        Parameters
        ----------
        metric: "l2" or "cosine" or "dot"
            The distance metric to use.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.
        """
        return self.distance_type(metric)

    def distance_type(
        self, distance_type: Literal["l2", "cosine", "dot"]
    ) -> "LanceHybridQueryBuilder":
        """Set the distance metric for the vector leg of the hybrid search.

        See [index selection][lancedb.query.LanceVectorQueryBuilder.distance_type]
        for the effect of fast search on the vector leg.

        Parameters
        ----------
        distance_type: "l2" or "cosine" or "dot"
            The distance metric to use.

        Returns
        -------
        LanceVectorQueryBuilder
            The LanceQueryBuilder object.

        Raises
        ------
        TypeError
            If distance_type is not a string.
        """
        if not isinstance(distance_type, str):
            raise TypeError(
                f"distance_type must be a str, got {type(distance_type).__name__}"
            )
        self._distance_type = distance_type.lower()
        return self

    def refine_factor(self, refine_factor: int) -> LanceHybridQueryBuilder:
        """
        Refine the vector search results by reading extra elements and
        re-ranking them in memory.

        Parameters
        ----------
        refine_factor: int
            The refine factor to use.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._refine_factor = refine_factor
        return self

    def vector(self, vector: Union[VEC, Tuple]) -> LanceHybridQueryBuilder:
        """Set the vector to search for.

        Parameters
        ----------
        vector: list, tuple, np.ndarray, pa.Array, or pa.ChunkedArray
            The vector to search for. Writable NumPy inputs are snapshotted
            when set; PyArrow arrays and read-only NumPy arrays share backing
            buffers zero-copy and must remain unchanged while the builder is in
            use.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        vector = _arrow_scalar_to_query_vector(_series_to_query_vector(vector))
        self._vector = _snapshot_lazy_vector(vector)
        return self

    def text(self, text: str | FullTextQuery) -> LanceHybridQueryBuilder:
        self._text = text
        return self

    def bypass_vector_index(self) -> LanceHybridQueryBuilder:
        """
        Skip the index on the vector leg of the hybrid search.

        On an Embedded base-table search, disable ``fast_search`` to scan
        eligible vectors exhaustively. With fast search enabled, bypassing
        the index returns no vector results.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._bypass_vector_index = True
        return self

    def fast_search(self, enabled: bool = True) -> LanceHybridQueryBuilder:
        """
        Control whether this query skips unindexed data in both the vector and
        the full text search.

        Skipping unindexed data (``True``) can improve search performance, but
        results will not include rows that have not been indexed yet. Pass
        ``False`` to include unindexed rows when an Enterprise deployment
        enables fast search by default.

        Parameters
        ----------
        enabled : bool, default True
            ``True`` searches only indexed data. ``False`` includes unindexed
            rows.

        Returns
        -------
        LanceHybridQueryBuilder
            The LanceHybridQueryBuilder object.
        """
        self._fast_search = enabled
        return self

    def explain_plan(self, verbose: Optional[bool] = False) -> str:
        """Return the execution plan for this query.

        Examples
        --------
        >>> import lancedb
        >>> db = lancedb.connect("./.lancedb")
        >>> table = db.create_table("my_table", [{"vector": [99.0, 99]}])
        >>> query = [100, 100]
        >>> plan = table.search(query).explain_plan(True)
        >>> print(plan) # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
        ProjectionExec: expr=[vector@0 as vector, _distance@2 as _distance]
          GlobalLimitExec: skip=0, fetch=10
            FilterExec: _distance@2 IS NOT NULL
              SortExec: TopK(fetch=1), expr=[_distance@2 ASC NULLS LAST, _rowid@1 ASC NULLS LAST], preserve_partitioning=[false]
                KNNVectorDistance: metric=l2
                  LanceRead: uri=..., projection=[vector], num_fragments=..., ...
        <BLANKLINE>

        Parameters
        ----------
        verbose : bool, default False
            Use a verbose output format.

        Returns
        -------
        plan : str
        """  # noqa: E501
        if self._has_pagination():
            raise PaginationUnsupportedError(
                "explain_plan() does not support cursor pagination"
            )
        builder, late_materialize = self._hybrid_plan_builder()

        reranker_label = (
            str(builder._reranker) if builder._reranker is not None else "No reranker"
        )
        vector_plan = builder._table._explain_plan(
            builder._vector_query._execution_query_object(), verbose=verbose
        )
        fts_plan = builder._table._explain_plan(
            builder._fts_query.to_query_object(), verbose=verbose
        )
        # Indent sub-plans under the reranker
        indented_vector = "\n".join("  " + line for line in vector_plan.splitlines())
        indented_fts = "\n".join("  " + line for line in fts_plan.splitlines())
        plan = f"{reranker_label}\n  {indented_vector}\n  {indented_fts}"
        if late_materialize:
            plan += "\n  Final ordered take after RRF offset and limit"
        return plan

    def analyze_plan(
        self, distributed_metrics: AnalyzePlanDistributedMetrics = "aggregate"
    ) -> str:
        """Execute the candidate searches and display their runtime metrics.

        On a namespace connection with ``"QueryTable"`` pushdown,
        ``analyze_plan()`` is rejected on branch and pinned-version
        (checked-out) handles, because the namespace QueryTable
        protocol has no plan-analysis operation and Embedded
        analysis would bypass server authorization and auditing for
        that snapshot. Use ``explain_plan()`` to inspect both legs'
        plans without executing them.

        Parameters
        ----------
        distributed_metrics : Literal["aggregate", "per_worker", "full"]
            Defaults to "aggregate".
            How distributed worker metrics are displayed for remote query plans.

        Returns
        -------
        plan : str
        """
        if self._has_pagination():
            raise PaginationUnsupportedError(
                "analyze_plan() does not support cursor pagination"
            )
        builder, late_materialize = self._hybrid_plan_builder()

        results = ["Vector Search Plan:"]
        results.append(
            builder._table._analyze_plan(
                builder._vector_query._execution_query_object(),
                distributed_metrics=distributed_metrics,
            )
        )
        results.append("FTS Search Plan:")
        results.append(
            builder._table._analyze_plan(
                builder._fts_query.to_query_object(),
                distributed_metrics=distributed_metrics,
            )
        )
        if late_materialize:
            results.append("Final ordered take after RRF offset and limit (unprofiled)")
        return "\n".join(results)

    def _hybrid_plan_builder(self) -> tuple[LanceHybridQueryBuilder, bool]:
        snapshot = self._late_materialization_snapshot()
        builder, schema = snapshot if snapshot is not None else (self, None)
        late_materialize, _ = builder._prepare_hybrid_legs(
            schema=schema, late_materialize=snapshot is not None
        )
        return builder, late_materialize

    def _blob_output_schema(self) -> pa.Schema:
        cache = self._hybrid_exec_cache
        schema = cache.get("schema") if cache is not None else None
        self._create_query_builders(schema=schema)
        output_schema = self._vector_query.output_schema()
        if cache is not None:
            cache["builders"] = (self, self._table, schema, False)
        return output_schema

    def _create_query_builders(
        self, *, schema: Optional[pa.Schema] = None, force_pk_fusion: bool = False
    ):
        """Set up and configure the vector and FTS query builders."""
        self._ensure_scan_memory_bounds_supported()
        _ensure_hybrid_query_parallelism_supported(self._table, self._query_parallelism)
        self._ensure_fragment_constraints_supported("this hybrid query")
        vector_query, fts_query = self._validate_query(
            self._query, self._vector, self._text
        )
        already_normalized = not isinstance(vector_query, str)
        self._fts_query = LanceFtsQueryBuilder(
            self._table,
            fts_query,
            fts_columns=self._fts_columns,
            fast_search=self._fast_search,
        )
        cache = self._hybrid_exec_cache
        if cache is not None and isinstance(vector_query, str):
            embed_schema = schema if schema is not None else self._table.schema
            metadata = (embed_schema.metadata or {}).get(b"embedding_functions")
            vector_key = (vector_query, self._vector_column, metadata)
            cached_vector = cache.get("vector")
            if cached_vector is not None and cached_vector[0] == vector_key:
                vector_query = cached_vector[1]
            else:
                vector_query = self._query_to_vector(
                    self._table, vector_query, self._vector_column, embed_schema
                )
                cache["vector"] = (vector_key, vector_query)
        else:
            vector_query = self._query_to_vector(
                self._table, vector_query, self._vector_column, schema
            )
        self._vector_query = LanceVectorQueryBuilder(
            self._table,
            vector_query,
            self._vector_column,
            fast_search=self._fast_search,
            _normalized=already_normalized,
        )

        # Apply common configurations
        # The final offset/limit window is sliced out of the combined,
        # reranked results, so each sub-query must fetch enough rows to
        # cover the skipped prefix as well as the window itself. Default RRF
        # fusion additionally needs a candidate window larger than the
        # returned page (#4758): with only `limit + offset` rows per side, a
        # smaller limit can return a different top result instead of just a
        # shorter list.
        limit = self._limit or DEFAULT_HYBRID_LIMIT
        sub_query_limit = _hybrid_sub_query_limit(
            limit, self._offset or 0, self._reranker
        )
        self._vector_query.limit(sub_query_limit)
        self._fts_query.limit(sub_query_limit)
        # WAL-PK-FUSION: without the fallback, select `self._columns` as is.
        self._pk_fusion = None
        columns = self._columns
        if force_pk_fusion or _wal_hybrid.pk_fusion_learned(self._table, self._use_rte):
            pk_schema = schema if schema is not None else self._table.schema
            self._pk_fusion = _wal_hybrid.PkFusion.for_query(
                pk_schema,
                self._columns,
                caller_requested_row_id=self._user_requested_row_id(),
            )
            columns = self._pk_fusion.inject(columns)
        if columns is not None:
            self._vector_query.select(columns)
            self._fts_query.select(columns)
        # An Expr has no truth value (it raises on bool()), so test for it
        # explicitly instead of relying on truthiness; an empty SQL string is
        # still skipped.
        if isinstance(self._where, Expr) or self._where:
            self._vector_query.where(self._where, not self._postfilter)
            self._fts_query.where(self._where, not self._postfilter)
        # WAL-PK-FUSION: without the fallback, `if self._with_row_id:`.
        if self._with_row_id and self._pk_fusion is None:
            self._vector_query.with_row_id(True)
            self._fts_query.with_row_id(True)
        if self._use_rte is not None:
            self._vector_query.use_rte(self._use_rte)
            self._fts_query.use_rte(self._use_rte)
        if self._use_scalar_index is not None:
            self._vector_query.use_scalar_index(self._use_scalar_index)
            self._fts_query.use_scalar_index(self._use_scalar_index)
        if self._io_buffer_size is not None:
            self._vector_query.io_buffer_size(self._io_buffer_size)
            self._fts_query.io_buffer_size(self._io_buffer_size)
        if self._batch_readahead is not None:
            self._vector_query.batch_readahead(self._batch_readahead)
            self._fts_query.batch_readahead(self._batch_readahead)
        if self._fragment_readahead is not None:
            self._vector_query.fragment_readahead(self._fragment_readahead)
            self._fts_query.fragment_readahead(self._fragment_readahead)
        if self._batch_size_bytes is not None:
            self._vector_query.batch_size_bytes(self._batch_size_bytes)
            self._fts_query.batch_size_bytes(self._batch_size_bytes)
        if self._phrase_query:
            self._fts_query.phrase_query(True)
        if self._wand_factor is not None:
            self._fts_query.wand_factor(self._wand_factor)
            # For non-default WAND factors, keep both hybrid legs on the same
            # local snapshot. The default factor (1.0) is normalized to None
            # for execution, so both legs can use standard namespace routing.
            if self._wand_factor != 1.0:
                self._vector_query._force_local_namespace_execution()
        if (
            isinstance(self._fts_query._query, FullTextQuery)
            and _unsupported_namespace_fts_feature(self._fts_query._query) is not None
        ):
            self._vector_query._force_local_namespace_execution()
        if self._distance_type:
            self._vector_query.metric(self._distance_type)
        if self._nprobes is not None:
            self._vector_query.nprobes(self._nprobes)
        if self._search_effort is not None:
            self._vector_query.search_effort(self._search_effort)
        if self._query_parallelism is not None:
            self._vector_query.query_parallelism(self._query_parallelism)
            # Keep both hybrid legs on the same Embedded snapshot when
            # query_parallelism prevents namespace QueryTable pushdown.
            self._fts_query._force_local_namespace_execution()
        if self._minimum_nprobes is not None:
            self._vector_query.minimum_nprobes(self._minimum_nprobes)
        if self._maximum_nprobes is not None:
            self._vector_query.maximum_nprobes(self._maximum_nprobes)
        if self._refine_factor is not None:
            self._vector_query.refine_factor(self._refine_factor)
        if self._ef is not None:
            self._vector_query.ef(
                _hybrid_vector_ef(
                    limit,
                    self._offset or 0,
                    self._reranker,
                    self._ef,
                    self._refine_factor,
                )
            )
        if self._approx_mode:
            self._vector_query.approx_mode(self._approx_mode)
        if self._bypass_vector_index:
            self._vector_query.bypass_vector_index()
        if self._lower_bound is not None or self._upper_bound is not None:
            self._vector_query.distance_range(
                lower_bound=self._lower_bound, upper_bound=self._upper_bound
            )

        from lancedb.table import _requires_local_namespace_execution

        operations = getattr(self._table, "_pushdown_operations", None)
        if isinstance(operations, (set, frozenset)) and "QueryTable" in operations:
            vector_request = self._vector_query.to_query_object()
            fts_request = self._fts_query.to_query_object()
            if (
                _requires_local_namespace_execution(vector_request)
                or _requires_local_namespace_execution(fts_request)
                or (
                    getattr(self._table, "_route_pushdown_to_rust", False)
                    and self._namespace_vector_requires_local(vector_request, schema)
                )
            ):
                # Both ranks must describe the same snapshot for row-ID fusion.
                self._vector_query._force_local_namespace_execution()
                self._fts_query._force_local_namespace_execution()

        if self._reranker is None:
            self._reranker = RRFReranker()

    def _namespace_vector_requires_local(
        self, query: Query, schema: Optional[pa.Schema]
    ) -> bool:
        """Mirror native namespace admission for the vector column's type."""
        schema = self._table.schema if schema is None else schema
        vectors = query.vector
        if vectors is None or len(vectors) == 0:
            return True
        dimension = len(vectors[0]) if isinstance(vectors[0], list) else len(vectors)
        try:
            column = query.vector_column or inf_vector_column_query(
                schema, dim=dimension
            )
            column_type = schema
            for name in _parse_field_path(column):
                column_type = column_type.field(name).type
        except (KeyError, ValueError):
            # Let Embedded query execution report invalid column selection.
            return True
        if isinstance(column_type, pa.FixedShapeTensorType):
            column_type = column_type.storage_type
        return not (
            pa.types.is_fixed_size_list(column_type)
            and pa.types.is_float32(column_type.value_type)
        )


_BUILTIN_SYNC_TO_ARROW = frozenset(
    {
        LanceVectorQueryBuilder.to_arrow,
        LanceFtsQueryBuilder.to_arrow,
        LanceEmptyQueryBuilder.to_arrow,
        LanceHybridQueryBuilder.to_arrow,
    }
)


class AsyncQueryBase(object):
    """
    Base class for all async queries (take, scan, vector, fts, hybrid)
    """

    def __init__(
        self,
        inner: Union[LanceQuery, LanceVectorQuery, LanceTakeQuery],
        table: Optional["AsyncTable"] = None,
    ):
        """
        Construct an AsyncQueryBase

        This method is not intended to be called directly.  Instead, use the
        [AsyncTable.query][lancedb.table.AsyncTable.query] method to create a query.
        """
        self._inner = inner
        self._table = table
        self._with_row_address = None
        self._fragments = None
        self._fragment_ids = None
        self._with_row_id = None
        self._select_projection: QueryProjection = None
        self._blob_auto_row_id = False
        self._blob_auto_row_id_active = 0
        self._blob_paths: tuple[str, ...] = ()
        # Set by the sync table path, which has already prepared blob row ids.
        self._blob_row_id_prepared = False
        self._blob_query_snapshot_bound = False
        self._page_size: Optional[int] = None
        self._page_token: Optional[str] = None
        self._max_results: Optional[int] = None
        self._explicit_limit = False
        self._explicit_offset = False
        self._io_buffer_size: Optional[int] = None
        self._batch_readahead: Optional[int] = None
        self._fragment_readahead: Optional[int] = None
        self._batch_size_bytes: Optional[int] = None

    def _has_pagination(self) -> bool:
        return (
            self._page_size is not None
            or self._page_token is not None
            or self._max_results is not None
        )

    def _reject_paginated_terminal(self) -> None:
        if self._has_pagination():
            raise ValueError(
                "paginated queries require to_page() or to_result() "
                "to receive next_page_token"
            )

    def _has_scan_memory_bounds(self) -> bool:
        return _has_scan_memory_bounds(
            self._io_buffer_size,
            self._batch_readahead,
            self._fragment_readahead,
            self._batch_size_bytes,
        )

    def _ensure_scan_memory_bounds_supported(self) -> None:
        if (
            self._has_scan_memory_bounds()
            and self._table is not None
            and not self._table._inner._is_native()
        ):
            raise NotImplementedError(_REMOTE_SCAN_MEMORY_ERROR)

    def _copy_scan_memory_bounds_to(self, query: Any) -> Any:
        query._io_buffer_size = self._io_buffer_size
        query._batch_readahead = self._batch_readahead
        query._fragment_readahead = self._fragment_readahead
        query._batch_size_bytes = self._batch_size_bytes
        return query

    def io_buffer_size(self, size: Optional[int]) -> Self:
        """Set the scanner I/O buffer size in bytes for local embedded scans.

        Parameters
        ----------
        size : Optional[int]
            Positive byte budget for Lance's scanner I/O backpressure buffer, or
            ``None`` to restore the Lance default.

        Notes
        -----
        Supported only for local embedded base-table scans. Remote tables and
        active RTE/LSM scans raise ``NotImplementedError`` (set
        ``use_rte(False)`` to scan an RTE base table). Namespace tables with
        ``QueryTable`` pushdown execute locally when this bound is set.
        """
        validated = _validate_positive_scan_memory_bound(
            size, "io_buffer_size", max_value=_U64_MAX
        )
        self._io_buffer_size = validated
        self._inner.io_buffer_size(validated)
        return self

    def batch_readahead(self, readahead: Optional[int]) -> Self:
        """Set the number of batches to read ahead for local embedded scans.

        Parameters
        ----------
        readahead : Optional[int]
            Positive number of batches to prefetch concurrently, or ``None`` to
            restore the Lance default.

        Notes
        -----
        Supported only for local embedded base-table scans. Remote tables and
        active RTE/LSM scans raise ``NotImplementedError`` (set
        ``use_rte(False)`` to scan an RTE base table). Namespace tables with
        ``QueryTable`` pushdown execute locally when this bound is set.
        """
        validated = _validate_positive_scan_memory_bound(
            readahead, "batch_readahead", max_value=_USIZE_MAX
        )
        self._batch_readahead = validated
        self._inner.batch_readahead(validated)
        return self

    def fragment_readahead(self, readahead: Optional[int]) -> Self:
        """Set the number of fragments to read ahead for local embedded scans.

        Parameters
        ----------
        readahead : Optional[int]
            Positive number of fragments to open concurrently, or ``None`` to
            restore the Lance default.

        Notes
        -----
        Supported only for local embedded base-table scans. Remote tables and
        active RTE/LSM scans raise ``NotImplementedError`` (set
        ``use_rte(False)`` to scan an RTE base table). Namespace tables with
        ``QueryTable`` pushdown execute locally when this bound is set.
        """
        validated = _validate_positive_scan_memory_bound(
            readahead, "fragment_readahead", max_value=_USIZE_MAX
        )
        self._fragment_readahead = validated
        self._inner.fragment_readahead(validated)
        return self

    def batch_size_bytes(self, size: Optional[int]) -> Self:
        """Set the soft target batch size in bytes for local embedded scans.

        Parameters
        ----------
        size : Optional[int]
            Positive target size in bytes per decoded batch, or ``None`` to
            restore the Lance default.

        Notes
        -----
        This is a soft target rather than a hard per-batch cap: individual wide
        rows still make forward progress, Lance V2.0 tables log a warning and
        ignore byte-sized batching, and LanceDB's default 1024-row batch cap on
        :meth:`to_batches` remains in effect unless overridden (for example via
        ``to_batches(max_batch_length=0)`` or an explicit ``max_batch_length``).
        Supported only for local embedded base-table scans; remote tables and
        active RTE/LSM scans raise ``NotImplementedError``.
        """
        validated = _validate_positive_scan_memory_bound(
            size, "batch_size_bytes", max_value=_U64_MAX
        )
        self._batch_size_bytes = validated
        self._inner.batch_size_bytes(validated)
        return self

    def to_query_object(self) -> Query:
        """
        Convert the query into a query object

        This is currently experimental but can be useful as the query object is pure
        python and more easily serializable.
        """
        query = Query.from_inner(self._inner.to_query_request())
        query.with_row_id = self._with_row_id is True
        query.with_row_address = self._with_row_address
        query.fragments = self._fragments
        query.fragment_ids = self._fragment_ids
        return query

    def _user_requested_row_id(self) -> bool:
        # Blob reads and hybrid fusion add row ids of their own and drop them
        # afterwards, so a selected `_rowid` has to count as a request too.
        return self._with_row_id is True or _projection_selects_row_id(
            self._select_projection
        )

    def _ensure_fragment_constraints_supported(self, operation: str) -> None:
        _raise_unsupported_fragment_constraints(
            self._fragments,
            self._fragment_ids,
            operation=operation,
        )

    def _inherit_query_options(self, query: Any) -> Any:
        """Carry Python-side query options across an async query conversion."""
        query._fragments = self._fragments
        query._fragment_ids = self._fragment_ids
        query._with_row_id = self._with_row_id
        query._select_projection = self._select_projection
        query._with_row_address = self._with_row_address
        query._page_size = self._page_size
        query._page_token = self._page_token
        query._max_results = self._max_results
        query._explicit_limit = self._explicit_limit
        query._explicit_offset = self._explicit_offset
        self._copy_scan_memory_bounds_to(query)
        return query

    def _query_projection(self) -> QueryProjection:
        if self._select_projection is not None:
            return self._select_projection
        return _inner_query_projection(self._inner)

    def _blob_auto_row_id_enabled(self) -> bool:
        return self._blob_auto_row_id

    def _finalize_blob_query_table(self, tbl: pa.Table) -> pa.Table:
        return finalize_blob_query_table(
            tbl,
            user_requested_row_id=self._user_requested_row_id(),
            blob_auto_row_id=self._blob_auto_row_id_enabled(),
            blob_paths=self._blob_paths,
        )

    def _restore_inner_blob_auto_row_id(self) -> None:
        if self._with_row_id is None and hasattr(self._inner, "_set_with_row_id"):
            self._inner._set_with_row_id(False)

    def _release_blob_auto_row_id(self) -> None:
        if self._blob_auto_row_id_active > 0:
            self._blob_auto_row_id_active -= 1
        if self._blob_auto_row_id_active == 0:
            self._restore_inner_blob_auto_row_id()

    def _clear_blob_auto_row_id(self) -> None:
        self._restore_inner_blob_auto_row_id()
        if self._with_row_id is None:
            self._blob_auto_row_id = False
            self._blob_paths = ()
            self._blob_row_id_prepared = False

    async def _maybe_add_blob_row_id(self, schema: Optional[pa.Schema] = None) -> bool:
        if self._table is None or self._with_row_id is not None:
            self._blob_auto_row_id = False
            self._blob_paths = ()
            return False

        if schema is None:
            schema = await self._table.schema()
        if not schema_has_blob_field(schema):
            self._blob_auto_row_id = False
            self._blob_paths = ()
            return False

        projection = self._query_projection()
        self._blob_auto_row_id = blob_auto_row_id_for_scan(
            schema,
            projection,
            with_row_id=self._with_row_id,
        )
        if not self._blob_auto_row_id:
            self._blob_paths = ()
            return False
        self._blob_paths = tuple(blob_v2_projection_sources(schema, projection).keys())
        self._inner.with_row_id()
        self._blob_auto_row_id_active += 1
        return True

    def _maybe_add_blob_row_id_sync(self, schema: Optional[pa.Schema] = None) -> bool:
        if self._table is None or self._with_row_id is not None:
            self._blob_auto_row_id = False
            self._blob_paths = ()
            return False

        if schema is None:
            schema = self._table._schema_sync()
        if not schema_has_blob_field(schema):
            self._blob_auto_row_id = False
            self._blob_paths = ()
            return False

        projection = self._query_projection()
        self._blob_auto_row_id = blob_auto_row_id_for_scan(
            schema,
            projection,
            with_row_id=self._with_row_id,
        )
        if not self._blob_auto_row_id:
            self._blob_paths = ()
            return False
        self._blob_paths = tuple(blob_v2_projection_sources(schema, projection).keys())
        self._inner.with_row_id()
        self._blob_auto_row_id_active += 1
        return True

    def _needs_lance_scanner(self) -> bool:
        if (
            "to_query_object" not in self.__dict__
            and type(self).to_query_object is _BUILTIN_ASYNC_TO_QUERY_OBJECT
        ):
            return (
                self._fragments is not None
                or self._fragment_ids is not None
                or bool(self._with_row_address)
            )
        return _query_needs_lance_scanner(self)

    async def _can_fetch_plain_legacy_blobs(self, blob_mode: BlobMode) -> bool:
        if (
            blob_mode != "bytes"
            or self._table is None
            or getattr(self, "_reranker", None) is not None
            or self._needs_lance_scanner()
            or not self._table._inner._is_native()
            or not _supports_blob_fetch(self._table, self._table._pushdown_operations)
        ):
            return False
        try:
            query = self.to_query_object()
        except NotImplementedError:
            return False
        return _query_is_plain_blob_scan(query)

    def select(self, columns: Union[List[str], Mapping[str, Union[str, Expr]]]) -> Self:
        """
        Return only the specified columns.

        By default a query will return all columns from the table.  However, this can
        have a very significant impact on latency.  LanceDb stores data in a columnar
        fashion.  This
        means we can finely tune our I/O to select exactly the columns we need.

        As a best practice you should always limit queries to the columns that you need.
        If you pass in a list of column names then only those columns will be
        returned.

        You can also use this method to create new "dynamic" columns based on your
        existing columns. For example, you may not care about "a" or "b" but instead
        simply want "a + b".  This is often seen in the SELECT clause of an SQL query
        (e.g. `SELECT a+b FROM my_table`).

        To create dynamic columns you can pass in a dictionary. A column will be
        returned for each entry in the map.  The key provides the name of the column.
        The value is an SQL string or an :class:`~lancedb.expr.Expr` that specifies
        how the column is calculated.

        For example, an SQL query might state `SELECT a + b AS combined, c`.  The
        equivalent input to this method would be `{"combined": "a + b", "c": "c"}`.

        Columns will always be returned in the order given, even if that order is
        different than the order used when adding the data.
        """
        if isinstance(columns, list) and all(isinstance(c, str) for c in columns):
            self._inner.select_columns(columns)
            self._select_projection = list(columns)
        elif isinstance(columns, Mapping):
            _validate_projection_dict(columns)
            if (
                columns
                and all(isinstance(v, Expr) for v in columns.values())
                and hasattr(self._inner, "select_expr")
            ):
                self._inner.select_expr([(k, v._inner) for k, v in columns.items()])
            else:
                self._inner.select(
                    [
                        (k, v.to_sql() if isinstance(v, Expr) else v)
                        for k, v in columns.items()
                    ]
                )
            self._select_projection = dict(columns)
        else:
            raise TypeError("columns must be a list of column names or a dict")
        if self._blob_auto_row_id_active == 0 and (
            self._blob_auto_row_id or self._blob_row_id_prepared
        ):
            self._clear_blob_auto_row_id()
        return self

    def with_row_id(self) -> Self:
        """
        Include the _rowid column in the results.
        """
        self._with_row_id = True
        self._inner.with_row_id()
        return self

    def with_row_address(self, with_row_address: bool = True) -> Self:
        """
        Include the _rowaddr column in scanner-backed plain query results.
        """
        self._with_row_address = with_row_address
        return self

    def with_fragments(self, fragments: Any) -> Self:
        """Restrict an embedded plain-scan blob query to the given Lance fragments.

        Fragment selection is supported only when ``to_pandas()`` uses the
        embedded Lance plain-scan path: the table is an embedded, non-memory
        Lance dataset, the query is a plain scan (no vector, full-text, take,
        postfilter, or ordering), and the selected output includes a blob
        column. The constraint is preserved when converting between async
        query types. Other terminals and remote tables raise
        ``NotImplementedError`` before scanning instead of silently scanning
        the full table. Blob-specific ``to_pandas()`` fallbacks keep their
        existing validation errors. Use ``fragment_ids()`` instead when
        ``scan_in_order(True)`` is set; fragment objects cannot be validated
        against the pinned dataset version.
        """
        self._fragments = fragments
        return self

    def fragment_ids(self, fragment_ids: List[int]) -> Self:
        """Restrict an embedded plain-scan blob query to the given fragment ids.

        Fragment selection uses the same supported ``to_pandas()`` path as
        ``with_fragments()``. On that path, an empty list selects no rows and
        missing ids raise ``ValueError``. Other terminals and remote tables
        raise ``NotImplementedError`` before scanning instead of silently
        scanning the full table. Blob-specific ``to_pandas()`` fallbacks keep
        their existing validation errors.
        """
        self._fragment_ids = fragment_ids
        return self

    async def to_result(
        self, *, track_total_hits: bool | int = False
    ) -> AsyncQueryResult:
        """Stream one execution and read its final metadata after successful EOF.

        For example, `async with await query.to_result(track_total_hits=1000) as r`
        exposes `r.batches` and the nonblocking accessor `r.metadata()`.
        """
        self._ensure_scan_memory_bounds_supported()
        track, cap = _result_tracking(track_total_hits, self._table)
        _validate_result_scan(self)
        is_paginated = self._has_pagination()
        if (
            isinstance(self, AsyncHybridQuery)
            or getattr(self, "_reranker", None) is not None
        ):
            if is_paginated:
                if self._page_size is None:
                    raise ValueError(
                        "page_token() and max_results() require "
                        "paginate(page_size) to be configured"
                    )
                if self._explicit_limit or self._explicit_offset:
                    raise ValueError(
                        "paginate() cannot be combined with explicit limit() or "
                        "offset(); use max_results() for a total cap"
                    )
                raise PaginationUnsupportedError(
                    "hybrid and reranked queries do not support cursor pagination"
                )
            if track:
                raise UnsupportedMetadata(
                    "total_hits is unavailable for hybrid or reranked queries"
                )
            return AsyncQueryResult(None, await self.to_batches())
        added_blob_row_id = False
        if is_paginated:
            self._clear_blob_auto_row_id()
        elif not self._blob_row_id_prepared:
            if self._needs_query_snapshot("lazy"):
                self = await self._with_query_snapshot()
            added_blob_row_id = await self._maybe_add_blob_row_id()
        try:
            return AsyncQueryResult(await self._inner.execute_with_metadata(track, cap))
        finally:
            if added_blob_row_id:
                self._release_blob_auto_row_id()

    async def to_page(self, *, track_total_hits: bool | int = False) -> QueryPage:
        """Execute one page of a cursor-paginated query.

        Requires :meth:`paginate` to be configured on the query.
        """
        if not self._has_pagination():
            raise ValueError("to_page() requires paginate(page_size) to be configured")
        async with await self.to_result(track_total_hits=track_total_hits) as result:
            batches = [batch async for batch in result]
            schema = result._schema()
            metadata = result.metadata()
        return QueryPage(
            batches=batches,
            schema=schema,
            next_page_token=metadata.next_page_token,
            metadata=metadata,
        )

    async def to_batches(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> AsyncRecordBatchReader:
        """
        Execute the query and return the results as an Apache Arrow RecordBatchReader.

        A remote table decodes batches as they arrive when the server streams
        query results. If the response stops partway, reading raises
        [ResponseInterruptedError][lancedb.remote.errors.ResponseInterruptedError]
        after the batches already returned, which are valid but incomplete.

        Parameters
        ----------

        max_batch_length: Optional[int]
            The maximum number of selected records in a single RecordBatch object.
            If not specified, a default batch length is used.
            It is possible for batches to be smaller than the provided length if the
            underlying data is stored in smaller chunks.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
            The timeout also covers reading the batches, so consuming them
            slowly can exceed it.
        blob_mode: str, default "lazy"
            ``"lazy"`` keeps blob v2 descriptors and auto row ids for manual
            fetches. ``"descriptions"`` omits auto row ids. ``"bytes"`` fetches
            supported row-addressable blob payloads one batch at a time, without
            requiring pylance. An Embedded reader keeps the query's snapshot
            for subsequent blob reads. Bytes mode has the same restrictions
            as :meth:`to_arrow`.

        Examples
        --------
        Use ``async for batch in await query.to_batches(blob_mode="bytes")``
        to stream blob payloads and convert each batch with ``batch.to_pandas()``.
        """
        self._reject_paginated_terminal()
        self._ensure_scan_memory_bounds_supported()
        query, blob_sources, schema, _ = await self._prepare_blob_execution(blob_mode)
        return await query._to_batches_prepared(
            max_batch_length=max_batch_length,
            timeout=timeout,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            schema=schema,
        )

    async def _to_batches_prepared(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        blob_sources: dict[str, str],
        schema: Optional[pa.Schema] = None,
    ) -> AsyncRecordBatchReader:
        # Read once: a later select() must not change the columns of this reader.
        keep_row_id = self._user_requested_row_id()
        if blob_mode == "descriptions":
            reader = await self._execute_batches(
                max_batch_length=max_batch_length,
                timeout=timeout,
                blob_sources={},
                schema=schema,
                prepare_blob_row_id=False,
            )
        else:
            reader = await self._execute_batches(
                max_batch_length=max_batch_length,
                timeout=timeout,
                blob_sources=blob_sources if blob_mode == "bytes" else {},
                schema=schema,
            )
        if blob_mode == "lazy":
            return reader

        async def convert(tbl: pa.Table) -> pa.Table:
            if blob_mode != "descriptions" and not (
                blob_mode == "bytes" and blob_sources
            ):
                tbl = self._finalize_blob_query_table(tbl)
            tbl = await self._apply_arrow_blob_mode(tbl, blob_mode, blob_sources)
            if not keep_row_id and "_rowid" in tbl.column_names:
                tbl = tbl.drop_columns(["_rowid"])
            return tbl

        result_schema = (
            await convert(pa.Table.from_batches([], schema=reader.schema))
        ).schema

        async def batches():
            async for batch in reader:
                tbl = await convert(pa.Table.from_batches([batch]))
                for converted in tbl.to_batches():
                    yield converted

        return AsyncRecordBatchReader._from_batches(result_schema, batches())

    async def _execute_eager(
        self,
        *,
        timeout: Optional[timedelta] = None,
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        """Execute with the native eager collector used by ``to_arrow``."""
        self._reject_paginated_terminal()
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("to_arrow()")
        added_blob_row_id = False
        if not self._blob_row_id_prepared:
            added_blob_row_id = await self._maybe_add_blob_row_id(schema=schema)
        try:
            reader = await self._execution_inner(schema).execute_to_reader(
                None, timeout
            )
        finally:
            if added_blob_row_id:
                self._release_blob_auto_row_id()
        return pa.Table.from_batches(reader, schema=reader.schema)

    def _execute_eager_sync(
        self,
        *,
        timeout: Optional[timedelta] = None,
    ) -> pa.Table:
        """Execute with the synchronous native eager collector."""
        self._reject_paginated_terminal()
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("to_arrow()")
        added_blob_row_id = False
        if not self._blob_row_id_prepared:
            added_blob_row_id = self._maybe_add_blob_row_id_sync()
        try:
            reader = self._execution_inner(None).execute_to_reader_sync(None, timeout)
        finally:
            if added_blob_row_id:
                self._release_blob_auto_row_id()
        return pa.Table.from_batches(reader, schema=reader.schema)

    async def _execute_batches(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_sources: Optional[dict[str, str]] = None,
        schema: Optional[pa.Schema] = None,
        prepare_blob_row_id: bool = True,
    ) -> AsyncRecordBatchReader:
        self._reject_paginated_terminal()
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("to_batches()")
        if (
            blob_sources
            and not self._user_requested_row_id()
            and await self._can_fetch_plain_legacy_blobs("bytes")
        ):
            # Build a separate query so the hidden row id needed for byte
            # conversion cannot leak into later executions of this builder.
            query = self.to_query_object()
            query.with_row_id = True
            if self._table is None:
                raise RuntimeError("blob query is not bound to a table")
            row_id_query = self._table._sync_query_to_async(query)
            return await row_id_query._execute_batches(
                max_batch_length=max_batch_length,
                timeout=timeout,
                schema=schema,
            )
        added_blob_row_id = False
        if prepare_blob_row_id and not self._blob_row_id_prepared:
            added_blob_row_id = await self._maybe_add_blob_row_id(schema=schema)
        try:
            return AsyncRecordBatchReader(
                await self._execution_inner(schema).execute(
                    max_batch_length=max_batch_length, timeout=timeout
                )
            )
        finally:
            if added_blob_row_id:
                self._release_blob_auto_row_id()

    def _execution_inner(
        self, schema: Optional[pa.Schema]
    ) -> Union[LanceQuery, LanceVectorQuery, LanceTakeQuery, LanceFTSQuery]:
        """Return the native query that ``_execute_*`` runs.

        ``schema`` is the table schema, or None when the caller does not have it.
        """
        return self._inner

    async def output_schema(self) -> pa.Schema:
        """
        Return the output schema for the query

        This does not execute the query.
        """
        self._ensure_scan_memory_bounds_supported()
        if self._has_pagination():
            self._clear_blob_auto_row_id()
        elif self._blob_auto_row_id and self._blob_auto_row_id_active == 0:
            self._restore_inner_blob_auto_row_id()
        return await self._inner.output_schema()

    def _uses_builtin_to_arrow(self) -> bool:
        return (
            "to_arrow" not in self.__dict__
            and type(self).to_arrow is _BUILTIN_ASYNC_TO_ARROW
        )

    def _uses_builtin_to_batches(self) -> bool:
        return (
            "to_batches" not in self.__dict__
            and type(self).to_batches is _BUILTIN_ASYNC_TO_BATCHES
        )

    async def _validated_blob_sources(
        self,
        blob_mode: BlobMode,
        schema: Optional[pa.Schema] = None,
    ) -> dict[str, str]:
        """Map projected blob outputs to their source columns.

        Bytes mode is checked here, before the query runs.
        """
        validate_blob_mode(blob_mode)
        # Lazy needs no mapping, and skipping it saves remote tables a request.
        if blob_mode == "lazy" or self._table is None:
            return {}
        if schema is None:
            schema = await self._table.schema()
        if not schema_has_blob_field(schema):
            return {}
        projection = self._query_projection()
        blob_sources = blob_projection_sources(
            schema,
            projection,
            include_legacy=await self._can_fetch_plain_legacy_blobs(blob_mode),
        )
        if blob_mode != "bytes":
            return blob_sources
        reject_unfetchable_blob_columns(schema, projection, blob_sources)
        if blob_sources and not _supports_blob_fetch(
            self._table, self._table._pushdown_operations
        ):
            raise _blob_bytes_without_snapshot_error()
        if self._table._inner._is_native():
            reject_unmatched_blob_outputs(
                await self._blob_output_schema(), blob_sources
            )
        return blob_sources

    def _needs_query_snapshot(self, blob_mode: BlobMode) -> bool:
        if self._table is None or self._blob_query_snapshot_bound:
            return False
        return _needs_read_snapshot(self._table) or (
            blob_mode == "bytes"
            and self._table._inner._is_native()
            and _supports_blob_fetch(self._table, self._table._pushdown_operations)
        )

    async def _with_query_snapshot(self) -> Self:
        # Keep the schema, result rows, and deferred blob reads on one snapshot.
        query = copy(self)
        query._table = copy(self._table)
        query._table._inner = await self._table._inner._query_snapshot()
        query._inner = self._inner._on_query_snapshot(query._table._inner)
        query._blob_auto_row_id_active = 0
        if not query._blob_row_id_prepared:
            query._clear_blob_auto_row_id()
        query._blob_query_snapshot_bound = True
        return query

    async def _prepare_blob_execution(
        self,
        blob_mode: BlobMode,
        schema: Optional[pa.Schema] = None,
        has_blob_columns: Optional[bool] = None,
    ) -> tuple[Self, dict[str, str], Optional[pa.Schema], Optional[bool]]:
        validate_blob_mode(blob_mode)
        query = self
        if self._needs_query_snapshot(blob_mode):
            query = await self._with_query_snapshot()
            # Any precomputed schema belonged to the caller's live handle.
            schema = None
            has_blob_columns = None
        # Lazy needs no mapping, and skipping it saves remote tables a request.
        if blob_mode == "lazy" or query._table is None:
            return query, {}, schema, has_blob_columns
        if has_blob_columns is False:
            return query, {}, schema, False
        if schema is None:
            schema = await query._table.schema()
        if has_blob_columns is None:
            has_blob_columns = schema_has_blob_field(schema)
        if not has_blob_columns:
            return query, {}, schema, False
        return (
            query,
            await query._validated_blob_sources(blob_mode, schema=schema),
            schema,
            True,
        )

    async def _blob_output_schema(self) -> pa.Schema:
        return await self.output_schema()

    async def _apply_arrow_blob_mode(
        self, tbl: pa.Table, blob_mode: BlobMode, blob_sources: dict[str, str]
    ) -> pa.Table:
        if blob_mode == "lazy":
            return tbl
        if blob_mode == "descriptions":
            return strip_auto_row_ids(tbl, blob_sources)
        reject_unmatched_blob_outputs(tbl.schema, blob_sources)
        if not blob_sources:
            return tbl
        if self._table is not None and not self._table._inner._is_native():
            version, identity = _remote_blob_snapshot(tbl.schema)

            async def fetch_blobs(column, row_ids):
                return await self._table._inner.fetch_blobs(
                    column, row_ids, version=version, snapshot_identity=identity
                )
        else:
            fetch_blobs = self._table.fetch_blobs
        return await replace_blob_columns_with_bytes(tbl, blob_sources, fetch_blobs)

    async def _to_arrow_with_blob_sources(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        schema: Optional[pa.Schema] = None,
        has_blob_columns: Optional[bool] = None,
    ) -> tuple[pa.Table, dict[str, str]]:
        self._ensure_scan_memory_bounds_supported()
        (
            query,
            blob_sources,
            schema,
            has_blob_columns,
        ) = await self._prepare_blob_execution(
            blob_mode, schema=schema, has_blob_columns=has_blob_columns
        )
        if blob_mode == "bytes" and blob_sources:
            if query._uses_builtin_to_batches():
                reader = await query._to_batches_prepared(
                    timeout=timeout,
                    blob_mode=blob_mode,
                    blob_sources=blob_sources,
                    schema=schema,
                )
            else:
                reader = await query.to_batches(timeout=timeout, blob_mode=blob_mode)
            return (
                pa.Table.from_batches(await reader.read_all(), schema=reader.schema),
                blob_sources,
            )
        if blob_mode != "lazy" and (
            not query._uses_builtin_to_batches() or has_blob_columns is not False
        ):
            if query._uses_builtin_to_batches():
                batch_iter = await query._to_batches_prepared(
                    timeout=timeout,
                    blob_mode="lazy",
                    blob_sources={},
                    schema=schema,
                )
            else:
                batch_iter = await query.to_batches(timeout=timeout)
            tbl = query._finalize_blob_query_table(
                pa.Table.from_batches(
                    await batch_iter.read_all(), schema=batch_iter.schema
                )
            )
        else:
            tbl = query._finalize_blob_query_table(
                await query._execute_eager(timeout=timeout, schema=schema)
            )
        return (
            await query._apply_arrow_blob_mode(tbl, blob_mode, blob_sources),
            blob_sources,
        )

    async def _to_arrow_prepared(
        self,
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        tbl, _ = await self._to_arrow_with_blob_sources(
            timeout=timeout, blob_mode=blob_mode, schema=schema
        )
        return tbl

    async def to_arrow(
        self,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
    ) -> pa.Table:
        """
        Execute the query and collect the results into an Apache Arrow Table.

        This method will collect all results into memory before returning.  If
        you expect a large number of results, you may want to use
        [to_batches][lancedb.query.AsyncQueryBase.to_batches]

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
        blob_mode: str, default "lazy"
            ``"lazy"`` returns blob v2 descriptors that carry the row id
            ``fetch_blobs`` reads. ``"descriptions"`` returns them without it.
            ``"bytes"`` returns payload bytes for supported row-addressable blob
            columns and raises for blobs inside lists.
            Embedded byte reads use the query's snapshot, even if the table
            handle changes while consuming the results.
            Enterprise queries fetch bytes at the version reported by the query
            response. Namespace query pushdown refuses ``"bytes"``.
        """
        self._reject_paginated_terminal()
        return await self._to_arrow_prepared(timeout=timeout, blob_mode=blob_mode)

    async def to_list(
        self,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
        parse_json: bool = False,
    ) -> List[dict]:
        """
        Execute the query and return the results as a list of dictionaries.

        Each list entry is a dictionary with the selected column names as keys,
        or all table columns if `select` is not called. The vector and the "_distance"
        fields are returned whether or not they're explicitly selected.

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
        blob_mode: str, default "lazy"
            Passed through to :meth:`to_arrow`.
        parse_json: bool
            If True, parse values in JSON columns into native Python objects.
            Defaults to False, returning JSON values as strings.

        Examples
        --------
        >>> import asyncio
        >>> import lancedb
        >>> import pyarrow as pa
        >>> async def example():
        ...     metadata = {b"ARROW:extension:name": b"arrow.json"}
        ...     field = pa.field("metadata", pa.string(), metadata=metadata)
        ...     db = await lancedb.connect_async("memory://")
        ...     table = await db.create_table(
        ...         "json_to_list", [{"metadata": '{"source":"api"}'}],
        ...         schema=pa.schema([field]),
        ...     )
        ...     query = table.query()
        ...     assert await query.to_list() == [{"metadata": '{"source":"api"}'}]
        ...     parsed = await query.to_list(parse_json=True)
        ...     assert parsed == [{"metadata": {"source": "api"}}]
        >>> asyncio.run(example())
        """
        return _to_pylist(
            await self.to_arrow(timeout=timeout, blob_mode=blob_mode), parse_json
        )

    async def to_pandas(
        self,
        flatten: Optional[Union[int, bool]] = None,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
        **kwargs,
    ) -> "pd.DataFrame":
        """
        Execute the query and collect the results into a pandas DataFrame.

        This method will collect all results into memory before returning.  If you
        expect a large number of results, you may want to use
        [to_batches][lancedb.query.AsyncQueryBase.to_batches] and convert each batch to
        pandas separately.

        Examples
        --------

        >>> import asyncio
        >>> from lancedb import connect_async
        >>> async def doctest_example():
        ...     conn = await connect_async("./.lancedb")
        ...     table = await conn.create_table("my_table", data=[{"a": 1, "b": 2}])
        ...     async for batch in await table.query().to_batches():
        ...         batch_df = batch.to_pandas()
        >>> asyncio.run(doctest_example())

        Parameters
        ----------
        flatten: Optional[Union[int, bool]]
            If flatten is True, flatten all nested columns.
            If flatten is an integer, flatten the nested columns up to the
            specified depth.
            If unspecified, do not flatten the nested columns.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
        blob_mode: str, default "lazy"
            Controls how blob columns are returned. Local blob v2 queries support
            ``"bytes"`` and ``"descriptions"`` without pylance. Eligible local
            plain scans also support ``"bytes"`` for row-addressable legacy blob
            columns without pylance. Other local blob v2 queries return
            descriptors in ``"lazy"`` and ``"descriptions"`` modes, or payloads
            in ``"bytes"`` mode, through :meth:`to_arrow`.
            Enterprise queries support ``"bytes"`` at the query response's
            snapshot and ``"descriptions"`` without payload reads. Remote
            ``"lazy"`` handles are not supported.
        **kwargs
            Forwarded to pyarrow.Table.to_pandas after query execution and
            optional flattening.
        """
        self._reject_paginated_terminal()
        validate_blob_mode(blob_mode)
        self._ensure_scan_memory_bounds_supported()
        if self._table is not None and not self._table._inner._is_native():
            await self._validated_blob_sources(blob_mode)
            if blob_mode == "bytes":
                tbl = await self.to_arrow(timeout=timeout, blob_mode=blob_mode)
                return flatten_columns(tbl, flatten).to_pandas(**kwargs)
            return await self._remote_to_pandas(
                flatten=flatten, timeout=timeout, blob_mode=blob_mode, **kwargs
            )

        query = self
        if self._needs_query_snapshot(blob_mode):
            query = await self._with_query_snapshot()
        table_schema = await query._table.schema() if query._table is not None else None
        has_blob_columns = table_schema is None or schema_has_blob_field(table_schema)
        if (
            has_blob_columns
            and hasattr(query._inner, "output_schema")
            and schema_has_blob_field(await query.output_schema())
        ):
            if (flatten is None or blob_mode != "lazy") and timeout is None:
                df = await query._plain_scan_to_pandas(
                    blob_mode, flatten=flatten, _schema=table_schema, **kwargs
                )
                if df is not None:
                    return df
            if query._needs_lance_scanner():
                raise _unsupported_blob_pandas_error(
                    "this query shape cannot use Lance native pandas conversion"
                )

        arrow_mode: BlobMode = "descriptions" if blob_mode == "lazy" else blob_mode
        validated_blob_sources: Optional[dict[str, str]] = None
        if query._uses_builtin_to_arrow():
            tbl, validated_blob_sources = await query._to_arrow_with_blob_sources(
                timeout=timeout,
                blob_mode=arrow_mode,
                schema=table_schema,
                has_blob_columns=has_blob_columns,
            )
        elif not has_blob_columns and not _accepts_blob_mode(query.to_arrow):
            # Older subclasses may not accept blob_mode. Omit it when the table
            # has no blob columns, then still validate the actual result schema.
            tbl = await query.to_arrow(timeout=timeout)
            if arrow_mode == "bytes":
                reject_unmatched_blob_outputs(tbl.schema, {})
        else:
            tbl = await query.to_arrow(timeout=timeout, blob_mode=arrow_mode)
        if blob_mode == "lazy" and schema_has_blob_field(tbl.schema):
            if (
                validated_blob_sources is not None
                and has_blob_columns
                and arrow_mode == "descriptions"
            ):
                has_v2_source = bool(validated_blob_sources)
            else:
                has_v2_source = bool(
                    await query._validated_blob_sources(
                        "descriptions",
                        schema=table_schema if has_blob_columns else None,
                    )
                )
            if not has_v2_source:
                raise _unsupported_blob_pandas_error(
                    "the query has no fetchable blob v2 source"
                )
        return flatten_columns(tbl, flatten).to_pandas(**kwargs)

    async def _remote_to_pandas(
        self,
        *,
        flatten: Optional[Union[int, bool]],
        timeout: Optional[timedelta],
        blob_mode: BlobMode,
        **kwargs,
    ) -> "pd.DataFrame":
        tbl = await self.to_arrow(timeout=timeout)
        return _finish_remote_pandas(
            tbl,
            blob_mode=blob_mode,
            blob_paths=self._blob_paths,
            flatten=flatten,
            **kwargs,
        )

    async def _plain_scan_to_pandas(
        self,
        blob_mode: BlobMode,
        flatten: Optional[Union[int, bool]] = None,
        *,
        _schema: Optional[pa.Schema] = None,
        **kwargs,
    ) -> Optional["pd.DataFrame"]:
        if self._table is None:
            return None
        if _plain_scan_bypasses_querytable_pushdown(self._table):
            return None

        query = self.to_query_object()
        if not _query_is_plain_scan(query):
            return None

        schema = await self._table.schema() if _schema is None else _schema
        blob_auto_row_id = blob_auto_row_id_for_scan(
            schema,
            query.columns,
            with_row_id=self._with_row_id,
        )
        blob_sources = (
            blob_projection_sources(
                schema,
                query.columns,
                include_legacy=await self._can_fetch_plain_legacy_blobs(blob_mode),
            )
            if blob_mode == "bytes"
            else {}
        )
        if blob_mode == "bytes":
            reject_unfetchable_blob_columns(schema, query.columns, blob_sources)
        # Remote and in-memory tables have no Lance dataset to scan.
        if not self._table._inner._is_native() or (
            get_uri_scheme(await self._table.uri()) == "memory"
        ):
            return None
        if not self._needs_lance_scanner() and (
            (blob_mode == "bytes" and blob_sources)
            or (
                blob_mode == "descriptions"
                and blob_v2_projection_sources(schema, query.columns)
            )
        ):
            return None
        try:
            dataset = await self._table.to_lance()
        except ImportError as err:
            raise _unsupported_blob_pandas_error(str(err)) from err
        if _has_scan_memory_bounds(
            query.io_buffer_size,
            query.batch_readahead,
            query.fragment_readahead,
            query.batch_size_bytes,
        ):
            # Validate RTE against the exact opened dataset snapshot so a
            # concurrent enable_rte cannot race past this guard.
            has_rte_spec = await self._table._inner._has_rte_spec(dataset.version)
            if query.use_rte is True and not has_rte_spec:
                raise ValueError(
                    "use_rte(True) was set but the table has no RTE write spec; "
                    "install one with enable_rte or leave use_rte unset"
                )
            if query.use_rte is True or (query.use_rte is None and has_rte_spec):
                raise NotImplementedError(_RTE_SCAN_MEMORY_ERROR)
        scanner = dataset.scanner(
            **_scanner_kwargs_for_query(
                query,
                "descriptions" if blob_sources else blob_mode,
                dataset,
                with_row_id=query.with_row_id or blob_auto_row_id or bool(blob_sources),
            )
        )
        return await _finish_plain_scan_pandas_async(
            scanner,
            blob_mode=blob_mode,
            blob_sources=blob_sources,
            fetch_blobs=self._table.fetch_blobs,
            strip_auto_row_id=not self._user_requested_row_id(),
            flatten=flatten,
            **kwargs,
        )

    async def to_polars(
        self,
        timeout: Optional[timedelta] = None,
    ) -> "pl.DataFrame":
        """
        Execute the query and collect the results into a Polars DataFrame.

        JSON columns become strings, UUID columns become binary values and fixed-shape
        tensors become arrays. Maps become lists of ``key`` and ``value`` structs, and
        ``float16`` values become ``float32``. Dictionaries of strings become
        categoricals, and those of other types become plain values.
        An Enum column with values outside its categories becomes categorical.

        This method will collect all results into memory before returning.  If you
        expect a large number of results, you may want to use
        [to_batches][lancedb.query.AsyncQueryBase.to_batches] and convert each batch to
        polars separately.

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.

        Examples
        --------

        >>> import asyncio
        >>> import polars as pl
        >>> from lancedb import connect_async
        >>> async def doctest_example():
        ...     conn = await connect_async("./.lancedb")
        ...     table = await conn.create_table("my_table", data=[{"a": 1, "b": 2}])
        ...     async for batch in await table.query().to_batches():
        ...         batch_df = pl.from_arrow(batch)
        >>> asyncio.run(doctest_example())
        """
        return arrow_to_polars(await self.to_arrow(timeout=timeout))

    async def to_pydantic(
        self,
        model: Type[LanceModel],
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> List[LanceModel]:
        """
        Convert results to a list of pydantic models.

        If ``model`` sets ``extra="forbid"``, columns the query adds, such as
        ``_distance`` and ``_score``, are left out unless a field reads them, for
        example ``distance: float = Field(default=0.0, validation_alias="_distance")``.

        Nested models are stored under their field names. A nested model that
        uses aliases needs ``populate_by_name=True`` (or ``validate_by_name=True``)
        in its ``model_config`` to be read back.

        Arrow maps with duplicate keys raise ``ValueError`` when converted
        to dictionaries. Resolve duplicate keys before converting to models,
        or use ``to_arrow()`` to preserve every map entry.

        Models with [Blob][lancedb.pydantic.Blob] fields require
        ``blob_mode="bytes"`` for top-level and struct-nested blob columns.
        Calling ``to_pydantic()`` with ``blob_mode="lazy"`` (the default) or
        ``blob_mode="descriptions"`` raises ``ValueError`` (``ValidationError``)
        when returned rows contain blob descriptors for a ``Blob`` field on
        ``model`` (empty results return ``[]``). Blobs inside lists cannot be
        materialized with ``blob_mode="bytes"``; use ``to_arrow()`` or
        ``to_list()`` to read their descriptors.

        Parameters
        ----------
        model : Type[LanceModel]
            The pydantic model to use.
        timeout : timedelta, optional
            The maximum time to wait for the query to complete.
            If None, wait indefinitely.
        blob_mode : str, default "lazy"
            Controls how blob columns are read before building models. Pass
            ``"bytes"`` to materialize top-level and struct-nested blob columns
            into ``Blob`` fields. ``"lazy"`` and ``"descriptions"`` return blob
            descriptors and raise ``ValueError`` if ``model`` maps them to
            ``Blob`` fields.

        Returns
        -------
        list[LanceModel]
        """
        self._reject_paginated_terminal()
        validate_blob_mode(blob_mode)
        if self._needs_query_snapshot(blob_mode):
            self = await self._with_query_snapshot()
        tbl = (
            await self.to_arrow(timeout=timeout)
            if blob_mode == "lazy"
            else await self.to_arrow(timeout=timeout, blob_mode=blob_mode)
        )
        generated = _unread_generated_columns(model, tbl.column_names)
        if generated and self._table is not None:
            # A table may store its own column under one of these names.
            generated -= set((await self._table.schema()).names)
        return _table_to_models(model, tbl.drop_columns(list(generated)))

    async def explain_plan(self, verbose: Optional[bool] = False):
        """Return the execution plan for this query.

        Examples
        --------
        >>> import asyncio
        >>> from lancedb import connect_async
        >>> async def doctest_example():
        ...     conn = await connect_async("./.lancedb")
        ...     table = await conn.create_table("my_table", [{"vector": [99.0, 99.0]}])
        ...     plan = await table.query().nearest_to([1.0, 2.0]).explain_plan(True)
        ...     print(plan)
        >>> asyncio.run(doctest_example()) # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
        ProjectionExec: expr=[vector@0 as vector, _distance@2 as _distance]
          GlobalLimitExec: skip=0, fetch=10
            FilterExec: _distance@2 IS NOT NULL
              SortExec: TopK(fetch=1), expr=[_distance@2 ASC NULLS LAST, _rowid@1 ASC NULLS LAST], preserve_partitioning=[false]
                KNNVectorDistance: metric=l2
                  LanceRead: uri=..., projection=[vector], num_fragments=..., ...
        <BLANKLINE>
        <BLANKLINE>

        Parameters
        ----------
        verbose : bool, default False
            Use a verbose output format.

        Returns
        -------
        plan : str
        """  # noqa: E501
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("explain_plan()")
        return await self._inner.explain_plan(verbose)

    async def analyze_plan(
        self, distributed_metrics: AnalyzePlanDistributedMetrics = "aggregate"
    ) -> str:
        """Execute the query and display with runtime metrics.

        On a namespace connection with ``"QueryTable"`` pushdown,
        ``analyze_plan()`` is rejected on branch and pinned-version
        (checked-out) handles: the namespace QueryTable protocol has
        no plan-analysis operation, so analysis could only execute in
        Embedded, bypassing server authorization and auditing for
        that snapshot. Use ``explain_plan()`` to inspect the plan
        without executing the query, disable QueryTable pushdown to
        analyze the snapshot in Embedded, or run ``analyze_plan()``
        on the main branch's latest version.

        Parameters
        ----------
        distributed_metrics : Literal["aggregate", "per_worker", "full"]
            Defaults to "aggregate".
            How distributed worker metrics are displayed for remote query plans.

        Returns
        -------
        plan : str
        """
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("analyze_plan()")
        if self._table is not None:
            # analyze_plan executes in Embedded; on a branch or pinned
            # handle with QueryTable pushdown configured that would bypass
            # server authorization (the protocol has no analysis operation).
            self._table._ensure_analyze_plan_allowed()
        return await self._inner.analyze_plan(distributed_metrics)


_BUILTIN_ASYNC_TO_ARROW = AsyncQueryBase.to_arrow
_BUILTIN_ASYNC_TO_BATCHES = AsyncQueryBase.to_batches
_BUILTIN_ASYNC_TO_QUERY_OBJECT = AsyncQueryBase.to_query_object


class AsyncStandardQuery(AsyncQueryBase):
    """
    Base class for "standard" async queries (all but take currently)
    """

    def __init__(
        self,
        inner: Union[LanceQuery, LanceVectorQuery],
        table: Optional["AsyncTable"] = None,
    ):
        """
        Construct an AsyncStandardQuery

        This method is not intended to be called directly.  Instead, use the
        [AsyncTable.query][lancedb.table.AsyncTable.query] method to create a query.
        """
        super().__init__(inner, table)

    def where(self, predicate: Union[str, Expr]) -> Self:
        """
        Only return rows matching the given predicate

        The predicate can be a SQL string or a type-safe
        :class:`~lancedb.expr.Expr` built with :func:`~lancedb.expr.col`
        and :func:`~lancedb.expr.lit`.

        Examples
        --------

        >>> predicate = "x > 10"
        >>> predicate = "y > 0 AND y < 100"
        >>> predicate = "x > 5 OR y = 'test'"
        >>> predicate = "ST_Intersects(geom, ST_GeomFromText('POINT (1 2)'))"

        Filtering performance can often be improved by creating a scalar index
        on the filter column(s). Spatial predicates on GeoArrow columns use an
        [RTree][lancedb.index.RTree] index.

        Calling this multiple times combines the filters with a logical AND
        rather than replacing the previous filter.
        """
        if isinstance(predicate, Expr):
            self._inner.where_expr(predicate._inner)
        else:
            self._inner.where(predicate)
        return self

    def limit(self, limit: int) -> Self:
        """
        Set the maximum number of results to return.

        By default, a plain search has no limit.  If this method is not
        called then every valid row from the table will be returned.

        Parameters
        ----------
        limit: int
            The maximum number of results to return. The value must be a
            non-negative integer up to 4294967295 (2**32 - 1). Integer-like
            objects implementing ``__index__``, such as NumPy integers, are
            accepted. Booleans are rejected.

        Raises
        ------
        ValueError
            If the value is negative, a boolean, or not integer-like.
        OverflowError
            If the value exceeds 4294967295 (2**32 - 1).
        """
        limit = _validate_u32_query_option(limit, "limit")
        self._explicit_limit = True
        self._inner.limit(limit)
        return self

    def offset(self, offset: int) -> Self:
        """
        Set the offset for the results.

        Parameters
        ----------
        offset: int
            The offset to start fetching results from.
            The value must be a non-negative integer up to 4294967295
            (2**32 - 1). Integer-like objects implementing ``__index__``, such
            as NumPy integers, are accepted. Booleans are rejected.

        Raises
        ------
        ValueError
            If the value is negative, a boolean, or not integer-like.
        OverflowError
            If the value exceeds 4294967295 (2**32 - 1).
        """
        offset = _validate_u32_query_option(offset, "offset")
        self._explicit_offset = True
        self._inner.offset(offset)
        return self

    def paginate(
        self,
        page_size: int,
        *,
        page_token: Optional[str] = None,
        max_results: Optional[int] = None,
    ) -> Self:
        """Enable snapshot-bound cursor pagination.

        Execute paginated queries with :meth:`to_page` or :meth:`to_result`.
        Cannot be combined with explicit :meth:`limit` or :meth:`offset`;
        use ``max_results`` or :meth:`max_results` for a total cap across pages.
        """
        _validate_page_size(page_size)
        if page_token is not None:
            _validate_page_token(page_token)
        if max_results is not None:
            _validate_max_results(max_results)
        self._clear_blob_auto_row_id()
        self._page_size = page_size
        self._inner.paginate(page_size)
        if page_token is not None:
            self._page_token = page_token
            self._inner.page_token(page_token)
        if max_results is not None:
            self._max_results = max_results
            self._inner.max_results(max_results)
        return self

    def page_token(self, token: Optional[str]) -> Self:
        """Resume a cursor-paginated query from the previous page's token."""
        _validate_page_token(token)
        self._page_token = token
        self._inner.page_token(token)
        return self

    def max_results(self, max_results: int) -> Self:
        """Cap the total number of rows emitted across all pages."""
        _validate_max_results(max_results)
        self._max_results = max_results
        self._inner.max_results(max_results)
        return self

    def order_by(self, ordering: _OrderingInput = None) -> Self:
        """
        Set the ordering for the results.

        Parameters
        ----------
        ordering: Optional[Union[str, tuple, ColumnOrdering, dict, list]]
            The ordering to use for the results. Each entry can be a column
            name, a ``(column_name, "asc"|"desc")`` tuple, a
            [ColumnOrdering][lancedb.query.ColumnOrdering], or a dict with a
            ``column_name`` key. A bare tuple is a single direction pair, while
            a list contains separate orderings, so ``("a", "desc")`` sorts by
            ``a`` descending and ``["a", "desc"]`` sorts by both columns.
            Pass ``None`` or an empty list to clear the ordering.

        Examples
        --------
        >>> import lancedb
        >>> db = await lancedb.connect_async("memory://")  # doctest: +SKIP
        >>> table = await db.create_table(  # doctest: +SKIP
        ...     "ordering", [{"name": "b"}, {"name": "a"}]
        ... )
        >>> await table.query().order_by(["name"]).to_list()  # doctest: +SKIP
        [{'name': 'a'}, {'name': 'b'}]
        """
        normalized = _normalize_ordering(ordering)
        if normalized is None:
            self._inner.order_by(None)
        else:
            self._inner.order_by([o.model_dump() for o in normalized])
        return self

    def fast_search(self, enabled: bool = True) -> Self:
        """
        Control whether this query skips unindexed data.

        Skipping unindexed data (``True``) can make queries faster, but will miss
        any data that has not been indexed. Pass ``False`` to include unindexed
        rows when an Enterprise deployment enables fast search by default.

        !!! tip
            You can add new data into an existing index by calling
            [AsyncTable.optimize][lancedb.table.AsyncTable.optimize].

        Parameters
        ----------
        enabled : bool, default True
            ``True`` searches only indexed data. ``False`` includes unindexed
            rows.
        """
        self._inner.fast_search(enabled)
        return self

    def use_rte(self, enable: bool) -> Self:
        """
        Control RTE LSM read routing for this query.

        By default (unset), a query against a table with an RTE write spec (see
        [AsyncTable.enable_rte][lancedb.table.AsyncTable.enable_rte])
        is routed through the LSM scanner so it also returns data written via the
        ``merge_insert`` LSM path that has not yet been compacted into the base
        table (the active/frozen in-memory memtables and the SSTables),
        deduplicated by primary key; a table without a spec reads the base table.

        Parameters
        ----------
        enable : bool
            ``True`` forces the LSM scanner and errors if the table has no RTE
            write spec. ``False`` bypasses the RTE and reads the base table
            only, even when a spec is present.
        """
        self._inner.use_rte(enable)
        return self

    def use_scalar_index(self, enabled: bool = True) -> Self:
        """
        Control whether the filter may be evaluated with scalar indexes.

        By default, an Embedded query uses a scalar index on a filtered column
        when one is available. ``use_scalar_index(False)`` evaluates the filter
        by scanning the column data instead, which can be faster for reads
        that select a large share of the table, such as training-data loaders.
        This matches PyLance's ``use_scalar_index=False`` scanner option. The
        query returns the same rows either way, with one exception: with
        ``fast_search()`` on a table that is only partly indexed, the scalar index
        also limits results to indexed rows, so turning it off makes matching
        unindexed rows visible as well. Turn off ``fast_search()`` when comparing the
        index with a scan. Vector and full-text search
        indexes are not affected.

        LanceDB Enterprise tables do not support ``use_scalar_index(False)``
        yet and raise an error. Queries routed through the RTE scanner (see
        ``use_rte``) ignore it.

        Parameters
        ----------
        enabled : bool, default True
            ``False`` evaluates the filter without scalar indexes. ``True``
            keeps the default behavior.
        """
        self._inner.use_scalar_index(enabled)
        return self

    def postfilter(self) -> Self:
        """
        If this is called then filtering will happen after the search instead of
        before.
        By default filtering will be performed before the search.  This is how
        filtering is typically understood to work.  This prefilter step does add some
        additional latency.  Creating a scalar index on the filter column(s) can
        often improve this latency.  However, sometimes a filter is too complex or
        scalar indices cannot be applied to the column.  In these cases postfiltering
        can be used instead of prefiltering to improve latency.
        Post filtering applies the filter to the results of the search.  This
        means we only run the filter on a much smaller set of data.  However, it can
        cause the query to return fewer than `limit` results (or even no results) if
        none of the nearest results match the filter.
        Post filtering happens during the "refine stage" (described in more detail in
        @see {@link VectorQuery#refineFactor}).  This means that setting a higher refine
        factor can often help restore some of the results lost by post filtering.
        """
        self._inner.postfilter()
        return self


class AsyncQuery(AsyncStandardQuery):
    def __init__(self, inner: LanceQuery, table: Optional["AsyncTable"] = None):
        """
        Construct an AsyncQuery

        This method is not intended to be called directly.  Instead, use the
        [AsyncTable.query][lancedb.table.AsyncTable.query] method to create a query.
        """
        super().__init__(inner, table)
        self._inner = inner

    def with_row_address(self, with_row_address: bool = True) -> Self:
        """Include the ``_rowaddr`` column in Embedded base-table scans."""
        super().with_row_address(with_row_address)
        if self._table is not None and self._table._inner._is_native():
            self._inner._with_row_address(with_row_address)
        return self

    def _execute_batches_sync(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
    ) -> pa.RecordBatchReader:
        """Execute a plain local scan with one Rust fetch per batch.

        The query starts once; each iteration asks the same Rust stream for a
        single batch instead of submitting one Python future per batch to the
        background event loop. The public reader type and schema come from the
        same stream, so Arrow export and exception behavior stay unchanged.
        """
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("to_batches()")
        stream = self._inner.execute_sync(max_batch_length, timeout)
        return pa.RecordBatchReader.from_batches(stream.schema, stream)

    def scan_in_order(self, ordered: bool = True) -> Self:
        """Control whether an ordinary scan must preserve storage order.

        Parameters
        ----------
        ordered: bool, default True
            ``True`` requires manifest order: fragments in manifest order, then
            rows in fragment order. ``False`` allows the backend to scan
            unordered. Leave the method uncalled to preserve the backend
            default.

        Notes
        -----
        An unfiltered plain base-only scan of an Embedded table, pinned to one
        dataset version, returns manifest order by default. RTE tables scan the
        LSM by default and do not provide this guarantee unless
        ``use_rte(False)`` selects the base table. Explicit ``True`` also
        disables scalar-index filter planning, because legacy scalar-index plans
        can return a different sequence; default filtered scans can still use
        those plans and may not preserve manifest order. Filters still apply,
        but the scan can read more data. ``with_fragments()`` is not supported
        with ``True`` because fragment objects cannot be validated against the
        pinned dataset version; use ``fragment_ids()`` instead, which resolves
        ids from the manifest and remains ordered. Compaction, updates, or
        opening a newer version can change that order, so pin the table version
        when positions must remain stable across executions. An explicit
        ``order_by()`` replaces manifest order with a global sort, and vector,
        full-text, hybrid, or reranked queries return ranked results; combining
        those with ``scan_in_order(True)`` raises ``ValueError``. Enterprise
        tables and RTE/LSM reads raise ``NotImplementedError`` because they
        cannot uphold the order; set ``use_rte(False)`` to read the RTE base
        table in storage order. When ``QueryTable`` pushdown is enabled, the
        backend default may not preserve order; requesting ``True`` executes
        against Embedded storage instead, because the namespace request has no
        order field.

        Examples
        --------
        >>> import asyncio
        >>> import lancedb
        >>> async def example():
        ...     db = await lancedb.connect_async("memory://")
        ...     table = await db.create_table("scan_in_order_async", [{"id": 1}])
        ...     query = table.query().scan_in_order(True).select(["id"])
        ...     return (await query.to_arrow())["id"].to_pylist()
        >>> asyncio.run(example())
        [1]
        """
        self._inner.scan_in_order(ordered)
        return self

    @classmethod
    def _query_vec_to_array(cls, vec: Union[VEC, Tuple]):
        return _1d_vector_to_arrow(vec)

    def nearest_to(
        self,
        query_vector: Union[VEC, Tuple, List[VEC]],
    ) -> AsyncVectorQuery:
        """
        Find the nearest vectors to the given query vector.

        This converts the query from a plain query to a vector query.

        This method will attempt to convert the input to the query vector
        expected by the embedding model.  If the input cannot be converted
        then an error will be thrown.

        By default, there is no embedding model, and the input should be
        something that can be converted to a pyarrow array of floats.  This
        includes lists, numpy arrays, and tuples.

        Writable NumPy inputs are snapshotted when passed; PyArrow arrays and
        read-only NumPy arrays share backing buffers zero-copy and must remain
        unchanged while the builder is in use.

        If there is only one vector column (a column whose data type is a
        fixed size list of floats) then the column does not need to be specified.
        If there is more than one vector column you must use
        [AsyncVectorQuery.column][lancedb.query.AsyncVectorQuery.column] to specify
        which column you would like to compare with.

        If no index has been created on the vector column then a vector query
        will perform a distance comparison between the query vector and every
        vector in the database and then sort the results.  This is sometimes
        called a "flat search"

        For small databases, with tens of thousands of vectors or less, this can
        be reasonably fast.  In larger databases you should create a vector index
        on the column.  If there is a vector index then an "approximate" nearest
        neighbor search (frequently called an ANN search) will be performed.  This
        search is much faster, but the results will be approximate.

        The query can be further parameterized using the returned builder.  There
        are various ANN search parameters that will let you fine tune your recall
        accuracy vs search latency.

        Vector searches always have a
        [limit][lancedb.query.AsyncVectorQuery.limit].  If `limit` has not been
        called then a default `limit` of 10 will be used.

        Typically, a single vector is passed in as the query. However, you can also
        pass in multiple vectors. When multiple vectors are passed in, if the vector
        column is with multivector type, then the vectors will be treated as a single
        query. Or the vectors will be treated as multiple queries, this can be useful
        if you want to find the nearest vectors to multiple query vectors. Flat
        searches share one table scan across the query vectors, avoiding the scan
        and memory amplification of making multiple queries concurrently. If
        multiple vectors are passed in then
        an additional column `query_index` will be added to the results. This column
        will contain the index of the query vector that the result is nearest to.
        """
        return self._inherit_query_options(
            AsyncVectorQuery(
                _dispatch_nearest_to(self._inner, query_vector),
                self._table,
            )
        )

    def nearest_to_text(
        self,
        query: str | FullTextQuery,
        columns: Union[str, List[str], None] = None,
        *,
        operator: Optional[Union[FullTextOperator, Literal["AND", "OR"]]] = None,
    ) -> AsyncFTSQuery:
        """
        Find the documents that are most relevant to the given text query.

        This method will perform a full text search on the table and return
        the most relevant documents.  The relevance is determined by BM25.

        The columns to search must be with native FTS index
        (Tantivy-based can't work with this method).

        By default, all indexed columns are searched. Both plain string queries
        and structured :class:`FullTextQuery` objects (such as
        :class:`MatchQuery`, :class:`PhraseQuery`, :class:`BooleanQuery`,
        :class:`BoostQuery`, :class:`MultiMatchQuery`, and
        :class:`CombinedFieldsQuery`) are supported.

        Parameters
        ----------
        query: str or FullTextQuery
            The text query or structured full-text query to search for.
        columns: str or list of str, default None
            The column or columns to search in. If None, all indexed columns
            are searched. When ``query`` is a structured :class:`FullTextQuery`,
            ``columns`` binds any unbound leaf queries (multi-column
            :class:`MatchQuery` leaves preserve all match options and
            ``MultiMatch`` max-field scoring; :class:`PhraseQuery` only accepts
            a single column). Passing ``columns`` that conflicts with explicit
            column(s) already set on the structured query raises
            ``ValueError``; omit ``columns`` (or omit the query's explicit
            column) to resolve the conflict.
        operator: "AND" or "OR", optional
            Combine terms in a string query. Defaults to OR. Quoted strings use
            phrase semantics and require an index built with positions.
        """
        fts_query = FullTextSearchQuery(query=query, operator=operator)
        if isinstance(columns, str):
            columns = [columns]
        if columns is None:
            columns = []

        if isinstance(query, str):
            return self._inherit_query_options(
                AsyncFTSQuery(
                    self._inner.nearest_to_text(
                        {
                            "query": query,
                            "columns": columns,
                            "operator": fts_query.operator,
                        }
                    ),
                    self._table,
                )
            )
        # FullTextQuery object
        return self._inherit_query_options(
            AsyncFTSQuery(
                self._inner.nearest_to_text({"query": query, "columns": columns}),
                self._table,
            )
        )


class _AsyncRankedResultOrder(_RankedResultOrder):
    _inner: Union[LanceVectorQuery, LanceFTSQuery]
    _reranker: Optional[Reranker]

    def ordered_results(self, ordered: bool) -> Self:
        """Control rank order for vector and full-text query output.

        False permits any output order for the selected rows and scores.
        Explicit sort keys, pagination and rerankers retain their order.
        """
        super().ordered_results(ordered)
        self._inner.ordered_results(ordered or self._reranker is not None)
        return self

    def _rerank_page(self) -> Optional[slice]:
        if self._reranker is None:
            return None
        return _single_search_rerank_page(*self._inner._limit_offset())

    def _scan_page(self, schema: Optional[pa.Schema]) -> Optional[slice]:
        """The rerank page whose candidates the scan fetches."""
        return self._rerank_page()

    def _execution_inner(
        self, schema: Optional[pa.Schema]
    ) -> Union[LanceVectorQuery, LanceFTSQuery]:
        page = self._scan_page(schema)
        if page is None:
            return self._inner
        # Fetch the candidates with a copy, so the builder keeps its offset.
        return self._inner._rerank_candidates(page.stop)


class _FtsBatchStream:
    """Add the position error note to errors raised while reading FTS batches.

    This is not an async generator: cancelling a read would finish a generator,
    and the next read would look like a clean end of the results.
    """

    def __init__(self, reader: AsyncRecordBatchReader):
        self._reader = reader

    def __aiter__(self):
        return self

    async def __anext__(self) -> pa.RecordBatch:
        try:
            return await self._reader.__anext__()
        except Exception as error:
            _add_fts_position_error_note(error)
            raise


class AsyncFTSQuery(_AsyncRankedResultOrder, AsyncStandardQuery):
    """A query for full text search for LanceDB."""

    def __init__(self, inner: LanceFTSQuery, table: Optional["AsyncTable"] = None):
        super().__init__(inner, table)
        self._inner = inner
        self._reranker = None
        self._force_local_namespace: bool = False

    def _force_local_namespace_execution(self) -> "AsyncFTSQuery":
        """Mark this FTS query to always execute locally (never namespace pushdown).

        Mirrors AsyncVectorQuery._force_local_namespace_execution() so
        sync-to-async translation disables Rust-level namespace pushdown too.

        Returns
        -------
        AsyncFTSQuery
            self
        """
        self._force_local_namespace = True
        if hasattr(self._inner, "_disable_namespace_pushdown"):
            self._inner._disable_namespace_pushdown()
        return self

    async def count_rows(self) -> int:
        """Count all full-text matches satisfying the query's filter.

        Ignores limit, offset, pagination, selection, ordering, and reranking.
        ``fast_search`` still restricts the count to indexed data. Matching scores
        are streamed without loading document columns, so counting may scan every
        match.

        For example, ``await table.query().nearest_to_text("gripper closed",``
        ``operator="AND").where("active = true").count_rows()``.
        """
        self._ensure_scan_memory_bounds_supported()
        self._ensure_fragment_constraints_supported("count_rows()")
        if self._table is not None:
            # Count through QueryTable pushdown when it applies, so the
            # server authorizes the count on the handle's branch/pinned
            # snapshot. Counting ignores limit and offset.
            query = self.to_query_object()
            query.limit = 2**31 - 1
            query.offset = None
            # Counting needs only the match count: project the score
            # column alone so the response does not scale with payload
            # width (mirrors the Rust FTS count projection).
            query.columns = ["_score"]
            query.with_row_id = False
            if self._table._uses_python_query_pushdown(query):
                reader = await self._table._execute_query(query)
                return sum(batch.num_rows for batch in reader)
        try:
            return await self._inner.count_rows()
        except Exception as error:
            _add_fts_position_error_note(error)
            raise

    def get_query(self) -> str:
        return self._inner.get_query()

    def wand_factor(self, wand_factor: Optional[float]) -> AsyncFTSQuery:
        """Set the WAND factor for full text search.

        Parameters
        ----------
        wand_factor: Optional[float]
            The WAND factor to use, or ``None`` to restore the default.

            .. note::
                Only ``None`` and ``1.0`` are currently accepted. Non-default
                values raise ``ValueError`` pending engine support.

        Returns
        -------
        AsyncFTSQuery
            The AsyncFTSQuery object.
        """
        _validate_wand_factor(wand_factor)
        self._inner.wand_factor(wand_factor)
        return self

    def get_wand_factor(self) -> Optional[float]:
        return self._inner.get_wand_factor()

    def _reranker_query_text(self) -> str:
        # get_query() is empty for a boolean query, so derive the reranker text
        # directly in Rust without cloning the full request or constructing
        # Python FullTextQuery dataclasses.
        if hasattr(self._inner, "_reranker_query_text"):
            return self._inner._reranker_query_text()
        return _fts_query_text(self._inner.to_query_request().full_text_search)

    def rerank(
        self,
        reranker: Optional[Reranker] = _DEFAULT_RERANKER,
    ) -> AsyncFTSQuery:
        if reranker is _DEFAULT_RERANKER:
            reranker = RRFReranker()
        if reranker is not None and not isinstance(reranker, Reranker):
            raise ValueError("reranker must be an instance of Reranker class.")

        self._reranker = reranker
        self.ordered_results(self._ordered_results)

        return self

    def nearest_to(
        self,
        query_vector: Union[VEC, Tuple, List[VEC]],
    ) -> AsyncHybridQuery:
        """
        In addition doing text search on the LanceDB Table, also
        find the nearest vectors to the given query vector.

        This converts the query from a FTS Query to a Hybrid query. Results
        from the vector search will be combined with results from the FTS query.

        This method will attempt to convert the input to the query vector
        expected by the embedding model.  If the input cannot be converted
        then an error will be thrown.

        By default, there is no embedding model, and the input should be
        something that can be converted to a pyarrow array of floats.  This
        includes lists, numpy arrays, and tuples.

        Writable NumPy inputs are snapshotted when passed; PyArrow arrays and
        read-only NumPy arrays share backing buffers zero-copy and must remain
        unchanged while the builder is in use.

        If there is only one vector column (a column whose data type is a
        fixed size list of floats) then the column does not need to be specified.
        If there is more than one vector column you must use
        [AsyncVectorQuery.column][lancedb.query.AsyncVectorQuery.column] to specify
        which column you would like to compare with.

        If no index has been created on the vector column then a vector query
        will perform a distance comparison between the query vector and every
        vector in the database and then sort the results.  This is sometimes
        called a "flat search"

        For small databases, with tens of thousands of vectors or less, this can
        be reasonably fast.  In larger databases you should create a vector index
        on the column.  If there is a vector index then an "approximate" nearest
        neighbor search (frequently called an ANN search) will be performed.  This
        search is much faster, but the results will be approximate.

        The query can be further parameterized using the returned builder.  There
        are various ANN search parameters that will let you fine tune your recall
        accuracy vs search latency.

        Hybrid searches always have a
        [limit][lancedb.query.AsyncHybridQuery.limit].  If `limit` has not been
        called then a default `limit` of 10 will be used.

        Typically, a single vector is passed in as the query. However, you can also
        pass in multiple vectors.  This can be useful if you want to find the nearest
        vectors to multiple query vectors. Flat searches share one table scan across
        the query vectors instead of issuing concurrent full scans.
        If multiple vectors are passed in then an additional column `query_index`
        will be added to the results.  This column will contain the index of the
        query vector that the result is nearest to.
        """
        return self._inherit_query_options(
            AsyncHybridQuery(
                _dispatch_nearest_to(self._inner, query_vector),
                self._table,
                reranker=self._reranker,
            )
        )

    async def _execute_eager(
        self,
        *,
        timeout: Optional[timedelta] = None,
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        try:
            results = await super()._execute_eager(timeout=timeout, schema=schema)
        except Exception as error:
            _add_fts_position_error_note(error)
            raise
        if self._reranker is not None:
            source = results
            results = self._reranker.rerank_fts(self._reranker_query_text(), results)
            check_reranker_result(results, "rerank_fts")
            results = _merge_query_snapshot(results, source)
            results = _reranked_page(results, self._rerank_page())
        return results

    def _execute_eager_sync(
        self,
        *,
        timeout: Optional[timedelta] = None,
    ) -> pa.Table:
        try:
            results = super()._execute_eager_sync(timeout=timeout)
        except Exception as error:
            _add_fts_position_error_note(error)
            raise
        if self._reranker is not None:
            source = results
            results = self._reranker.rerank_fts(self._reranker_query_text(), results)
            check_reranker_result(results, "rerank_fts")
            results = _merge_query_snapshot(results, source)
            results = _reranked_page(results, self._rerank_page())
        return results

    async def _execute_batches(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_sources: Optional[dict[str, str]] = None,
        schema: Optional[pa.Schema] = None,
        prepare_blob_row_id: bool = True,
    ) -> AsyncRecordBatchReader:
        try:
            reader = await super()._execute_batches(
                max_batch_length=max_batch_length,
                timeout=timeout,
                blob_sources=blob_sources,
                schema=schema,
                prepare_blob_row_id=prepare_blob_row_id,
            )
            if self._reranker is None:
                return AsyncRecordBatchReader._from_batches(
                    reader.schema, _FtsBatchStream(reader)
                )
            results = pa.Table.from_batches(await reader.read_all(), reader.schema)
        except Exception as error:
            _add_fts_position_error_note(error)
            raise
        source = results
        results = self._reranker.rerank_fts(self._reranker_query_text(), results)
        check_reranker_result(results, "rerank_fts")
        results = _merge_query_snapshot(results, source)
        results = _reranked_page(results, self._rerank_page())
        return AsyncRecordBatchReader(results, max_batch_length=max_batch_length)

    async def _can_fetch_plain_legacy_blobs(self, blob_mode: BlobMode) -> bool:
        return False

    async def _plain_scan_to_pandas(
        self,
        blob_mode: BlobMode,
        flatten: Optional[Union[int, bool]] = None,
        *,
        _schema: Optional[pa.Schema] = None,
        **kwargs,
    ) -> Optional["pd.DataFrame"]:
        return None


class AsyncVectorQueryBase:
    def column(self, column: str) -> Self:
        """
        Set the vector column to query

        This controls which column is compared to the query vector supplied in
        the call to [AsyncQuery.nearest_to][lancedb.query.AsyncQuery.nearest_to].

        This parameter must be specified if the table has more than one column
        whose data type is a fixed-size-list of floats.
        """
        self._inner.column(column)
        return self

    def nprobes(self, nprobes: int) -> Self:
        """
        Set the legacy IVF probe parameter

        The number of probes must be greater than 0.

        This argument is only used when the vector column has an IVF-based index.
        If there is no index then this value is ignored.

        The IVF stage of IVF PQ divides the input into partitions (clusters) of
        related values.

        The partition whose centroids are closest to the query vector will be
        exhaustiely searched to find matches.  This parameter controls how many
        partitions will be searched.

        Increasing this value will increase the recall of your query but will
        also increase the latency of your query. If this method is not called,
        Lance's adaptive probe defaults are used.

        For best results we recommend tuning this parameter with a benchmark against
        your actual data to find the smallest possible value that will still give
        you the desired recall.

        LanceDB retains this as `nprobes` through LanceDB Embedded and LanceDB
        Enterprise request construction. Lance sets both probe bounds to this
        value. Explicit minimum or maximum settings can override their respective
        bounds.
        """
        self._inner.nprobes(nprobes)
        return self

    def search_effort(self, search_effort: Optional[float]) -> Self:
        """Set the initial IVF search effort to a finite value in [0, 1].

        Efforts 0.1 and 0.25 target empirical mean partition-routing recall of
        80% and 90% for L2, cosine and dot through k=100000. The probe budget
        adapts to the metric and k. Hamming and larger k remain uncalibrated;
        100000 is not an API limit. Remote queries also require server support.

        None preserves Auto (internally 0.5) and fixed nprobes. Any explicit
        effort, including 0.5, overrides nprobes in either call order; explicit
        minimum and maximum bounds remain effective. Zero starts at the caller
        minimum and one searches all partitions within the maximum. Later
        probing may continue to obtain enough candidates. This is not a recall
        guarantee and does not change refinement or HNSW ef. RTE LSM queries
        do not yet support this option.

        Examples
        --------
        >>> import asyncio
        >>> import lancedb
        >>> async def build_query():
        ...     db = await lancedb.connect_async("memory://")
        ...     table = await db.create_table(
        ...         "effort_async", [{"vector": [0.1, 0.2]}]
        ...     )
        ...     return table.vector_search([0.1, 0.2]).search_effort(0.75)
        >>> query = asyncio.run(build_query())
        """
        self._inner.search_effort(search_effort)
        return self

    def query_parallelism(self, parallelism: Optional[int]) -> Self:
        """Set partition-search concurrency within each Embedded IVF index segment.

        None (the default) preserves Lance's default. 0 selects its automatic
        policy, which may choose sequential execution depending on the index.
        -1 uses the CPU pool size, 1 searches partitions sequentially, and
        values greater than 1 enable partition-parallel search, capped by the
        execution CPU budget. Values below -1 raise ``ValueError``.

        This controls how the selected IVF partitions are searched, not how
        many are probed. It does not set the thread count for a brute-force
        scan without an index. More concurrency may reduce latency but
        increase resource use. Separate index segments can run concurrently.

        LanceDB Enterprise, the shared batch IVF plan (used when searching
        several query vectors at once) and RTE vector search raise
        ``NotImplementedError`` for any explicit value, including 0. Leave the
        option unset, or pass None, to use their default scheduling.

        Examples
        --------
        >>> import asyncio
        >>> import lancedb
        >>> async def build_query():
        ...     db = await lancedb.connect_async("memory://")
        ...     table = await db.create_table(
        ...         "parallel_async", [{"vector": [0.1, 0.2]}]
        ...     )
        ...     return table.vector_search([0.1, 0.2]).query_parallelism(4)
        >>> query = asyncio.run(build_query())
        """
        parallelism = _validate_query_parallelism(parallelism)
        self._inner.query_parallelism(parallelism)
        self._query_parallelism = parallelism
        return self

    def minimum_nprobes(self, minimum_nprobes: int) -> Self:
        """Set the minimum number of probes to use.

        See `nprobes` for more details.

        These partitions will be searched on every indexed vector query and will
        increase recall at the expense of latency.
        """
        self._inner.minimum_nprobes(minimum_nprobes)
        return self

    def maximum_nprobes(self, maximum_nprobes: int) -> Self:
        """Set the maximum number of probes to use.

        See `nprobes` for more details.

        If this value is greater than `minimum_nprobes` then the excess partitions
        will be searched only if we have not found enough results.

        This can be useful when there is a narrow filter to allow these queries to
        spend more time searching and avoid potential false negatives.

        If this value is 0 then no limit will be applied and all partitions could be
        searched if needed to satisfy the limit.
        """
        self._inner.maximum_nprobes(maximum_nprobes)
        return self

    def distance_range(
        self, lower_bound: Optional[float] = None, upper_bound: Optional[float] = None
    ) -> Self:
        """Set the distance range to use.

        Only rows with distances within range [lower_bound, upper_bound)
        will be returned.

        Parameters
        ----------
        lower_bound: Optional[float]
            The lower bound of the distance range.
        upper_bound: Optional[float]
            The upper bound of the distance range.

        Returns
        -------
        AsyncVectorQuery
            The AsyncVectorQuery object.
        """
        self._inner.distance_range(lower_bound, upper_bound)
        return self

    def ef(self, ef: int) -> Self:
        """
        Set the number of candidates to consider during search

        This argument is only used when the vector column has an HNSW index.
        If there is no index then this value is ignored.

        Increasing this value will increase the recall of your query but will also
        increase the latency of your query.  The default value is 1.5 * limit.  This
        default is good for many cases but the best value to use will depend on your
        data and the recall that you need to achieve.
        """
        self._inner.ef(ef)
        # Kept in Python so a hybrid query can read it without an FFI call.
        self._ef = ef
        return self

    def approx_mode(self, approx_mode: Literal["fast", "normal", "accurate"]) -> Self:
        """
        Set the speed / accuracy tradeoff to use for approximate search

        This currently affects RQ-quantized indexes, such as IVF_RQ, and prefiltered
        search on HNSW indexes, where "fast" enables the ACORN traversal.  Other index
        types ignore this setting.

        "fast" favors lower latency and may reduce recall, "normal" (the default) uses
        the index's default balance, and "accurate" favors higher recall and may
        increase latency.

        Examples
        --------
        >>> import asyncio
        >>> import lancedb
        >>> async def build_query():
        ...     db = await lancedb.connect_async("memory://")
        ...     table = await db.create_table(
        ...         "approx_async", [{"vector": [0.1, 0.2]}]
        ...     )
        ...     return table.vector_search([0.1, 0.2]).approx_mode("accurate")
        >>> query = asyncio.run(build_query())
        """
        self._inner.approx_mode(approx_mode)
        return self

    def refine_factor(self, refine_factor: int) -> Self:
        """
        A multiplier to control how many additional rows are taken during the refine
        step

        This argument is only used when the vector column has an IVF PQ index.
        If there is no index then this value is ignored.

        An IVF PQ index stores compressed (quantized) values.  They query vector is
        compared against these values and, since they are compressed, the comparison is
        inaccurate.

        This parameter can be used to refine the results.  It can improve both improve
        recall and correct the ordering of the nearest results.

        To refine results LanceDb will first perform an ANN search to find the nearest
        `limit` * `refine_factor` results.  In other words, if `refine_factor` is 3 and
        `limit` is the default (10) then the first 30 results will be selected.  LanceDb
        then fetches the full, uncompressed, values for these 30 results.  The results
        are then reordered by the true distance and only the nearest 10 are kept.

        Note: there is a difference between calling this method with a value of 1 and
        never calling this method at all.  Calling this method with any value will have
        an impact on your search latency.  When you call this method with a
        `refine_factor` of 1 then LanceDb still needs to fetch the full, uncompressed,
        values so that it can potentially reorder the results.

        Note: if this method is NOT called then the distances returned in the _distance
        column will be approximate distances based on the comparison of the quantized
        query vector and the quantized result vectors.  This can be considerably
        different than the true distance between the query vector and the actual
        uncompressed vector.
        """
        self._inner.refine_factor(refine_factor)
        self._refine_factor = refine_factor
        return self

    def distance_type(self, distance_type: str) -> Self:
        """
        Set the distance metric to use

        When performing a vector search we try and find the "nearest" vectors according
        to some kind of distance metric.  This parameter controls which distance metric
        to use.  See @see {@link IvfPqOptions.distanceType} for more details on the
        different distance metrics available.

        On an Embedded base-table search, Lance selects the first index
        configured for the requested metric. Ordinary queries can fall back to
        an exact scan. With ``fast_search`` and index use enabled, the query
        raises ``ValueError`` if some vector index covers current fragments on
        the column but the selected index is missing or has no coverage. If no
        vector index covers current fragments, fast search returns no rows.

        Omit the metric to select the first index candidate. Set
        ``fast_search(False)`` to allow an exact scan with a metric the column
        supports.
        """
        self._inner.distance_type(distance_type)
        return self

    def bypass_vector_index(self) -> Self:
        """
        Skip the vector index.

        On an Embedded base-table search, disable ``fast_search`` to scan
        eligible vectors exhaustively. With fast search enabled, bypassing
        the index returns no rows. An exact scan can provide ground truth
        for measuring index recall.
        """
        self._inner.bypass_vector_index()
        return self


class AsyncVectorQuery(
    _AsyncRankedResultOrder, AsyncStandardQuery, AsyncVectorQueryBase
):
    def __init__(self, inner: LanceVectorQuery, table: Optional["AsyncTable"] = None):
        """
        Construct an AsyncVectorQuery

        This method is not intended to be called directly.  Instead, create
        a query first with [AsyncTable.query][lancedb.table.AsyncTable.query] and then
        use [AsyncQuery.nearest_to][lancedb.query.AsyncQuery.nearest_to]] to convert to
        a vector query.  Or you can use
        [AsyncTable.vector_search][lancedb.table.AsyncTable.vector_search]
        """
        super().__init__(inner, table)
        self._inner = inner
        self._reranker = None
        self._query_string = None
        self._force_local_namespace: bool = False
        self._ef: Optional[int] = None
        self._query_parallelism: Optional[int] = None
        self._refine_factor: Optional[int] = None

    def _force_local_namespace_execution(self) -> "AsyncVectorQuery":
        """Mark this vector query to always execute locally (never namespace pushdown).

        Internal method used by AsyncHybridQuery to ensure the vector leg and the FTS
        leg share the same local embedded table snapshot when an explicit wand_factor is
        configured. Mirrors LanceVectorQueryBuilder._force_local_namespace_execution().

        Returns
        -------
        AsyncVectorQuery
            self
        """
        self._force_local_namespace = True
        if hasattr(self._inner, "_disable_namespace_pushdown"):
            self._inner._disable_namespace_pushdown()
        return self

    def rerank(
        self,
        reranker: Optional[Reranker] = _DEFAULT_RERANKER,
        query_string: Optional[str] = None,
    ) -> AsyncVectorQuery:
        if reranker is _DEFAULT_RERANKER:
            reranker = RRFReranker()
        if reranker is not None and not isinstance(reranker, Reranker):
            raise ValueError("reranker must be an instance of Reranker class.")
        if query_string is not None and not isinstance(query_string, str):
            raise ValueError("Reranking currently only supports string queries")

        if reranker is None:
            self._reranker = None
            if query_string is not None:
                self._query_string = query_string
            self.ordered_results(self._ordered_results)
            return self

        resolved_query_string = (
            query_string if query_string is not None else self._query_string
        )
        if not resolved_query_string:
            raise ValueError("query_string must be provided to rerank the results.")

        self._reranker = reranker
        self._query_string = resolved_query_string
        self.ordered_results(self._ordered_results)

        return self

    def nearest_to_text(
        self,
        query: str | FullTextQuery,
        columns: Union[str, List[str], None] = None,
        *,
        operator: Optional[Union[FullTextOperator, Literal["AND", "OR"]]] = None,
    ) -> AsyncHybridQuery:
        """
        Find the documents that are most relevant to the given text query,
        in addition to vector search.

        This converts the vector query into a hybrid query.

        This search will perform a full text search on the table and return
        the most relevant documents, combined with the vector query results.
        The text relevance is determined by BM25.

        The columns to search must be with native FTS index
        (Tantivy-based can't work with this method).

        By default, all indexed columns are searched. Both plain string queries
        and structured :class:`FullTextQuery` objects (such as
        :class:`MatchQuery`, :class:`PhraseQuery`, :class:`BooleanQuery`,
        :class:`BoostQuery`, :class:`MultiMatchQuery`, and
        :class:`CombinedFieldsQuery`) are supported.

        Parameters
        ----------
        query: str or FullTextQuery
            The text query or structured full-text query to search for.
        columns: str or list of str, default None
            The column or columns to search in. If None, all indexed columns
            are searched. When ``query`` is a structured :class:`FullTextQuery`,
            ``columns`` binds any unbound leaf queries (multi-column
            :class:`MatchQuery` leaves preserve all match options and
            ``MultiMatch`` max-field scoring; :class:`PhraseQuery` only accepts
            a single column). Passing ``columns`` that conflicts with explicit
            column(s) already set on the structured query raises
            ``ValueError``; omit ``columns`` (or omit the query's explicit
            column) to resolve the conflict.
        operator: "AND" or "OR", optional
            Combine terms in a string query. Defaults to OR.
        """
        fts_query = FullTextSearchQuery(query=query, operator=operator)
        if isinstance(columns, str):
            columns = [columns]
        if columns is None:
            columns = []

        if isinstance(query, str):
            hybrid = AsyncHybridQuery(
                self._inner.nearest_to_text(
                    {
                        "query": query,
                        "columns": columns,
                        "operator": fts_query.operator,
                    }
                ),
                self._table,
                reranker=self._reranker,
            )
        else:
            # FullTextQuery object
            hybrid = AsyncHybridQuery(
                self._inner.nearest_to_text({"query": query, "columns": columns}),
                self._table,
                reranker=self._reranker,
            )
        # `ef` and `refine_factor` set before the conversion live on the inner
        # query, and the hybrid builder tracks them in Python.
        hybrid._ef = self._ef
        hybrid._query_parallelism = self._query_parallelism
        hybrid._refine_factor = self._refine_factor
        return self._inherit_query_options(hybrid)

    def _vector_batch_input(self) -> Optional[tuple[Optional[str], int]]:
        if hasattr(self._inner, "_multivector_meta"):
            return self._inner._multivector_meta()
        request = self._inner.to_query_request()
        vectors = request.query_vector
        if vectors and len(vectors) > 1:
            return request.column, len(vectors[0])
        return None

    def _rrf_multivector_input(self) -> Optional[tuple[Optional[str], int]]:
        if _uses_single_list_rrf(self._reranker):
            return self._vector_batch_input()
        return None

    def _paged_batch_input(self) -> Optional[tuple[Optional[str], int]]:
        if self._rerank_page() is None:
            return None
        return self._vector_batch_input()

    async def _scan_schema(self, schema: Optional[pa.Schema]) -> Optional[pa.Schema]:
        """Fetch the table schema if ``_pages_per_query`` needs it."""
        if schema is None and self._table is not None and self._paged_batch_input():
            schema = await self._table.schema()
        return schema

    def _pages_per_query(self, schema: Optional[pa.Schema]) -> bool:
        """Whether the searches are independent, each with its own page."""
        if (vector_input := self._paged_batch_input()) is None:
            return False
        if schema is None and self._table is not None:
            schema = self._table._schema_sync()
        return not _is_multivector_column(schema, *vector_input)

    def _scan_page(self, schema: Optional[pa.Schema]) -> Optional[slice]:
        """The rerank page whose candidates the scan fetches.

        None when each Enterprise request asks only for its search's page.
        Embedded batches fetch ``limit + offset`` rows of each search with no
        offset instead, so the searches can share one scan.
        """
        if (
            self._table is not None
            and _is_remote_query_table(self._table)
            and self._pages_per_query(schema)
        ):
            return None
        return self._rerank_page()

    async def _can_fetch_plain_legacy_blobs(self, blob_mode: BlobMode) -> bool:
        return False

    async def _plain_scan_to_pandas(
        self,
        blob_mode: BlobMode,
        flatten: Optional[Union[int, bool]] = None,
        *,
        _schema: Optional[pa.Schema] = None,
        **kwargs,
    ) -> Optional["pd.DataFrame"]:
        return None

    async def _check_rrf_vector_query(self, schema: Optional[pa.Schema] = None) -> None:
        if (vector_input := self._rrf_multivector_input()) is not None:
            if schema is None and self._table is not None:
                schema = await self._table.schema()
            _check_rrf_multivector_column(schema, *vector_input)

    async def _execute_eager(
        self,
        *,
        timeout: Optional[timedelta] = None,
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        self._ensure_scan_memory_bounds_supported()
        await self._check_rrf_vector_query(schema=schema)
        schema = await self._scan_schema(schema)
        per_query = self._pages_per_query(schema)
        results = await super()._execute_eager(timeout=timeout, schema=schema)
        if self._reranker is not None:
            page = self._scan_page(schema)
            results, page = _page_before_rerank(results, page, per_query)
            source = results
            results = self._reranker.rerank_vector(self._query_string, results)
            check_reranker_result(results, "rerank_vector")
            results = _merge_query_snapshot(results, source)
            results = _reranked_page(results, page)
        return results

    def _execute_eager_sync(
        self,
        *,
        timeout: Optional[timedelta] = None,
    ) -> pa.Table:
        self._ensure_scan_memory_bounds_supported()
        if (vector_input := self._rrf_multivector_input()) is not None:
            schema = self._table._schema_sync() if self._table is not None else None
            _check_rrf_multivector_column(schema, *vector_input)
        per_query = self._pages_per_query(None)
        results = super()._execute_eager_sync(timeout=timeout)
        if self._reranker is not None:
            page = self._scan_page(None)
            results, page = _page_before_rerank(results, page, per_query)
            source = results
            results = self._reranker.rerank_vector(self._query_string, results)
            check_reranker_result(results, "rerank_vector")
            results = _merge_query_snapshot(results, source)
            results = _reranked_page(results, page)
        return results

    async def _execute_batches(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_sources: Optional[dict[str, str]] = None,
        schema: Optional[pa.Schema] = None,
        prepare_blob_row_id: bool = True,
    ) -> AsyncRecordBatchReader:
        self._ensure_scan_memory_bounds_supported()
        await self._check_rrf_vector_query(schema=schema)
        schema = await self._scan_schema(schema)
        per_query = self._pages_per_query(schema)
        reader = await super()._execute_batches(
            max_batch_length=max_batch_length,
            timeout=timeout,
            blob_sources=blob_sources,
            schema=schema,
            prepare_blob_row_id=prepare_blob_row_id,
        )
        if self._reranker is None:
            return reader
        results = pa.Table.from_batches(await reader.read_all(), reader.schema)
        page = self._scan_page(schema)
        results, page = _page_before_rerank(results, page, per_query)
        source = results
        results = self._reranker.rerank_vector(self._query_string, results)
        check_reranker_result(results, "rerank_vector")
        results = _merge_query_snapshot(results, source)
        results = _reranked_page(results, page)
        return AsyncRecordBatchReader(results, max_batch_length=max_batch_length)


async def _execute_hybrid_leg_arrow(
    leg: AsyncQueryBase,
    timeout: Optional[timedelta],
    schema: Optional[pa.Schema],
) -> pa.Table:
    if leg._uses_builtin_to_arrow():
        return await leg._to_arrow_prepared(timeout=timeout, schema=schema)
    return await leg.to_arrow(timeout=timeout)


def _unwrap_query_inner(inner: Any) -> tuple[Any, list[Any]]:
    """Split a query inner into its native object and wrapper chain.

    Native query objects are returned unchanged with an empty chain.
    Duck-typed wrappers that expose the wrapped object as ``_inner``
    (for example test proxies that count ``to_query_request()`` calls)
    are unwrapped through that attribute, outermost first, so native
    calls that require concrete query types can run on the native
    object while the wrappers stay in place for execution.
    """
    chain: list[Any] = []
    current = inner
    while True:
        wrapped = getattr(current, "_inner", None)
        if wrapped is None or wrapped is current:
            return current, chain
        chain.append(current)
        current = wrapped


def _rewrap_query_inner(original: Any, chain: list[Any], native: Any) -> Any:
    """Point a wrapper chain at a replacement native query object.

    The innermost wrapper's ``_inner`` is replaced in place so the
    original wrapper (and anything it observes, such as
    ``to_query_request()`` counting) remains the object execution
    runs through. Wrappers that cannot be repointed fall back to the
    native object itself.
    """
    if not chain:
        return native
    try:
        chain[-1]._inner = native
    except (AttributeError, TypeError):
        return native
    return original


async def _pin_hybrid_snapshot_through_wrappers(
    fts_inner: Any, vector_inner: Any
) -> tuple[Any, Any]:
    """Pin both hybrid legs to one snapshot, through any wrappers.

    The native pin requires concrete native FTS/vector query objects,
    so wrapper inners are unwrapped for the call and rewrapped
    around the pinned results. Execution still runs through the
    wrappers, keeping their observation of the legs intact.
    """
    fts_native, fts_chain = _unwrap_query_inner(fts_inner)
    vector_native, vector_chain = _unwrap_query_inner(vector_inner)
    pinned_fts, pinned_vector = await _pin_hybrid_snapshot(fts_native, vector_native)
    return (
        _rewrap_query_inner(fts_inner, fts_chain, pinned_fts),
        _rewrap_query_inner(vector_inner, vector_chain, pinned_vector),
    )


async def _share_hybrid_subquery_filter_through_wrappers(
    fts_inner: Any, vector_inner: Any
) -> tuple[Any, Any]:
    """Share the hybrid subquery filter, through any wrappers.

    Same unwrapping contract as
    ``_pin_hybrid_snapshot_through_wrappers``: the native call sees
    concrete query objects and the wrappers remain in place.
    """
    fts_native, fts_chain = _unwrap_query_inner(fts_inner)
    vector_native, vector_chain = _unwrap_query_inner(vector_inner)
    shared_fts, shared_vector = await _share_hybrid_subquery_filter(
        fts_native, vector_native
    )
    return (
        _rewrap_query_inner(fts_inner, fts_chain, shared_fts),
        _rewrap_query_inner(vector_inner, vector_chain, shared_vector),
    )


async def _execute_hybrid_subquery_legs(
    fts: AsyncFTSQuery,
    vector: AsyncVectorQuery,
    timeout: Optional[timedelta],
    *,
    schema: Optional[pa.Schema] = None,
) -> tuple[pa.Table, pa.Table]:
    # Pin both legs to one snapshot before either reads: the handle's
    # resolved branch version when both push down, otherwise one
    # Embedded snapshot. See AsyncHybridQuery for the freshness
    # semantics of the pinned snapshot.
    fts._inner, vector._inner = await _pin_hybrid_snapshot_through_wrappers(
        fts._inner, vector._inner
    )
    fts._inner, vector._inner = await _share_hybrid_subquery_filter_through_wrappers(
        fts._inner, vector._inner
    )
    return await _execute_hybrid_legs(fts, vector, timeout, schema)


async def _execute_hybrid_legs(
    fts: AsyncFTSQuery,
    vector: AsyncVectorQuery,
    timeout: Optional[timedelta],
    schema: Optional[pa.Schema],
) -> tuple[pa.Table, pa.Table]:
    fts_task = asyncio.create_task(_execute_hybrid_leg_arrow(fts, timeout, schema))
    vector_task = asyncio.create_task(
        _execute_hybrid_leg_arrow(vector, timeout, schema)
    )
    try:
        fts_results, vector_results = await asyncio.gather(fts_task, vector_task)
    except BaseException:
        # gather propagates the first failure without stopping the other leg.
        fts_task.cancel()
        vector_task.cancel()
        await asyncio.gather(fts_task, vector_task, return_exceptions=True)
        raise
    return fts_results, vector_results


class AsyncHybridQuery(AsyncStandardQuery, AsyncVectorQueryBase):
    """
    A query builder that performs hybrid vector and full text search.
    Results are combined and reranked based on the specified reranker.
    By default, the results are reranked using the RRFReranker, which
    uses reciprocal rank fusion score for reranking.

    To make the vector and fts results comparable, the scores are normalized.
    Instead of normalizing scores, the `normalize` parameter can be set to "rank"
    in the `rerank` method to convert the scores to ranks and then normalize them.

    With several query vectors for a column that holds one vector per row, each
    query vector runs as its own hybrid search. The reranker is called once per
    query vector, with that vector's results and the full-text results, and each
    result row has a `query_index` naming its query vector. A query vector that
    finds no vector matches still gets the full-text matches. As in a batched
    vector search, `limit` and `offset` apply to each query vector, so the
    result has up to `limit` rows per query vector.

    On a namespace connection with ``"QueryTable"`` pushdown, both legs
    read one pinned snapshot: the version the table handle currently
    resolves to (its cached branch version, after any read-consistency
    refresh), or the checked-out version on a pinned handle. Both
    namespace requests carry that version, so a commit landing between
    the two leg reads cannot mix generations in one result, and
    commits after the pin do not affect the query. To read a fresher
    snapshot, refresh the handle before querying:
    ``await table.checkout_latest()`` moves it to the branch's latest
    version, ``await table.checkout(version)`` pins an explicit
    version, and reopening the table resolves the latest version
    again.
    """

    def __init__(
        self,
        inner: LanceHybridQuery,
        table: Optional["AsyncTable"] = None,
        reranker: Optional[Reranker] = None,
    ):
        super().__init__(inner, table)
        self._inner = inner
        self._norm = "score"
        self._reranker = RRFReranker() if reranker is None else reranker
        # WAL-PK-FUSION: delete.
        # Set by `_create_child_queries` when the legs are fused on the key.
        self._pk_fusion: Optional[_wal_hybrid.PkFusion] = None
        self._ef: Optional[int] = None
        self._query_parallelism: Optional[int] = None
        self._refine_factor: Optional[int] = None

    def rerank(
        self,
        reranker: Optional[Reranker] = None,
        normalize: str = "score",
    ) -> AsyncHybridQuery:
        """
        Rerank the hybrid search results using the specified reranker. The reranker
        must be an instance of Reranker class.

        Parameters
        ----------
        reranker: Optional[Reranker], default RRFReranker()
            The reranker to use. Must be an instance of Reranker class. Passing
            ``None`` uses the default ``RRFReranker()``.
        normalize: str, default "score"
            The method to normalize the scores. Can be "rank" or "score". If "rank",
            the scores are converted to ranks and then normalized. If "score", the
            scores are normalized directly.
            Both methods preserve null scores. Rank normalization excludes them
            when assigning ranks. Custom rerankers should check for nulls in
            `_distance` and `_score` before combining scores.
        Returns
        -------
        AsyncHybridQuery
            The AsyncHybridQuery object.
        """
        if normalize not in ["rank", "score"]:
            raise ValueError("normalize must be 'rank' or 'score'.")
        if reranker is not None and not isinstance(reranker, Reranker):
            raise ValueError("reranker must be an instance of Reranker class.")

        self._norm = normalize
        self._reranker = RRFReranker() if reranker is None else reranker

        return self

    def wand_factor(self, wand_factor: Optional[float]) -> AsyncHybridQuery:
        """Set the WAND factor for the full text search component.

        Parameters
        ----------
        wand_factor: Optional[float]
            The WAND factor to use, or ``None`` to restore the default.

            .. note::
                Only ``None`` and ``1.0`` are currently accepted. Non-default
                values raise ``ValueError`` pending engine support.

        Returns
        -------
        AsyncHybridQuery
            The AsyncHybridQuery object.
        """
        _validate_wand_factor(wand_factor)
        self._inner.wand_factor(wand_factor)
        return self

    def get_wand_factor(self) -> Optional[float]:
        return self._inner.get_wand_factor()

    async def _can_fetch_plain_legacy_blobs(self, blob_mode: BlobMode) -> bool:
        return False

    async def _plain_scan_to_pandas(
        self,
        blob_mode: BlobMode,
        flatten: Optional[Union[int, bool]] = None,
        *,
        _schema: Optional[pa.Schema] = None,
        **kwargs,
    ) -> Optional["pd.DataFrame"]:
        return None

    def _reject_explicit_zero_limit(self) -> None:
        """Reject an explicit zero limit before any work runs for this query.

        `_run_hybrid` checks the limit that `_create_child_queries`
        derives, but Blob schema discovery, plan explanation, and plan
        analysis do not go through it, so they call this first instead.
        The effective limit can sit on either sub-query (see
        `_create_child_queries`), so look at both.
        """
        limit, _ = self._inner._limit_offset()
        if limit is None:
            limit = DEFAULT_HYBRID_LIMIT
        if limit == 0:
            raise ValueError(
                "k must be positive: a hybrid query needs limit(1) or more"
            )

    async def _blob_output_schema(self) -> pa.Schema:
        # Schema discovery calls output_schema() on the vector leg, which
        # on a remote table sends the query itself, so an explicit zero
        # limit has to be rejected before it runs.
        self._reject_explicit_zero_limit()
        vector_query = AsyncVectorQuery(self._inner.to_vector_query(), self._table)
        return await vector_query.output_schema()

    async def _create_child_queries(
        self,
    ) -> Tuple["AsyncFTSQuery", "AsyncVectorQuery", int, int]:
        """Build the sub-queries that make up this hybrid query.

        Execution, `explain_plan` and `analyze_plan` all go through here so that
        the plans that are reported are the plans that actually run.

        Returns the two sub-queries along with the effective limit and offset of
        the hybrid query itself. The key the legs are fused on, if any, is left
        on `self._pk_fusion`.
        """
        (
            fts_query,
            vec_query,
            limit,
            offset,
            _,
        ) = await self._create_child_queries_with_schema()
        return fts_query, vec_query, limit, offset

    async def _create_child_queries_with_schema(
        self,
        *,
        schema: Optional[pa.Schema] = None,
        force_pk_fusion: bool = False,
    ) -> Tuple["AsyncFTSQuery", "AsyncVectorQuery", int, int, Optional[pa.Schema]]:
        self._ensure_scan_memory_bounds_supported()
        _ensure_hybrid_query_parallelism_supported(self._table, self._query_parallelism)
        self._ensure_fragment_constraints_supported("this hybrid query")
        fts_query = self._copy_scan_memory_bounds_to(
            AsyncFTSQuery(self._inner.to_fts_query(), self._table)
        )
        fts_query._select_projection = self._select_projection
        vec_query = self._copy_scan_memory_bounds_to(
            AsyncVectorQuery(self._inner.to_vector_query(), self._table)
        )
        vec_query._select_projection = self._select_projection

        # A non-default wand_factor forces the FTS leg to execute locally.
        # Force the vector leg local as well so both legs use the same
        # embedded table handle and snapshot. The default factor (1.0)
        # does not require local execution.
        if self.get_wand_factor() is not None and self.get_wand_factor() != 1.0:
            vec_query._force_local_namespace_execution()

        # Only one of the two sub-queries carries the limit when it was never
        # set explicitly: nearest_to()/nearest_to_text() build the sibling query
        # from scratch, and that is where the default gets filled in. Which one
        # that is depends on the order the hybrid query was built in, so look at
        # both rather than at a single side.
        limit, offset = self._inner._limit_offset()
        if limit is None:
            limit = DEFAULT_HYBRID_LIMIT

        # WAL-PK-FUSION: without the fallback, keep only the two `with_row_id`
        # calls.
        self._pk_fusion = None
        if self._table is not None and (
            force_pk_fusion
            or _wal_hybrid.pk_fusion_learned(self._table, self._inner._use_rte())
        ):
            if schema is None:
                schema = await self._table.schema()
            self._pk_fusion = _wal_hybrid.PkFusion.for_query(
                schema,
                self._query_projection(),
                caller_requested_row_id=self._user_requested_row_id(),
            )
        if self._pk_fusion is None:
            fts_query.with_row_id()
            vec_query.with_row_id()
        else:
            # Ask for the key columns instead, and never for `_rowid`.
            # `_select()` carries the whole projection; `_projection()` keeps
            # only plain column references, so rebuilding from it would drop
            # computed ones.
            columns = self._pk_fusion.inject(self._inner._select())
            if self._pk_fusion.injected:
                fts_query.select(columns)
                vec_query.select(columns)

        # offset() pushes the offset down into both sub-queries, which would make
        # each of them skip its own first `offset` rows. The window has to be
        # taken out of the combined, reranked results instead, so fetch the
        # skipped prefix here too and slice it off afterwards. Default RRF
        # fusion additionally needs a candidate window larger than the
        # returned page (#4758), so with that reranker never fetch fewer than
        # DEFAULT_HYBRID_RANK_WINDOW rows per side.
        sub_query_limit = _hybrid_sub_query_limit(limit, offset, self._reranker)
        fts_query.limit(sub_query_limit)
        vec_query.limit(sub_query_limit)
        fts_query.offset(0)
        vec_query.offset(0)
        # The window can exceed an explicit `ef` that fit the caller's own page.
        # Raise `ef` on the vector side to cover it (never on the FTS side).
        if self._ef is not None:
            vec_query.ef(
                _hybrid_vector_ef(
                    limit, offset, self._reranker, self._ef, self._refine_factor
                )
            )

        return fts_query, vec_query, limit, offset, schema

    async def _execute_eager(
        self,
        *,
        timeout: Optional[timedelta] = None,
        schema: Optional[pa.Schema] = None,
    ) -> pa.Table:
        self._ensure_fragment_constraints_supported("to_arrow()")
        reader = await self._execute_batches(timeout=timeout, schema=schema)
        return pa.Table.from_batches(await reader.read_all(), schema=reader.schema)

    async def _execute_batches(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_sources: Optional[dict[str, str]] = None,
        schema: Optional[pa.Schema] = None,
        prepare_blob_row_id: bool = True,
    ) -> AsyncRecordBatchReader:
        del prepare_blob_row_id
        # WAL-PK-FUSION: without the fallback, this body is `_run_hybrid`'s.
        return await _wal_hybrid.with_pk_fallback_async(
            lambda force_pk_fusion: self._run_hybrid(
                max_batch_length=max_batch_length,
                timeout=timeout,
                blob_sources=blob_sources,
                schema=schema,
                force_pk_fusion=force_pk_fusion,
            ),
            self._table,
            fused=lambda: self._pk_fusion is not None,
            caller_requested_row_id=self._user_requested_row_id(),
        )

    async def _run_hybrid(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_sources: Optional[dict[str, str]] = None,
        schema: Optional[pa.Schema] = None,
        force_pk_fusion: bool = False,
    ) -> AsyncRecordBatchReader:
        (
            fts_query,
            vec_query,
            limit,
            offset,
            schema,
        ) = await self._create_child_queries_with_schema(
            schema=schema, force_pk_fusion=force_pk_fusion
        )
        if limit == 0:
            # An empty page needs no candidates. Reject it before anything
            # runs, whatever the offset: building an empty result would need
            # the output schema, and on a remote table output_schema() itself
            # sends the vector and full-text queries.
            raise ValueError(
                "k must be positive: a hybrid query needs limit(1) or more"
            )

        blob_auto_row_id = bool(blob_sources)
        blob_paths: tuple[str, ...] = ()
        if self._table is not None:
            if schema is None:
                schema = await self._table.schema()
            if schema_has_blob_field(schema):
                projection = fts_query._query_projection()
                blob_auto_row_id = blob_auto_row_id or blob_auto_row_id_for_scan(
                    schema, projection, with_row_id=self._with_row_id
                )
                if blob_auto_row_id:
                    blob_paths = tuple(
                        blob_v2_projection_sources(schema, projection).keys()
                    )
        self._blob_auto_row_id = blob_auto_row_id
        self._blob_paths = blob_paths
        # `_run_hybrid` has resolved blob row-id requirements for all blob modes
        # (and `PkFusion.for_query` rejects projected blobs on RTE tables), so
        # child legs do not need to re-probe blob state.
        fts_query._blob_row_id_prepared = True
        vec_query._blob_row_id_prepared = True

        if fts_query._inner._has_sql_subquery_filter():
            fts_results, vector_results = await _execute_hybrid_subquery_legs(
                fts_query, vec_query, timeout, schema=schema
            )
        else:
            # Pin both legs to one snapshot before either reads: the
            # handle's resolved branch version when both push down,
            # otherwise one Embedded snapshot. See AsyncHybridQuery
            # for the freshness semantics of the pinned snapshot.
            (
                fts_query._inner,
                vec_query._inner,
            ) = await _pin_hybrid_snapshot_through_wrappers(
                fts_query._inner, vec_query._inner
            )
            fts_results, vector_results = await _execute_hybrid_legs(
                fts_query, vec_query, timeout, schema
            )
        if self._pk_fusion is not None:  # WAL-PK-FUSION: delete.
            vector_results, fts_results = self._pk_fusion.stamp(
                vector_results, fts_results
            )

        batched_vector_query = (
            "query_index" in vector_results.column_names
            and "query_index" not in fts_results.column_names
            and (
                vec_query._inner._multivector_meta() is not None
                if hasattr(vec_query._inner, "_multivector_meta")
                else len(vec_query._inner.to_query_request().query_vector) > 1
            )
        )
        result = LanceHybridQueryBuilder._combine_hybrid_results(
            fts_results=fts_results,
            vector_results=vector_results,
            norm=self._norm,
            fts_query=fts_query._reranker_query_text(),
            reranker=self._reranker,
            limit=limit,
            with_row_ids=True,
            offset=offset,
            batched_vector_query=batched_vector_query,
            num_query_vectors=(
                len(vec_query._inner.to_query_request().query_vector)
                if batched_vector_query
                else None
            ),
        )
        if self._pk_fusion is not None:  # WAL-PK-FUSION: delete this branch.
            result = self._pk_fusion.strip(result)
        elif (
            not self._user_requested_row_id()
            and not blob_auto_row_id
            and "_rowid" in result.column_names
        ):
            result = result.drop(["_rowid"])

        result = _merge_query_snapshot(result, fts_results, vector_results)
        return AsyncRecordBatchReader(result, max_batch_length=max_batch_length)

    async def explain_plan(self, verbose: Optional[bool] = False):
        """Return the execution plan for this query.

        The output includes both the vector and FTS search plans.

        Examples
        --------
        >>> import asyncio
        >>> from lancedb import connect_async
        >>> from lancedb.index import FTS
        >>> async def doctest_example():
        ...     conn = await connect_async("./.lancedb")
        ...     table = await conn.create_table("my_table", [{"vector": [99.0, 99.0], "text": "hello world"}])
        ...     await table.create_index("text", config=FTS(with_position=False))
        ...     plan = await table.query().nearest_to([1.0, 2.0]).nearest_to_text("hello").explain_plan(True)
        ...     print(plan)
        >>> asyncio.run(doctest_example()) # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
        RRFReranker(K=60)
            ProjectionExec: expr=[vector@0 as vector, text@3 as text, _distance@2 as _distance, _rowid@1 as _rowid]
            LanceRead: uri=..., projection=[text], source=stream(_rowid)
              GlobalLimitExec: skip=0, fetch=50
                FilterExec: _distance@2 IS NOT NULL
                  SortExec: TopK(fetch=1), expr=[_distance@2 ASC NULLS LAST, _rowid@1 ASC NULLS LAST], preserve_partitioning=[false]
                    KNNVectorDistance: metric=l2
                      LanceRead: uri=..., projection=[vector], num_fragments=..., ...
            ProjectionExec: expr=[vector@3 as vector, text@4 as text, _score@2 as _score, _rowid@0 as _rowid]
            AddRowIdExec
              LanceRead: uri=..., projection=[vector, text], source=stream(_rowaddr)
                GlobalLimitExec: skip=0, fetch=50
                  MatchQuery: column=text, query=[hello]

        Parameters
        ----------
        verbose : bool, default False
            Use a verbose output format.

        Returns
        -------
        plan : str
        """  # noqa: E501

        if self._has_pagination():
            raise PaginationUnsupportedError(
                "explain_plan() does not support cursor pagination"
            )
        # Plan explanation plans both legs (and sends Enterprise requests),
        # so an explicit zero limit has to be rejected before either runs.
        self._reject_explicit_zero_limit()
        fts_query, vec_query, _, _ = await self._create_child_queries()
        vector_plan = await vec_query.explain_plan(verbose)
        fts_plan = await fts_query.explain_plan(verbose)
        # Indent sub-plans under the reranker
        indented_vector = "\n".join("  " + line for line in vector_plan.splitlines())
        indented_fts = "\n".join("  " + line for line in fts_plan.splitlines())
        return f"{self._reranker}\n  {indented_vector}\n  {indented_fts}"

    async def analyze_plan(
        self, distributed_metrics: AnalyzePlanDistributedMetrics = "aggregate"
    ) -> str:
        """
        Execute the query and return the physical execution plan with runtime metrics.

        This runs both the vector and FTS (full-text search) queries and returns
        detailed metrics for each step of execution—such as rows processed,
        elapsed time, I/O stats, and more. It’s useful for debugging and
        performance analysis.

        On a namespace connection with ``"QueryTable"`` pushdown,
        ``analyze_plan()`` is rejected on branch and pinned-version
        (checked-out) handles, because the namespace QueryTable
        protocol has no plan-analysis operation and Embedded
        analysis would bypass server authorization and auditing for
        that snapshot. Use ``explain_plan()`` to inspect both legs'
        plans without executing them.

        Parameters
        ----------
        distributed_metrics : Literal["aggregate", "per_worker", "full"]
            Defaults to "aggregate".
            How distributed worker metrics are displayed for remote query plans.

        Returns
        -------
        plan : str
        """
        if self._has_pagination():
            raise PaginationUnsupportedError(
                "analyze_plan() does not support cursor pagination"
            )
        # Plan analysis executes both legs, so an explicit zero limit has
        # to be rejected before either of them runs.
        self._reject_explicit_zero_limit()
        fts_query, vec_query, _, _ = await self._create_child_queries()
        results = ["Vector Search Query:"]
        results.append(await vec_query.analyze_plan(distributed_metrics))
        results.append("FTS Search Query:")
        results.append(await fts_query.analyze_plan(distributed_metrics))

        return "\n".join(results)


class AsyncTakeQuery(AsyncQueryBase):
    """
    Builder for parameterizing and executing take queries.
    """

    def __init__(self, inner: LanceTakeQuery, table: Optional["AsyncTable"] = None):
        super().__init__(inner, table)

    def use_rte(self, enable: bool) -> "AsyncTakeQuery":
        """Control RTE LSM read routing for this take query.

        ``False`` bypasses the RTE and reads the base table only — the escape
        hatch, since take-by-row-id/offset is not supported on the LSM scanner.
        """
        self._inner.use_rte(enable)
        return self

    async def _can_fetch_plain_legacy_blobs(self, blob_mode: BlobMode) -> bool:
        return False

    async def _plain_scan_to_pandas(
        self,
        blob_mode: BlobMode,
        flatten: Optional[Union[int, bool]] = None,
        *,
        _schema: Optional[pa.Schema] = None,
        **kwargs,
    ) -> Optional["pd.DataFrame"]:
        return None


class BaseQueryBuilder(object):
    """
    Wraps AsyncQueryBase and provides a synchronous interface
    """

    def __init__(self, inner: AsyncQueryBase):
        self._inner = inner

    def to_query_object(self) -> Query:
        return self._inner.to_query_object()

    def select(self, columns: Union[List[str], Mapping[str, Union[str, Expr]]]) -> Self:
        """
        Return only the specified columns.

        By default a query will return all columns from the table.  However, this can
        have a very significant impact on latency.  LanceDb stores data in a columnar
        fashion.  This
        means we can finely tune our I/O to select exactly the columns we need.

        As a best practice you should always limit queries to the columns that you need.
        If you pass in a list of column names then only those columns will be
        returned.

        You can also use this method to create new "dynamic" columns based on your
        existing columns. For example, you may not care about "a" or "b" but instead
        simply want "a + b".  This is often seen in the SELECT clause of an SQL query
        (e.g. `SELECT a+b FROM my_table`).

        To create dynamic columns you can pass in a dictionary. A column will be
        returned for each entry in the map.  The key provides the name of the column.
        The value is an SQL string or an :class:`~lancedb.expr.Expr` that specifies
        how the column is calculated.

        For example, an SQL query might state `SELECT a + b AS combined, c`.  The
        equivalent input to this method would be `{"combined": "a + b", "c": "c"}`.

        Columns will always be returned in the order given, even if that order is
        different than the order used when adding the data.
        """
        self._inner.select(columns)
        return self

    def with_row_id(self) -> Self:
        """
        Include the _rowid column in the results.
        """
        self._inner.with_row_id()
        return self

    def use_rte(self, enable: bool) -> Self:
        """
        Control RTE LSM read routing for this query.

        ``False`` bypasses the RTE and reads the base table only, the escape
        hatch for shapes the LSM scanner cannot honor (e.g. take-by-row-id).
        """
        self._inner.use_rte(enable)
        return self

    def io_buffer_size(self, size: Optional[int]) -> Self:
        """Set the scanner I/O buffer size in bytes for local embedded scans."""
        self._inner.io_buffer_size(size)
        return self

    def batch_readahead(self, readahead: Optional[int]) -> Self:
        """Set the number of batches to read ahead for local embedded scans."""
        self._inner.batch_readahead(readahead)
        return self

    def fragment_readahead(self, readahead: Optional[int]) -> Self:
        """Set the number of fragments to read ahead for local embedded scans."""
        self._inner.fragment_readahead(readahead)
        return self

    def batch_size_bytes(self, size: Optional[int]) -> Self:
        """Set the soft target batch size in bytes for local embedded scans."""
        self._inner.batch_size_bytes(size)
        return self

    def with_row_address(self, with_row_address: bool = True) -> Self:
        """
        Include the _rowaddr column in scanner-backed plain query results.
        """
        self._inner.with_row_address(with_row_address)
        return self

    def with_fragments(self, fragments: Any) -> Self:
        """Restrict execution to the given Lance fragments.

        Fragment selection is supported only by embedded plain-scan blob
        queries through ``to_pandas()``. Other terminals and remote tables
        raise ``NotImplementedError`` before scanning instead of silently
        scanning the full table. Blob-specific ``to_pandas()`` fallbacks keep
        their existing validation errors.
        """
        self._inner.with_fragments(fragments)
        return self

    def fragment_ids(self, fragment_ids: List[int]) -> Self:
        """Restrict execution to the given Lance fragment ids.

        Fragment selection is supported only by embedded plain-scan blob
        queries through ``to_pandas()``. On that path, an empty list selects no
        rows and missing ids raise ``ValueError``. Other terminals and remote
        tables raise ``NotImplementedError`` before scanning instead of
        silently scanning the full table. Blob-specific ``to_pandas()``
        fallbacks keep their existing validation errors.
        """
        self._inner.fragment_ids(fragment_ids)
        return self

    def output_schema(self) -> pa.Schema:
        """
        Return the output schema for the query

        This does not execute the query.
        """
        return LOOP.run(self._inner.output_schema())

    def to_result(self, *, track_total_hits: bool | int = False) -> QueryResult:
        """Execute once and stream the result with optional final metadata."""
        return QueryResult(
            LOOP.run(self._inner.to_result(track_total_hits=track_total_hits))
        )

    def to_batches(
        self,
        *,
        max_batch_length: Optional[int] = None,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> pa.RecordBatchReader:
        """
        Execute the query and return the results as an Apache Arrow RecordBatchReader.

        Parameters
        ----------

        max_batch_length: Optional[int]
            The maximum number of selected records in a single RecordBatch object.
            If not specified, a default batch length is used.
            It is possible for batches to be smaller than the provided length if the
            underlying data is stored in smaller chunks.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
            The timeout also covers reading the batches, so consuming them
            slowly can exceed it.
        blob_mode: str, default "lazy"
            Controls blob conversion as described in
            :meth:`AsyncQueryBase.to_batches`.
        """
        async_reader = LOOP.run(
            self._inner.to_batches(
                max_batch_length=max_batch_length, timeout=timeout, blob_mode=blob_mode
            )
        )

        def iter_sync():
            try:
                while True:
                    yield LOOP.run(async_reader.__anext__())
            except StopAsyncIteration:
                return

        return pa.RecordBatchReader.from_batches(async_reader.schema, iter_sync())

    def to_arrow(
        self,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
    ) -> pa.Table:
        """
        Execute the query and collect the results into an Apache Arrow Table.

        This method will collect all results into memory before returning.  If
        you expect a large number of results, you may want to use
        [to_batches][lancedb.query.AsyncQueryBase.to_batches]

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
        blob_mode: str, default "lazy"
            ``"lazy"`` returns blob v2 descriptors that carry the row id
            ``fetch_blobs`` reads. ``"descriptions"`` returns them without it.
            ``"bytes"`` is not supported for remote or pushdown blob queries.
        """
        return LOOP.run(self._inner.to_arrow(timeout, blob_mode=blob_mode))

    def to_list(
        self,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
        parse_json: bool = False,
    ) -> List[dict]:
        """
        Execute the query and return the results as a list of dictionaries.

        Each list entry is a dictionary with the selected column names as keys,
        or all table columns if `select` is not called. The vector and the "_distance"
        fields are returned whether or not they're explicitly selected.

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
        blob_mode: str, default "lazy"
            Passed through to :meth:`to_arrow`.
        parse_json: bool
            If True, parse values in JSON columns into native Python objects.
            Defaults to False, returning JSON values as strings.

        Examples
        --------
        >>> import lancedb
        >>> import pyarrow as pa
        >>> metadata = {b"ARROW:extension:name": b"arrow.json"}
        >>> field = pa.field("metadata", pa.string(), metadata=metadata)
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table(
        ...     "json_to_list", [{"metadata": '{"source":"api"}'}],
        ...     schema=pa.schema([field]),
        ... )
        >>> query = table.take_offsets([0])
        >>> assert query.to_list() == [{"metadata": '{"source":"api"}'}]
        >>> assert query.to_list(parse_json=True) == [{"metadata": {"source": "api"}}]
        """
        return LOOP.run(
            self._inner.to_list(timeout, blob_mode=blob_mode, parse_json=parse_json)
        )

    def __iter__(self):
        """Iterate over the query results as row dictionaries.

        This is equivalent to iterating over :meth:`to_list`.
        """
        return iter(self.to_list())

    def to_pandas(
        self,
        flatten: Optional[Union[int, bool]] = None,
        timeout: Optional[timedelta] = None,
        *,
        blob_mode: BlobMode = "lazy",
        **kwargs,
    ) -> "pd.DataFrame":
        """
        Execute the query and collect the results into a pandas DataFrame.

        This method will collect all results into memory before returning.  If you
        expect a large number of results, you may want to use
        [to_batches][lancedb.query.AsyncQueryBase.to_batches] and convert each batch to
        pandas separately.

        Examples
        --------

        >>> import asyncio
        >>> from lancedb import connect_async
        >>> async def doctest_example():
        ...     conn = await connect_async("./.lancedb")
        ...     table = await conn.create_table("my_table", data=[{"a": 1, "b": 2}])
        ...     async for batch in await table.query().to_batches():
        ...         batch_df = batch.to_pandas()
        >>> asyncio.run(doctest_example())

        Parameters
        ----------
        flatten: Optional[Union[int, bool]]
            If flatten is True, flatten all nested columns.
            If flatten is an integer, flatten the nested columns up to the
            specified depth.
            If unspecified, do not flatten the nested columns.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
        blob_mode: str, default "lazy"
            Passed through to :meth:`AsyncQueryBase.to_pandas`.
        **kwargs
            Forwarded to pyarrow.Table.to_pandas after query execution and
            optional flattening.
        """
        return LOOP.run(
            self._inner.to_pandas(flatten, timeout, blob_mode=blob_mode, **kwargs)
        )

    def to_polars(
        self,
        timeout: Optional[timedelta] = None,
    ) -> "pl.DataFrame":
        """
        Execute the query and collect the results into a Polars DataFrame.

        JSON columns become strings, UUID columns become binary values and fixed-shape
        tensors become arrays. Maps become lists of ``key`` and ``value`` structs, and
        ``float16`` values become ``float32``. Dictionaries of strings become
        categoricals, and those of other types become plain values.
        An Enum column with values outside its categories becomes categorical.

        This method will collect all results into memory before returning.  If you
        expect a large number of results, you may want to use
        [to_batches][lancedb.query.AsyncQueryBase.to_batches] and convert each batch to
        polars separately.

        Parameters
        ----------
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.

        Examples
        --------

        >>> import asyncio
        >>> import polars as pl
        >>> from lancedb import connect_async
        >>> async def doctest_example():
        ...     conn = await connect_async("./.lancedb")
        ...     table = await conn.create_table("my_table", data=[{"a": 1, "b": 2}])
        ...     async for batch in await table.query().to_batches():
        ...         batch_df = pl.from_arrow(batch)
        >>> asyncio.run(doctest_example())
        """
        return LOOP.run(self._inner.to_polars(timeout))

    def to_pydantic(
        self,
        model: type[T],
        *,
        timeout: Optional[timedelta] = None,
        blob_mode: BlobMode = "lazy",
    ) -> list[T]:
        """
        Execute the query and convert the results to a list of pydantic models.

        See [AsyncQueryBase.to_pydantic][lancedb.query.AsyncQueryBase.to_pydantic]
        for how extra columns, aliases, Arrow maps, and ``blob_mode`` are handled.

        Parameters
        ----------
        model: Type[LanceModel]
            The pydantic model to use.
        timeout: Optional[timedelta]
            The maximum time to wait for the query to complete.
            If not specified, no timeout is applied. If the query does not
            complete within the specified time, an error will be raised.
        blob_mode: str, default "lazy"
            Controls how blob columns are read before building models. Pass
            ``"bytes"`` to materialize top-level and struct-nested blob columns
            into ``Blob`` fields.

        Returns
        -------
        List[LanceModel]

        Examples
        --------
        >>> import lancedb
        >>> from lancedb.pydantic import LanceModel
        >>> class Item(LanceModel):
        ...     id: int
        ...     name: str
        >>> db = lancedb.connect("memory://")
        >>> table = db.create_table(
        ...     "take_to_pydantic", [Item(id=1, name="foo"), Item(id=2, name="bar")]
        ... )
        >>> table.take_offsets([1]).to_pydantic(Item)
        [Item(id=2, name='bar')]
        """
        return LOOP.run(
            self._inner.to_pydantic(model, timeout=timeout, blob_mode=blob_mode)
        )

    def explain_plan(self, verbose: Optional[bool] = False):
        """Return the execution plan for this query.

        Examples
        --------
        >>> import asyncio
        >>> from lancedb import connect_async
        >>> async def doctest_example():
        ...     conn = await connect_async("./.lancedb")
        ...     table = await conn.create_table("my_table", [{"vector": [99.0, 99.0]}])
        ...     plan = await table.query().nearest_to([1.0, 2.0]).explain_plan(True)
        ...     print(plan)
        >>> asyncio.run(doctest_example()) # doctest: +ELLIPSIS, +NORMALIZE_WHITESPACE
        ProjectionExec: expr=[vector@0 as vector, _distance@2 as _distance]
          GlobalLimitExec: skip=0, fetch=10
            FilterExec: _distance@2 IS NOT NULL
              SortExec: TopK(fetch=1), expr=[_distance@2 ASC NULLS LAST, _rowid@1 ASC NULLS LAST], preserve_partitioning=[false]
                KNNVectorDistance: metric=l2
                  LanceRead: uri=..., projection=[vector], num_fragments=..., ...
        <BLANKLINE>
        <BLANKLINE>

        Parameters
        ----------
        verbose : bool, default False
            Use a verbose output format.

        Returns
        -------
        plan : str
        """  # noqa: E501
        return LOOP.run(self._inner.explain_plan(verbose))

    def analyze_plan(
        self, distributed_metrics: AnalyzePlanDistributedMetrics = "aggregate"
    ) -> str:
        """Execute the query and display with runtime metrics.

        Parameters
        ----------
        distributed_metrics : Literal["aggregate", "per_worker", "full"]
            Defaults to "aggregate".
            How distributed worker metrics are displayed for remote query plans.

        Returns
        -------
        plan : str
        """
        return LOOP.run(self._inner.analyze_plan(distributed_metrics))


_BUILTIN_VECTOR_TO_QUERY_OBJECT = LanceVectorQueryBuilder.to_query_object
_BUILTIN_HYBRID_TO_QUERY_OBJECT = LanceHybridQueryBuilder.to_query_object
_BUILTIN_BASE_TO_QUERY_OBJECT = BaseQueryBuilder.to_query_object
_BUILTIN_DIRECT_SCANNER_TO_QUERY_OBJECT = frozenset(
    {
        LanceVectorQueryBuilder.to_query_object,
        LanceEmptyQueryBuilder.to_query_object,
        LanceFtsQueryBuilder.to_query_object,
        AsyncQueryBase.to_query_object,
    }
)


class LanceTakeQueryBuilder(BaseQueryBuilder):
    """
    Builder for parameterizing and executing take queries.
    """

    def __init__(self, inner: AsyncTakeQuery):
        super().__init__(inner)
