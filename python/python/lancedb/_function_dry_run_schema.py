# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Arrow schemas and the initialization row for a Function dry run."""

from __future__ import annotations

import json
import math
from typing import TYPE_CHECKING, Any

import pyarrow as pa

if TYPE_CHECKING:
    from .functions import FunctionParameter, FunctionResultField, FunctionSignature


def _arrow_type(text: str) -> pa.DataType:
    if text.startswith("{"):
        return _exact_type(json.loads(text))
    if text == "blob_v2":
        return pa.large_binary()
    kind, separator, items = text.partition("<")
    if not separator:
        return pa.type_for_alias(text)
    child = items[:-1]
    size = None
    if kind == "fixed_size_list":
        child, size_text = child.rsplit(",", 1)
        size = int(size_text)
    field = pa.field("item", _arrow_type(child.strip()), nullable=False)
    return _list_type(kind, field, size)


def _list_type(kind, field, size):
    if kind == "list":
        return pa.list_(field)
    if kind == "large_list":
        return pa.large_list(field)
    if kind == "fixed_size_list":
        return pa.list_(field, size)
    raise ValueError(f"unsupported Function Arrow type {kind!r}")


def _exact_field(field):
    if (field.get("metadata") or {}).get("ARROW:extension:name") == "lance.blob.v2":
        data_type = pa.large_binary()
    else:
        data_type = _exact_type(field["type"])
    return pa.field(field["name"], data_type, nullable=field["nullable"])


def _exact_type(spec):
    kind = spec["type"]
    if kind == "struct":
        return pa.struct([_exact_field(field) for field in spec["fields"]])
    if kind in {"list", "large_list", "fixed_size_list"}:
        return _list_type(kind, _exact_field(spec["fields"][0]), spec.get("length"))
    if kind == "map":
        entries = spec["fields"][0]["type"]["fields"]
        key, item = map(_exact_field, entries)
        return pa.map_(key, item)
    if kind in {"decimal128", "decimal256"}:
        length = spec["length"]
        precision = (length + 500) // 1000
        decimal = pa.decimal128 if kind == "decimal128" else pa.decimal256
        return decimal(precision, length - precision * 1000)
    if kind == "timestamp":
        return pa.timestamp("us")
    if kind.startswith("timestamp:"):
        _, unit, zone = kind.split(":", 2)
        return pa.timestamp(unit, tz=None if zone == "-" else zone)
    if kind == "duration":
        return pa.duration("us")
    if kind.startswith("duration:"):
        return pa.duration(kind.split(":", 1)[1])
    return pa.type_for_alias(kind)


def _parameter_field(parameter: FunctionParameter | FunctionResultField) -> pa.Field:
    return pa.field(
        parameter.name, _arrow_type(parameter.arrow_type), parameter.nullable
    )


def _function_schemas(signature: FunctionSignature) -> tuple[pa.Schema, pa.Schema]:
    if any(field.blob_access == "reader" for field in signature.inputs):
        raise ValueError(
            "dry_run requires materialized input and cannot open BlobReader, "
            "Video, MCAP, VideoClip or MCAPClip"
        )
    inputs = pa.schema([_parameter_field(field) for field in signature.inputs])
    output = signature.output
    if output.kind == "scalar" and output.arrow_type is not None:
        value_type = _arrow_type(output.arrow_type)
        nullable = bool(output.nullable)
    elif output.kind == "named_struct":
        value_type = pa.struct([_parameter_field(field) for field in output.fields])
        nullable = False
    else:
        raise ValueError(
            f"dry_run does not support Function output kind {output.kind!r}"
        )
    value = pa.field("$value", value_type, nullable=nullable)
    return inputs, pa.schema([value])


def _validate_literal_type(value, field, path):
    if value is None:
        if not field.nullable:
            raise ValueError(f"initialization field {path!r} requires a value")
        return

    data_type = field.type
    if pa.types.is_struct(data_type) and isinstance(value, dict):
        names = {child.name for child in data_type}
        unknown = value.keys() - names
        if unknown:
            raise ValueError(
                f"initialization field {path!r} has unknown fields {sorted(unknown)!r}"
            )
        for child in data_type:
            _validate_literal_type(value.get(child.name), child, f"{path}.{child.name}")
        return
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ) and isinstance(value, list):
        if pa.types.is_fixed_size_list(data_type) and len(value) != data_type.list_size:
            raise ValueError(
                f"initialization field {path!r} requires {data_type.list_size} items"
            )
        for item in value:
            _validate_literal_type(item, data_type.value_field, f"{path}[]")
        return
    if (
        pa.types.is_boolean(data_type)
        and type(value) is bool
        or pa.types.is_integer(data_type)
        and type(value) is int
        or pa.types.is_floating(data_type)
        and type(value) in (int, float)
        or (pa.types.is_string(data_type) or pa.types.is_large_string(data_type))
        and type(value) is str
    ):
        return
    raise TypeError(f"initialization field {path!r} requires {data_type}")


def _initialization_batch(
    fields: tuple[FunctionParameter, ...], values: dict[str, Any]
) -> pa.RecordBatch:
    schema = pa.schema([_parameter_field(parameter) for parameter in fields])
    unknown = values.keys() - set(schema.names)
    if unknown:
        raise ValueError(f"unknown initialization fields: {sorted(unknown)!r}")
    if not fields:
        return pa.record_batch([pa.nulls(1)], names=["unused"]).select([])
    columns = []
    for field in schema:
        value = values.get(field.name)
        _validate_literal_type(value, field, field.name)
        try:
            column = pa.array([value], type=field.type)
            _check_floats(column[0].as_py(), field.name)
        except (pa.ArrowException, OverflowError) as exc:
            raise ValueError(
                f"initialization field {field.name!r} cannot be encoded as {field.type}"
            ) from exc
        columns.append(column)
    return pa.record_batch(columns, schema=schema)


def _check_floats(value, name):
    if isinstance(value, dict):
        for child in value.values():
            _check_floats(child, name)
    elif isinstance(value, list):
        for child in value:
            _check_floats(child, name)
    elif isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"initialization field {name!r} must be finite")
