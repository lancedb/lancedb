# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Storage-and-wrap casting helpers for nested blob v2 extension columns."""

from __future__ import annotations

from typing import Any, Optional

import pyarrow as pa

from .schema import _BLOB_EXTENSION_NAME, _type_contains_blob_v2


def _is_blob_v2_extension_type(data_type: pa.DataType) -> bool:
    return (
        isinstance(data_type, pa.ExtensionType)
        and data_type.extension_name == _BLOB_EXTENSION_NAME
    )


def _with_list_value_type(data_type: pa.DataType, value_field: pa.Field) -> pa.DataType:
    if pa.types.is_fixed_size_list(data_type):
        return pa.list_(value_field, data_type.list_size)
    if pa.types.is_large_list(data_type):
        return pa.large_list(value_field)
    return pa.list_(value_field)


def _blob_storage_type(data_type: pa.DataType) -> pa.DataType:
    """Replace blob v2 extension types inside `data_type` with their storage types."""
    if _is_blob_v2_extension_type(data_type):
        assert isinstance(data_type, pa.ExtensionType)
        return data_type.storage_type
    if pa.types.is_struct(data_type):
        return pa.struct(
            [field.with_type(_blob_storage_type(field.type)) for field in data_type]
        )
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        value_field = data_type.value_field.with_type(
            _blob_storage_type(data_type.value_type)
        )
        return _with_list_value_type(data_type, value_field)
    if pa.types.is_map(data_type):
        return pa.map_(
            data_type.key_field.with_type(_blob_storage_type(data_type.key_type)),
            data_type.item_field.with_type(_blob_storage_type(data_type.item_type)),
            keys_sorted=data_type.keys_sorted,
        )
    return data_type


def _unwrap_blob_extensions(array: Any) -> Any:
    """Recursively unwrap blob v2 extension arrays to their storage arrays."""
    if not _type_contains_blob_v2(array.type):
        return array
    if isinstance(array, pa.ChunkedArray):
        storage_type = _blob_storage_type(array.type)
        if array.num_chunks == 0:
            return pa.chunked_array([], type=storage_type)
        return pa.chunked_array(
            [_unwrap_blob_extensions(chunk) for chunk in array.chunks],
            type=storage_type,
        )
    if _is_blob_v2_extension_type(array.type):
        return array.storage
    if pa.types.is_struct(array.type):
        children = [
            _unwrap_blob_extensions(array.field(i))
            for i in range(array.type.num_fields)
        ]
        fields = [
            array.type.field(i).with_type(children[i].type)
            for i in range(array.type.num_fields)
        ]
        mask = array.is_null() if array.null_count else None
        return pa.StructArray.from_arrays(children, fields=fields, mask=mask)
    if (
        pa.types.is_list(array.type)
        or pa.types.is_large_list(array.type)
        or pa.types.is_fixed_size_list(array.type)
    ):
        values = _unwrap_blob_extensions(array.values)
        storage_type = _with_list_value_type(
            array.type, array.type.value_field.with_type(values.type)
        )
        own_buffers = 1 if pa.types.is_fixed_size_list(array.type) else 2
        return pa.Array.from_buffers(
            storage_type,
            len(array),
            array.buffers()[:own_buffers],
            array.null_count,
            array.offset,
            [values],
        )
    if pa.types.is_map(array.type):
        entries = _unwrap_blob_extensions(array.values)
        storage_type = pa.map_(
            entries.type.field(0),
            entries.type.field(1),
            keys_sorted=array.type.keys_sorted,
        )
        return pa.Array.from_buffers(
            storage_type,
            len(array),
            array.buffers()[:2],
            array.null_count,
            array.offset,
            [entries],
        )
    return array


def _wrap_blob_extensions(array: Any, target_type: pa.DataType) -> Any:
    """Wrap storage structs recursively instead of Table.cast(schema), which fails
    for nested extension types on PyArrow 16 and 17.
    """
    if not _type_contains_blob_v2(target_type):
        return array
    if isinstance(array, pa.ChunkedArray):
        if array.num_chunks == 0:
            return pa.chunked_array([], type=target_type)
        return pa.chunked_array(
            [_wrap_blob_extensions(chunk, target_type) for chunk in array.chunks],
            type=target_type,
        )
    if _is_blob_v2_extension_type(target_type):
        if isinstance(array.type, pa.ExtensionType):
            return array
        assert isinstance(target_type, pa.ExtensionType)
        return pa.ExtensionArray.from_storage(target_type, array)
    if pa.types.is_struct(target_type):
        children = [
            _wrap_blob_extensions(array.field(i), target_type.field(i).type)
            for i in range(target_type.num_fields)
        ]
        mask = array.is_null() if array.null_count else None
        return pa.StructArray.from_arrays(children, fields=list(target_type), mask=mask)
    if (
        pa.types.is_list(target_type)
        or pa.types.is_large_list(target_type)
        or pa.types.is_fixed_size_list(target_type)
    ):
        values = _wrap_blob_extensions(array.values, target_type.value_type)
        own_buffers = 1 if pa.types.is_fixed_size_list(target_type) else 2
        return pa.Array.from_buffers(
            target_type,
            len(array),
            array.buffers()[:own_buffers],
            array.null_count,
            array.offset,
            [values],
        )
    if pa.types.is_map(target_type):
        entries_type = pa.struct([target_type.key_field, target_type.item_field])
        entries = _wrap_blob_extensions(array.values, entries_type)
        return pa.Array.from_buffers(
            target_type,
            len(array),
            array.buffers()[:2],
            array.null_count,
            array.offset,
            [entries],
        )
    return array


def _check_same_blob_extension(source: pa.DataType, target: pa.DataType) -> None:
    """Raise as Arrow's cast does when a blob v2 column changes extension class."""
    if _is_blob_v2_extension_type(source):
        if isinstance(target, pa.ExtensionType) and not source.equals(target):
            raise pa.ArrowTypeError(
                f"Casting from '{source}' to different extension type "
                f"'{target}' not permitted. One can first cast to the storage "
                "type, then to the extension type."
            )
        return
    if pa.types.is_struct(source) and pa.types.is_struct(target):
        for field in source:
            index = target.get_field_index(field.name)
            if index >= 0:
                _check_same_blob_extension(field.type, target.field(index).type)
    elif _is_list_like(source) and _is_list_like(target):
        _check_same_blob_extension(source.value_type, target.value_type)
    elif pa.types.is_map(source) and pa.types.is_map(target):
        _check_same_blob_extension(source.key_type, target.key_type)
        _check_same_blob_extension(source.item_type, target.item_type)


def _is_list_like(data_type: pa.DataType) -> bool:
    return (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    )


def _cast_array_with_blobs(array: Any, target_type: pa.DataType) -> Any:
    """Cast an array without passing nested blob v2 extensions to Arrow cast."""
    source_has_blob = _type_contains_blob_v2(array.type)
    target_has_blob = _type_contains_blob_v2(target_type)
    if not source_has_blob and not target_has_blob:
        return array.cast(target_type)
    if source_has_blob:
        _check_same_blob_extension(array.type, target_type)
        array = _unwrap_blob_extensions(array)
    cast = array.cast(_blob_storage_type(target_type))
    if not target_has_blob:
        return cast
    return _wrap_blob_extensions(cast, target_type)


def _schema_with_metadata(
    fields: list[pa.Field], metadata: Optional[dict[bytes, bytes]]
) -> pa.Schema:
    schema_metadata: Optional[dict[bytes | str, bytes | str]] = (
        {k: v for k, v in metadata.items()} if metadata is not None else None
    )
    return pa.schema(fields, metadata=schema_metadata)


def _cast_table_with_blobs(table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    """Cast a table without passing nested blob v2 extensions to Arrow cast.

    Tables with no blob v2 extension columns go straight to ``table.cast`` with
    no extra pass over column data.
    """
    source_blob_cols = {
        i for i, field in enumerate(table.schema) if _type_contains_blob_v2(field.type)
    }
    target_blob_cols = {
        i for i, field in enumerate(target_schema) if _type_contains_blob_v2(field.type)
    }
    if not source_blob_cols and not target_blob_cols:
        return table.cast(target_schema)

    if source_blob_cols:
        for i in source_blob_cols:
            if i < len(target_schema):
                _check_same_blob_extension(
                    table.schema.field(i).type, target_schema.field(i).type
                )
        unwrapped_columns = [
            _unwrap_blob_extensions(table.column(i))
            if i in source_blob_cols
            else table.column(i)
            for i in range(table.num_columns)
        ]
        unwrapped_schema = _schema_with_metadata(
            [
                field.with_type(_blob_storage_type(field.type))
                if i in source_blob_cols
                else field
                for i, field in enumerate(table.schema)
            ],
            table.schema.metadata,
        )
        table = pa.Table.from_arrays(unwrapped_columns, schema=unwrapped_schema)

    storage_schema = _schema_with_metadata(
        [
            field.with_type(_blob_storage_type(field.type))
            if i in target_blob_cols
            else field
            for i, field in enumerate(target_schema)
        ],
        target_schema.metadata,
    )
    cast_table = table.cast(storage_schema)
    if not target_blob_cols:
        return cast_table
    columns = [
        _wrap_blob_extensions(cast_table.column(i), field.type)
        if i in target_blob_cols
        else cast_table.column(i)
        for i, field in enumerate(target_schema)
    ]
    return pa.Table.from_arrays(columns, schema=target_schema)
