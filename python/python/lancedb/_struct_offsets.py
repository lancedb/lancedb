# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Remove the struct offsets that Arrow Rust cannot import.

A struct inside another struct or a fixed-size list must not have an offset when
it is handed to Rust. Arrow Rust 55 to 59 applies that offset twice and panics
(https://github.com/apache/arrow-rs/pull/10835). PyArrow makes such arrays
when it slices a table, splits it into batches, scans a Parquet file or casts a
sliced list.

This module and its callers can be deleted once LanceDB uses Arrow 60.
"""

import pyarrow as pa


def _is_list_view_type(data_type: pa.DataType) -> bool:
    is_lv = getattr(pa.types, "is_list_view", None)
    is_llv = getattr(pa.types, "is_large_list_view", None)
    return bool((is_lv and is_lv(data_type)) or (is_llv and is_llv(data_type)))


def _nests_struct(data_type: pa.DataType, sliced: bool = False) -> bool:
    if isinstance(data_type, pa.BaseExtensionType):
        data_type = data_type.storage_type
    if pa.types.is_dictionary(data_type):
        return _nests_struct(data_type.value_type, False)
    is_struct = pa.types.is_struct(data_type)
    if is_struct and sliced:
        return True
    # Rust slices the children of structs and fixed-size lists, but not of lists.
    slices = is_struct or pa.types.is_fixed_size_list(data_type)
    return any(
        _nests_struct(data_type.field(i).type, slices)
        for i in range(data_type.num_fields)
    )


def _has_dictionary(data_type: pa.DataType) -> bool:
    if isinstance(data_type, pa.BaseExtensionType):
        data_type = data_type.storage_type
    if pa.types.is_dictionary(data_type):
        return True
    return any(
        _has_dictionary(data_type.field(i).type) for i in range(data_type.num_fields)
    )


def _has_struct_offset(array: pa.Array, sliced: bool = False) -> bool:
    if isinstance(array, pa.ExtensionArray):
        array = array.storage
    data_type = array.type
    if pa.types.is_struct(data_type):
        # field() adds the offset of the struct to the offset of the child.
        return (sliced and array.offset > 0) or any(
            _has_struct_offset(array.field(i), True)
            for i in range(data_type.num_fields)
        )
    if pa.types.is_fixed_size_list(data_type):
        # values ignores the offset of the list.
        values = array.values.slice(array.offset * data_type.list_size)
        return _has_struct_offset(values, True)
    if (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_map(data_type)
        or _is_list_view_type(data_type)
    ):
        return _has_struct_offset(array.values)
    if pa.types.is_union(data_type):
        return any(
            _has_struct_offset(array.field(i)) for i in range(data_type.num_fields)
        )
    if pa.types.is_dictionary(data_type):
        return _has_struct_offset(array.dictionary)
    return False


def _clear_struct_offsets(array: pa.Array, sliced: bool = False) -> pa.Array:
    if not _has_struct_offset(array, sliced):
        return array
    if not _has_dictionary(array.type):
        # Concatenating copies the values into an array without offsets.
        return pa.concat_arrays([array])
    if isinstance(array, pa.ExtensionArray):
        return pa.ExtensionArray.from_storage(
            array.type, _clear_struct_offsets(array.storage, sliced)
        )
    data_type = array.type
    if pa.types.is_dictionary(data_type):
        # pa.concat_arrays preserves the offset on a DictionaryArray's dictionary,
        # so clear the dictionary values explicitly.
        cleaned_dict = _clear_struct_offsets(array.dictionary, False)
        indices = (
            pa.concat_arrays([array.indices]) if array.offset > 0 else array.indices
        )
        return pa.DictionaryArray.from_arrays(
            indices, cleaned_dict, ordered=data_type.ordered
        )
    if array.offset > 0:
        array = pa.concat_arrays([array])
    mask = array.is_null() if array.null_count else None
    if pa.types.is_struct(data_type):
        children = [
            _clear_struct_offsets(array.field(i), True)
            for i in range(data_type.num_fields)
        ]
        return pa.StructArray.from_arrays(children, fields=list(data_type), mask=mask)
    if pa.types.is_list(data_type):
        return pa.ListArray.from_arrays(
            array.offsets,
            _clear_struct_offsets(array.values, False),
            type=data_type,
            mask=mask,
        )
    if pa.types.is_large_list(data_type):
        return pa.LargeListArray.from_arrays(
            array.offsets,
            _clear_struct_offsets(array.values, False),
            type=data_type,
            mask=mask,
        )
    if pa.types.is_fixed_size_list(data_type):
        return pa.FixedSizeListArray.from_arrays(
            _clear_struct_offsets(array.values, True), type=data_type, mask=mask
        )
    if getattr(pa.types, "is_list_view", lambda _: False)(data_type):
        return pa.ListViewArray.from_arrays(
            array.offsets,
            array.sizes,
            _clear_struct_offsets(array.values, False),
            type=data_type,
            mask=mask,
        )
    if getattr(pa.types, "is_large_list_view", lambda _: False)(data_type):
        return pa.LargeListViewArray.from_arrays(
            array.offsets,
            array.sizes,
            _clear_struct_offsets(array.values, False),
            type=data_type,
            mask=mask,
        )
    if pa.types.is_map(data_type):
        cleaned_keys = _clear_struct_offsets(array.keys, False)
        cleaned_items = _clear_struct_offsets(array.items, False)
        entries_type = data_type.field(0).type
        entries = pa.StructArray.from_arrays(
            [cleaned_keys, cleaned_items], fields=list(entries_type)
        )
        return pa.Array.from_buffers(
            data_type,
            len(array),
            [array.buffers()[0], array.buffers()[1]],
            children=[entries],
        )
    if pa.types.is_union(data_type):
        children = [
            _clear_struct_offsets(array.field(i), False)
            for i in range(data_type.num_fields)
        ]
        field_names = [data_type.field(i).name for i in range(data_type.num_fields)]
        if pa.types.is_dense_union(data_type):
            return pa.UnionArray.from_dense(
                array.type_codes,
                array.offsets,
                children,
                field_names=field_names,
                type_codes=data_type.type_codes,
            )
        return pa.UnionArray.from_sparse(
            array.type_codes,
            children,
            field_names=field_names,
            type_codes=data_type.type_codes,
        )
    return pa.concat_arrays([array])


def remove_struct_offsets(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Copy the columns of a batch that Rust cannot import, and keep the others."""
    affected = [_has_struct_offset(column) for column in batch.columns]
    if not any(affected):
        return batch
    columns = [
        _clear_struct_offsets(column) if copy else column
        for column, copy in zip(batch.columns, affected)
    ]
    return pa.RecordBatch.from_arrays(columns, schema=batch.schema)


def importable_reader(reader: pa.RecordBatchReader) -> pa.RecordBatchReader:
    """Apply `remove_struct_offsets` to each batch as it is read."""
    if not any(_nests_struct(field.type) for field in reader.schema):
        return reader
    return pa.RecordBatchReader.from_batches(
        reader.schema, map(remove_struct_offsets, reader)
    )
