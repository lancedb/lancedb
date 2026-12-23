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


def _nests_struct(data_type: pa.DataType, sliced: bool = False) -> bool:
    if isinstance(data_type, pa.BaseExtensionType):
        data_type = data_type.storage_type
    is_struct = pa.types.is_struct(data_type)
    if is_struct and sliced:
        return True
    # Rust slices the children of structs and fixed-size lists, but not of lists.
    slices = is_struct or pa.types.is_fixed_size_list(data_type)
    return any(
        _nests_struct(data_type.field(i).type, slices)
        for i in range(data_type.num_fields)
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
    ):
        return _has_struct_offset(array.values)
    return False


def remove_struct_offsets(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Copy the columns of a batch that Rust cannot import, and keep the others."""
    affected = [_has_struct_offset(column) for column in batch.columns]
    if not any(affected):
        return batch
    columns = [
        # Concatenating copies the values into an array without offsets.
        pa.concat_arrays([column]) if copy else column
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
