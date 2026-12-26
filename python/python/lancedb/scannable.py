# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import singledispatch
import sys
import threading
from typing import Callable, Iterable, Iterator, Optional, Union
from lancedb.arrow import to_arrow
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from ._lancedb import (
    _localize_naive_timestamp_array as _rust_localize_naive_timestamp_array,
    _validate_arrow_extensions,
)
from ._struct_offsets import importable_reader
from .pydantic import LanceModel
from ._blob_cast import _cast_table_with_blobs
from .schema import is_blob_like_field


def _needs_timezone_localization(
    source_type: pa.DataType, target_type: pa.DataType
) -> bool:
    if pa.types.is_dictionary(source_type) or pa.types.is_dictionary(target_type):
        src_val = (
            source_type.value_type
            if pa.types.is_dictionary(source_type)
            else source_type
        )
        tgt_val = (
            target_type.value_type
            if pa.types.is_dictionary(target_type)
            else target_type
        )
        return _needs_timezone_localization(src_val, tgt_val)
    if (
        pa.types.is_timestamp(source_type)
        and source_type.tz is None
        and pa.types.is_timestamp(target_type)
        and target_type.tz is not None
    ):
        return True
    if pa.types.is_struct(source_type) and pa.types.is_struct(target_type):
        return any(
            target_type.get_field_index(child.name) != -1
            and _needs_timezone_localization(
                child.type, target_type.field(child.name).type
            )
            for child in source_type
        )
    if (
        pa.types.is_list(source_type)
        or pa.types.is_large_list(source_type)
        or pa.types.is_fixed_size_list(source_type)
    ) and (
        pa.types.is_list(target_type)
        or pa.types.is_large_list(target_type)
        or pa.types.is_fixed_size_list(target_type)
    ):
        return _needs_timezone_localization(
            source_type.value_type, target_type.value_type
        )
    if pa.types.is_map(source_type) and pa.types.is_map(target_type):
        return _needs_timezone_localization(
            source_type.key_type, target_type.key_type
        ) or _needs_timezone_localization(source_type.item_type, target_type.item_type)
    return False


def _localize_naive_timestamps(column: pa.Array, target_type: pa.DataType) -> pa.Array:
    """Attach target timezone as wall-clock time to naive timestamps before casting."""
    src_type = column.type
    if pa.types.is_dictionary(src_type):
        tgt_val_type = (
            target_type.value_type
            if pa.types.is_dictionary(target_type)
            else target_type
        )
        if not _needs_timezone_localization(src_type.value_type, tgt_val_type):
            return column
        localized_dict = _localize_naive_timestamps(column.dictionary, tgt_val_type)
        return pa.DictionaryArray.from_arrays(
            column.indices, localized_dict, ordered=src_type.ordered
        )
    if pa.types.is_dictionary(target_type):
        target_type = target_type.value_type
    if (
        pa.types.is_timestamp(src_type)
        and src_type.tz is None
        and pa.types.is_timestamp(target_type)
        and target_type.tz is not None
    ):
        return _rust_localize_naive_timestamp_array(column, target_type)
    if pa.types.is_struct(src_type) and pa.types.is_struct(target_type):
        child_arrays = []
        child_fields = []
        changed = False
        for i, src_child in enumerate(src_type):
            child_arr = column.field(i)
            if target_type.get_field_index(src_child.name) != -1:
                tgt_child = target_type.field(src_child.name)
                if _needs_timezone_localization(src_child.type, tgt_child.type):
                    child_arr = _localize_naive_timestamps(child_arr, tgt_child.type)
                    changed = True
            child_arrays.append(child_arr)
            child_fields.append(src_child.with_type(child_arr.type))
        if not changed:
            return column
        mask = column.is_null() if column.null_count else None
        return pa.StructArray.from_arrays(child_arrays, fields=child_fields, mask=mask)
    if (pa.types.is_list(src_type) or pa.types.is_large_list(src_type)) and (
        pa.types.is_list(target_type)
        or pa.types.is_large_list(target_type)
        or pa.types.is_fixed_size_list(target_type)
    ):
        if not _needs_timezone_localization(
            src_type.value_type, target_type.value_type
        ):
            return column
        start = column.offsets[0].as_py() if len(column) else 0
        end = column.offsets[len(column)].as_py() if len(column) else 0
        values = _localize_naive_timestamps(
            column.values.slice(start, end - start), target_type.value_type
        )
        offsets = pc.subtract(column.offsets.slice(0, len(column) + 1), start)
        mask = column.is_null() if column.null_count else None
        cls = pa.LargeListArray if pa.types.is_large_list(src_type) else pa.ListArray
        return cls.from_arrays(offsets, values, mask=mask)
    if pa.types.is_fixed_size_list(src_type) and (
        pa.types.is_list(target_type)
        or pa.types.is_large_list(target_type)
        or pa.types.is_fixed_size_list(target_type)
    ):
        if not _needs_timezone_localization(
            src_type.value_type, target_type.value_type
        ):
            return column
        size = src_type.list_size
        values = _localize_naive_timestamps(
            column.values.slice(column.offset * size, len(column) * size),
            target_type.value_type,
        )
        mask = column.is_null() if column.null_count else None
        return pa.FixedSizeListArray.from_arrays(values, list_size=size, mask=mask)
    if pa.types.is_map(src_type) and pa.types.is_map(target_type):
        start = column.offsets[0].as_py() if len(column) else 0
        end = column.offsets[len(column)].as_py() if len(column) else 0
        keys = _localize_naive_timestamps(
            column.keys.slice(start, end - start), target_type.key_type
        )
        items = _localize_naive_timestamps(
            column.items.slice(start, end - start), target_type.item_type
        )
        offsets = pc.subtract(
            column.offsets.slice(0, len(column) + 1),
            pa.scalar(start, type=pa.int32()),
        )
        mask = column.is_null() if column.null_count else None
        if mask is None:
            return pa.MapArray.from_arrays(offsets, keys, items)
        try:
            return pa.MapArray.from_arrays(offsets, keys, items, mask=mask)
        except TypeError:
            return _build_nullable_map_array(
                src_type, keys, items, offsets, mask, len(column)
            )
    return column


def _build_nullable_map_array(
    src_type: pa.MapType,
    keys: pa.Array,
    items: pa.Array,
    offsets: pa.Array,
    mask: pa.BooleanArray,
    length: int,
) -> pa.MapArray:
    # PyArrow < 17 does not accept `mask` on `MapArray.from_arrays`; build the
    # array directly from int32 offsets and the declared map child fields.
    key_field = pa.field(src_type.key_field.name, keys.type, nullable=False)
    item_field = pa.field(
        src_type.item_field.name,
        items.type,
        nullable=src_type.item_field.nullable,
    )
    map_type = pa.map_(key_field, item_field, keys_sorted=src_type.keys_sorted)
    entries = pa.StructArray.from_arrays([keys, items], fields=[key_field, item_field])
    null_bitmap = pc.invert(mask).buffers()[1]
    offset_buffer = offsets.cast(pa.int32()).buffers()[1]
    return pa.Array.from_buffers(
        map_type,
        length,
        [null_bitmap, offset_buffer],
        children=[entries],
    )


def _localized_field_type(
    source_type: pa.DataType, target_type: pa.DataType
) -> pa.DataType:
    if not _needs_timezone_localization(source_type, target_type):
        return source_type
    empty = pa.array([], type=source_type)
    return _localize_naive_timestamps(empty, target_type).type


def _localized_model_type(
    source_type: pa.DataType, target_type: pa.DataType
) -> pa.DataType:
    if pa.types.is_timestamp(source_type) and pa.types.is_timestamp(target_type):
        if source_type.tz is None and target_type.tz is not None:
            return pa.timestamp(source_type.unit, "UTC")
        return source_type
    if pa.types.is_dictionary(source_type):
        tgt_val = (
            target_type.value_type
            if pa.types.is_dictionary(target_type)
            else target_type
        )
        new_val = _localized_model_type(source_type.value_type, tgt_val)
        if new_val != source_type.value_type:
            return pa.dictionary(
                source_type.index_type, new_val, ordered=source_type.ordered
            )
        return source_type
    if pa.types.is_struct(source_type) and pa.types.is_struct(target_type):
        tgt_fields = {f.name: f.type for f in target_type}
        return pa.struct(
            [
                f.with_type(_localized_model_type(f.type, tgt_fields[f.name]))
                if f.name in tgt_fields
                else f
                for f in source_type
            ]
        )
    if _is_list_like(source_type) and _is_list_like(target_type):
        # Preserve the model's container until the destination cast. Its
        # timestamps already hold UTC instants even when the list sizes differ.
        vf = source_type.value_field
        child = vf.with_type(_localized_model_type(vf.type, target_type.value_type))
        if pa.types.is_fixed_size_list(source_type):
            return pa.list_(child, source_type.list_size)
        if pa.types.is_large_list(source_type):
            return pa.large_list(child)
        if pa.types.is_list(source_type):
            return pa.list_(child)
    if pa.types.is_map(source_type) and pa.types.is_map(target_type):
        kf = source_type.key_field
        itf = source_type.item_field
        return pa.map_(
            kf.with_type(_localized_model_type(kf.type, target_type.key_type)),
            itf.with_type(_localized_model_type(itf.type, target_type.item_type)),
            keys_sorted=source_type.keys_sorted,
        )
    return source_type


def _localized_model_schema(
    model_schema: pa.Schema, target_schema: Optional[pa.Schema]
) -> pa.Schema:
    if target_schema is None:
        return model_schema
    target_fields = {
        f.name: f.type for f in target_schema if _type_has_timezone_timestamp(f.type)
    }
    if not target_fields:
        return model_schema
    fields = [
        f.with_type(_localized_model_type(f.type, target_fields[f.name]))
        if f.name in target_fields
        else f
        for f in model_schema
    ]
    return pa.schema(fields, metadata=model_schema.metadata)


def _localize_table_naive_timestamps(
    table: pa.Table, target_schema: Optional[pa.Schema]
) -> pa.Table:
    if target_schema is None:
        return table
    target_fields = {f.name: f for f in target_schema}
    for index, field in enumerate(table.schema):
        tgt = target_fields.get(field.name)
        if tgt is None or not _needs_timezone_localization(field.type, tgt.type):
            continue
        col = table.column(index)
        chunks = [_localize_naive_timestamps(chunk, tgt.type) for chunk in col.chunks]
        localized_type = (
            chunks[0].type if chunks else _localized_field_type(field.type, tgt.type)
        )
        new_col = pa.chunked_array(chunks, type=localized_type)
        table = table.set_column(index, field.with_type(localized_type), new_col)
    return table


def _localize_reader_naive_timestamps(
    reader: pa.RecordBatchReader, target_schema: Optional[pa.Schema]
) -> pa.RecordBatchReader:
    if target_schema is None:
        return reader
    target_fields = {f.name: f for f in target_schema}
    tz_cols = [
        (index, target_fields[field.name])
        for index, field in enumerate(reader.schema)
        if field.name in target_fields
        and _needs_timezone_localization(field.type, target_fields[field.name].type)
    ]
    if not tz_cols:
        return reader
    new_fields = list(reader.schema)
    for index, tgt in tz_cols:
        src = new_fields[index]
        new_fields[index] = src.with_type(_localized_field_type(src.type, tgt.type))
    out_schema = pa.schema(new_fields, metadata=reader.schema.metadata)

    def gen():
        for batch in reader:
            for index, tgt in tz_cols:
                column = _localize_naive_timestamps(batch.column(index), tgt.type)
                batch = batch.set_column(
                    index, batch.schema.field(index).with_type(column.type), column
                )
            yield batch

    return pa.RecordBatchReader.from_batches(out_schema, gen())


def _type_has_timezone_timestamp(dtype: pa.DataType) -> bool:
    if pa.types.is_dictionary(dtype):
        dtype = dtype.value_type
    if pa.types.is_timestamp(dtype):
        return dtype.tz is not None
    if pa.types.is_struct(dtype):
        return any(_type_has_timezone_timestamp(child.type) for child in dtype)
    if (
        pa.types.is_list(dtype)
        or pa.types.is_large_list(dtype)
        or pa.types.is_fixed_size_list(dtype)
    ):
        return _type_has_timezone_timestamp(dtype.value_type)
    if pa.types.is_map(dtype):
        return _type_has_timezone_timestamp(
            dtype.key_type
        ) or _type_has_timezone_timestamp(dtype.item_type)
    return False


_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
_UNIT_TIMEDELTA_DIVISOR = {
    "s": (1, 0),
    "ms": (1_000, 0),
    "us": (1, 1),
    "ns": (1, 1_000),
}


def _ticks_to_utc_datetime(val: int, unit: str) -> datetime:
    if unit == "s":
        return _EPOCH_UTC + timedelta(seconds=val)
    if unit == "ms":
        return _EPOCH_UTC + timedelta(milliseconds=val)
    if unit == "us":
        return _EPOCH_UTC + timedelta(microseconds=val)
    return _EPOCH_UTC + timedelta(microseconds=val // 1_000)


def _is_object_ndarray(val) -> bool:
    np = sys.modules.get("numpy")
    return np is not None and isinstance(val, np.ndarray) and val.dtype == object


def _is_pandas_dataframe(val) -> bool:
    pd = sys.modules.get("pandas")
    return pd is not None and isinstance(val, pd.DataFrame)


def _is_object_series(val) -> bool:
    pd = sys.modules.get("pandas")
    return pd is not None and isinstance(val, pd.Series) and val.dtype == object


def _is_pandas_timestamp(val) -> bool:
    pd = sys.modules.get("pandas")
    return pd is not None and isinstance(val, pd.Timestamp)


def _is_naive_datetime(val) -> bool:
    # Check `val == val` so pandas `NaT` (datetime subclass) is treated as null.
    return (
        isinstance(val, datetime)
        and val == val
        and (val.tzinfo is None or val.utcoffset() is None)
    )


def _localize_python_rows_naive_datetimes(data, target_schema: Optional[pa.Schema]):
    if target_schema is None:
        return data
    tz_fields = {
        f.name: f.type for f in target_schema if _type_has_timezone_timestamp(f.type)
    }
    if not tz_fields:
        return data

    is_rows = isinstance(data, list)
    is_mapping = not is_rows and isinstance(data, Mapping)
    is_frame = not is_rows and not is_mapping and _is_pandas_dataframe(data)
    if not (is_rows or is_mapping or is_frame):
        return data
    if is_rows and not data:
        return data

    naive_buckets: dict[str, list[datetime]] = {}
    naive_ns_buckets: dict[str, list[int]] = {}

    def _collect(val, dtype: pa.DataType) -> None:
        if val is None:
            return
        if pa.types.is_dictionary(dtype):
            dtype = dtype.value_type
        if pa.types.is_timestamp(dtype):
            if dtype.tz is not None and _is_naive_datetime(val):
                if _is_pandas_timestamp(val) and val.nanosecond != 0:
                    naive_ns_buckets.setdefault(dtype.tz, []).append(val.value)
                else:
                    naive_buckets.setdefault(dtype.tz, []).append(val)
        elif pa.types.is_struct(dtype) and isinstance(val, Mapping):
            for child in dtype:
                if child.name in val:
                    _collect(val[child.name], child.type)
        elif (
            pa.types.is_list(dtype)
            or pa.types.is_large_list(dtype)
            or pa.types.is_fixed_size_list(dtype)
        ) and (isinstance(val, (list, tuple)) or _is_object_ndarray(val)):
            for item in val:
                _collect(item, dtype.value_type)
        elif pa.types.is_map(dtype):
            if isinstance(val, Mapping):
                for k, v in val.items():
                    _collect(k, dtype.key_type)
                    _collect(v, dtype.item_type)
            elif isinstance(val, (list, tuple)) or _is_object_ndarray(val):
                for entry in val:
                    if isinstance(entry, (list, tuple)) and len(entry) == 2:
                        _collect(entry[0], dtype.key_type)
                        _collect(entry[1], dtype.item_type)

    if is_rows:
        for row in data:
            if isinstance(row, Mapping):
                for name, dtype in tz_fields.items():
                    if name in row:
                        _collect(row[name], dtype)
    elif is_mapping:
        for name, dtype in tz_fields.items():
            if name in data:
                col_vals = data[name]
                if (
                    isinstance(col_vals, (list, tuple))
                    or _is_object_ndarray(col_vals)
                    or _is_object_series(col_vals)
                ):
                    for item in col_vals:
                        _collect(item, dtype)
    else:
        for name, dtype in tz_fields.items():
            if name in data.columns and data[name].dtype == object:
                for item in data[name]:
                    _collect(item, dtype)

    if not naive_buckets and not naive_ns_buckets:
        return data

    # Localize ordinary Python `datetime` values at microsecond precision so
    # downstream safe schema casting checks narrowing casts (`ms`, `s`), and
    # keep sub-microsecond `pandas.Timestamp` values at nanosecond precision.
    localized_iters: dict[str, Iterator[datetime]] = {}
    for tz, dts in naive_buckets.items():
        arr = pa.array(dts, type=pa.timestamp("us"))
        localized_arr = _rust_localize_naive_timestamp_array(
            arr, pa.timestamp("us", tz)
        )
        ticks = localized_arr.cast(pa.int64()).to_pylist()
        localized_iters[tz] = iter([_ticks_to_utc_datetime(t, "us") for t in ticks])

    localized_ns_iters: dict[str, Iterator[datetime]] = {}
    if naive_ns_buckets:
        pd_mod = sys.modules["pandas"]
        for tz, ns_vals in naive_ns_buckets.items():
            arr = pa.array(ns_vals, type=pa.timestamp("ns"))
            localized_arr = _rust_localize_naive_timestamp_array(
                arr, pa.timestamp("ns", tz)
            )
            ticks = localized_arr.cast(pa.int64()).to_pylist()
            localized_ns_iters[tz] = iter(
                [pd_mod.Timestamp(t, tz=timezone.utc) for t in ticks]
            )

    def _replace(val, dtype: pa.DataType):
        if val is None:
            return val
        if pa.types.is_dictionary(dtype):
            dtype = dtype.value_type
        if pa.types.is_timestamp(dtype):
            if dtype.tz is not None and _is_naive_datetime(val):
                if _is_pandas_timestamp(val) and val.nanosecond != 0:
                    return next(localized_ns_iters[dtype.tz])
                return next(localized_iters[dtype.tz])
            return val
        if pa.types.is_struct(dtype) and isinstance(val, Mapping):
            updated = None
            for child in dtype:
                if child.name in val:
                    old_v = val[child.name]
                    new_v = _replace(old_v, child.type)
                    if new_v is not old_v:
                        if updated is None:
                            updated = dict(val)
                        updated[child.name] = new_v
            return updated if updated is not None else val
        if (
            pa.types.is_list(dtype)
            or pa.types.is_large_list(dtype)
            or pa.types.is_fixed_size_list(dtype)
        ):
            if isinstance(val, (list, tuple)):
                new_items = [_replace(item, dtype.value_type) for item in val]
                if any(new_i is not old_i for new_i, old_i in zip(new_items, val)):
                    return type(val)(new_items)
                return val
            if _is_object_ndarray(val):
                new_items = [_replace(item, dtype.value_type) for item in val]
                if any(new_i is not old_i for new_i, old_i in zip(new_items, val)):
                    return sys.modules["numpy"].array(new_items, dtype=object)
                return val
        if pa.types.is_map(dtype):
            if isinstance(val, Mapping):
                new_pairs = []
                changed = False
                for k, v in val.items():
                    nk = _replace(k, dtype.key_type)
                    nv = _replace(v, dtype.item_type)
                    if nk is not k or nv is not v:
                        changed = True
                    new_pairs.append((nk, nv))
                if not changed:
                    return val
                localized = dict(new_pairs)
                if len(localized) != len(new_pairs):
                    raise ValueError("Timezone conversion produced a duplicate map key")
                return localized
            if isinstance(val, (list, tuple)) or _is_object_ndarray(val):
                new_entries = []
                changed = False
                for entry in val:
                    if isinstance(entry, (list, tuple)) and len(entry) == 2:
                        k, v = entry
                        nk = _replace(k, dtype.key_type)
                        nv = _replace(v, dtype.item_type)
                        if nk is not k or nv is not v:
                            changed = True
                        new_entries.append(
                            (nk, nv) if isinstance(entry, tuple) else [nk, nv]
                        )
                    else:
                        new_entries.append(entry)
                if not changed:
                    return val
                if _is_object_ndarray(val):
                    return sys.modules["numpy"].array(new_entries, dtype=object)
                return type(val)(new_entries)
        return val

    if is_rows:
        out_rows = []
        for row in data:
            if isinstance(row, Mapping):
                updated = None
                for name, dtype in tz_fields.items():
                    if name in row:
                        old_v = row[name]
                        new_v = _replace(old_v, dtype)
                        if new_v is not old_v:
                            if updated is None:
                                updated = dict(row)
                            updated[name] = new_v
                out_rows.append(updated if updated is not None else row)
            else:
                out_rows.append(row)
        return out_rows

    if is_mapping:
        updated_map = None
        for name, dtype in tz_fields.items():
            if name not in data:
                continue
            col_vals = data[name]
            if not (
                isinstance(col_vals, (list, tuple))
                or _is_object_ndarray(col_vals)
                or _is_object_series(col_vals)
            ):
                continue
            old_items = list(col_vals)
            new_items = [_replace(item, dtype) for item in old_items]
            if any(new_i is not old_i for new_i, old_i in zip(new_items, old_items)):
                if updated_map is None:
                    updated_map = dict(data)
                if _is_object_ndarray(col_vals):
                    updated_map[name] = sys.modules["numpy"].array(
                        new_items, dtype=object
                    )
                elif _is_object_series(col_vals):
                    updated_map[name] = sys.modules["pandas"].Series(
                        new_items,
                        index=col_vals.index,
                        name=col_vals.name,
                        dtype=object,
                    )
                else:
                    updated_map[name] = type(col_vals)(new_items)
        return updated_map if updated_map is not None else data

    updated_df = None
    for name, dtype in tz_fields.items():
        if name not in data.columns or data[name].dtype != object:
            continue
        old_items = data[name].tolist()
        new_items = [_replace(item, dtype) for item in old_items]
        if any(new_i is not old_i for new_i, old_i in zip(new_items, old_items)):
            if updated_df is None:
                updated_df = data.copy(deep=False)
            updated_df[name] = sys.modules["pandas"].Series(
                new_items, index=data.index, dtype=object
            )
    return updated_df if updated_df is not None else data


def _validate_batch_extensions(
    batch_schema: pa.Schema,
    stream_schema: pa.Schema,
    target_schema: Optional[pa.Schema],
) -> None:
    # An unannotated first batch can inherit the destination's declaration.
    _validate_arrow_extensions(
        batch_schema, stream_schema if target_schema is None else target_schema
    )


def _has_required_child(data_type: pa.DataType) -> bool:
    # Arrow cannot cast null struct rows to a struct whose children are not
    # nullable, so such columns keep the null type.
    if pa.types.is_struct(data_type):
        children = list(data_type)
    elif pa.types.is_map(data_type):
        children = [data_type.item_field]
    elif (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
    ):
        children = [data_type.value_field]
    else:
        return False
    return any(
        not child.nullable or _has_required_child(child.type) for child in children
    )


def _resolve_null_field(inferred: pa.Field, target: pa.Field) -> pa.Field:
    inferred_type, target_type = inferred.type, target.type
    if pa.types.is_null(inferred_type):
        if (
            isinstance(target_type, pa.BaseExtensionType)
            or b"ARROW:extension:name" in (target.metadata or {})
            or is_blob_like_field(target)
            or _has_required_child(target_type)
        ):
            return inferred
        return inferred.with_type(target_type).with_nullable(True)
    if pa.types.is_struct(inferred_type) and pa.types.is_struct(target_type):
        children = {field.name: field for field in target_type}
        resolved = [
            _resolve_null_field(field, children[field.name])
            if field.name in children
            else field
            for field in inferred_type
        ]
        if resolved == list(inferred_type):
            return inferred
        # Children the batch did not supply stay absent, so a partial merge
        # leaves their stored values alone.
        return inferred.with_type(pa.struct(resolved))
    if (
        pa.types.is_map(inferred_type)
        and pa.types.is_map(target_type)
        and inferred_type.key_type == target_type.key_type
    ):
        item = _resolve_null_field(inferred_type.item_field, target_type.item_field)
        return inferred.with_type(pa.map_(inferred_type.key_field, item))
    for is_list, make in (
        (pa.types.is_list, pa.list_),
        (pa.types.is_large_list, pa.large_list),
    ):
        if is_list(inferred_type) and is_list(target_type):
            value = _resolve_null_field(
                inferred_type.value_field, target_type.value_field
            )
            return inferred.with_type(make(value))
    return inferred


def _resolve_null_types(schema: pa.Schema, target_schema: pa.Schema) -> pa.Schema:
    """Give columns that were inferred as null the type of the target column.

    A batch whose column is all None (or only empty lists) is inferred as
    ``null``. When that batch is the first one of an iterator, its schema is
    the schema of the whole stream, so later batches with real values could not
    be cast to it.
    """
    targets = {field.name: field for field in target_schema}
    return pa.schema(
        [
            _resolve_null_field(field, targets[field.name])
            if field.name in targets
            else field
            for field in schema
        ],
        metadata=schema.metadata,
    )


def _is_list_like(data_type: pa.DataType) -> bool:
    return (
        pa.types.is_list(data_type)
        or pa.types.is_large_list(data_type)
        or pa.types.is_fixed_size_list(data_type)
        or pa.types.is_list_view(data_type)
        or pa.types.is_large_list_view(data_type)
    )


def _added_child(
    data_type: pa.DataType, stream_type: pa.DataType, path: str
) -> Optional[str]:
    if pa.types.is_struct(data_type) and pa.types.is_struct(stream_type):
        children = {field.name: field for field in stream_type}
        for field in data_type:
            child_path = f"{path}.{field.name}"
            if field.name not in children:
                return child_path
            found = _added_child(field.type, children[field.name].type, child_path)
            if found is not None:
                return found
        return None
    if pa.types.is_map(data_type) and pa.types.is_map(stream_type):
        return _added_child(
            data_type.key_type, stream_type.key_type, path
        ) or _added_child(data_type.item_type, stream_type.item_type, path)
    # A later batch may use another list kind, its values are cast to the stream's.
    if _is_list_like(data_type) and _is_list_like(stream_type):
        return _added_child(data_type.value_type, stream_type.value_type, path)
    return None


def _duplicate_child(data_type: pa.DataType, path: str) -> Optional[str]:
    if pa.types.is_struct(data_type):
        names = [field.name for field in data_type]
        for i, name in enumerate(names):
            if name in names[:i]:
                return f"{path}.{name}"
        for field in data_type:
            found = _duplicate_child(field.type, f"{path}.{field.name}")
            if found is not None:
                return found
        return None
    if pa.types.is_map(data_type):
        return _duplicate_child(data_type.key_type, path) or _duplicate_child(
            data_type.item_type, path
        )
    if _is_list_like(data_type):
        return _duplicate_child(data_type.value_type, path)
    return None


def _check_no_added_children(schema: pa.Schema, stream_schema: pa.Schema) -> None:
    """Reject struct children that a later batch has but the stream schema lacks.

    Casting the batch to the stream schema would drop their values. A struct
    with the same child twice is rejected too, since the cast keeps only one.
    """
    for field in schema:
        path = _duplicate_child(field.type, field.name)
        if path is not None:
            raise ValueError(
                f"Input iterator yielded a batch with field '{path}' more than once"
            )
    stream_fields = {field.name: field for field in stream_schema}
    for field in schema:
        if field.name not in stream_fields:
            continue
        path = _added_child(field.type, stream_fields[field.name].type, field.name)
        if path is not None:
            raise ValueError(
                f"Input iterator yielded a batch with field '{path}' that is "
                "not in the first batch"
            )


def _has_list_view(data_type: pa.DataType) -> bool:
    if pa.types.is_list_view(data_type) or pa.types.is_large_list_view(data_type):
        return True
    if pa.types.is_struct(data_type):
        return any(_has_list_view(field.type) for field in data_type)
    if pa.types.is_map(data_type):
        return _has_list_view(data_type.key_type) or _has_list_view(data_type.item_type)
    if _is_list_like(data_type):
        return _has_list_view(data_type.value_type)
    return False


def _type_without_list_views(data_type: pa.DataType) -> pa.DataType:
    if not _has_list_view(data_type):
        return data_type
    if pa.types.is_struct(data_type):
        return pa.struct(
            [
                field.with_type(_type_without_list_views(field.type))
                for field in data_type
            ]
        )
    if pa.types.is_map(data_type):
        return pa.map_(
            data_type.key_field.with_type(_type_without_list_views(data_type.key_type)),
            data_type.item_field.with_type(
                _type_without_list_views(data_type.item_type)
            ),
            keys_sorted=data_type.keys_sorted,
        )
    value_field = data_type.value_field.with_type(
        _type_without_list_views(data_type.value_type)
    )
    if pa.types.is_fixed_size_list(data_type):
        return pa.list_(value_field, data_type.list_size)
    if pa.types.is_large_list(data_type) or pa.types.is_large_list_view(data_type):
        return pa.large_list(value_field)
    return pa.list_(value_field)


def _array_without_list_views(array: pa.Array) -> pa.Array:
    """Rebuild list view arrays as list arrays, keeping every value.

    PyArrow's cast from a list view to a list can lose the contents of the rows.
    """
    data_type = array.type
    if not _has_list_view(data_type):
        # Lance can't import an empty slice of strings that starts after row 0.
        return array if len(array) else pa.concat_arrays([array])
    target = _type_without_list_views(data_type)
    mask = array.is_null() if array.null_count else None
    if pa.types.is_list_view(data_type) or pa.types.is_large_list_view(data_type):
        # flatten() skips the values behind null rows and applies the slice.
        values = _array_without_list_views(array.flatten())
        # PyArrow 16 has no list_value_length kernel for views. The raw sizes
        # include null rows, which contribute no values to flatten().
        lengths = array.sizes.cast(pa.int64())
        if mask is not None:
            lengths = pc.if_else(mask, 0, lengths)
        offsets = pa.concat_arrays(
            [pa.array([0], pa.int64()), pc.cumulative_sum(lengths)]
        )
        if pa.types.is_list_view(data_type):
            offsets = offsets.cast(pa.int32())
            return pa.ListArray.from_arrays(offsets, values, type=target, mask=mask)
        return pa.LargeListArray.from_arrays(offsets, values, type=target, mask=mask)
    if pa.types.is_struct(data_type):
        children = [
            _array_without_list_views(array.field(i))
            for i in range(array.type.num_fields)
        ]
        return pa.StructArray.from_arrays(children, fields=list(target), mask=mask)
    if pa.types.is_fixed_size_list(data_type):
        size = data_type.list_size
        values = array.values.slice(array.offset * size, len(array) * size)
        return pa.FixedSizeListArray.from_arrays(
            _array_without_list_views(values), type=target, mask=mask
        )
    # Offsets start at the slice, so they are rebased onto the sliced values.
    first = array.offsets[0].as_py()
    offsets = pc.subtract(array.offsets, first)
    count = array.offsets[-1].as_py() - first
    if pa.types.is_map(data_type):
        entries = pa.StructArray.from_arrays(
            [
                _array_without_list_views(array.keys.slice(first, count)),
                _array_without_list_views(array.items.slice(first, count)),
            ],
            fields=list(target.field(0).type),
        )
        # PyArrow 16 cannot pass a mask to MapArray.from_arrays. Keep map
        # validity separate from offsets so null rows do not move entries.
        validity = pc.invert(mask).buffers()[1] if mask is not None else None
        offsets_buffer = offsets.cast(pa.int32()).buffers()[1]
        return pa.Array.from_buffers(
            target, len(array), [validity, offsets_buffer], children=[entries]
        )
    values = _array_without_list_views(array.values.slice(first, count))
    if pa.types.is_large_list(data_type):
        return pa.LargeListArray.from_arrays(offsets, values, type=target, mask=mask)
    return pa.ListArray.from_arrays(offsets, values, type=target, mask=mask)


def _schema_without_list_views(schema: pa.Schema) -> pa.Schema:
    return pa.schema(
        [field.with_type(_type_without_list_views(field.type)) for field in schema],
        metadata=schema.metadata,
    )


def _iterator_list_schema(
    schema: pa.Schema, target_schema: Optional[pa.Schema]
) -> pa.Schema:
    # Keep an explicitly declared view type. Otherwise the first batch must
    # advertise regular list types so later batches never cast into a view.
    if not any(_has_list_view(field.type) for field in schema) or (
        target_schema is not None
        and any(_has_list_view(field.type) for field in target_schema)
    ):
        return schema
    return _schema_without_list_views(schema)


def _without_list_views(data: Union[pa.RecordBatch, pa.Table]):
    """Rebuild the list view columns of a batch or table as list columns."""
    if not any(_has_list_view(field.type) for field in data.schema):
        return data
    schema = _schema_without_list_views(data.schema)
    if isinstance(data, pa.Table):
        batches = [_without_list_views(batch) for batch in data.to_batches()]
        return pa.Table.from_batches(batches, schema=schema)
    columns = [_array_without_list_views(column) for column in data.columns]
    return pa.RecordBatch.from_arrays(columns, schema=schema)


def _checked_batches(
    batches: Iterable[pa.RecordBatch],
    stream_schema: pa.Schema,
    target_schema: Optional[pa.Schema],
) -> Iterator[pa.RecordBatch]:
    for batch in batches:
        _validate_batch_extensions(batch.schema, stream_schema, target_schema)
        yield batch


def _table_from_batches(
    batches: list[pa.RecordBatch], target_schema: Optional[pa.Schema]
) -> pa.Table:
    schema = batches[0].schema
    if target_schema is not None:
        schema = _resolve_null_types(schema, target_schema)
    aligned = []
    for batch in _checked_batches(batches, schema, target_schema):
        batch = _align_batch_columns(batch, schema)
        if batch.schema.equals(schema) or not _differs_only_in_nulls(
            batch.schema, schema
        ):
            aligned.append(batch)
        else:
            table = _cast_table_with_blobs(pa.Table.from_batches([batch]), schema)
            aligned.extend(table.to_batches())
    return pa.Table.from_batches(aligned, schema=schema)


def _differs_only_in_nulls(schema: pa.Schema, target_schema: pa.Schema) -> bool:
    """Whether a cast to ``target_schema`` only gives a type to values that are None.

    A column, or a nested field, without any value is inferred as ``null``.
    """
    return schema.names == target_schema.names and all(
        _field_differs_only_in_nulls(field, target)
        for field, target in zip(schema, target_schema)
    )


def _field_differs_only_in_nulls(field: pa.Field, target: pa.Field) -> bool:
    data_type, target_type = field.type, target.type
    if pa.types.is_null(data_type):
        return True
    if field.nullable and not target.nullable:
        return False
    if data_type.equals(target_type):
        return True
    if pa.types.is_struct(data_type) and pa.types.is_struct(target_type):
        children, targets = list(data_type), list(target_type)
        if [f.name for f in children] != [f.name for f in targets]:
            return False
    elif (
        pa.types.is_map(data_type)
        and pa.types.is_map(target_type)
        and data_type.keys_sorted == target_type.keys_sorted
    ):
        children = [data_type.key_field, data_type.item_field]
        targets = [target_type.key_field, target_type.item_field]
    elif any(
        is_list(data_type) and is_list(target_type)
        for is_list in (pa.types.is_list, pa.types.is_large_list)
    ):
        children, targets = [data_type.value_field], [target_type.value_field]
    else:
        return False
    return all(map(_field_differs_only_in_nulls, children, targets))


def _align_batch_columns(batch, schema: pa.Schema):
    names = batch.schema.names
    target_names = schema.names
    if names == target_names or len(names) != len(target_names):
        return batch

    unique_names = set(names)
    if len(unique_names) != len(names) or unique_names != set(target_names):
        return batch

    aligned = batch.select(target_names)
    # Reordering must not introduce a cast that can drop values.
    if not aligned.schema.equals(schema) and not _differs_only_in_nulls(
        aligned.schema, schema
    ):
        raise ValueError(
            "Reordered append batch has different field types."
            f"\nExpected:\n{schema}\nGot:\n{aligned.schema}"
        )
    return aligned


# pyarrow's default scanner settings are tuned for narrow rows. For wide rows
# (e.g. embedding columns) they buffer a huge read-ahead window in host memory
# and can OOM the client during bulk ingestion. We size the scanner so the
# estimated in-flight memory stays within a budget, while leaving narrow
# datasets on pyarrow's defaults (no throughput regression).
_SCAN_MEMORY_BUDGET_BYTES = 1024 * 1024 * 1024  # ~1 GiB in-flight target
_TARGET_BATCH_BYTES = 16 * 1024 * 1024  # ~16 MiB per batch
_MIN_BATCH_ROWS = 512
# pyarrow defaults (see arrow/dataset ScanOptions); we never exceed these.
_PA_DEFAULT_BATCH_ROWS = 131_072
_PA_DEFAULT_BATCH_READAHEAD = 16
_PA_DEFAULT_FRAGMENT_READAHEAD = 4
# Read-ahead used for wide rows. pyarrow reads a whole parquet row group at a
# time and keeps `batch_readahead` of them resident, so read-ahead depth (not
# batch size) dominates peak memory for wide data; keep both small but leave a
# little prefetch for throughput. Tuned empirically against embedding datasets.
_WIDE_BATCH_READAHEAD = 2
_WIDE_FRAGMENT_READAHEAD = 1
# Estimate for variable-width columns (string/binary/list) whose true width is
# unknown from the schema alone. Only needs to be large enough to flag "wide".
_VARIABLE_WIDTH_ESTIMATE = 128
# Rows peeked from a rescannable source to refine the list-length guess for
# variable-length list columns (e.g. embeddings stored as `list<float32>`
# instead of `list<float32, N>`), whose per-row width the schema can't tell us.
_SAMPLE_ROWS = 10


def _observed_list_length(sample: pa.ChunkedArray) -> Optional[int]:
    """Average element count per row observed in a list/large_list sample."""
    if len(sample) == 0:
        return None
    mean = pc.mean(pc.list_value_length(sample)).as_py()
    return None if mean is None else max(1, round(mean))


def _estimate_field_width(
    dtype: pa.DataType, sample: Optional[pa.ChunkedArray] = None
) -> int:
    if pa.types.is_fixed_size_list(dtype):
        return dtype.list_size * _estimate_field_width(dtype.value_type)
    if pa.types.is_struct(dtype):
        return sum(
            _estimate_field_width(
                dtype.field(i).type,
                pc.struct_field(sample, [i]) if sample is not None else None,
            )
            for i in range(dtype.num_fields)
        )
    if pa.types.is_dictionary(dtype):
        return _estimate_field_width(dtype.value_type)
    if pa.types.is_fixed_size_binary(dtype):
        return dtype.byte_width
    if pa.types.is_boolean(dtype):
        return 1
    if (pa.types.is_list(dtype) or pa.types.is_large_list(dtype)) and (
        sample is not None
    ):
        observed_length = _observed_list_length(sample)
        if observed_length is not None:
            return observed_length * _estimate_field_width(dtype.value_type)
    # Fixed-width scalars (ints, floats, temporal, decimal) expose bit_width;
    # variable-width types (string, binary, list, map, ...) raise ValueError.
    try:
        return max(1, dtype.bit_width // 8)
    except (ValueError, AttributeError):
        return _VARIABLE_WIDTH_ESTIMATE


def _estimate_bytes_per_row(
    schema: pa.Schema, sample: Optional[pa.Table] = None
) -> int:
    return max(
        1,
        sum(
            _estimate_field_width(
                field.type, sample.column(field.name) if sample is not None else None
            )
            for field in schema
        ),
    )


def _sample_head(head: Callable[..., pa.Table]) -> Optional[pa.Table]:
    """Best-effort peek at a few rows to refine the bytes-per-row estimate.

    Uses a tight batch size and no read-ahead so the peek itself can't trigger
    the wide-row memory blowup this module exists to avoid. Returns None (fall
    back to the schema-only estimate) if sampling isn't possible for any
    reason, e.g. an empty dataset.
    """
    try:
        sample = head(
            _SAMPLE_ROWS,
            batch_size=_SAMPLE_ROWS,
            batch_readahead=1,
            fragment_readahead=1,
        )
    except Exception:
        return None
    return sample if sample.num_rows > 0 else None


def _bounded_scanner_kwargs(
    schema: pa.Schema, sample: Optional[pa.Table] = None
) -> dict:
    """Scanner kwargs that cap in-flight memory for wide rows.

    Narrow datasets keep pyarrow's defaults unchanged (no throughput
    regression). For wide rows (e.g. embedding columns) pyarrow's default
    read-ahead buffers many large batches/row-groups at once, which can OOM the
    client during bulk ingestion, so we shrink the batch size and read-ahead to
    keep the estimated in-flight memory near the budget.

    Read-ahead (not just batch size) has to drop: pyarrow reads a whole parquet
    row group at a time and keeps `batch_readahead`/`fragment_readahead` of them
    resident, so a small batch size alone still pins large row-group buffers.

    `sample`, if given, is a small (see `_SAMPLE_ROWS`) table of rows from the
    source used to refine the estimate for variable-length list columns (e.g.
    embeddings stored without a fixed size), whose width the schema alone
    can't tell us.
    """
    bytes_per_row = _estimate_bytes_per_row(schema, sample)

    # If pyarrow's defaults already stay within budget, leave them alone so
    # narrow datasets keep their throughput. A "unit" of in-flight memory is one
    # default-sized batch, held `batch_readahead + fragment_readahead` deep.
    default_in_flight = (
        _PA_DEFAULT_BATCH_ROWS
        * bytes_per_row
        * (_PA_DEFAULT_BATCH_READAHEAD + _PA_DEFAULT_FRAGMENT_READAHEAD)
    )
    if default_in_flight <= _SCAN_MEMORY_BUDGET_BYTES:
        return {}

    # Wide rows: cap batch bytes and pull read-ahead down so only a couple of
    # large row-group buffers are resident at once.
    batch_size = min(
        _PA_DEFAULT_BATCH_ROWS,
        max(_MIN_BATCH_ROWS, _TARGET_BATCH_BYTES // bytes_per_row),
    )
    return {
        "batch_size": batch_size,
        "batch_readahead": _WIDE_BATCH_READAHEAD,
        "fragment_readahead": _WIDE_FRAGMENT_READAHEAD,
    }


@dataclass
class Scannable:
    schema: pa.Schema
    num_rows: Optional[int]
    # Factory function to create a new reader each time (supports re-scanning)
    reader: Callable[[], pa.RecordBatchReader]
    # Whether reader can be called more than once. For example, an iterator can
    # only be consumed once, while a DataFrame can be converted to a new reader
    # each time.
    rescannable: bool = True

    def __post_init__(self):
        open_reader = self.reader
        self.reader = lambda: importable_reader(open_reader())


def _dataset_scanner_kwargs(data) -> dict:
    return _bounded_scanner_kwargs(data.schema, _sample_head(data.head))


@singledispatch
def to_scannable(data) -> Scannable:
    converter = to_scannable.dispatch(type(data))
    if converter is to_scannable.dispatch(object):
        _register_optional_converters()
        converter = to_scannable.dispatch(type(data))
    if converter is not to_scannable.dispatch(object):
        return converter(data)
    # Fallback: try iterable protocol
    if hasattr(data, "__iter__"):
        return _from_iterable(iter(data))
    raise NotImplementedError(f"to_scannable not implemented for type {type(data)}")


def _to_scannable_for_append(data, target_schema: pa.Schema) -> Scannable:
    converter = to_scannable.dispatch(type(data))
    if converter is to_scannable.dispatch(object):
        _register_optional_converters()
        converter = to_scannable.dispatch(type(data))
    if converter is to_scannable.dispatch(object) and hasattr(data, "__iter__"):
        return _from_iterable(iter(data), target_schema=target_schema)
    return converter(data)


def _same_reader_type(left: pa.DataType, right: pa.DataType) -> bool:
    """Compare stream types while allowing nested field nullability differences."""
    if isinstance(left, pa.BaseExtensionType) and isinstance(
        right, pa.BaseExtensionType
    ):
        return left.extension_name == right.extension_name and _same_reader_type(
            left.storage_type, right.storage_type
        )
    if left.equals(right):
        return True
    if left.id != right.id:
        return False
    if isinstance(left, pa.DictionaryType) and isinstance(right, pa.DictionaryType):
        return (
            left.index_type == right.index_type
            and left.ordered == right.ordered
            and _same_reader_type(left.value_type, right.value_type)
        )
    if left.num_fields == 0 or left.num_fields != right.num_fields:
        return False
    if pa.types.is_fixed_size_list(left) and left.list_size != right.list_size:
        return False
    if pa.types.is_union(left) and (
        left.mode != right.mode or left.type_codes != right.type_codes
    ):
        return False
    if pa.types.is_map(left) and left.keys_sorted != right.keys_sorted:
        return False
    return all(
        left.field(i).name == right.field(i).name
        and _same_reader_type(left.field(i).type, right.field(i).type)
        for i in range(left.num_fields)
    )


def _check_reader_batch_types(reader: pa.RecordBatchReader) -> pa.RecordBatchReader:
    schema = reader.schema

    def batches():
        for batch in reader:
            # The Arrow C stream advertises one schema for every batch. A type
            # mismatch can otherwise reinterpret the batch's buffers as that type.
            if batch.schema.names != schema.names or not all(
                _same_reader_type(actual, expected)
                for actual, expected in zip(batch.schema.types, schema.types)
            ):
                raise ValueError(
                    "Input RecordBatchReader yielded a batch with different field types"
                    f"\nExpected:\n{schema}\nGot:\n{batch.schema}"
                )
            yield batch

    return pa.RecordBatchReader.from_batches(schema, batches())


@to_scannable.register(pa.RecordBatchReader)
def _from_reader(data: pa.RecordBatchReader) -> Scannable:
    # RecordBatchReader can only be consumed once - not rescannable.
    reader = _check_reader_batch_types(data)
    return Scannable(
        schema=reader.schema, num_rows=None, reader=lambda: reader, rescannable=False
    )


@to_scannable.register(pa.RecordBatch)
def _from_batch(data: pa.RecordBatch) -> Scannable:
    return Scannable(
        schema=data.schema,
        num_rows=data.num_rows,
        reader=lambda: pa.RecordBatchReader.from_batches(data.schema, [data]),
    )


@to_scannable.register(pa.Table)
def _from_table(data: pa.Table) -> Scannable:
    return Scannable(schema=data.schema, num_rows=data.num_rows, reader=data.to_reader)


@to_scannable.register(ds.Dataset)
def _from_dataset(data: ds.Dataset) -> Scannable:
    scanner_kwargs = _dataset_scanner_kwargs(data)
    return Scannable(
        schema=data.schema,
        num_rows=data.count_rows(),
        reader=lambda: data.scanner(**scanner_kwargs).to_reader(),
    )


@to_scannable.register(ds.Scanner)
def _from_scanner(data: ds.Scanner) -> Scannable:
    # Scanner can only be consumed once - not rescannable
    return Scannable(
        schema=data.projected_schema,
        num_rows=None,
        reader=data.to_reader,
        rescannable=False,
    )


@to_scannable.register(list)
def _from_list(data: list) -> Scannable:
    if not data:
        raise ValueError("Cannot create table from empty list without a schema")
    table = to_arrow(data)
    return Scannable(
        schema=table.schema, num_rows=table.num_rows, reader=table.to_reader
    )


@to_scannable.register(Mapping)
def _from_dict(data: Mapping) -> Scannable:
    table = to_arrow(data)
    return Scannable(
        schema=table.schema, num_rows=table.num_rows, reader=table.to_reader
    )


@to_scannable.register(LanceModel)
def _from_lance_model(data: LanceModel) -> Scannable:
    raise ValueError("Cannot add a single LanceModel to a table. Use a list.")


def _from_iterable(
    data: Iterator, *, target_schema: Optional[pa.Schema] = None
) -> Scannable:
    first_item = next(data, None)
    if first_item is None:
        raise ValueError("Cannot create table from empty iterator")
    if target_schema is not None:
        first_item = _localize_python_rows_naive_datetimes(first_item, target_schema)
    first = to_arrow(first_item)
    first_schema = first.schema
    normalized_lists = (
        _iterator_list_schema(first_schema, target_schema) is not first_schema
    )
    if normalized_lists:
        first = _without_list_views(first)
    first = _localize_table_naive_timestamps(first, target_schema)
    resolved_nulls = False
    if target_schema is not None:
        resolved = _resolve_null_types(first.schema, target_schema)
        if not resolved.equals(first.schema):
            first = _cast_table_with_blobs(first, resolved)
            resolved_nulls = True
    schema = first.schema

    def iter():
        yield from first.to_batches()
        for item in data:
            if target_schema is not None:
                item = _localize_python_rows_naive_datetimes(item, target_schema)
            batch = to_arrow(item)
            _validate_batch_extensions(batch.schema, schema, target_schema)
            if target_schema is not None:
                batch = _align_batch_columns(batch, schema)
            if resolved_nulls or (
                batch.schema != schema
                and (
                    normalized_lists
                    or any(_has_list_view(field.type) for field in batch.schema)
                )
            ):
                _check_no_added_children(batch.schema, schema)
            if resolved_nulls or batch.schema != schema:
                batch = _without_list_views(batch)
            batch = _localize_table_naive_timestamps(batch, target_schema)
            if batch.schema != schema:
                try:
                    batch = _cast_table_with_blobs(batch, schema)
                except pa.ArrowInvalid as error:
                    raise ValueError(
                        f"Input iterator yielded a batch with schema that "
                        f"does not match the schema of other batches.\n"
                        f"Expected:\n{schema}\nGot:\n{batch.schema}\n{error}"
                    ) from error
            yield from batch.to_batches()

    reader = pa.RecordBatchReader.from_batches(schema, iter())
    return to_scannable(reader)


_registered_modules: set[str] = set()
_register_lock = threading.Lock()


def _hf_batches(data):
    if data._indices is None:
        yield from data.data.to_batches()
    else:
        for table in data.with_format("arrow").iter(batch_size=1000):
            # Each selected row is a chunk of its own. Combine them, but limit the
            # bytes, since this copies the rows and large ones overflow offsets.
            rows = max(1, len(table) * _TARGET_BATCH_BYTES // max(1, table.nbytes))
            for start in range(0, len(table), rows):
                yield from table.slice(start, rows).combine_chunks().to_batches()


def _is_duckdb_relation(data) -> bool:
    for mod_name in ("duckdb", "_duckdb"):
        mod = sys.modules.get(mod_name)
        if mod is not None:
            rel_cls = getattr(mod, "DuckDBPyRelation", None)
            if rel_cls is not None and isinstance(data, rel_cls):
                return True
    return False


def _duckdb_relation_to_arrow(data) -> pa.Table:
    if hasattr(data, "to_arrow_table"):
        return data.to_arrow_table()
    if hasattr(data, "fetch_arrow_table"):
        return data.fetch_arrow_table()
    result = data.arrow()
    if isinstance(result, pa.RecordBatchReader):
        return result.read_all()
    return result


def _register_optional_converters():
    """Register converters for optional dependencies that are already imported."""

    with _register_lock:
        if (
            sys.modules.get("pandas") is not None
            and "pandas" not in _registered_modules
        ):
            import pandas as pd

            @to_arrow.register(pd.DataFrame)
            def _arrow_from_pandas(data: pd.DataFrame) -> pa.Table:
                table = pa.Table.from_pandas(data, preserve_index=False)
                return table.replace_schema_metadata(None)

            @to_scannable.register(pd.DataFrame)
            def _from_pandas(data: pd.DataFrame) -> Scannable:
                return to_scannable(_arrow_from_pandas(data))

            _registered_modules.add("pandas")

        if (
            sys.modules.get("polars") is not None
            and "polars" not in _registered_modules
        ):
            import polars as pl

            @to_arrow.register(pl.DataFrame)
            def _arrow_from_polars(data: pl.DataFrame) -> pa.Table:
                return data.to_arrow()

            @to_arrow.register(pl.LazyFrame)
            def _arrow_from_polars_lazy(data: pl.LazyFrame) -> pa.Table:
                return data.collect().to_arrow()

            @to_scannable.register(pl.DataFrame)
            def _from_polars(data: pl.DataFrame) -> Scannable:
                arrow = data.to_arrow()
                return Scannable(
                    schema=arrow.schema, num_rows=len(data), reader=arrow.to_reader
                )

            @to_scannable.register(pl.LazyFrame)
            def _from_polars_lazy(data: pl.LazyFrame) -> Scannable:
                arrow = data.collect().to_arrow()
                return Scannable(
                    schema=arrow.schema, num_rows=arrow.num_rows, reader=arrow.to_reader
                )

            _registered_modules.add("polars")

        if (
            sys.modules.get("duckdb") is not None
            and "duckdb" not in _registered_modules
        ):
            import duckdb

            @to_arrow.register(duckdb.DuckDBPyRelation)
            def _arrow_from_duckdb(data: duckdb.DuckDBPyRelation) -> pa.Table:
                return _duckdb_relation_to_arrow(data)

            @to_scannable.register(duckdb.DuckDBPyRelation)
            def _from_duckdb(data: duckdb.DuckDBPyRelation) -> Scannable:
                return to_scannable(_arrow_from_duckdb(data))

            _registered_modules.add("duckdb")

        if (
            sys.modules.get("datasets") is not None
            and "datasets" not in _registered_modules
        ):
            from datasets import Dataset as HFDataset
            from datasets import DatasetDict as HFDatasetDict

            @to_scannable.register(HFDataset)
            def _from_hf_dataset(data: HFDataset) -> Scannable:
                table = data.data.table  # Access underlying Arrow table
                return Scannable(
                    schema=table.schema,
                    num_rows=len(data),
                    reader=(
                        table.to_reader
                        if data._indices is None
                        else lambda: pa.RecordBatchReader.from_batches(
                            table.schema, _hf_batches(data)
                        )
                    ),
                )

            @to_scannable.register(HFDatasetDict)
            def _from_hf_dataset_dict(data: HFDatasetDict) -> Scannable:
                # HuggingFace DatasetDict: combine all splits with a 'split' column
                split_schema = None
                for dataset in data.values():
                    if split_schema is None:
                        split_schema = dataset.features.arrow_schema
                    elif split_schema != dataset.features.arrow_schema:
                        # Columns are combined by position, so splits with
                        # reordered or different columns would mix up values.
                        raise TypeError(
                            "All datasets in a HuggingFace DatasetDict must have "
                            "the same schema"
                        )
                if split_schema is None:
                    raise ValueError("Cannot create table from empty DatasetDict")
                schema = split_schema
                has_split_column = "split" in schema.names
                if not has_split_column:
                    schema = schema.append(pa.field("split", pa.string()))

                def gen():
                    for split_name, dataset in data.items():
                        for batch in _hf_batches(dataset):
                            columns = list(batch.columns)
                            if not has_split_column:
                                columns.append(
                                    pa.array(
                                        [split_name] * len(batch), type=pa.string()
                                    )
                                )
                            yield pa.RecordBatch.from_arrays(columns, schema=schema)

                total_rows = sum(len(dataset) for dataset in data.values())
                return Scannable(
                    schema=schema,
                    num_rows=total_rows,
                    reader=lambda: pa.RecordBatchReader.from_batches(schema, gen()),
                )

            _registered_modules.add("datasets")

        if sys.modules.get("lance") is not None and "lance" not in _registered_modules:
            import lance

            @to_scannable.register(lance.LanceDataset)
            def _from_lance(data: lance.LanceDataset) -> Scannable:
                scanner_kwargs = _dataset_scanner_kwargs(data)
                return Scannable(
                    schema=data.schema,
                    num_rows=data.count_rows(),
                    reader=lambda: data.scanner(**scanner_kwargs).to_reader(),
                )

            _registered_modules.add("lance")


# Register on module load
_register_optional_converters()
