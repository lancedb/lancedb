# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pyarrow as pa
import pytest

from lancedb._struct_offsets import (
    _has_struct_offset,
    _nests_struct,
    importable_reader,
    remove_struct_offsets,
)


def _sliced_nested_struct() -> pa.Array:
    inner = pa.struct([pa.field("a", pa.int64(), metadata={"unit": "m"})])
    outer = pa.struct([pa.field("inner", inner), pa.field("n", pa.int64())])
    arr = pa.array(
        [
            {"inner": {"a": 0}, "n": 0},
            {"inner": {"a": 1}, "n": 1},
            None,
            {"inner": None, "n": 3},
            {"inner": {"a": 4}, "n": 4},
        ],
        type=outer,
    )
    return arr.slice(1)


@pytest.mark.parametrize("kind", ["list_view", "large_list_view"])
def test_remove_struct_offsets_list_views(kind):
    if not hasattr(pa, kind):
        pytest.skip(f"pyarrow lacks {kind}")
    sliced = _sliced_nested_struct()
    list_view_type = getattr(pa, kind)(sliced.type)
    offsets = pa.array(
        [0, 2, 3], type=pa.int64() if kind == "large_list_view" else pa.int32()
    )
    sizes = pa.array(
        [2, 1, 1], type=pa.int64() if kind == "large_list_view" else pa.int32()
    )
    cls = pa.LargeListViewArray if kind == "large_list_view" else pa.ListViewArray
    arr = cls.from_arrays(offsets, sizes, sliced, type=list_view_type)

    assert _nests_struct(arr.type)
    assert _has_struct_offset(arr)

    batch = pa.RecordBatch.from_arrays([arr], names=["lv"])
    cleaned = remove_struct_offsets(batch)
    assert not _has_struct_offset(cleaned.column(0))
    assert cleaned.column(0).to_pylist() == arr.to_pylist()
    assert cleaned.schema == batch.schema


def test_remove_struct_offsets_unions():
    sliced = _sliced_nested_struct()
    ints = pa.array([10, 20, 30, 40], type=pa.int64())

    dense = pa.UnionArray.from_dense(
        pa.array([0, 1, 0, 1], type=pa.int8()),
        pa.array([0, 0, 1, 1], type=pa.int32()),
        [sliced, ints],
        field_names=["s", "i"],
    )
    assert _nests_struct(dense.type)
    assert _has_struct_offset(dense)
    dense_batch = pa.RecordBatch.from_arrays([dense], names=["u"])
    dense_cleaned = remove_struct_offsets(dense_batch)
    assert not _has_struct_offset(dense_cleaned.column(0))
    assert dense_cleaned.column(0).to_pylist() == dense.to_pylist()

    sparse = pa.UnionArray.from_sparse(
        pa.array([0, 1, 0, 1], type=pa.int8()),
        [sliced, ints],
        field_names=["s", "i"],
    )
    assert _nests_struct(sparse.type)
    assert _has_struct_offset(sparse)
    sparse_batch = pa.RecordBatch.from_arrays([sparse], names=["u"])
    sparse_cleaned = remove_struct_offsets(sparse_batch)
    assert not _has_struct_offset(sparse_cleaned.column(0))
    assert sparse_cleaned.column(0).to_pylist() == sparse.to_pylist()


def test_remove_struct_offsets_dictionary_and_nested_containers():
    sliced = _sliced_nested_struct()
    dict_arr = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 2, 3], type=pa.int8()),
        sliced,
        ordered=True,
    )
    assert _nests_struct(dict_arr.type)
    assert _has_struct_offset(dict_arr)

    # Top-level dictionary
    batch = pa.RecordBatch.from_arrays([dict_arr], names=["d"])
    cleaned = remove_struct_offsets(batch)
    assert not _has_struct_offset(cleaned.column(0))
    assert cleaned.column(0).type == dict_arr.type
    assert cleaned.column(0).to_pylist() == dict_arr.to_pylist()

    # Dictionary nested inside struct alongside a directly sliced child struct
    outer_struct = pa.StructArray.from_arrays(
        [sliced, dict_arr],
        fields=[pa.field("s", sliced.type), pa.field("d", dict_arr.type)],
        mask=pa.array([False, True, False, False]),
    )
    assert _nests_struct(outer_struct.type)
    assert _has_struct_offset(outer_struct)
    struct_batch = pa.RecordBatch.from_arrays([outer_struct], names=["wrap"])
    struct_cleaned = remove_struct_offsets(struct_batch)
    assert not _has_struct_offset(struct_cleaned.column(0))
    assert struct_cleaned.column(0).to_pylist() == outer_struct.to_pylist()

    # Dictionary nested inside list and map (with a null map row)
    list_arr = pa.ListArray.from_arrays(pa.array([0, 2, 4], type=pa.int32()), dict_arr)
    list_batch = pa.RecordBatch.from_arrays([list_arr], names=["ld"])
    list_cleaned = remove_struct_offsets(list_batch)
    assert not _has_struct_offset(list_cleaned.column(0))
    assert list_cleaned.column(0).to_pylist() == list_arr.to_pylist()

    map_type = pa.map_(pa.string(), dict_arr.type)
    keys = pa.array(["k0", "k1", "k2", "k3"], type=pa.string())
    entries = pa.StructArray.from_arrays(
        [keys, dict_arr], fields=list(map_type.field(0).type)
    )
    validity = pa.array([True, False, True]).buffers()[1]
    offsets = pa.array([0, 2, 2, 4], type=pa.int32()).buffers()[1]
    map_arr = pa.Array.from_buffers(
        map_type, 3, [validity, offsets], children=[entries]
    )
    map_batch = pa.RecordBatch.from_arrays([map_arr], names=["md"])
    map_cleaned = remove_struct_offsets(map_batch)
    assert not _has_struct_offset(map_cleaned.column(0))
    assert map_cleaned.column(0).to_pylist() == map_arr.to_pylist()

    # importable_reader wraps schemas containing dictionary-nested structs
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    wrapped = importable_reader(reader)
    assert wrapped is not reader
    out = wrapped.read_all()
    assert out.to_pylist() == pa.Table.from_batches([batch]).to_pylist()
    assert not _has_struct_offset(out.column(0).combine_chunks())
