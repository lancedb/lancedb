# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

from typing import Any

import pyarrow as pa
import pytest

from lancedb.common import Credential, data_to_reader, validate_schema


@pytest.mark.parametrize("format_spec", [">20", ".4", "^20"])
def test_credential_format_masks_value(format_spec):
    credential = Credential("top-secret")

    assert format(credential, format_spec) == format("********", format_spec)


def test_schema_metadata_rejects_non_utf8_key():
    schema = pa.schema({"id": pa.int64()}, metadata={b"\xff": b"value"})

    with pytest.raises(ValueError, match="Metadata key.*is not valid utf8"):
        validate_schema(schema)


def test_casts_empty_batch_to_target_schema():
    target = pa.schema([pa.field("id", pa.int32())])
    batch = pa.record_batch(
        [pa.array([], pa.int64())],
        schema=pa.schema([pa.field("id", pa.int64())]),
    )

    batches = list(data_to_reader(iter([batch]), target))

    assert len(batches) == 1
    assert batches[0].num_rows == 0
    assert batches[0].schema.equals(target, check_metadata=True)


def test_casts_empty_vector_batch_preserving_metadata():
    metadata = {b"key": b"value"}
    target = pa.schema(
        [
            pa.field(
                "vector",
                pa.list_(pa.float32(), 3),
                nullable=True,
                metadata=metadata,
            )
        ],
        metadata={b"schema-key": b"schema-value"},
    )
    batch = pa.record_batch(
        [pa.array([], pa.list_(pa.float64(), 3))],
        schema=pa.schema([pa.field("vector", pa.list_(pa.float64(), 3))]),
    )

    batches = list(data_to_reader(iter([batch]), target))

    assert len(batches) == 1
    assert batches[0].num_rows == 0
    assert batches[0].schema.field("vector").type == pa.list_(pa.float32(), 3)
    assert batches[0].schema.field("vector").metadata == metadata
    assert batches[0].schema.metadata == target.metadata


def test_casts_mixed_empty_and_nonempty_batches():
    target = pa.schema([pa.field("id", pa.int32())])
    source = pa.schema([pa.field("id", pa.int64())])
    empty = pa.record_batch([pa.array([], pa.int64())], schema=source)
    nonempty = pa.record_batch([pa.array([1, 2, 3], pa.int64())], schema=source)

    batches = list(data_to_reader(iter([empty, nonempty]), target))

    assert [batch.num_rows for batch in batches] == [0, 3]
    assert all(batch.schema.equals(target, check_metadata=True) for batch in batches)
    assert batches[1]["id"].to_pylist() == [1, 2, 3]


def test_incompatible_empty_batch_raises_value_error():
    target = pa.schema([pa.field("id", pa.int32())])
    batch = pa.record_batch(
        [pa.array([], pa.string())],
        schema=pa.schema([pa.field("other", pa.string())]),
    )

    with pytest.raises(ValueError):
        list(data_to_reader(iter([batch]), target))


def test_incompatible_empty_batch_type_with_same_column_raises_value_error():
    target = pa.schema([pa.field("id", pa.list_(pa.float32(), 3))])
    batch = pa.record_batch(
        [pa.array([], pa.string())],
        schema=pa.schema([pa.field("id", pa.string())]),
    )

    with pytest.raises(ValueError):
        list(data_to_reader(iter([batch]), target))


def test_casts_metadata_only_difference_for_empty_and_nonempty_batches():
    field_meta = {b"lance:encoding": b"plain"}
    schema_meta = {b"table-meta": b"v1"}
    vec_type = pa.list_(pa.float32(), 3)
    target = pa.schema(
        [pa.field("vector", vec_type, metadata=field_meta)],
        metadata=schema_meta,
    )
    source = pa.schema([pa.field("vector", vec_type)])
    empty = pa.record_batch([pa.array([], vec_type)], schema=source)
    nonempty = pa.record_batch([pa.array([[1.0, 2.0, 3.0]], vec_type)], schema=source)

    batches = list(data_to_reader(iter([empty, nonempty]), target))

    assert [batch.num_rows for batch in batches] == [0, 1]
    assert all(batch.schema.equals(target, check_metadata=True) for batch in batches)


def test_casts_empty_batch_with_nested_extension_and_union_types():
    union_type = pa.sparse_union(
        [pa.field("a", pa.int32()), pa.field("b", pa.string())]
    )
    extra_fields: list[pa.Field[Any]] = [pa.field("u", union_type)]
    uuid_type = getattr(pa, "uuid", None)
    if uuid_type is not None:
        extra_fields.append(pa.field("uids", pa.list_(uuid_type(), 2)))
    json_type = getattr(pa, "json_", None)
    if json_type is not None:
        extra_fields.append(pa.field("meta", pa.struct([("doc", json_type())])))

    target = pa.schema([pa.field("id", pa.int32()), *extra_fields])
    source = pa.schema([pa.field("id", pa.int64()), *extra_fields])
    empty = pa.record_batch(
        [pa.nulls(0, type=field.type) for field in source],
        schema=source,
    )

    batches = list(data_to_reader(iter([empty]), target))

    assert len(batches) == 1
    batches[0].validate(full=True)
    assert batches[0].num_rows == 0
    assert batches[0].schema.equals(target, check_metadata=True)


def test_casting_yields_all_chunks_from_multi_batch_table(monkeypatch):
    real_pa = pa
    target = pa.schema([pa.field("id", pa.int32())])
    source = pa.schema([pa.field("id", pa.int64())])
    batch = pa.record_batch([pa.array([1, 2, 3, 4], pa.int64())], schema=source)

    class _FakePa:
        def __getattr__(self, name: str) -> Any:
            return getattr(real_pa, name)

        class Table:
            @staticmethod
            def from_batches(batches: list[pa.RecordBatch]) -> Any:
                real_table = real_pa.Table.from_batches(batches)

                class _SplitTable:
                    schema = real_table.schema

                    def cast(self, target_schema: pa.Schema) -> Any:
                        casted = real_table.cast(target_schema)

                        class _Casted:
                            def to_batches(self) -> list[pa.RecordBatch]:
                                return [
                                    casted.slice(0, 2).to_batches()[0],
                                    casted.slice(2, 2).to_batches()[0],
                                ]

                        return _Casted()

                return _SplitTable()

    monkeypatch.setattr("lancedb.common.pa", _FakePa())

    batches = list(data_to_reader(iter([batch]), target))

    assert [b["id"].to_pylist() for b in batches] == [[1, 2], [3, 4]]
    assert all(b.schema.equals(target, check_metadata=True) for b in batches)
