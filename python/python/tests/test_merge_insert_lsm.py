# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Tests for the RTE LSM ``merge_insert`` dispatch."""

from datetime import timedelta

import lancedb
import pyarrow as pa
import pytest
from lancedb._lancedb import RTEWriteSpec
from lancedb.index import FTS, IvfPq

SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("value", pa.int64(), nullable=False),
    ]
)

REGION_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("region", pa.utf8(), nullable=False),
    ]
)


def _reader(ids):
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array(ids, type=pa.int64()),
            pa.array(list(range(len(ids))), type=pa.int64()),
        ],
        schema=SCHEMA,
    )
    return pa.RecordBatchReader.from_batches(SCHEMA, [batch])


def _region_reader(rows):
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([row[0] for row in rows], type=pa.int64()),
            pa.array([row[1] for row in rows], type=pa.utf8()),
        ],
        schema=REGION_SCHEMA,
    )
    return pa.RecordBatchReader.from_batches(REGION_SCHEMA, [batch])


def _bucket_table(tmp_path):
    """A table with ``id`` as the primary key and a single-bucket RTE spec."""
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    # num_buckets = 1: every row routes to the single bucket.
    table.enable_rte(RTEWriteSpec.bucket("id", 1))
    return table


def test_lsm_merge_insert_bucket(tmp_path):
    table = _bucket_table(tmp_path)
    # Empty `on` defaults to the primary key.
    result = (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([3, 4, 5]))
    )
    # LSM path: rows go to the RTE, so only num_rows is populated.
    assert result.num_rows == 3
    assert result.version == 0
    assert result.num_inserted_rows == 0
    assert result.num_updated_rows == 0


def test_lsm_merge_insert_unsharded(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([10, 11, 12, 13]))
    )
    assert result.num_rows == 4


@pytest.fixture
def json_rte_table(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("j", pa.string(), metadata={"ARROW:extension:name": "arrow.json"}),
        ]
    )
    table = db.create_table(
        "json_rte", pa.Table.from_pylist([{"id": 1, "j": '{"k": 1}'}], schema=schema)
    )
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())
    return table


@pytest.mark.parametrize(
    "source_type",
    [
        pytest.param(pa.string(), id="utf8"),
        pytest.param(pa.large_string(), id="large-utf8"),
        pytest.param(pa.string_view(), id="utf8-view"),
        pytest.param(
            pa.json_() if hasattr(pa, "json_") else None,
            marks=pytest.mark.skipif(
                not hasattr(pa, "json_"), reason="requires PyArrow JSON type"
            ),
            id="arrow-json",
        ),
    ],
)
def test_rte_merge_insert_encodes_json(tmp_path, json_rte_table, source_type):
    values = ['{"k": 9}', '{"k": 2}', None]
    if isinstance(source_type, pa.ExtensionType):
        json_column = pa.ExtensionArray.from_storage(
            source_type, pa.array(values, type=source_type.storage_type)
        )
    else:
        json_column = pa.array(values, type=source_type)
    source = pa.table({"id": [1, 2, 3], "j": json_column})

    result = (
        json_rte_table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(source)
    )
    assert result.num_rows == 3
    assert result.version == 0

    json_rte_table.close_rte_writers()
    reopened = lancedb.connect(tmp_path).open_table("json_rte")
    assert reopened.search().to_arrow().sort_by("id").to_pylist() == [
        {"id": 1, "j": '{"k":9}'},
        {"id": 2, "j": '{"k":2}'},
        {"id": 3, "j": None},
    ]
    matched_ids = (
        reopened.search()
        .where("json_extract(j, '$.k') IN ('9', '2')")
        .select(["id"])
        .to_arrow()
    )
    assert sorted(matched_ids["id"].to_pylist()) == [1, 2]


@pytest.mark.parametrize("binary_type", [pa.binary(), pa.large_binary()])
def test_rte_merge_insert_rejects_unmarked_json_bytes(
    tmp_path, json_rte_table, binary_type
):
    source = pa.table(
        {"id": [1, 2], "j": pa.array([b'{"k": 9}', b'{"k": 2}'], type=binary_type)}
    )
    with pytest.raises(
        ValueError, match="Column 'j' requires JSON text or an explicit JSON type"
    ):
        (
            json_rte_table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(source)
        )

    json_rte_table.close_rte_writers()
    reopened = lancedb.connect(tmp_path).open_table("json_rte")
    assert reopened.search().to_list() == [{"id": 1, "j": '{"k":1}'}]


def test_rte_merge_insert_rejects_invalid_json_before_writing(tmp_path, json_rte_table):
    source = pa.table({"id": [1, 2], "j": ['{"k": 9}', "invalid JSON"]})
    with pytest.raises(RuntimeError, match="Failed to encode JSON in field 'j'"):
        (
            json_rte_table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(source.to_reader(max_chunksize=1))
        )

    json_rte_table.close_rte_writers()
    reopened = lancedb.connect(tmp_path).open_table("json_rte")
    assert reopened.search().to_list() == [{"id": 1, "j": '{"k":1}'}]


def test_lsm_merge_insert_identity(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _region_reader([(1, "us"), (2, "us")]))
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.identity("region"))
    # All rows share one identity value, so they route to one shard.
    result = (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_region_reader([(3, "us"), (4, "us")]))
    )
    assert result.num_rows == 2


def test_lsm_merge_insert_use_rte_false(tmp_path):
    table = _bucket_table(tmp_path)  # rows id = 1, 2, 3
    # use_rte(False) opts out: the standard path runs and commits even with a spec.
    result = (
        table.merge_insert("id")
        .when_not_matched_insert_all()
        .use_rte(False)
        .execute(_reader([3, 4, 5]))
    )
    assert result.num_inserted_rows == 2
    assert table.count_rows() == 5


def test_lsm_merge_insert_use_rte_true_without_spec_errors(tmp_path):
    # A table with a primary key but no RTE write spec installed.
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    # use_rte(True) demands RTE routing; without a spec it errors.
    with pytest.raises(Exception, match="use_rte"):
        (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .use_rte(True)
            .execute(_reader([3, 4, 5]))
        )


def test_lsm_merge_insert_validate_single_shard_off(tmp_path):
    table = _bucket_table(tmp_path)
    result = (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .validate_single_shard(False)
        .execute(_reader([6, 7, 8]))
    )
    assert result.num_rows == 3


def test_lsm_merge_insert_no_spec_uses_standard_path(tmp_path):
    # A table with a primary key but no RTE write spec installed.
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    # With no spec, a default merge_insert uses the standard path and commits.
    result = (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([3, 4, 5]))
    )
    assert result.num_inserted_rows == 2
    assert table.count_rows() == 5


def test_lsm_merge_insert_rejects_on_not_primary_key(tmp_path):
    table = _bucket_table(tmp_path)
    with pytest.raises(Exception, match="primary key"):
        (
            table.merge_insert("value")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(_reader([1]))
        )


def test_lsm_merge_insert_rejects_non_upsert(tmp_path):
    table = _bucket_table(tmp_path)
    # Insert-only (no when_matched_update_all) is not the upsert shape.
    with pytest.raises(Exception, match="upsert"):
        table.merge_insert([]).when_not_matched_insert_all().execute(_reader([4]))


def test_lsm_merge_insert_after_schema_change(tmp_path):
    tag = pa.field("tag", pa.string())
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False), tag])
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    data = pa.Table.from_pylist([{"id": 1, "tag": "old"}], schema)
    table = db.create_table("t", data)
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())

    def upsert(row):
        (
            table.merge_insert("id")
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute(pa.Table.from_pylist([row], table.schema))
        )

    def rows():
        return sorted(table.search().to_list(), key=lambda row: row["id"])

    upsert({"id": 2, "tag": "old"})  # opens the shard writer

    # The new column looks like the dropped one, but is empty.
    table.drop_columns(["tag"])
    table.add_columns(tag)
    upsert({"id": 3, "tag": "new"})
    expected = [
        {"id": 1, "tag": None},
        {"id": 2, "tag": None},
        {"id": 3, "tag": "new"},
    ]
    assert rows() == expected
    table.close_rte_writers()
    assert rows() == expected

    upsert({"id": 1, "tag": "new"})
    table.alter_columns({"path": "tag", "rename": "label"})
    upsert({"id": 2, "label": "renamed"})
    assert [row["label"] for row in rows()] == ["new", "renamed", "new"]

    table.add_columns(pa.field("score", pa.int64()))
    upsert({"id": 4, "label": None, "score": 7})
    assert [row["score"] for row in rows()] == [None, None, None, 7]

    table.drop_columns(["label"])
    upsert({"id": 5, "score": 8})
    assert [row["score"] for row in rows()] == [None, None, None, 7, 8]


def test_lsm_merge_insert_after_schema_change_by_another_handle(tmp_path):
    table = _bucket_table(tmp_path)
    _lsm_upsert(table, [4])

    other = lancedb.connect(tmp_path).open_table("t")
    other.add_columns(pa.field("tag", pa.string()))

    row = {"id": 5, "value": 50, "tag": "a"}
    (
        table.merge_insert("id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(pa.Table.from_pylist([row], table.schema))
    )
    assert table.search().where("id = 5").to_list() == [row]


def test_lsm_close_writers(tmp_path):
    table = _bucket_table(tmp_path)
    (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([7, 8]))
    )
    table.close_rte_writers()
    # The writer reopens lazily on the next merge_insert.
    result = (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([9]))
    )
    assert result.num_rows == 1


@pytest.mark.asyncio
async def test_async_lsm_merge_insert(tmp_path):
    db = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=0)
    )
    table = await db.create_table("t", _reader([1, 2, 3]))
    await table.set_unenforced_primary_key("id")
    await table.enable_rte(RTEWriteSpec.bucket("id", 1))

    builder = (
        table.merge_insert([]).when_matched_update_all().when_not_matched_insert_all()
    )
    result = await builder.execute(_reader([3, 4, 5]))
    assert result.num_rows == 3
    await table.close_rte_writers()


def _lsm_upsert(table, ids):
    """Upsert ``ids`` (value = 0..n) through the LSM merge_insert path."""
    (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader(ids))
    )


def test_lsm_read_sees_active_memtable(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))  # base ids 1,2,3
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())

    _lsm_upsert(table, [4, 5])  # active memtable only, not committed to base

    # Default read auto-routes through the LSM scanner: base ∪ active memtable.
    lsm = table.search().to_arrow()
    assert sorted(lsm["id"].to_pylist()) == [1, 2, 3, 4, 5]

    # use_rte(False) bypasses the RTE and reads the base table only.
    base_only = table.search().use_rte(False).to_arrow()
    assert sorted(base_only["id"].to_pylist()) == [1, 2, 3]


def test_lsm_read_to_batches_sees_active_memtable(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))  # base ids 1,2,3
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())

    _lsm_upsert(table, [4, 5])  # active memtable only, not committed to base

    # The sync batch reader keeps the default LSM route and its pending writes.
    lsm = pa.Table.from_batches(list(table.search().to_batches(batch_size=2)))
    assert sorted(lsm["id"].to_pylist()) == [1, 2, 3, 4, 5]

    # use_rte(False) still takes the base-only escape hatch through to_batches.
    base_only = pa.Table.from_batches(
        list(table.search().use_rte(False).to_batches(batch_size=2))
    )
    assert sorted(base_only["id"].to_pylist()) == [1, 2, 3]


def test_lsm_read_dedup_newest_wins(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))  # id 2 -> value 1
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())

    _lsm_upsert(table, [2, 3, 4])  # ids 2,3,4 -> values 0,1,2

    lsm = table.search().to_arrow().sort_by("id")
    assert lsm["id"].to_pylist() == [1, 2, 3, 4]
    # id 1 from base (value 0); 2,3,4 from memtable (values 0,1,2).
    assert lsm["value"].to_pylist() == [0, 0, 1, 2]


def test_lsm_read_without_spec_reads_base(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")  # no RTE write spec

    # No spec: default read and use_rte(False) both read the base table, no error.
    assert sorted(table.search().to_arrow()["id"].to_pylist()) == [1, 2, 3]
    assert sorted(table.search().use_rte(False).to_arrow()["id"].to_pylist()) == [
        1,
        2,
        3,
    ]


def test_lsm_read_unsupported_shape_errors_without_use_rte_false(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())
    _lsm_upsert(table, [4])

    # with_row_id is unsupported by the LSM scanner; on an RTE table the default
    # (auto-routed) read hard-errors instead of silently reading a stale base.
    with pytest.raises(Exception, match=r"with_row_id.*use_rte\(false\)"):
        table.search().with_row_id(True).to_arrow()

    # use_rte(False) is the escape hatch: it reads the base table only.
    base = table.search().with_row_id(True).use_rte(False).to_arrow()
    assert sorted(base["id"].to_pylist()) == [1, 2, 3]


def test_lsm_row_address_requires_base_scan(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())
    _lsm_upsert(table, [4])

    query = table.search().with_row_address()
    with pytest.raises(
        NotImplementedError, match=r"with_row_address.*use_rte\(false\)"
    ):
        query.to_arrow()

    base = query.use_rte(False).select(["id"]).to_arrow().sort_by("id")
    assert base["id"].to_pylist() == [1, 2, 3]
    assert base["_rowaddr"].to_pylist() == [0, 1, 2]


@pytest.mark.asyncio
async def test_async_lsm_read(tmp_path):
    db = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=0)
    )
    table = await db.create_table("t", _reader([1, 2, 3]))
    await table.set_unenforced_primary_key("id")
    await table.enable_rte(RTEWriteSpec.unsharded())

    builder = (
        table.merge_insert([]).when_matched_update_all().when_not_matched_insert_all()
    )
    await builder.execute(_reader([4, 5]))

    arrow = await table.query().to_arrow()
    assert sorted(arrow["id"].to_pylist()) == [1, 2, 3, 4, 5]


VECTOR_DIM = 8

VECTOR_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("category", pa.utf8(), nullable=False),
        pa.field("vector", pa.list_(pa.float32(), VECTOR_DIM), nullable=False),
    ]
)


def _vector_reader(rows):
    """Rows are ``(id, category, [f32; VECTOR_DIM])`` tuples."""
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([row[0] for row in rows], type=pa.int64()),
            pa.array([row[1] for row in rows], type=pa.utf8()),
            pa.array([row[2] for row in rows], type=pa.list_(pa.float32(), VECTOR_DIM)),
        ],
        schema=VECTOR_SCHEMA,
    )
    return pa.RecordBatchReader.from_batches(VECTOR_SCHEMA, [batch])


def _vector_table(tmp_path):
    """Base table whose vector column is indexed so its rows are visible to the LSM
    vector scanner (the base arm uses ``fast_search`` — indexed data only), plus an
    unsharded RTE spec that maintains that index for the memtable.

    Rows 1,2 are category ``a``, row 3 is ``b``, and 4..60 are filler ``c`` that
    give the tiny IVF index enough data to train.
    """
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    rows = [
        (
            i,
            "a" if i in (1, 2) else "b" if i == 3 else "c",
            [float((i * 7 + j) % 13) for j in range(VECTOR_DIM)],
        )
        for i in range(1, 61)
    ]
    table = db.create_table("t", _vector_reader(rows))
    table.set_unenforced_primary_key("id")
    # num_partitions=1 makes the search exhaustive within the single partition
    # (deterministic); num_bits=4 keeps PQ training viable on a tiny dataset.
    table.create_index(
        "vector", config=IvfPq(num_partitions=1, num_sub_vectors=2, num_bits=4)
    )
    index_name = table.list_indices()[0].name
    table.enable_rte(RTEWriteSpec.unsharded().with_maintained_indexes([index_name]))
    return table


def _vector_upsert(table, rows):
    (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_vector_reader(rows))
    )


def test_lsm_read_vector_sees_memtable(tmp_path):
    table = _vector_table(tmp_path)
    # id 1000 lands in the active memtable, not committed to the base table.
    _vector_upsert(table, [(1000, "a", [1.0] * VECTOR_DIM)])

    query = [1.0] * VECTOR_DIM
    # Vector search auto-routes through the LSM scanner: indexed base ∪ memtable.
    ids = set(table.search(query).limit(100).to_arrow()["id"].to_pylist())
    assert {1, 2, 3} <= ids  # indexed base rows
    assert 1000 in ids  # in-flight memtable row

    # use_rte(False) bypasses the RTE, so the in-flight row is not visible.
    base_ids = set(
        table.search(query).use_rte(False).limit(100).to_arrow()["id"].to_pylist()
    )
    assert {1, 2, 3} <= base_ids
    assert 1000 not in base_ids


def test_lsm_read_vector_prefilter(tmp_path):
    table = _vector_table(tmp_path)
    # in-flight rows in both categories.
    _vector_upsert(
        table, [(1000, "a", [1.0] * VECTOR_DIM), (1001, "b", [1.0] * VECTOR_DIM)]
    )

    query = [1.0] * VECTOR_DIM
    # The `where` predicate must apply as a prefilter across base ∪ memtable —
    # regression test for the vector arm silently dropping the filter.
    rows = table.search(query).where("category = 'a'").limit(100).to_arrow()
    assert set(rows["id"].to_pylist()) == {1, 2, 1000}
    assert set(rows["category"].to_pylist()) == {"a"}

    # Sanity: without the filter, other categories are returned too.
    unfiltered = set(table.search(query).limit(100).to_arrow()["category"].to_pylist())
    assert unfiltered != {"a"}


def test_lsm_read_plain_prefilter(tmp_path):
    table = _vector_table(tmp_path)
    _vector_upsert(
        table, [(1000, "a", [1.0] * VECTOR_DIM), (1001, "b", [1.0] * VECTOR_DIM)]
    )

    # Plain scan + filter over base ∪ memtable: base 'a' rows 1,2 and memtable 1000.
    rows = table.search().where("category = 'a'").to_arrow()
    assert set(rows["id"].to_pylist()) == {1, 2, 1000}


FTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("text", pa.utf8(), nullable=False),
    ]
)


def _fts_reader(rows):
    """Rows are ``(id, text)`` tuples."""
    batch = pa.RecordBatch.from_arrays(
        [
            pa.array([row[0] for row in rows], type=pa.int64()),
            pa.array([row[1] for row in rows], type=pa.utf8()),
        ],
        schema=FTS_SCHEMA,
    )
    return pa.RecordBatchReader.from_batches(FTS_SCHEMA, [batch])


def test_lsm_read_fts_sees_memtable(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table(
        "t",
        _fts_reader(
            [
                (1, "the quick brown fox"),
                (2, "lazy dog sleeps"),
                (3, "quick red fox"),
            ]
        ),
    )
    table.set_unenforced_primary_key("id")
    # Native FTS index (tantivy is not compatible with the LSM memtable index).
    table.create_index("text", config=FTS())
    index_name = table.list_indices()[0].name
    table.enable_rte(RTEWriteSpec.unsharded().with_maintained_indexes([index_name]))

    # in-flight doc 4 lands in the memtable's maintained FTS index.
    (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_fts_reader([(4, "brown fox jumps")]))
    )

    # Full-text search auto-routes through the LSM scanner: base ∪ memtable.
    ids = set(
        table.search("fox", query_type="fts", fts_columns="text")
        .limit(10)
        .to_arrow()["id"]
        .to_pylist()
    )
    assert ids == {1, 3, 4}

    # Prefilter restricts the FTS results across both tiers.
    filtered = set(
        table.search("fox", query_type="fts", fts_columns="text")
        .where("id > 1")
        .limit(10)
        .to_arrow()["id"]
        .to_pylist()
    )
    assert filtered == {3, 4}


def test_lsm_read_vector_unsupported_knobs_error(tmp_path):
    table = _vector_table(tmp_path)
    _vector_upsert(table, [(1000, "a", [1.0] * VECTOR_DIM)])
    query = [1.0] * VECTOR_DIM

    # distance_range and use_index(False) change the vector result set/mode, which
    # the LSM scanner can't honor, so it hard-errors instead of silently returning
    # wrong results (matching the prefilter / unsupported-shape contract).
    with pytest.raises(Exception, match="distance_range"):
        table.search(query).distance_range(0.0, 0.5).to_arrow()
    with pytest.raises(Exception, match="use_index"):
        table.search(query).bypass_vector_index().to_arrow()

    # use_rte(False) is the escape hatch: the base-only standard path honors them.
    base = table.search(query).distance_range(0.0, 100.0).use_rte(False).to_arrow()
    assert 1000 not in set(base["id"].to_pylist())


def test_lsm_read_vector_limit_offset(tmp_path):
    table = _vector_table(tmp_path)
    _vector_upsert(table, [(1000, "a", [1.0] * VECTOR_DIM)])
    query = [1.0] * VECTOR_DIM
    # Lance's plan_vector over-fetches k + offset internally, so paging is correct:
    # the second page is a full page (not truncated) and disjoint from the first.
    page1 = table.search(query).limit(3).offset(0).to_arrow()["id"].to_pylist()
    page2 = table.search(query).limit(3).offset(3).to_arrow()["id"].to_pylist()
    assert len(page1) == 3
    # If k ignored offset, page2 would be empty (limit - offset = 0); a full second
    # page that differs from the first proves offset widens the candidate pool.
    assert len(page2) == 3
    assert set(page1) != set(page2)


def test_lsm_read_vector_postfilter_errors(tmp_path):
    table = _vector_table(tmp_path)
    _vector_upsert(table, [(1000, "a", [1.0] * VECTOR_DIM)])
    query = [1.0] * VECTOR_DIM
    # The LSM scanner always prefilters; a requested postfilter changes results, so
    # it hard-errors rather than silently prefiltering.
    with pytest.raises(Exception, match="postfilter"):
        table.search(query).where("category = 'a'").postfilter().to_arrow()


def test_lsm_read_projection_excludes_pk(tmp_path):
    table = _vector_table(tmp_path)
    _vector_upsert(table, [(1000, "a", [1.0] * VECTOR_DIM)])
    # Selecting only 'category' must not leak the 'id' primary key Lance appends
    # internally for dedup.
    rows = table.search().select(["category"]).where("category = 'a'").to_arrow()
    assert rows.column_names == ["category"]


def test_lsm_read_fts_unmaintained_index_errors(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _fts_reader([(1, "quick fox"), (2, "lazy dog")]))
    table.set_unenforced_primary_key("id")
    table.create_index("text", config=FTS())
    # No maintained indexes: the active memtable FTS arm cannot serve un-compacted
    # docs, so the search would silently omit them — reject instead.
    table.enable_rte(RTEWriteSpec.unsharded().with_maintained_indexes([]))
    with pytest.raises(Exception, match="maintained"):
        table.search("fox", query_type="fts", fts_columns="text").to_arrow()


def test_lsm_read_time_travel_errors(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())
    pinned = table.version
    table.add(_reader([4, 5]))  # standard add commits a newer version
    table.checkout(pinned)  # detached head at the historical version

    # The WAL/manifest expose current live state, so an LSM read at a pinned
    # historical version is rejected.
    with pytest.raises(Exception, match="time-travel"):
        table.search().to_arrow()
    # use_rte(False) reads the base table at the pinned version.
    base = table.search().use_rte(False).to_arrow()
    assert sorted(base["id"].to_pylist()) == [1, 2, 3]


@pytest.mark.parametrize("with_row_id", [False, True])
@pytest.mark.parametrize("use_rte", [None, True])
def test_lsm_read_take_row_ids_errors(tmp_path, with_row_id, use_rte):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _reader([1, 2, 3]))
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())
    _lsm_upsert(table, [4])
    # Automatic and explicit RTE routing must explain the unsupported take,
    # including when row IDs are only requested internally for ordering.
    take = table.take_row_ids([1, 0, 1, 2**64 - 1], with_row_id=with_row_id)
    if use_rte is not None:
        take = take.use_rte(use_rte)
    with pytest.raises(Exception, match=r"take by row id.*use_rte\(false\)"):
        take.to_arrow()
    # use_rte(False) is the escape hatch: it reads the base table.
    base = take.use_rte(False).to_arrow()
    assert base["id"].to_pylist() == [2, 1, 2]
    assert base["value"].to_pylist() == [1, 0, 1]
    assert ("_rowid" in base.column_names) == with_row_id
    if with_row_id:
        assert base["_rowid"].to_pylist() == [1, 0, 1]


def test_lsm_read_fts_postfilter_errors(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _fts_reader([(1, "quick fox"), (2, "lazy dog")]))
    table.set_unenforced_primary_key("id")
    table.create_index("text", config=FTS())
    index_name = table.list_indices()[0].name
    table.enable_rte(RTEWriteSpec.unsharded().with_maintained_indexes([index_name]))
    # The LSM scanner always prefilters; postfilter on FTS changes result semantics,
    # so it hard-errors (previously only the vector arm rejected it).
    with pytest.raises(Exception, match="postfilter"):
        (
            table.search("fox", query_type="fts", fts_columns="text")
            .where("id > 0")
            .postfilter()
            .to_arrow()
        )


def test_lsm_read_fts_multiple_same_type_indexes_errors(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _fts_reader([(1, "quick fox"), (2, "lazy dog")]))
    table.set_unenforced_primary_key("id")
    table.create_index("text", config=FTS(), name="fts_a")
    table.create_index("text", config=FTS(), name="fts_b", replace=False)
    table.enable_rte(RTEWriteSpec.unsharded().with_maintained_indexes(["fts_a"]))
    # Two FTS indexes on the column: the base planner's chosen index is ambiguous, so
    # the scanner can't pick a catch-up watermark and rejects rather than risk
    # dropping rows the actually-used index has not caught up to.
    with pytest.raises(Exception, match="multiple"):
        table.search("fox", query_type="fts", fts_columns="text").to_arrow()


def test_lsm_read_vector_unmaintained_index_errors(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    rows = [
        (i, "a", [float((i * 7 + j) % 13) for j in range(VECTOR_DIM)])
        for i in range(1, 61)
    ]
    table = db.create_table("t", _vector_reader(rows))
    table.set_unenforced_primary_key("id")
    table.create_index(
        "vector", config=IvfPq(num_partitions=1, num_sub_vectors=2, num_bits=4)
    )
    # Spec with NO maintained indexes: the base vector index's catch-up is untracked,
    # so the scanner rejects rather than risk dropping compacted-but-unindexed rows.
    table.enable_rte(RTEWriteSpec.unsharded().with_maintained_indexes([]))
    with pytest.raises(Exception, match="maintained"):
        table.search([1.0] * VECTOR_DIM).to_arrow()


def test_lsm_read_fts_optimized_index_not_rejected(tmp_path):
    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(seconds=0))
    table = db.create_table("t", _fts_reader([(i, "quick fox") for i in range(1, 6)]))
    table.set_unenforced_primary_key("id")
    table.create_index("text", config=FTS())
    table.add(_fts_reader([(i, "lazy fox") for i in range(6, 11)]))
    table.optimize()  # may split the FTS index into multiple physical segments
    name = table.list_indices()[0].name
    table.enable_rte(RTEWriteSpec.unsharded().with_maintained_indexes([name]))
    # Multiple physical segments of one logical index must not be miscounted as
    # multiple indexes and rejected.
    ids = set(
        table.search("fox", query_type="fts", fts_columns="text")
        .limit(20)
        .to_arrow()["id"]
        .to_pylist()
    )
    assert ids == set(range(1, 11))


def test_lsm_delete(tmp_path):
    from lancedb.expr import col, lit

    table = _bucket_table(tmp_path)  # base ids 1, 2, 3
    _lsm_upsert(table, [3, 4, 5])  # 3 updated, 4 & 5 active memtable only

    # SQL IN covering base (1), updated (3), active (4), and missing (999).
    res = table.delete("id IN (1, 3, 4, 999)")
    assert (res.num_deleted_rows, res.version) == (3, 0)

    # Expr predicate.
    res = table.delete(col("id") == lit(5))
    assert (res.num_deleted_rows, res.version) == (1, 0)
    assert table.search().to_arrow()["id"].to_pylist() == [2]

    # Non-PK predicates raise ValueError and leave remaining rows intact.
    for pred in ["id > 1", "value = 0"]:
        with pytest.raises(ValueError, match=r"primary[- ]key"):
            table.delete(pred)
    assert table.search().to_arrow()["id"].to_pylist() == [2]


def test_lsm_update_rejected(tmp_path):
    table = _bucket_table(tmp_path)
    # Nothing has been written through the RTE yet.
    assert table.update(where="id = 1", values={"value": 7}).rows_updated == 1

    _lsm_upsert(table, [3, 4])
    before = table.search().to_arrow().sort_by("id")
    for where in ["id = 1", "id = 3", "id = 4", None]:
        with pytest.raises(ValueError, match="merge_insert"):
            table.update(where=where, values={"value": 9})
    assert table.search().to_arrow().sort_by("id") == before


@pytest.mark.asyncio
async def test_async_lsm_update_rejected(tmp_path):
    db = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=0)
    )
    table = await db.create_table("t", _reader([1, 2, 3]))
    await table.set_unenforced_primary_key("id")
    await table.enable_rte(RTEWriteSpec.unsharded())
    await (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([3, 4]))
    )

    with pytest.raises(ValueError, match="merge_insert"):
        await table.update({"value": 9}, where="id = 3")


@pytest.mark.asyncio
async def test_async_lsm_delete(tmp_path):
    from lancedb.expr import col, lit

    db = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=0)
    )
    table = await db.create_table("t", _reader([1, 2, 3]))
    await table.set_unenforced_primary_key("id")
    await table.enable_rte(RTEWriteSpec.unsharded())

    await (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([3, 4, 5]))
    )

    res = await table.delete("id IN (1, 3, 4)")
    assert (res.num_deleted_rows, res.version) == (3, 0)
    assert (await table.delete(col("id") == lit(5))).num_deleted_rows == 1
    await table.close_rte_writers()

    reopened = await db.open_table("t")
    assert (await reopened.query().to_arrow())["id"].to_pylist() == [2]


def test_lsm_count_rows(tmp_path):
    from lancedb.expr import col, lit

    table = _bucket_table(tmp_path)  # base ids 1, 2, 3
    _lsm_upsert(table, [3, 4, 5, 6])  # replaces 3, adds 4, 5 and 6

    assert table.search().to_arrow().num_rows == 6
    assert table.count_rows() == len(table) == 6
    assert table.count_rows("id > 3") == 3
    assert table.count_rows(col("id") > lit(3)) == 3

    table.delete("id IN (1, 4)")
    assert table.count_rows() == 4
    assert table.count_rows("id > 3") == 2


@pytest.mark.asyncio
async def test_async_lsm_count_rows(tmp_path):
    db = await lancedb.connect_async(
        tmp_path, read_consistency_interval=timedelta(seconds=0)
    )
    table = await db.create_table("t", _reader([1, 2, 3]))
    await table.set_unenforced_primary_key("id")
    await table.enable_rte(RTEWriteSpec.unsharded())
    await (
        table.merge_insert([])
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(_reader([3, 4, 5]))
    )

    assert await table.count_rows() == 5
    assert await table.count_rows("id > 3") == 2
