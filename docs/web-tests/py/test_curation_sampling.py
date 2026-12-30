# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import pytest


def test_sample_dataset():
    from tempfile import TemporaryDirectory

    import lancedb
    from lancedb.permutation import Permutation, permutation_builder

    with TemporaryDirectory(prefix="lancedb-sampling-") as uri:
        db = lancedb.connect(uri)
        # --8<-- [start:sample_dataset]
        table = db.create_table("records", [{"id": i} for i in range(10)])
        splits = (
            permutation_builder(table).split_random(counts=[3, 7], seed=42).execute()
        )
        sample = Permutation.from_tables(table, splits, split=0).with_format("arrow")
        selected_ids = []
        for batch in sample.iter(batch_size=3):
            selected_ids.extend(batch.column("id").to_pylist())
        print(f"Selected {len(selected_ids)} rows: {selected_ids}")
    # --8<-- [end:sample_dataset]

    assert len(selected_ids) == 3
    assert len(set(selected_ids)) == 3
    assert all(0 <= value < 10 for value in selected_ids)


# --8<-- [start:grouped_training_takes]
def take_training_batches(table, version, offset_batches, columns):
    from itertools import islice

    table.checkout(version)
    offset_batches = iter(offset_batches)
    while group := list(islice(offset_batches, 4)):
        batch_sizes = [len(batch) for batch in group]
        if sum(batch_sizes) > 1024:
            raise ValueError("A grouped take can request at most 1,024 rows")

        offsets = [offset for batch in group for offset in batch]
        rows = (
            table.take_offsets(offsets, preserve_order=True).select(columns).to_arrow()
        )
        if rows.num_rows != len(offsets):
            raise ValueError("Some training offsets are missing from the snapshot")

        start = 0
        for size in batch_sizes:
            yield rows.slice(start, size)
            start += size


# --8<-- [end:grouped_training_takes]


def test_grouped_training_takes(tmp_db):
    writer = tmp_db.create_table(
        "training", [{"id": i, "label": i % 2} for i in range(6)]
    )
    version = writer.version
    writer.delete("id = 0")
    table = tmp_db.open_table("training")
    offset_batches = iter([[5, 1, 5], [2, 5], [0], [3, 1], [4]])

    batches = take_training_batches(table, version, offset_batches, ["id"])

    assert [batch.to_pydict() for batch in batches] == [
        {"id": [5, 1, 5]},
        {"id": [2, 5]},
        {"id": [0]},
        {"id": [3, 1]},
        {"id": [4]},
    ]


@pytest.mark.parametrize(
    ("offset_batches", "message"),
    [
        ([[1], [99, 0]], "Some training offsets are missing"),
        ([[0] * 1025], "A grouped take can request at most 1,024 rows"),
    ],
)
def test_grouped_training_takes_reject_invalid_group(tmp_db, offset_batches, message):
    table = tmp_db.create_table("training", [{"id": 0}, {"id": 1}])

    batches = take_training_batches(table, table.version, offset_batches, ["id"])

    with pytest.raises(ValueError, match=message):
        next(batches)


# --8<-- [start:read_window]
def read_window(table, segment, position, length, columns):
    if position < 0 or length < 1 or position + length > segment["length"]:
        raise ValueError("The window is not inside the segment")

    rows = (
        table.search()
        .offset(segment["first_row"] + position)
        .limit(length)
        .scan_in_order(True)
        .use_rte(False)
        .select(columns)
        .to_arrow()
    )
    if rows.num_rows != length:
        raise ValueError(f"Expected {length} rows, got {rows.num_rows}")
    return rows


# --8<-- [end:read_window]


@pytest.fixture
def frames(tmp_db):
    """Two sessions over three fragments, and the version their segments describe."""
    writer = tmp_db.create_table("frames", [{"id": i} for i in range(10)])
    writer.add([{"id": i} for i in range(10, 20)])
    writer.add([{"id": i} for i in range(20, 30)])
    writer.delete("id IN (3, 12)")
    segments = tmp_db.create_table(
        "segments",
        [
            {"segment_id": 0, "first_row": 0, "length": 18, "split": "train"},
            {"segment_id": 1, "first_row": 18, "length": 10, "split": "test"},
        ],
    )
    version = writer.version
    # Later writes shift the offsets of the latest version, not the pinned one.
    writer.delete("id < 5")
    return tmp_db.open_table("frames"), version, segments


def test_read_window(frames):
    table, version, segments = frames

    # --8<-- [start:read_window_usage]
    table.checkout(version)
    segment = segments.search().where("segment_id = 0").to_list()[0]
    window = read_window(table, segment, position=2, length=12, columns=["id"])
    # --8<-- [end:read_window_usage]

    # Crosses the first two fragments and skips the deleted rows 3 and 12.
    expected = [2, 4, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15]
    assert window["id"].to_pylist() == expected

    take = table.take_offsets(list(range(2, 14)), preserve_order=True)
    assert take.select(["id"]).to_arrow()["id"].to_pylist() == expected


@pytest.mark.parametrize(
    ("position", "length"), [(10, 9), (17, 2), (18, 1), (-1, 4), (0, 0)]
)
def test_read_window_stays_inside_its_segment(frames, position, length):
    table, version, segments = frames
    table.checkout(version)
    segment = segments.search().where("segment_id = 0").to_list()[0]

    with pytest.raises(ValueError, match="not inside the segment"):
        read_window(table, segment, position, length, ["id"])


def test_read_window_rejects_missing_rows(frames):
    table, version, _ = frames
    table.checkout(version)
    # The table has 28 rows, so this segment does not describe this version.
    segment = {"first_row": 18, "length": 12}

    with pytest.raises(ValueError, match="Expected 12 rows, got 10"):
        read_window(table, segment, 0, 12, ["id"])
