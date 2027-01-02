# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""StreamingDataset(blob_columns=...): blob bytes fetched with each read batch."""

import hashlib
import json
import logging
import pickle
from concurrent.futures import Future
from contextlib import closing, contextmanager

import lancedb
import pyarrow as pa
import pytest
from lancedb.exceptions import (
    BlobSourceChangedError,
    BlobSourceNotFoundError,
    SnapshotVerificationError,
)
from lancedb.permutation import permutation_builder
from utils import TableServer, mock_remote_table

torch = pytest.importorskip("torch")
streaming = pytest.importorskip("lancedb.streaming")
StreamingDataset = streaming.StreamingDataset
StreamingDataLoader = streaming.StreamingDataLoader

NUM_ROWS = 24
NULL_IMAGE = 5
EMPTY_IMAGE = 6
NULL_VIDEO = 7
NULL_OFFSET = 8
NULL_LENGTH = 9
RANGE = {"video": ("start", "size")}


def image(i):
    if i == NULL_IMAGE:
        return None
    return b"" if i == EMPTY_IMAGE else f"image-{i}".encode()


def video(i):
    return None if i == NULL_VIDEO else bytes((i * 7 + k) % 251 for k in range(100 + i))


def clip(i):
    if i in (NULL_VIDEO, NULL_OFFSET, NULL_LENGTH):
        return None
    return video(i)[i : i + 10]


def rows(ids):
    return [
        {
            "id": i,
            "start": None if i == NULL_OFFSET else i,
            "size": None if i == NULL_LENGTH else 10,
            "image": image(i),
            "video": video(i),
        }
        for i in ids
    ]


SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64()),
        pa.field("start", pa.int64()),
        pa.field("size", pa.int64()),
        lancedb.blob("image"),
        lancedb.blob("video"),
    ]
)


def make_table(uri, bad_starts=()):
    table = lancedb.connect(uri).create_table("clips", schema=SCHEMA)
    data = rows(range(NUM_ROWS))
    for i in bad_starts:
        data[i]["start"] = 1000
    # Two fragments, so row ids are not row positions.
    table.add(data[: NUM_ROWS // 2])
    table.add(data[NUM_ROWS // 2 :])
    return table


@pytest.fixture
def table(tmp_path):
    return make_table(tmp_path)


@pytest.fixture
def fetches(monkeypatch):
    """Record (method, column, number of values) for each blob fetch."""
    calls = []
    for method in ("fetch_blobs", "fetch_blob_ranges"):
        original = getattr(lancedb.table.LanceTable, method)

        def spy(self, column, requests, _original=original, _method=method):
            calls.append((_method, column, len(requests)))
            return _original(self, column, requests)

        monkeypatch.setattr(lancedb.table.LanceTable, method, spy)
    return calls


@pytest.mark.parametrize("storage", ["disk", "memory"])
@pytest.mark.parametrize("filter", [None, "id != 3"])
@pytest.mark.parametrize("block_size", [None, 4])
def test_whole_blobs_match_their_rows(tmp_path, storage, filter, block_size):
    table = make_table(tmp_path if storage == "disk" else "memory://")
    ds = StreamingDataset(
        table,
        num_splits=1,
        filter=filter,
        block_size=block_size,
        read_batch_size=5,
        columns=["image", "id"],
        blob_columns=["image", "video"],
    )
    got = list(ds)
    ids = [row["id"] for row in got]
    assert sorted(ids) == [i for i in range(NUM_ROWS) if filter is None or i != 3]
    assert ids != sorted(ids)
    assert got == [{"image": image(i), "id": i, "video": video(i)} for i in ids]


@pytest.mark.parametrize("block_size", [None, 4])
@pytest.mark.parametrize("column", ["video", "`video`"])
def test_byte_ranges_match_their_rows(table, block_size, column):
    ds = StreamingDataset(
        table,
        block_size=block_size,
        read_batch_size=5,
        blob_columns={column: ("start", "size")},
    )
    got = {row["id"]: row[column] for row in ds}
    assert got == {i: clip(i) for i in range(NUM_ROWS)}


@pytest.mark.parametrize("block_size", [None, 4])
def test_each_column_is_fetched_once_per_read_batch(table, fetches, block_size):
    ds = StreamingDataset(
        table,
        num_splits=2,
        shuffle=False,
        block_size=block_size,
        read_batch_size=4,
        blob_columns={"image": None, **RANGE},
    )
    assert len(list(ds)) == NUM_ROWS
    assert sorted(fetches) == sorted(
        [("fetch_blobs", "image", 4)] * 6
        # Rows 8 and 9 have no range, so the batch of rows 8-11 asks for two.
        + [("fetch_blob_ranges", "video", 4)] * 5
        + [("fetch_blob_ranges", "video", 2)]
    )


def test_ranges_can_be_computed(table):
    ds = StreamingDataset(
        table,
        columns={"id": "id", "at": "id * 2", "n": "cast(3 as bigint)"},
        blob_columns={"video": ("at", "n")},
        filter=f"id != {NULL_VIDEO}",
    )
    for row in ds:
        i = row["id"]
        assert row == {"id": i, "at": i * 2, "n": 3, "video": video(i)[i * 2 :][:3]}


@pytest.mark.parametrize("block_size", [None, 4])
@pytest.mark.parametrize(
    "columns, expected",
    [
        (None, ["id", "start", "size", "image", "video"]),
        (["video", "id"], ["video", "id"]),
        (["id"], ["id", "video"]),
        (["video"], ["video"]),
        (["_rowid", "id"], ["_rowid", "id", "video"]),
        ({"key": "id", "video": "video"}, ["key", "video"]),
    ],
)
def test_transform_receives_blob_as_large_binary(table, block_size, columns, expected):
    schemas = []

    def transform(batch):
        schemas.append(batch.schema)
        return batch.to_pylist()

    ds = StreamingDataset(
        table,
        block_size=block_size,
        columns=columns,
        blob_columns=["video"],
        transform=transform,
    )
    assert {row["video"] for row in ds} == {video(i) for i in range(NUM_ROWS)}
    for schema in schemas:
        assert schema.names == expected
        assert schema.field("video").type == pa.large_binary()


@pytest.mark.parametrize("struct", ["info", "camera-front", "camera front"])
@pytest.mark.parametrize("windowed", [False, True])
def test_nested_blob(tmp_path, windowed, struct):
    info = pa.struct([pa.field("name", pa.string()), lancedb.blob("raw")])
    table = lancedb.connect(tmp_path).create_table(
        "nested", schema=pa.schema([pa.field("id", pa.int64()), pa.field(struct, info)])
    )
    table.add([{"id": i, struct: {"name": str(i), "raw": b"%d" % i}} for i in range(4)])
    plan = (
        permutation_builder(table).windows(offsets={struct: [-1, 0]}).execute()
        if windowed
        else None
    )
    ds = StreamingDataset(
        table, columns=["id"], blob_columns=[f"{struct}.raw"], permutation_table=plan
    )
    got = {row["id"]: row[f"{struct}.raw"] for row in ds}
    if windowed:
        assert got == {
            0: [b"0", b"0"],
            1: [b"0", b"1"],
            2: [b"1", b"2"],
            3: [b"2", b"3"],
        }
    else:
        assert got == {i: b"%d" % i for i in range(4)}


@pytest.mark.parametrize("block_size", [None, 2])
@pytest.mark.parametrize(
    "struct, field, quoted_path",
    [
        ("photo data", "image", "`photo data`.image"),
        ("camera-front", "raw", "`camera-front`.raw"),
        ("photo", "image.data", "photo.`image.data`"),
        ("photo", "image`data", "photo.`image``data`"),
    ],
)
def test_quoted_nested_blob(tmp_path, block_size, struct, field, quoted_path):
    table = lancedb.connect(tmp_path).create_table(
        "photos",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field(struct, pa.struct([lancedb.blob(field)])),
            ]
        ),
    )
    table.add([{"id": i, struct: {field: bytes([i])}} for i in range(4)])
    ds = StreamingDataset(
        table, block_size=block_size, columns=["id"], blob_columns=[quoted_path]
    )
    assert sorted(ds, key=lambda row: row["id"]) == [
        {"id": i, quoted_path: bytes([i])} for i in range(4)
    ]


@pytest.mark.parametrize("block_size", [None, 4])
@pytest.mark.parametrize("names", [["`image`", "image"], ["image", "`image`"]])
def test_each_blob_column_spelling_gets_bytes(table, block_size, names):
    ds = StreamingDataset(
        table, block_size=block_size, columns=["id", "image"], blob_columns=names
    )
    assert sorted(ds, key=lambda row: row["id"]) == [
        {"id": i, "image": image(i), "`image`": image(i)} for i in range(NUM_ROWS)
    ]


@pytest.mark.parametrize("block_size", [None, 4])
def test_unknown_quoted_blob_column_lists_available_paths(table, block_size):
    with pytest.raises(
        ValueError, match=r"'`missing`'.*table has \['image', 'video'\]"
    ):
        StreamingDataset(table, block_size=block_size, blob_columns=["`missing`"])


def test_bytes_loaded_counts_blob_bytes(table):
    ds = StreamingDataset(table, columns=["id"], blob_columns=["video"])
    list(ds)
    assert ds.bytes_loaded >= sum(len(video(i) or b"") for i in range(NUM_ROWS))


@pytest.mark.parametrize("block_size", [None, 4])
def test_blobs_come_from_the_pinned_snapshot(table, block_size):
    ds = StreamingDataset(
        table, block_size=block_size, columns=["id"], blob_columns=["image"]
    )
    table.delete("id < 12")
    table.optimize()
    assert {row["id"]: row["image"] for row in ds} == {
        i: image(i) for i in range(NUM_ROWS)
    }


def test_blobs_with_a_persisted_plan(table, tmp_path):
    plan = (
        permutation_builder(table)
        .split_random(fixed=2, seed=1)
        .persist(lancedb.connect(tmp_path / "plans"), "plan")
        .execute()
    )
    table.delete("id < 12")
    ds = StreamingDataset(table, permutation_table=plan, blob_columns=RANGE)
    assert {row["id"]: row["video"] for row in ds} == {
        i: clip(i) for i in range(NUM_ROWS)
    }


# ---------------------------------------------------------------------------
# Rows whose bytes can't be fetched
# ---------------------------------------------------------------------------

BAD_ROWS = [2, 13]


@pytest.fixture(params=["range past the end", "missing row"])
def bad_table(request, tmp_path, monkeypatch):
    if request.param == "range past the end":
        return make_table(tmp_path, bad_starts=BAD_ROWS)
    table = make_table(tmp_path)
    # The loader reads and fetches one snapshot, so a row can't go missing in
    # between. Ask for a row id that doesn't exist to get that error.
    hits = table.search().select(["id"]).with_row_id(True).to_arrow()
    bad_ids = {
        row["_rowid"]: row["_rowid"] + 1000
        for row in hits.to_pylist()
        if row["id"] in BAD_ROWS
    }
    original = lancedb.table.LanceTable.fetch_blob_ranges

    def with_missing_rows(self, column, requests):
        return original(
            self, column, [(bad_ids.get(r, r), o, n) for r, o, n in requests]
        )

    monkeypatch.setattr(
        lancedb.table.LanceTable, "fetch_blob_ranges", with_missing_rows
    )
    return table


def bad_dataset(table, **kwargs):
    kwargs.setdefault("columns", ["id", "start", "size"])
    return StreamingDataset(
        table,
        num_splits=1,
        shuffle=False,
        read_batch_size=4,
        blob_columns=RANGE,
        **kwargs,
    )


def good_rows(ds):
    return {row["id"]: row["video"] for row in ds}


EXPECTED_GOOD = {i: clip(i) for i in range(NUM_ROWS) if i not in BAD_ROWS}


def test_failed_fetch_raises_by_default(bad_table):
    ds = bad_dataset(bad_table)
    with pytest.raises(Exception, match="do not exist|range|exceed"):
        list(ds)


@pytest.mark.parametrize("block_size", [None, 4])
@pytest.mark.parametrize("mode", ["skip", "warn", lambda exc: True])
def test_failed_fetch_skips_only_the_bad_rows(bad_table, caplog, mode, block_size):
    seen = []

    def transform(batch):
        seen.extend(batch["id"].to_pylist())
        return batch.to_pylist()

    ds = bad_dataset(
        bad_table, on_transform_error=mode, transform=transform, block_size=block_size
    )
    with caplog.at_level(logging.WARNING, logger="lancedb.streaming"):
        assert good_rows(ds) == EXPECTED_GOOD
    assert ds.rows_skipped == len(BAD_ROWS)
    # The transform never sees a row without its bytes, or a good row twice.
    assert sorted(seen) == sorted(EXPECTED_GOOD)
    warnings = [r.message for r in caplog.records if "blob fetch" in r.message]
    assert len(warnings) == (len(BAD_ROWS) if mode == "warn" else 0)


def test_failed_fetch_callable_can_raise(bad_table):
    seen = []
    ds = bad_dataset(bad_table, on_transform_error=lambda exc: seen.append(exc))
    with pytest.raises(Exception) as raised:
        list(ds)
    assert raised.value in seen


def test_failed_fetch_uses_fill_value(bad_table):
    fill = {"id": -1, "video": b"fill"}
    ds = bad_dataset(bad_table, on_transform_error="fill", fill_value=fill)
    got = list(ds)
    assert [got[i] for i in BAD_ROWS] == [fill, fill]
    assert {r["id"]: r["video"] for r in got if r["id"] != -1} == EXPECTED_GOOD
    assert ds.rows_filled == len(BAD_ROWS)


def test_failed_fetch_repair_receives_null_bytes(bad_table):
    batches = []

    def repair(exc, row_batch):
        assert isinstance(exc, Exception)
        batches.append(row_batch)
        return {"id": row_batch["id"][0].as_py(), "video": b"repaired"}

    ds = bad_dataset(bad_table, on_transform_error="fill", repair=repair)
    assert good_rows(ds) == {**EXPECTED_GOOD, **dict.fromkeys(BAD_ROWS, b"repaired")}
    for batch in batches:
        assert batch.schema.field("video").type == pa.large_binary()
        assert batch["video"].to_pylist() == [None]


@pytest.mark.parametrize("block_size", [None, 4])
def test_sample_info_matches_the_fetched_rows(bad_table, block_size):
    def transform(batch, samples):
        return [
            {**row, "sample": (seed, position)}
            for row, seed, position in zip(
                batch.to_pylist(), samples.seeds, samples.positions
            )
        ]

    options = {
        "num_splits": 2,
        "shuffle_seed": 7,
        "epoch": 3,
        "read_batch_size": 4,
        "block_size": block_size,
        "columns": ["id", "start", "size"],
        "transform": transform,
        "pass_sample_info": True,
    }
    without_blobs = {
        row["id"]: row["sample"] for row in StreamingDataset(bad_table, **options)
    }
    assert sorted(p for _, p in without_blobs.values()) == list(range(NUM_ROWS))

    # Rows that share a batch with a failed fetch keep their own seed and position.
    rows = list(
        StreamingDataset(
            bad_table, blob_columns=RANGE, on_transform_error="skip", **options
        )
    )
    assert {row["id"]: row["video"] for row in rows} == EXPECTED_GOOD
    assert {row["id"]: row["sample"] for row in rows} == {
        i: without_blobs[i] for i in EXPECTED_GOOD
    }


def test_transform_errors_do_not_refetch(table, fetches):
    def transform(batch):
        if 2 in batch["id"].to_pylist():
            raise ValueError("bad image")
        return batch.to_pylist()

    ds = bad_dataset(table, transform=transform, on_transform_error="skip")
    assert len(list(ds)) == NUM_ROWS - 1
    assert len(fetches) == NUM_ROWS // 4


# ---------------------------------------------------------------------------
# Changed and missing source files
# ---------------------------------------------------------------------------

CHANGED = 's3://media/13.mp4 changed after it was recorded (column "video", row 13)'


def always_continue(exc):
    return True


def never_repair(exc, row_batch):
    raise AssertionError("repair was called")


ALL_MODES = [
    pytest.param({}, id="raise"),
    pytest.param({"on_transform_error": "skip"}, id="skip"),
    pytest.param({"on_transform_error": "warn"}, id="warn"),
    pytest.param({"on_transform_error": "fill", "fill_value": {"id": -1}}, id="fill"),
    pytest.param({"on_transform_error": "fill", "repair": never_repair}, id="repair"),
    pytest.param({"on_transform_error": always_continue}, id="callable"),
]


def raise_changed(batch):
    if 13 in batch["id"].to_pylist():
        raise BlobSourceChangedError(CHANGED)
    return batch.to_pylist()


def raise_missing(batch):
    if 13 in batch["id"].to_pylist():
        raise FileNotFoundError("13.mp4")
    return batch.to_pylist()


def in_workers(ds, loader):
    return loader(ds, batch_size=None, num_workers=2, multiprocessing_context="spawn")


def worker_error(ds, loader):
    return iteration_error(in_workers(ds, loader))


def iteration_error(iterable):
    """Return the type and message of the error that iterating in workers raises.

    Keeping the error itself keeps the loader alive, which delays its shutdown.
    """
    try:
        rows = list(iterable)
    except Exception as exc:
        return type(exc), str(exc)
    pytest.fail(f"expected an error, got {rows}")


def test_changed_error_keeps_its_type_and_message():
    error = pickle.loads(pickle.dumps(BlobSourceChangedError(CHANGED)))
    assert type(error) is BlobSourceChangedError
    assert isinstance(error, IOError)
    assert str(error) == CHANGED


@pytest.mark.parametrize("block_size", [None, 4])
@pytest.mark.parametrize("mode", ALL_MODES)
def test_changed_file_in_transform_always_stops(table, mode, block_size):
    ds = bad_dataset(table, transform=raise_changed, block_size=block_size, **mode)
    with pytest.raises(BlobSourceChangedError) as raised:
        list(ds)
    assert str(raised.value) == CHANGED
    assert ds.rows_skipped == ds.rows_filled == 0


def raise_two_errors(batch):
    """Row 12 fails in the ordinary way, and the file of row 13 changed."""
    if 12 in batch["id"].to_pylist():
        raise ValueError("bad image")
    return raise_changed(batch)


@pytest.mark.parametrize("mode", ALL_MODES[1:])
def test_changed_file_stops_with_shared_rows(table, mode):
    """The error counts even if another row of the same window failed first."""
    plan = permutation_builder(table).windows(4, stride=4).execute()
    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=["id"],
        transform=raise_two_errors,
        shared_rows=True,
        **mode,
    )
    with pytest.raises(BlobSourceChangedError, match="13.mp4"):
        list(ds)
    assert ds.rows_skipped == ds.rows_filled == 0


@pytest.mark.parametrize("mode", ALL_MODES)
def test_recreated_table_found_by_the_transform_always_stops(table, mode):
    """A transform can fetch bytes itself, for example with ``fetch_blobs``."""

    def transform(batch):
        if 13 in batch["id"].to_pylist():
            raise SnapshotVerificationError("recreated")
        return batch.to_pylist()

    ds = bad_dataset(table, transform=transform, **mode)
    with pytest.raises(SnapshotVerificationError, match="recreated"):
        list(ds)
    assert ds.rows_skipped == ds.rows_filled == 0


always_stops = pytest.mark.parametrize(
    "error", [BlobSourceChangedError, SnapshotVerificationError]
)


@always_stops
@pytest.mark.parametrize("mode", ALL_MODES)
def test_batch_fetch_stops_without_refetching(table, monkeypatch, mode, error):
    calls = []

    def fetch(self, column, requests):
        calls.append(len(requests))
        raise error(CHANGED)

    monkeypatch.setattr(lancedb.table.LanceTable, "fetch_blob_ranges", fetch)
    ds = bad_dataset(table, io_queue_depth=1, **mode)
    with pytest.raises(error, match="13.mp4"):
        list(ds)
    assert calls == [4]


@always_stops
def test_row_by_row_fetch_stops(table, monkeypatch, error):
    calls = []

    def fetch(self, column, requests):
        calls.append(len(requests))
        # The batch and its first row fail for another reason.
        if len(requests) > 1 or len(calls) == 2:
            raise ValueError("bad range")
        raise error(CHANGED)

    monkeypatch.setattr(lancedb.table.LanceTable, "fetch_blob_ranges", fetch)
    ds = bad_dataset(table, io_queue_depth=1, on_transform_error="skip")
    with pytest.raises(error):
        list(ds)
    assert calls == [4, 1, 1]


@always_stops
@pytest.mark.parametrize("shared_rows", [False, True])
@pytest.mark.parametrize("retry", [False, True], ids=["batch", "retry"])
def test_window_fetch_stops(table, monkeypatch, shared_rows, retry, error):
    calls = []

    def fetch(self, column, requests):
        calls.append(len(requests))
        if retry and len(requests) > 1:
            raise ValueError("bad range")
        raise error(CHANGED)

    monkeypatch.setattr(lancedb.table.LanceTable, "fetch_blob_ranges", fetch)
    plan = (
        permutation_builder(table)
        .windows(offsets={"video": [-1, 0]})
        .split_sequential(fixed=1)
        .execute()
    )
    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=["id", "start", "size", "pad.time.video"],
        blob_columns=RANGE,
        shared_rows=shared_rows,
        read_batch_size=3 if retry else 1,
        io_queue_depth=1,
        on_transform_error=always_continue,
    )
    with pytest.raises(error, match="13.mp4"):
        list(ds)
    assert calls == ([3, 1] if retry else [1])
    assert ds.rows_skipped == ds.rows_filled == 0


@always_stops
def test_row_by_row_fetch_stops_after_another_column_failed(table, monkeypatch, error):
    """Every row already failed in the first column when the second one stops."""

    def fetch(self, column, requests):
        if column == "image" and len(requests) == 1:
            raise error(CHANGED)
        raise ValueError("bad range")

    monkeypatch.setattr(lancedb.table.LanceTable, "fetch_blob_ranges", fetch)
    ds = StreamingDataset(
        table,
        num_splits=1,
        columns=["id", "start", "size"],
        blob_columns={"video": ("start", "size"), "image": ("start", "size")},
        on_transform_error="skip",
    )
    with pytest.raises(error):
        list(ds)


@pytest.mark.parametrize("mode", ALL_MODES)
def test_changed_file_stops_dataloader_workers(table, mode):
    ds = StreamingDataset(
        table, num_splits=2, columns=["id"], transform=raise_changed, **mode
    )
    error, message = worker_error(ds, StreamingDataLoader)
    assert error is BlobSourceChangedError
    assert CHANGED in message


MISSING = 3


def make_external_table(tmp_path, record_size=False):
    """Six rows that point at one file each. Returns the table and the files."""
    options = {"allow_external_blob_outside_bases": True}
    db = lancedb.connect(tmp_path / "db")
    table = db.create_table(
        "external",
        schema=pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("start", pa.int64()),
                pa.field("size", pa.int64()),
                pa.field("digest", pa.string()),
                lancedb.blob("video"),
            ]
        ),
    )
    paths = [tmp_path / f"{i}.mp4" for i in range(6)]
    for i, path in enumerate(paths):
        path.write_bytes(video(i))
    table.add(
        [
            {
                "id": i,
                "start": 1,
                "size": 10,
                "digest": hashlib.sha256(video(i)[1:11]).hexdigest(),
                "video": {
                    "uri": path.as_uri(),
                    "position": 0,
                    "size": len(video(i)),
                }
                if record_size
                else path.as_uri(),
            }
            for i, path in enumerate(paths)
        ],
        **options,
    )
    return db.open_table("external", **options), paths


@pytest.fixture
def external_table(tmp_path):
    """An external table where the file of row 3 was deleted."""
    table, paths = make_external_table(tmp_path)
    paths[MISSING].unlink()
    return table


SHORTENED = 3
UNDECODABLE = 1


@pytest.fixture(params=[False, True], ids=["unknown_size", "recorded_size"])
def shortened_table(tmp_path, request):
    """An external table where a shorter file replaced the file of row 3."""
    table, paths = make_external_table(tmp_path, record_size=request.param)
    paths[SHORTENED].write_bytes(b"short")
    return table


class ClipDecodeError(ValueError):
    pass


def skip_bad_clips(exc):
    return isinstance(exc, ClipDecodeError)


def decode_checked(batch):
    rows = batch.to_pylist()
    for row in rows:
        if hashlib.sha256(row["video"]).hexdigest() != row["digest"]:
            raise BlobSourceChangedError(f"{row['id']}.mp4 changed")
        if row["id"] == UNDECODABLE:
            raise ClipDecodeError(f"{row['id']}.mp4 does not decode")
    return [{"id": row["id"]} for row in rows]


def external_dataset(table, blob_columns=RANGE, num_splits=1, **kwargs):
    return StreamingDataset(
        table,
        num_splits=num_splits,
        shuffle=False,
        read_batch_size=3,
        columns=["id", "start", "size", "digest"],
        blob_columns=blob_columns,
        **kwargs,
    )


def shortened_read_error(table):
    """Return the error of reading the shortened file's range from the table."""
    hits = table.search().where(f"id = {SHORTENED}").with_row_id(True).to_list()
    with pytest.raises(Exception) as raised:
        table.fetch_blob_ranges("video", [(hits[0]["_rowid"], 1, 10)])
    return raised.value


def test_shortened_file_stops_with_a_decode_error_callable(shortened_table):
    expected = shortened_read_error(shortened_table)
    ds = external_dataset(
        shortened_table, transform=decode_checked, on_transform_error=skip_bad_clips
    )
    # The read fails, so the digest check never sees this row.
    with pytest.raises(type(expected)) as raised:
        list(ds)
    assert str(raised.value) == str(expected)


def test_shortened_file_stops_dataloader_workers(shortened_table):
    expected = shortened_read_error(shortened_table)
    ds = external_dataset(
        shortened_table,
        num_splits=2,
        transform=decode_checked,
        on_transform_error=skip_bad_clips,
    )
    error, message = worker_error(ds, torch.utils.data.DataLoader)
    assert error is type(expected)
    assert str(expected) in message


def test_changed_file_stops_padded_shared_windows(tmp_path, monkeypatch):
    table, paths = make_external_table(tmp_path)
    plan = (
        permutation_builder(table)
        .windows(offsets={"video": [-1, 0]})
        .split_sequential(fixed=1)
        .execute()
    )
    fetch_ranges = lancedb.table.LanceTable.fetch_blob_ranges

    def overwrite_then_fetch(self, column, requests):
        paths[0].write_bytes(bytes(len(video(0))))
        return fetch_ranges(self, column, requests)

    monkeypatch.setattr(
        lancedb.table.LanceTable, "fetch_blob_ranges", overwrite_then_fetch
    )
    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=["id", "start", "size", "digest", "pad.time.video"],
        blob_columns=RANGE,
        shared_rows=True,
        read_batch_size=1,
        io_queue_depth=1,
        transform=decode_checked,
        on_transform_error=skip_bad_clips,
    )
    with pytest.raises(BlobSourceChangedError, match="0.mp4 changed"):
        list(ds)
    assert ds.rows_skipped == ds.rows_filled == 0


@pytest.mark.parametrize("mode", ["skip", skip_bad_clips], ids=["skip", "callable"])
def test_file_changed_between_epochs_stops_persistent_workers(tmp_path, mode):
    table, paths = make_external_table(tmp_path)
    ds = external_dataset(
        table, num_splits=2, transform=decode_checked, on_transform_error=mode
    )
    loader = StreamingDataLoader(
        ds,
        batch_size=None,
        num_workers=2,
        persistent_workers=True,
        multiprocessing_context="spawn",
    )
    overwritten = 3
    assert overwritten in [int(row["id"]) for row in loader]

    paths[overwritten].write_bytes(bytes(len(video(overwritten))))
    # The first error stops the workers, so the second epoch starts new ones.
    for epoch in (1, 2):
        loader.set_epoch(epoch)
        iterator = iter(loader)
        error, message = iteration_error(iterator)
        iterator._shutdown_workers()
        assert error is BlobSourceChangedError
        assert "3.mp4 changed" in message


def test_decode_errors_are_skipped_in_dataloader_workers(tmp_path):
    table, _ = make_external_table(tmp_path)
    ds = external_dataset(
        table,
        num_splits=2,
        transform=decode_checked,
        on_transform_error=skip_bad_clips,
    )
    got = [int(row["id"]) for row in in_workers(ds, torch.utils.data.DataLoader)]
    assert len(got) == len(set(got))
    assert UNDECODABLE not in got
    # The splits are rows 0-2 and 3-5. A skipped row can end the epoch one cycle
    # early, so only the first two good rows of each split are certain.
    assert {0, 2, 3, 4} <= set(got)


def test_decode_errors_are_skipped_with_a_decode_error_callable(tmp_path):
    table, _ = make_external_table(tmp_path)
    ds = external_dataset(
        table, transform=decode_checked, on_transform_error=skip_bad_clips
    )
    assert [row["id"] for row in ds] == [i for i in range(6) if i != UNDECODABLE]
    assert ds.rows_skipped == 1


def test_skip_drops_the_rows_of_a_shortened_file(shortened_table):
    ds = external_dataset(
        shortened_table, transform=decode_checked, on_transform_error="skip"
    )
    dropped = (UNDECODABLE, SHORTENED)
    assert [row["id"] for row in ds] == [i for i in range(6) if i not in dropped]
    assert ds.rows_skipped == len(dropped)


def test_state_from_before_stop_on_missing_file_still_loads(table):
    state = StreamingDataset(table, num_splits=1, columns=["id"]).__getstate__()
    del state["_stop_on_missing_file"]
    restored = StreamingDataset.__new__(StreamingDataset)
    restored.__setstate__(state)
    assert not restored._always_stops(FileNotFoundError())


@pytest.mark.parametrize("blob_columns", [["video"], RANGE])
def test_missing_file_follows_the_mode_by_default(external_table, blob_columns):
    def ids(**mode):
        ds = external_dataset(external_table, blob_columns, **mode)
        return sorted(row["id"] for row in ds), ds

    others = [i for i in range(6) if i != MISSING]
    for mode in ("skip", "warn"):
        got, ds = ids(on_transform_error=mode)
        assert got == others
        assert ds.rows_skipped == 1
    got, ds = ids(on_transform_error="fill", fill_value={"id": -1})
    assert got == [-1, *others]
    assert ds.rows_filled == 1

    seen = []
    got, _ = ids(on_transform_error=lambda exc: seen.append(exc) or True)
    assert got == others
    # Handlers written for the untyped error still see a RuntimeError.
    assert [type(exc) for exc in seen] == [BlobSourceNotFoundError]
    assert isinstance(seen[0], RuntimeError) and not isinstance(seen[0], OSError)
    assert "3.mp4" in str(seen[0])

    with pytest.raises(RuntimeError, match="3.mp4"):
        ids()


@pytest.mark.parametrize("blob_columns", [["video"], RANGE])
@pytest.mark.parametrize("mode", ALL_MODES)
def test_stop_on_missing_file(external_table, mode, blob_columns):
    ds = external_dataset(
        external_table, blob_columns, stop_on_missing_file=True, **mode
    )
    with pytest.raises(BlobSourceNotFoundError, match="3.mp4"):
        list(ds)


@pytest.mark.parametrize("stop", [False, True])
def test_missing_file_in_dataloader_workers(external_table, stop):
    ds = external_dataset(
        external_table,
        num_splits=2,
        on_transform_error="skip",
        stop_on_missing_file=stop,
    )
    if stop:
        error, message = worker_error(ds, torch.utils.data.DataLoader)
        assert error is BlobSourceNotFoundError
        assert "3.mp4" in message
    else:
        got = {int(row["id"]) for row in in_workers(ds, torch.utils.data.DataLoader)}
        assert got and MISSING not in got


@pytest.mark.parametrize("mode", ALL_MODES)
def test_stop_on_missing_file_in_transform(table, mode):
    ds = bad_dataset(table, transform=raise_missing, stop_on_missing_file=True, **mode)
    with pytest.raises(FileNotFoundError):
        list(ds)


def test_missing_file_in_transform_is_skipped_by_default(table):
    ds = bad_dataset(table, transform=raise_missing, on_transform_error="skip")
    assert len(list(ds)) == NUM_ROWS - 1


def test_stop_on_missing_file_keeps_the_mode_for_other_errors(bad_table):
    ds = bad_dataset(bad_table, on_transform_error="skip", stop_on_missing_file=True)
    assert good_rows(ds) == EXPECTED_GOOD
    assert ds.rows_skipped == len(BAD_ROWS)


def test_blob_files_report_a_missing_file(external_table):
    hits = external_table.search().select(["id"]).with_row_id(True).to_arrow()
    with pytest.raises(BlobSourceNotFoundError, match="3.mp4"):
        external_table.fetch_blob_files("video", hits)
    with pytest.raises(BlobSourceNotFoundError, match="3.mp4"):
        external_table.take_blob_files("video", [MISSING])


def test_open_blob_file_reports_a_missing_file(tmp_path):
    path = tmp_path / "clip.mp4"
    path.write_bytes(video(0))
    options = {"allow_external_blob_outside_bases": True}
    db = lancedb.connect(tmp_path / "db")
    table = db.create_table("clips", schema=pa.schema([lancedb.blob("video")]))
    # With a known size, the file is not opened until the first read.
    table.add([{"video": {"uri": path.as_uri(), "position": 0, "size": 10}}], **options)
    file = db.open_table("clips", **options).take_blob_files("video", [0])[0]
    path.unlink()
    with pytest.raises(BlobSourceNotFoundError, match="clip.mp4"):
        file.read()


# ---------------------------------------------------------------------------
# Checkpoints
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("steps", [0, 1, 7, 12, NUM_ROWS])
@pytest.mark.parametrize("block_size", [None, 4])
def test_resume_continues_with_the_right_bytes(table, block_size, steps):
    kwargs = dict(
        num_splits=2,
        shuffle_seed=3,
        block_size=block_size,
        read_batch_size=4,
        columns=["id", "start", "size"],
    )
    blobs = {"image": None, **RANGE}
    ds = StreamingDataset(table, blob_columns=blobs, **kwargs)
    iterator = iter(ds)
    consumed = [next(iterator) for _ in range(steps)]
    checkpoint = json.loads(json.dumps(ds.state_dict()))
    rest = list(iterator)
    assert sorted(row["id"] for row in consumed + rest) == list(range(NUM_ROWS))

    resumed = StreamingDataset(table, blob_columns=blobs, **kwargs)
    resumed.load_state_dict(checkpoint)
    assert list(resumed) == rest
    for row in rest:
        assert row["image"] == image(row["id"])
        assert row["video"] == clip(row["id"])

    # The stage changes neither the sample order nor the checkpoint.
    plain = StreamingDataset(table, **kwargs)
    iterator = iter(plain)
    plain_ids = [next(iterator)["id"] for _ in range(steps)]
    assert plain_ids == [row["id"] for row in consumed]
    assert json.loads(json.dumps(plain.state_dict())) == checkpoint


@pytest.mark.parametrize("block_size", [None, 4])
def test_resume_after_skipped_fetches(bad_table, block_size):
    kwargs = dict(on_transform_error="skip", block_size=block_size)
    ds = bad_dataset(bad_table, **kwargs)
    iterator = iter(ds)
    consumed = [next(iterator)["id"] for _ in range(5)]
    assert consumed == [0, 1, 3, 4, 5]
    checkpoint = ds.state_dict()
    assert checkpoint["samples_consumed_per_split"] == [5]
    assert checkpoint["positions_consumed_per_split"] == [6]
    rest = list(iterator)

    resumed = bad_dataset(bad_table, **kwargs)
    resumed.load_state_dict(checkpoint)
    assert list(resumed) == rest


def test_resume_on_another_topology(table):
    def dataset(rank, world_size):
        return StreamingDataset(
            table,
            num_splits=4,
            rank=rank,
            world_size=world_size,
            read_batch_size=2,
            columns=["id"],
            blob_columns=["image"],
        )

    ds = dataset(0, 1)
    iterator = iter(ds)
    consumed = [next(iterator) for _ in range(8)]
    checkpoint = ds.state_dict()
    rest = []
    for rank in range(2):
        resumed = dataset(rank, 2)
        resumed.load_state_dict(checkpoint)
        rest.extend(resumed)
    assert {row["id"]: row["image"] for row in consumed + rest} == {
        i: image(i) for i in range(NUM_ROWS)
    }
    assert len(consumed + rest) == NUM_ROWS


@pytest.mark.parametrize("storage", ["disk", "memory"])
@pytest.mark.parametrize("block_size", [None, 4])
def test_resume_in_dataloader_workers(tmp_path, storage, block_size):
    table = make_table(tmp_path if storage == "disk" else "memory://")

    def loader():
        ds = StreamingDataset(
            table,
            num_splits=2,
            block_size=block_size,
            read_batch_size=4,
            columns=["id"],
            blob_columns=["video"],
            filter=f"id != {NULL_VIDEO} AND id != 0",
        )
        return ds, StreamingDataLoader(
            ds, batch_size=2, num_workers=2, multiprocessing_context="spawn"
        )

    def samples(batches):
        return [
            pair
            for batch in batches
            for pair in zip(batch["id"].tolist(), batch["video"])
        ]

    ds, batches = loader()
    iterator = iter(batches)
    consumed = samples([next(iterator), next(iterator)])
    checkpoint = ds.state_dict()
    rest = samples(iterator)
    assert dict(consumed + rest) == {
        i: video(i) for i in range(1, NUM_ROWS) if i != NULL_VIDEO
    }

    resumed, batches = loader()
    resumed.load_state_dict(checkpoint)
    assert samples(batches) == rest


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kwargs, error, message",
    [
        ({"blob_columns": "image"}, TypeError, "must be a list of column names"),
        ({"blob_columns": []}, ValueError, "at least one column"),
        ({"blob_columns": [1]}, TypeError, "must be strings"),
        ({"blob_columns": {"video": "start"}}, ValueError, "offset_column"),
        ({"blob_columns": {"video": ("start",)}}, ValueError, "offset_column"),
        ({"blob_columns": ["id"]}, ValueError, "not a blob column"),
        ({"blob_columns": ["nope"]}, ValueError, "not a blob column"),
        (
            {"blob_columns": RANGE, "columns": ["id", "start"]},
            ValueError,
            "'size', which is not among the columns",
        ),
        (
            {"blob_columns": {"video": ("image", "size")}},
            ValueError,
            "integer offset and length columns; 'image'",
        ),
        (
            {
                "blob_columns": {"video": ("start", "n")},
                "columns": {"start": "start", "n": "cast(size as double)"},
            },
            ValueError,
            "integer offset and length columns; 'n'",
        ),
        (
            {"blob_columns": ["image"], "columns": {"image": "id"}},
            ValueError,
            "rename the output",
        ),
        (
            {
                "blob_columns": ["image"],
                "columns": ["id"],
                "pack_sequences": 4,
                "eos_id": 0,
                "pad_id": 1,
                "blocks_per_epoch": 1,
            },
            ValueError,
            "cannot be combined with pack_sequences",
        ),
    ],
)
def test_invalid_blob_columns(table, kwargs, error, message):
    with pytest.raises(error, match=message):
        StreamingDataset(table, **kwargs)


@pytest.mark.parametrize("blob_columns", [["image"], RANGE])
@pytest.mark.parametrize("block_size", [None, 4])
def test_computed_rowid_is_rejected(table, block_size, blob_columns):
    columns = {
        "id": "id",
        "start": "start",
        "size": "size",
        "_rowid": f"cast({NUM_ROWS - 1} - id as bigint)",
    }
    with pytest.raises(ValueError, match="needs the real row id"):
        StreamingDataset(
            table, block_size=block_size, columns=columns, blob_columns=blob_columns
        )
    # The real row id can still be selected.
    columns["_rowid"] = "_rowid"
    ds = StreamingDataset(
        table, block_size=block_size, columns=columns, blob_columns=["image"]
    )
    assert {row["id"]: row["image"] for row in ds} == {
        i: image(i) for i in range(NUM_ROWS)
    }


def test_plans_without_a_base_version_are_rejected(table, tmp_path):
    row_ids = table.search().with_row_id(True).select(["id"]).to_arrow()["_rowid"]
    plan = lancedb.connect(tmp_path / "plans").create_table(
        "plan",
        pa.table(
            {"row_id": row_ids, "split_id": pa.array([0] * NUM_ROWS, pa.uint64())}
        ),
    )
    # The same plan is still accepted without blob_columns.
    ds = StreamingDataset(table, permutation_table=plan, columns=["id"])
    assert sorted(row["id"] for row in ds) == list(range(NUM_ROWS))
    with pytest.raises(ValueError, match="records its base_version.*Rebuild the plan"):
        StreamingDataset(table, permutation_table=plan, blob_columns=["image"])


@pytest.mark.parametrize("shared_rows", [False, True])
def test_overlapping_windows_fetch_each_row_once_per_batch(table, fetches, shared_rows):
    plan = (
        permutation_builder(table)
        .windows(4, stride=2)
        .split_sequential(fixed=1)
        .execute()
    )
    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=["id", "start", "size"],
        blob_columns={"image": None, **RANGE},
        shared_rows=shared_rows,
        read_batch_size=5,
    )
    starts = range(0, NUM_ROWS - 3, 2)
    assert [(row["id"], row["image"], row["video"]) for row in ds] == [
        ([*ids], [image(i) for i in ids], [clip(i) for i in ids])
        for start in starts
        for ids in [range(start, start + 4)]
    ]
    assert sorted(fetches) == sorted(
        [
            ("fetch_blobs", "image", 12),
            ("fetch_blob_ranges", "video", 10),
            ("fetch_blobs", "image", 12),
            ("fetch_blob_ranges", "video", 12),
            ("fetch_blobs", "image", 4),
            ("fetch_blob_ranges", "video", 4),
        ]
    )


@pytest.mark.parametrize("shared_rows", [False, True])
def test_window_blob_default_read_ahead_and_resume(tmp_path, monkeypatch, shared_rows):
    def submit_immediately(executor, fn, *args, **kwargs):
        future = Future()
        future.set_result(fn(*args, **kwargs))
        return future

    monkeypatch.setattr(streaming.ThreadPoolExecutor, "submit", submit_immediately)
    payloads = [bytes([i]) * (64 * 1024) for i in range(48)]
    schema = pa.schema([lancedb.blob("image")])
    table = lancedb.connect(tmp_path).create_table(
        "frames", [{"image": payload} for payload in payloads], schema=schema
    )
    plan = (
        permutation_builder(table)
        .windows(4, stride=1)
        .split_sequential(fixed=1)
        .execute()
    )
    read_batch_size = 2
    io_queue_depth = 2
    options = dict(
        permutation_table=plan,
        blob_columns=["image"],
        shared_rows=shared_rows,
        read_batch_size=read_batch_size,
        io_queue_depth=io_queue_depth,
        transform_parallelism=1,
    )
    expected = [payloads[i : i + 4] for i in range(len(payloads) - 3)]
    checkpoint_after = 17
    max_ahead = (io_queue_depth + 4) * read_batch_size

    unlimited = StreamingDataset(table, transform_queue_depth=None, **options)
    with closing(iter(unlimited)) as windows:
        prefix = [next(windows)["image"] for _ in range(checkpoint_after)]
        assert len(expected) - unlimited.unscanned_rows - checkpoint_after > max_ahead
        checkpoint = json.loads(json.dumps(unlimited.state_dict()))

    bounded = StreamingDataset(table, **options)
    consumed = 0
    for consumed, window in enumerate(bounded, start=1):
        assert window["image"] == expected[consumed - 1]
        assert len(expected) - bounded.unscanned_rows - consumed <= max_ahead
        if consumed == checkpoint_after:
            assert json.loads(json.dumps(bounded.state_dict())) == checkpoint
    assert consumed == len(expected)

    resumed = StreamingDataset(table, **options)
    resumed.load_state_dict(checkpoint)
    assert prefix + [window["image"] for window in resumed] == expected


@pytest.mark.parametrize("shared_rows", [False, True])
@pytest.mark.parametrize(
    "columns",
    [
        None,
        {"id": "id", "mask": "pad.time.image", "start": "start + 0", "size": "size"},
    ],
)
def test_window_columns_use_their_spans_and_repeat_boundary_rows(
    table, fetches, shared_rows, columns
):
    table.add_columns({"episode": "CAST(id / 12 AS BIGINT)"})
    plan = (
        permutation_builder(table)
        .windows(offsets={"image": [-1, -1], "video": [2]}, stride=5, key="episode")
        .split_sequential(fixed=1)
        .execute()
    )
    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=columns,
        blob_columns={"image": None, **RANGE},
        shared_rows=shared_rows,
        read_batch_size=1,
    )
    mask = "pad.time.image" if columns is None else "mask"
    assert [(row["id"], row["image"], row[mask], row["video"]) for row in ds] == [
        (
            i,
            [image(before)] * 2,
            [i == before] * 2,
            [clip(after)],
        )
        for i, before, after in [
            (0, 0, 2),
            (5, 4, 7),
            (10, 9, 11),
            (12, 12, 14),
            (17, 16, 19),
            (22, 21, 23),
        ]
    ]
    assert sorted(fetches) == sorted(
        [("fetch_blobs", "image", 1)] * 6 + [("fetch_blob_ranges", "video", 1)] * 6
    )


def test_shared_window_blob_transform_receives_no_implicit_anchor(table):
    plan = (
        permutation_builder(table)
        .filter("id >= 12")
        .windows(offsets={"image": [1]}, at_ends="drop")
        .split_sequential(fixed=1)
        .execute()
    )

    def decode(batch):
        return [{"image": value.decode()} for value in batch["image"].to_pylist()]

    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=["image"],
        blob_columns=["image"],
        shared_rows=True,
        read_batch_size=1,
        transform=decode,
    )
    assert list(ds) == [{"image": [image(i).decode()]} for i in range(13, NUM_ROWS)]


@pytest.mark.parametrize("output", ["image", "pixels"])
@pytest.mark.parametrize("read_batch_size", [1, 12])
def test_shared_padded_windows_stack_like_full_ones(
    table, fetches, output, read_batch_size
):
    plan = (
        permutation_builder(table)
        .filter("id >= 12")
        .windows(offsets={"image": [-4, 0]})
        .split_sequential(fixed=1)
        .execute()
    )

    def decode(batch):
        return [
            {output: torch.tensor([int(value.removeprefix(b"image-"))])}
            for value in batch["image"].to_pylist()
        ]

    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=["image", "pad.time.image"],
        blob_columns=["image"],
        shared_rows=True,
        read_batch_size=read_batch_size,
        transform=decode,
    )
    (batch,) = torch.utils.data.DataLoader(ds, batch_size=12)
    assert batch[output].tolist() == [
        [[max(i - 4, 12)], [i]] for i in range(12, NUM_ROWS)
    ]
    assert batch["pad.time.image"].tolist() == [
        [i < 16, False] for i in range(12, NUM_ROWS)
    ]
    # The first window's two positions are both row 12.
    expected = [12] if read_batch_size == 12 else [1] + [2] * 11
    assert sorted(count for _, _, count in fetches) == expected


@pytest.mark.parametrize("shared_rows", [False, True])
@pytest.mark.parametrize("mode", ["raise", "skip", "warn", "fill", "callable"])
def test_window_fetch_errors_only_affect_windows_using_bad_bytes(
    bad_table, shared_rows, mode, caplog
):
    plan = (
        permutation_builder(bad_table)
        .windows(offsets={"video": [-1, 0]})
        .split_sequential(fixed=1)
        .execute()
    )
    bad = set(BAD_ROWS) | {i + 1 for i in BAD_ROWS}
    seen = []

    def handler(exc):
        seen.append(exc)
        return True

    def repair(exc, window):
        row = window.to_pylist()[0]
        assert row["id"] in bad
        assert row["video"] == [
            None if i in BAD_ROWS else clip(i) for i in (row["id"] - 1, row["id"])
        ]
        assert row["image"] == image(row["id"])
        return {"id": row["id"], "video": "repaired"}

    ds = StreamingDataset(
        bad_table,
        permutation_table=plan,
        blob_columns={"image": None, **RANGE},
        shared_rows=shared_rows,
        read_batch_size=4,
        on_transform_error=handler if mode == "callable" else mode,
        repair=repair if mode == "fill" else None,
    )
    if mode == "raise":
        with pytest.raises(Exception, match="do not exist|range|exceed"):
            list(ds)
        return
    got = {row["id"]: row["video"] for row in ds}
    expected = {
        i: [clip(max(i - 1, 0)), clip(i)] for i in range(NUM_ROWS) if i not in bad
    }
    if mode == "fill":
        expected.update(dict.fromkeys(bad, "repaired"))
        assert ds.rows_filled == len(bad)
    else:
        assert ds.rows_skipped == len(bad)
    assert got == expected
    if mode == "callable":
        assert len(seen) == len(bad)
    if mode == "warn":
        assert "blob fetch or transform failed" in caplog.text


def test_window_blob_checkpoint_with_persistent_workers(table):
    plan = (
        permutation_builder(table)
        .windows(3, stride=1)
        .split_sequential(fixed=2)
        .execute()
    )

    ds = StreamingDataset(
        table,
        permutation_table=plan,
        columns=["id"],
        blob_columns=["image"],
        read_batch_size=4,
    )
    loader = StreamingDataLoader(
        ds,
        batch_size=2,
        num_workers=2,
        persistent_workers=True,
        multiprocessing_context="spawn",
        collate_fn=list,
    )
    iterator = iter(loader)
    first = [next(iterator), next(iterator)]
    checkpoint = json.loads(json.dumps(ds.state_dict()))
    tail = list(iterator)
    pids = [worker.pid for worker in loader._iterator._workers]
    loader.set_epoch(1)
    assert list(loader) == [*first, *tail]
    assert [worker.pid for worker in loader._iterator._workers] == pids

    loader.set_epoch(0)
    ds.load_state_dict(checkpoint)
    assert list(loader) == tail
    assert all(
        row["image"] == [image(i) for i in row["id"]] for batch in tail for row in batch
    )


# ---------------------------------------------------------------------------
# Remote tables
# ---------------------------------------------------------------------------


class BlobServer(TableServer):
    """Serves the table's rows and blobs, and records the blob requests."""

    def __init__(self, table, structs=()):
        super().__init__(table)
        self.structs = structs
        self.blob_requests = []
        # If set, blobs come from this table, as if the server's table was dropped
        # and created again after the rows were read.
        self.replacement = None
        self.reports_blob_snapshot = True

    def _blobs_at(self, version):
        table = self.table if self.replacement is None else self.replacement
        table = table._pin_current_snapshot()
        if version is not None:
            table.checkout(version)
        return table

    def _describe(self, request):
        table = self._at(self._read_body(request).get("version"))
        blob = {
            "type": {
                "type": "struct",
                "fields": [
                    {
                        "name": "data",
                        "type": {"type": "large_binary"},
                        "nullable": True,
                    },
                    {"name": "uri", "type": {"type": "string"}, "nullable": True},
                ],
            },
            "metadata": {
                "ARROW:extension:name": "lance.blob.v2",
                "ARROW:extension:metadata": "",
            },
        }

        def describe(field):
            if field.type == pa.int64():
                kind = {"type": {"type": "int64"}}
            elif field.name in self.structs:
                children = [describe(child) for child in field.type]
                kind = {"type": {"type": "struct", "fields": children}}
            else:
                kind = blob
            return {"name": field.name, "nullable": True, **kind}

        fields = [describe(field) for field in table.schema]
        body = json.dumps({"version": table.version, "schema": {"fields": fields}})
        request.send_response(200)
        request.send_header("Content-Type", "application/json")
        request.send_header("phalanx-version", "1.13.0-beta.0")
        request.send_header("x-lancedb-blob-ranges", "1")
        request.end_headers()
        request.wfile.write(body.encode())

    def __call__(self, request):
        route = request.path.removeprefix(f"/v1/table/{self.name}/").strip("/")
        if route == "describe":
            return self._describe(request)
        if route not in ("fetch_blobs", "fetch_blob_ranges"):
            return super().__call__(request)
        body = self._read_body(request)
        self.blob_requests.append((route, body))
        table = self._blobs_at(body.get("version"))
        column = body["column"]
        try:
            if route == "fetch_blobs":
                name, values = column, table.fetch_blobs(column, body["row_ids"])
            else:
                ranges = [
                    (r["row_id"], r["offset"], r["length"]) for r in body["ranges"]
                ]
                name, values = "value", table.fetch_blob_ranges(column, ranges)
        except Exception as error:
            request.send_response(400)
            request.end_headers()
            request.wfile.write(str(error).encode())
            return
        result = pa.table({name: values})
        request.send_response(200)
        request.send_header("Content-Type", "application/vnd.apache.arrow.stream")
        request.send_header("x-lancedb-version", str(table.version))
        if self.reports_blob_snapshot:
            for header in self._snapshot_headers(table).items():
                request.send_header(*header)
        request.end_headers()
        with pa.ipc.new_stream(request.wfile, result.schema) as writer:
            writer.write_table(result)


@contextmanager
def remote(table, structs=()):
    server = BlobServer(table, structs)
    with mock_remote_table(server) as remote_table:
        yield server, remote_table


@pytest.mark.parametrize("block_size", [None, 4])
def test_remote_table_fetches_each_batch_from_the_pinned_version(table, block_size):
    version = table.version
    with remote(table) as (server, remote_table):
        ds = StreamingDataset(
            remote_table,
            num_splits=2,
            block_size=block_size,
            read_batch_size=4,
            blob_columns={"image": None, **RANGE},
        )
        table.delete("id < 12")
        got = {row["id"]: (row["image"], row["video"]) for row in ds}
    assert got == {i: (image(i), clip(i)) for i in range(NUM_ROWS)}
    routes = [route for route, _ in server.blob_requests]
    assert routes.count("fetch_blobs") == NUM_ROWS // 4
    assert routes.count("fetch_blob_ranges") == NUM_ROWS // 4
    assert {body["version"] for _, body in server.blob_requests} == {version}
    # Neither descriptors nor whole tables are read on the way.
    for body in server.query_bodies:
        assert not {"image", "video"} & set(body.get("columns") or [])


@pytest.mark.parametrize("block_size", [None, 2])
@pytest.mark.parametrize("byte_range", [None, ("start", "size")])
@pytest.mark.parametrize("path", ["camera-front.raw", "`camera-front`.raw"])
def test_remote_table_nested_blob(tmp_path, block_size, byte_range, path):
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("start", pa.int64()),
            pa.field("size", pa.int64()),
            pa.field("camera-front", pa.struct([lancedb.blob("raw")])),
        ]
    )
    table = lancedb.connect(tmp_path).create_table("nested", schema=schema)
    table.add(
        [
            {"id": i, "start": 1, "size": 2, "camera-front": {"raw": b"abc%d" % i}}
            for i in range(4)
        ]
    )
    with remote(table, structs=["camera-front"]) as (server, remote_table):
        ds = StreamingDataset(
            remote_table,
            block_size=block_size,
            columns=["id", "start", "size"],
            blob_columns={path: byte_range},
        )
        got = {row["id"]: row[path] for row in ds}
    assert got == {i: b"bc" if byte_range else b"abc%d" % i for i in range(4)}
    route = "fetch_blob_ranges" if byte_range else "fetch_blobs"
    assert {(r, body["column"]) for r, body in server.blob_requests} == {(route, path)}


@pytest.mark.parametrize("mode", ["raise", "skip"])
def test_remote_table_failed_range(tmp_path, mode):
    table = make_table(tmp_path, bad_starts=BAD_ROWS)
    with remote(table) as (_, remote_table):
        ds = bad_dataset(remote_table, on_transform_error=mode)
        if mode == "raise":
            with pytest.raises(Exception, match="range|exceed"):
                list(ds)
        else:
            assert good_rows(ds) == EXPECTED_GOOD
            assert ds.rows_skipped == len(BAD_ROWS)


@pytest.mark.parametrize("blob_columns", [["image"], RANGE])
@pytest.mark.parametrize("block_size", [None, 4])
@pytest.mark.parametrize("mode", ["raise", "skip", "warn"])
def test_blobs_of_a_recreated_table_fail_in_every_mode(
    tmp_path, blob_columns, block_size, mode
):
    table, replacement = (make_table(tmp_path / name) for name in ("old", "new"))
    assert replacement.version == table.version
    with remote(table) as (server, remote_table):
        ds = StreamingDataset(
            remote_table,
            num_splits=1,
            block_size=block_size,
            read_batch_size=4,
            blob_columns=blob_columns,
            on_transform_error=mode,
        )
        server.replacement = replacement
        with pytest.raises(SnapshotVerificationError):
            next(iter(ds))
        assert ds.rows_skipped == 0


@pytest.mark.parametrize("blob_columns", [["image"], RANGE])
@pytest.mark.parametrize("windows", [{"length": 2}, {"offsets": {"video": [-1, 0]}}])
@pytest.mark.parametrize("shared_rows", [False, True])
@pytest.mark.parametrize("mode", ALL_MODES)
def test_window_blobs_of_a_recreated_table_fail_in_every_mode(
    tmp_path, blob_columns, windows, shared_rows, mode
):
    """The table is replaced while its windows are being read."""
    table, replacement = (make_table(tmp_path / name) for name in ("old", "new"))
    assert replacement.version == table.version
    with remote(table) as (server, remote_table):
        plan = (
            permutation_builder(remote_table)
            .windows(**windows)
            .split_sequential(fixed=1)
            .execute()
        )
        ds = StreamingDataset(
            remote_table,
            permutation_table=plan,
            shared_rows=shared_rows,
            read_batch_size=2,
            io_queue_depth=1,
            blob_columns=blob_columns,
            **mode,
        )
        rows = iter(ds)
        next(rows)
        server.replacement = replacement
        with pytest.raises(SnapshotVerificationError):
            list(rows)
        assert ds.rows_skipped == ds.rows_filled == 0


@pytest.mark.parametrize("block_size", [None, 4])
def test_blobs_from_an_unidentified_snapshot(table, block_size):
    with remote(table) as (server, remote_table):
        default, strict = (
            StreamingDataset(
                remote_table,
                num_splits=1,
                block_size=block_size,
                read_batch_size=4,
                blob_columns=["image"],
                on_transform_error="skip",
                strict_snapshot=strict,
            )
            for strict in (False, True)
        )
        server.reports_blob_snapshot = False
        got = {row["id"]: row["image"] for row in default}
        assert got == {i: image(i) for i in range(NUM_ROWS)}
        with pytest.raises(SnapshotVerificationError):
            next(iter(strict))


@pytest.mark.parametrize("shared_rows", [False, True])
def test_window_blobs_from_an_unidentified_snapshot(table, shared_rows):
    with remote(table) as (server, remote_table):
        plan = permutation_builder(remote_table).windows(2).execute()
        default, strict = (
            StreamingDataset(
                remote_table,
                permutation_table=plan,
                num_splits=1,
                shared_rows=shared_rows,
                blob_columns=["image"],
                on_transform_error="skip",
                strict_snapshot=strict,
            )
            for strict in (False, True)
        )
        server.reports_blob_snapshot = False
        assert [i for row in default for i in row["image"]] == [
            image(i) for i in range(NUM_ROWS)
        ]
        with pytest.raises(SnapshotVerificationError):
            next(iter(strict))


def test_remote_table_rejects_stop_on_missing_file_with_blob_columns(table):
    with remote(table) as (_, remote_table):
        with pytest.raises(NotImplementedError, match="stop_on_missing_file"):
            bad_dataset(remote_table, stop_on_missing_file=True)
        # A transform can still report a missing file itself.
        ds = StreamingDataset(
            remote_table,
            columns=["id"],
            transform=raise_missing,
            on_transform_error="skip",
            stop_on_missing_file=True,
        )
        with pytest.raises(FileNotFoundError):
            list(ds)


def test_remote_table_resume(table):
    with remote(table) as (_, remote_table):

        def dataset():
            return StreamingDataset(
                remote_table, num_splits=2, read_batch_size=4, blob_columns=RANGE
            )

        ds = dataset()
        iterator = iter(ds)
        consumed = [next(iterator) for _ in range(6)]
        checkpoint = ds.state_dict()
        rest = list(iterator)
        resumed = dataset()
        resumed.load_state_dict(checkpoint)
        assert list(resumed) == rest
    assert {row["id"]: row["video"] for row in consumed + rest} == {
        i: clip(i) for i in range(NUM_ROWS)
    }


def test_remote_window_blobs_use_pinned_version_and_correct_row_ids(table):
    plan = (
        permutation_builder(table)
        .windows(offsets={"video": [0, 1]})
        .split_sequential(fixed=1)
        .execute()
    )
    version = table.version
    with remote(table) as (server, remote_table):
        ds = StreamingDataset(
            remote_table,
            permutation_table=plan,
            blob_columns={"image": None, **RANGE},
            read_batch_size=NUM_ROWS,
        )
        table.delete("id < 12")
        assert [(row["image"], row["video"]) for row in ds] == [
            (image(i), [clip(i), clip(min(i + 1, NUM_ROWS - 1))])
            for i in range(NUM_ROWS)
        ]
    assert len(server.blob_requests) == 2
    for route, body in server.blob_requests:
        assert body["version"] == version
        ids = (
            body["row_ids"]
            if route == "fetch_blobs"
            else [request["row_id"] for request in body["ranges"]]
        )
        expected = NUM_ROWS if route == "fetch_blobs" else NUM_ROWS - 2
        assert len(ids) == len(set(ids)) == expected
