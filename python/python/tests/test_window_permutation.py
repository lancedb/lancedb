# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Permutations whose samples are windows of rows, on embedded and remote tables."""

import contextlib
import pickle
import subprocess
import sys
import textwrap

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.permutation import (
    Permutation,
    Permutations,
    WindowBatch,
    permutation_builder,
)

from utils import TableServer, is_row_offset_take, mock_remote_table, parse_in_list

# Episode id -> number of frames. Fragments do not line up with episodes.
EPISODES = {10: 9, 11: 3, 12: 12, 13: 6, 14: 10}


def _frames() -> pa.Table:
    episodes = [e for e, length in EPISODES.items() for _ in range(length)]
    steps = [t for length in EPISODES.values() for t in range(length)]
    return pa.table({"episode": episodes, "t": steps, "id": range(len(steps))})


@pytest.fixture(params=["embedded", "remote"])
def frames(request, tmp_path):
    """The same frames as an embedded table and behind a server."""
    data = _frames()
    table = lancedb.connect(tmp_path).create_table("frames", data.slice(0, 16))
    table.add(data.slice(16))
    if request.param == "embedded":
        yield table
        return
    with mock_remote_table(TableServer(table)) as remote:
        yield remote


def _expected_starts(length, stride):
    starts, first = [], 0
    for frames_in_episode in EPISODES.values():
        starts += range(first, first + frames_in_episode - length + 1, stride)
        first += frames_in_episode
    return starts


def _ids(windows: pa.RecordBatch) -> list[list[int]]:
    """The ids of each window in a batch, which has one row per window."""
    return windows.column("id").to_pylist()


def _windows(frames, plan, split=0) -> Permutation:
    return Permutation.from_tables(frames, plan, split).with_format("arrow")


def test_nested_column_of_a_window(tmp_path):
    table = lancedb.connect(tmp_path).create_table(
        "frames", pa.table({"obs": [{"x": i, "y": -i} for i in range(6)]})
    )
    plan = permutation_builder(table).windows(3).execute()
    windows = Permutation.from_tables(table, plan)

    assert windows.select_columns(["obs.x"]).__getitems__([0, 1]) == [
        {"obs.x": [0, 1, 2]},
        {"obs.x": [3, 4, 5]},
    ]
    with pytest.raises(ValueError, match="does not exist"):
        windows.select_columns(["obs.z"])


@pytest.mark.parametrize("length,stride", [(4, 4), (4, 1), (3, 5)])
def test_exact_rows_per_window(frames, length, stride):
    """Every window is `length` consecutive frames of one episode, overlapping
    when stride < length."""
    plan = (
        permutation_builder(frames)
        .windows(length, stride=stride, key="episode")
        .execute()
    )
    starts = _expected_starts(length, stride)
    windows = _windows(frames, plan)
    assert len(windows) == len(starts)

    batch = windows.__getitems__(list(range(len(windows))))
    assert batch.num_rows == len(windows)
    assert batch.schema == windows.schema
    assert batch.schema.field("id").type.list_size == length
    assert _ids(batch) == [list(range(start, start + length)) for start in starts]
    assert all(len(set(episode)) == 1 for episode in batch["episode"].to_pylist())


def test_transforms_take_and_return_one_row_per_window(frames):
    """The same contract as for a permutation of rows."""
    plan = permutation_builder(frames).windows(3, key="episode").execute()
    calls = []

    def transform(windows):
        calls.append(windows.num_rows)
        return _ids(windows)

    windows = Permutation.from_tables(frames, plan).with_transform(transform)
    assert windows[1] == [3, 4, 5]
    assert windows[-1] == [36, 37, 38]
    assert windows.__getitems__([2, 0]) == [[6, 7, 8], [0, 1, 2]]
    assert windows.take_offsets([0]) == [[0, 1, 2]]
    assert calls == [1, 1, 2, 1]

    batches = list(windows.iter(batch_size=5))
    assert [len(batch) for batch in batches] == [5, 5, 3]
    assert [item for batch in batches for item in batch] == windows.__getitems__(
        range(13)
    )
    assert [len(b) for b in windows.iter(batch_size=5, skip_last_batch=True)] == [5, 5]
    with pytest.raises(IndexError):
        windows[13]
    with pytest.raises(Exception):
        windows.__getitems__([13])

    mapped = Permutation.from_tables(frames, plan).map(
        lambda row: {"total": sum(row["t"])}
    )
    assert mapped.__getitems__([0, 1]) == [{"total": 3}, {"total": 12}]


def test_default_format_and_projection(frames):
    plan = permutation_builder(frames).windows(1, key="episode").execute()
    windows = Permutation.from_tables(frames, plan)
    # A one-row window is still a window, not a bare row.
    assert windows[0] == {"episode": [10], "t": [0], "id": [0]}
    doubled = windows.select_columns({"twice": "id * 2"})
    assert doubled[3] == {"twice": [6]}
    assert doubled.schema.names == ["twice"]


@pytest.mark.parametrize(
    "format", ["python", "python_col", "pandas", "arrow", "polars"]
)
def test_formats_accept_windows(frames, format):
    if format in ("pandas", "polars"):
        pytest.importorskip(format)
    plan = permutation_builder(frames).windows(3, key="episode").execute()
    batch = (
        Permutation.from_tables(frames, plan).with_format(format).__getitems__([4, 0])
    )
    if format == "python":
        ids = [row["id"] for row in batch]
    else:
        ids = batch["id"].to_pylist() if format == "arrow" else batch["id"]
    assert [list(window) for window in ids] == [[12, 13, 14], [0, 1, 2]]


@pytest.mark.parametrize("projection", [["doc"], {"doc": "doc", "twice": "id * 2"}])
def test_json_columns_match_an_ordinary_take(tmp_path, projection):
    """JSON is text in a window, with or without a calculated column beside it."""
    json_text = {"ARROW:extension:name": "arrow.json"}
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("doc", pa.string(), metadata=json_text),
        ]
    )
    docs = ['{"a":1}', '{"a":2}', '{"a":3}', '{"a":4}']
    data = pa.table({"id": range(4), "doc": docs}, schema=schema)
    table = lancedb.connect(tmp_path).create_table("docs", data)

    plan = permutation_builder(table).windows(2).execute()
    windows = _windows(table, plan).select_columns(projection)
    window = windows[1]
    assert window["doc"].to_pylist() == [docs[2:]]
    take = table.take_offsets([2, 3]).select(projection).to_arrow()
    item = window.schema.field("doc").type.value_field
    assert item.type == take.schema.field("doc").type
    assert item.metadata == take.schema.field("doc").metadata
    assert windows.schema == window.schema


def test_binary_blob_and_bfloat16_columns(tmp_path):
    """Windows hold the values an ordinary permutation returns for each row."""
    schema = pa.schema(
        [
            pa.field("text", pa.string()),
            pa.field("bytes", pa.binary()),
            pa.field(
                "blob", pa.large_binary(), metadata={"lance-encoding:blob": "true"}
            ),
            pa.field(
                "half",
                pa.binary(2),
                nullable=False,
                metadata={"ARROW:extension:name": "lance.bfloat16"},
            ),
        ]
    )
    data = pa.table(
        {
            "text": ["a", None, "c", "d"],
            "bytes": [b"w", b"x", b"y", b"z"],
            "blob": [bytes([i]) * 100 for i in range(4)],
            # 1.0, 2.0, 3.0 and 4.0, little-endian
            "half": [b"\x80\x3f", b"\x00\x40", b"\x40\x40", b"\x80\x40"],
        },
        schema=schema,
    )
    table = lancedb.connect(tmp_path).create_table("media", data)
    plan = permutation_builder(table).windows(2, stride=1).execute()
    windows = _windows(table, plan)
    rows = Permutation.identity(table).with_format("arrow")

    batch = windows.__getitems__([2, 0])
    expected = rows.__getitems__([2, 3, 0, 1])
    for name in schema.names:
        values = expected[name].to_pylist()
        assert batch[name].to_pylist() == [values[:2], values[2:]], name
    assert batch.schema.field("text").type.value_type == pa.large_string()
    assert batch.schema.field("bytes").type.value_type == pa.large_binary()

    torch = pytest.importorskip("torch")
    halves = windows.select_columns(["half"]).with_format("torch_dict")
    tensor = halves.__getitems__([2, 0])["half"]
    assert tensor.dtype == torch.bfloat16
    assert tensor.tolist() == [[3.0, 4.0], [1.0, 2.0]]


def test_registered_extension_without_serialized_metadata(tmp_path):
    """PyArrow 16 crashes on these fields, so read them in another process."""
    script = textwrap.dedent(
        """\
        import sys

        import lancedb
        import pyarrow as pa
        from lancedb.permutation import Permutation, WindowBatch, permutation_builder

        class Tag(pa.ExtensionType):
            def __init__(self):
                super().__init__(pa.binary(2), "example.tag")

            def __arrow_ext_serialize__(self):
                return b""

            @classmethod
            def __arrow_ext_deserialize__(cls, storage_type, serialized):
                return cls()

        pa.register_extension_type(Tag())
        tag = pa.field(
            "tag", pa.binary(2), metadata={"ARROW:extension:name": "example.tag"}
        )
        schema = pa.schema([tag, pa.field("info", pa.struct([tag]))])
        data = [{"tag": v, "info": {"tag": v}} for v in (b"ab", b"cd")]
        rows = pa.RecordBatch.from_pylist(data, schema=schema)
        table = lancedb.connect(sys.argv[1]).create_table("tags", rows)
        plan = permutation_builder(table).windows(2).execute()
        windows = Permutation.from_tables(table, plan).with_format("arrow")
        shared = windows.with_shared_rows().take_offsets([0])
        assert shared.rows.schema.field("tag").type == Tag()
        for batch in (
            windows.take_offsets([0]), WindowBatch(rows, shared.indices).assemble()
        ):
            assert batch.num_rows == 1
            assert batch["tag"].type.value_type == Tag()
        rows = Permutation.identity(table).with_format("arrow").take_range(0, 2)
        assert rows.schema.field("tag").type == Tag()
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr


def test_skip_and_take_count_windows(frames):
    plan = permutation_builder(frames).windows(4, stride=2, key="episode").execute()
    windows = _windows(frames, plan)
    everything = _ids(windows.__getitems__(range(len(windows))))
    part = windows.with_skip(2).with_take(3)
    assert len(part) == 3
    assert _ids(part.__getitems__([0, 1, 2])) == everything[2:5]
    assert _ids(part[-1]) == everything[4:5]


def test_splits_and_shuffle_are_reproducible(frames):
    def build(seed):
        return (
            permutation_builder(frames)
            .windows(3, stride=1, key="episode")
            .split_random(ratios=[0.75, 0.25], seed=seed, split_names=["train", "val"])
            .shuffle(seed=seed)
            .execute()
        )

    first, second, other = build(7).to_arrow(), build(7).to_arrow(), build(8).to_arrow()
    assert first.equals(second)
    assert not first.equals(other)

    splits = Permutations(frames, build(7))
    train = splits["train"].with_format("arrow")
    val = splits["val"].with_format("arrow")
    starts = [
        window[0]
        for part in (train, val)
        for window in _ids(part.__getitems__(range(len(part))))
    ]
    assert sorted(starts) == _expected_starts(3, 1)
    assert starts != sorted(starts)


def test_hash_split_keeps_episodes_whole(frames):
    plan = (
        permutation_builder(frames)
        .windows(3, stride=1, key="episode")
        .split_hash(["episode"], [1, 1])
        .shuffle(seed=0)
        .execute()
    )
    splits_of = {}
    for split in set(plan.to_arrow()["split_id"].to_pylist()):
        windows = _windows(frames, plan, split)
        for window in windows.__getitems__(range(len(windows)))["episode"].to_pylist():
            for episode in window:
                splits_of.setdefault(episode, set()).add(split)
    assert set(splits_of) == set(EPISODES)
    assert all(len(splits) == 1 for splits in splits_of.values())


def test_filter_limits_windows_to_matching_rows(frames):
    plan = (
        permutation_builder(frames)
        .windows(2, key="episode")
        .filter("t >= 1 AND episode != 12")
        .execute()
    )
    batch = _windows(frames, plan).__getitems__(range(plan.count_rows()))
    assert batch["t"].to_pylist() == [
        # episode 10 has t = 1..8, 11 has 1..2, 13 has 1..5, 14 has 1..9
        *([t, t + 1] for t in (1, 3, 5, 7)),
        [1, 2],
        *([t, t + 1] for t in (1, 3)),
        *([t, t + 1] for t in (1, 3, 5, 7)),
    ]


def test_builder_rejects_invalid_windows(frames):
    with pytest.raises(ValueError, match="length"):
        permutation_builder(frames).windows(0)
    with pytest.raises(OverflowError, match="length"):
        permutation_builder(frames).windows(2**31)
    with pytest.raises(ValueError, match="stride"):
        permutation_builder(frames).windows(2, stride=0)
    with pytest.raises(ValueError, match="no windows"):
        permutation_builder(frames).windows(50, key="episode").execute()
    with pytest.raises(ValueError, match="hashed by their key"):
        permutation_builder(frames).windows(2).split_hash(["t"], [1]).execute()


def test_windows_read_the_version_they_were_built_on(tmp_path):
    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    server = TableServer(table)
    with mock_remote_table(server) as remote:
        for frames in (table, remote):
            plan = permutation_builder(frames).windows(4, key="episode").execute()
            before = _ids(_windows(frames, plan).__getitems__(range(8)))
            table.delete("t < 2")
            table.optimize()
            after = _windows(frames, plan)
            assert after.base_version is not None
            assert _ids(after.__getitems__(range(8))) == before
            assert before[0] == [0, 1, 2, 3]
            table.checkout(after.base_version)
            table.restore()
    reads = [b for b in server.query_bodies if "IN" in (b.get("filter") or "").upper()]
    assert reads and all(body["version"] is not None for body in reads)


def test_unreadable_version_raises(tmp_path):
    """A window is never read from another version than the one it was built on."""
    from datetime import timedelta

    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    plan = permutation_builder(table).windows(4, key="episode").execute()
    table.delete("t < 2")
    table.optimize(cleanup_older_than=timedelta(0), delete_unverified=True)
    with pytest.raises(Exception):
        _windows(table, plan)[0]

    db = lancedb.connect("memory://")
    metadata = plan.to_arrow().schema.metadata
    for missing in (b"base_version", b"window_length"):
        kept = {key: value for key, value in metadata.items() if key != missing}
        data = plan.to_arrow().replace_schema_metadata(kept)
        stripped = db.create_table("plan", data, mode="overwrite")
        with pytest.raises(ValueError, match=missing.decode()):
            Permutation.from_tables(table, stripped)


def test_missing_remote_row_raises(tmp_path):
    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    with mock_remote_table(TableServer(table, missing=[5])) as remote:
        plan = permutation_builder(remote).windows(3).execute()
        windows = _windows(remote, plan)
        assert _ids(windows[0]) == [[0, 1, 2]]
        with pytest.raises(ValueError, match="offset 5"):
            windows.__getitems__([0, 1])


@pytest.mark.parametrize("uri", ["memory://", "disk"])
def test_pickle_keeps_windows(tmp_path, uri):
    """A memory table is rebuilt from its rows, so its version changes."""
    table = lancedb.connect(tmp_path if uri == "disk" else uri).create_table(
        "frames", _frames()
    )
    table.delete("episode = 11")
    plan = permutation_builder(table).windows(4, stride=2, key="episode").execute()
    windows = _windows(table, plan)
    before = _ids(windows.__getitems__(range(len(windows))))
    table.delete("t = 0")
    copy = pickle.loads(pickle.dumps(windows))
    assert _ids(copy.__getitems__(range(len(copy)))) == before


def test_persisted_window_plan(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("frames", _frames())
    (
        permutation_builder(table)
        .windows(4, key="episode")
        .shuffle(seed=3)
        .persist(db, "plan")
        .execute()
    )
    windows = _windows(table, db.open_table("plan"))
    copy = pickle.loads(pickle.dumps(windows))
    assert _ids(copy.__getitems__(range(8))) == _ids(windows.__getitems__(range(8)))


@pytest.mark.parametrize("format", ["torch", "torch_dict"])
def test_dataloader_over_windows(tmp_path, format):
    """The end-to-end example: shuffled windows stacked into (B, 16, dim) tensors."""
    torch = pytest.importorskip("torch")
    states = pa.FixedSizeListArray.from_arrays(
        pa.array([float(v) for v in range(80 * 4)], pa.float32()), 4
    )
    frames = lancedb.connect(tmp_path).create_table(
        "frames",
        pa.table({"episode": [0] * 40 + [1] * 40, "id": range(80), "state": states}),
    )
    plan = permutation_builder(frames).windows(16, stride=4, key="episode").execute()
    windows = Permutation.from_tables(frames, plan).with_format(format)
    loader = torch.utils.data.DataLoader(
        windows,
        batch_size=4,
        shuffle=True,
        generator=torch.Generator().manual_seed(0),
        # torch gives one dict per window, which the default collate stacks.
        # torch_dict gives a finished batch, as it does for rows.
        collate_fn=None if format == "torch" else lambda batch: batch,
    )
    seen = []
    for batch in loader:
        size = len(batch["id"])
        assert batch["state"].shape == (size, 16, 4)
        assert torch.equal(batch["state"][:, :, 0], batch["id"] * 4.0)
        assert (batch["id"][:, 1:] - batch["id"][:, :-1] == 1).all()
        assert (batch["episode"] == batch["episode"][:, :1]).all()
        seen += batch["id"][:, 0].tolist()
    assert sorted(seen) == [*range(0, 25, 4), *range(40, 65, 4)]


OFFSETS = {"id": [-3, -1, 0, 2], "t": range(4)}


def _lerobot_window(row, start, end, deltas):
    """The rows and the padding mask that LeRobot's Lance reader gives a sample.

    This is ``LanceDatasetReader._plan_batch`` for a frame at ``row`` of an episode
    stored in rows ``[start, end)``. See
    https://github.com/huggingface/lerobot/blob/9f4476652/src/lerobot/datasets/lance_backend.py#L608-L637
    """
    rows = [min(max(row + delta, start), end - 1) for delta in deltas]
    return rows, [not (start <= row + delta < end) for delta in deltas]


def _lerobot_samples():
    """What LeRobot reads for every frame, with OFFSETS as its delta indices."""
    data = _frames()
    ids, steps = data["id"].to_pylist(), data["t"].to_pylist()
    samples, start = [], 0
    for episode, length in EPISODES.items():
        for row in range(start, start + length):
            sample = {"episode": episode}
            for name, values in (("t", steps), ("id", ids)):
                rows, pad = _lerobot_window(
                    row, start, start + length, list(OFFSETS[name])
                )
                sample[name] = [values[i] for i in rows]
                sample[f"pad.time.{name}"] = pad
            samples.append(sample)
        start += length
    return samples


def _offset_plan(frames, **kwargs):
    kwargs = {"offsets": OFFSETS, "key": "episode", "time_column": "t", **kwargs}
    return permutation_builder(frames).windows(**kwargs)


def test_window_offsets_match_lerobot(frames):
    """Every frame is a sample, padded as LeRobot pads at both ends of an episode."""
    windows = Permutation.from_tables(frames, _offset_plan(frames).execute())
    expected = _lerobot_samples()
    assert len(windows) == len(expected)
    assert windows.__getitems__(range(len(windows))) == expected
    # Any order, with repeats, and one at a time.
    assert windows.__getitems__([39, 0, 39]) == [expected[i] for i in (39, 0, 39)]
    assert windows[11] == expected[11]
    assert [row for batch in windows.iter(7) for row in batch] == expected

    arrow = windows.with_format("arrow")
    assert arrow[0].schema == arrow.schema
    assert arrow.schema.field("episode").type == pa.int64()
    assert arrow.schema.field("t").type.list_size == 4


def test_window_offsets_drop_incomplete_windows(frames):
    full = [
        {name: value for name, value in sample.items() if not name.startswith("pad.")}
        for sample in _lerobot_samples()
        if not any(sample["pad.time.id"] + sample["pad.time.t"])
    ]
    plan = _offset_plan(frames, at_ends="drop").execute()
    windows = Permutation.from_tables(frames, plan)
    assert windows.__getitems__(range(len(windows))) == full


def test_window_offsets_stride_split_and_shuffle(frames):
    plan = (
        _offset_plan(frames, stride=4)
        .split_hash(["episode"], [1, 1])
        .shuffle(seed=1)
        .execute()
    )
    anchors = {}
    for split in set(plan.to_arrow()["split_id"].to_pylist()):
        windows = Permutation.from_tables(frames, plan, split)
        for sample in windows.__getitems__(range(len(windows))):
            anchors.setdefault(sample["episode"], []).append((split, sample["t"][0]))
    assert set(anchors) == set(EPISODES)
    for episode, entries in anchors.items():
        assert len({split for split, _ in entries}) == 1
        steps = sorted(step for _, step in entries)
        assert steps == list(range(0, EPISODES[episode], 4))


def test_window_offsets_weighted_sample(frames):
    """A weight picks anchors, which can repeat, and padding follows the episode."""
    plan = (
        _offset_plan(frames)
        .weighted_sample(
            40,
            "CASE WHEN episode = 11 THEN 1 WHEN window_anchor = 0 THEN 1 ELSE 0 END",
            fixed=1,
            seed=4,
        )
        .execute()
    )
    # Row 0, and the three rows of episode 11.
    expected = {sample["id"][2]: sample for sample in _lerobot_samples()}
    windows = Permutation.from_tables(frames, plan)
    samples = windows.__getitems__(range(40))
    anchors = [sample["id"][2] for sample in samples]
    assert set(anchors) == {0, 9, 10, 11}
    assert samples == [expected[anchor] for anchor in anchors]

    batch = windows.with_shared_rows().take_offsets(list(range(40)))
    assert batch.assemble() == samples


def test_window_offsets_select_columns(frames):
    windows = Permutation.from_tables(frames, _offset_plan(frames).execute())
    expected = _lerobot_samples()[0]
    assert windows.select_columns(["t"])[0] == {"t": expected["t"]}
    chosen = windows.select_columns(["pad.time.id", "id"]).rename_column("id", "x")
    assert chosen[0] == {"pad.time.id": expected["pad.time.id"], "x": expected["id"]}
    computed = windows.select_columns({"m": "pad.time.id", "twice": "id * 2"})
    assert computed[0] == {
        "m": expected["pad.time.id"],
        "twice": [2 * i for i in expected["id"]],
    }
    with pytest.raises(ValueError, match="different offsets"):
        windows.select_columns({"mixed": "id + episode"})[0]


def test_window_offsets_sql_on_a_name_with_a_backtick(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("frames", pa.table({"state`raw": [10, 20, 30]}))
    with mock_remote_table(TableServer(table)) as remote:
        for frames in (table, remote):
            plan = permutation_builder(frames).windows(offsets={"state`raw": [-1, 0]})
            windows = Permutation.from_tables(frames, plan.execute())
            state = windows.select_columns({"state": "`state``raw`"})
            assert state[1] == {"state": [10, 20]}
            twice = windows.select_columns({"twice": "`state``raw` * 2"})
            assert twice[0] == {"twice": [20, 20]}

    # A field under such a name has the window of its top-level column.
    data = pa.table({"obs`raw": [{"x": i} for i in range(3)]})
    table = db.create_table("nested", data)
    plan = permutation_builder(table).windows(offsets={"obs`raw": [0, 1]}).execute()
    windows = Permutation.from_tables(table, plan)
    nested = windows.select_columns({"x": "`obs``raw`.x"})
    assert nested[1] == {"x": [1, 2]}


def test_window_offsets_read_each_row_once(tmp_path):
    """One read for each list of offsets, without the rows that windows share."""
    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    server = TableServer(table)
    with mock_remote_table(server) as remote:
        windows = Permutation.from_tables(remote, _offset_plan(remote).execute())
        windows = windows.select_columns(["id", "pad.time.id", "episode"])
        windows[0]
        server.query_bodies.clear()
        windows.__getitems__([12, 13, 14, 15])
        takes = [body for body in server.query_bodies if is_row_offset_take(body)]
    rows = sorted(sorted(parse_in_list(body["filter"])) for body in takes)
    assert rows == [[12, 13, 14, 15], [12, 13, 14, 15, 16, 17]]


def test_window_offsets_reject_rows_out_of_time_order(tmp_path):
    data = _frames()
    # Swap the last two frames of the first episode.
    order = [*range(7), 8, 7, *range(9, data.num_rows)]
    table = lancedb.connect(tmp_path).create_table("frames", data.take(order))
    with mock_remote_table(TableServer(table)) as remote:
        for frames in (table, remote):
            with pytest.raises(ValueError, match="time order: t = 7 at row offset 8"):
                _offset_plan(frames).execute()
            # The check needs a time column, and works for windows of one length.
            _offset_plan(frames, time_column=None).execute()
            with pytest.raises(ValueError, match="time order"):
                permutation_builder(frames).windows(2, time_column="t").execute()


def test_window_offsets_reject_invalid_arguments(frames):
    builder = permutation_builder(frames)
    with pytest.raises(ValueError, match="either length or offsets"):
        builder.windows()
    with pytest.raises(ValueError, match="either length or offsets"):
        builder.windows(2, offsets=OFFSETS)
    with pytest.raises(ValueError, match="at_ends needs offsets"):
        builder.windows(2, at_ends="pad")
    with pytest.raises(ValueError, match="at_ends"):
        builder.windows(offsets=OFFSETS, at_ends="wrap")
    with pytest.raises(TypeError, match="offset of t"):
        builder.windows(offsets={"t": [0.5]})
    with pytest.raises(ValueError, match="column 'x'"):
        _offset_plan(frames, offsets={"x": [0]}).execute()


def test_window_offsets_filter_ends_runs(frames):
    plan = _offset_plan(frames, offsets={"t": [-1, 1]}).filter("episode = 11 OR t < 2")
    windows = Permutation.from_tables(frames, plan.execute())
    in_first = [windows[i] for i in range(2)]
    assert [w["t"] for w in in_first] == [[0, 1], [0, 1]]
    assert [w["pad.time.t"] for w in in_first] == [[True, False], [False, True]]
    assert len(windows) == 2 * 4 + EPISODES[11]


def test_window_offsets_nested_and_vector_columns(tmp_path):
    """Items keep their type, and rows repeated as padding keep their values."""
    data = pa.table(
        {
            "obs": [{"x": i, "name": f"n{i}"} for i in range(3)],
            "state": pa.array([[i, -i] for i in range(3)], pa.list_(pa.float32(), 2)),
            "note": ["a", None, "c"],
        }
    )
    table = lancedb.connect(tmp_path).create_table("frames", data)
    offsets = {"obs": [0, 1], "state": [-1, 0], "note": [1, 2]}
    plan = permutation_builder(table).windows(offsets=offsets).execute()
    windows = Permutation.from_tables(table, plan)
    columns = windows.select_columns(["obs", "obs.x", "state", "note"])
    assert columns[1] == {
        "obs": [{"x": 1, "name": "n1"}, {"x": 2, "name": "n2"}],
        "obs.x": [1, 2],
        "state": [[0.0, 0.0], [1.0, -1.0]],
        "note": ["c", "c"],
    }


@pytest.mark.parametrize("uri", ["memory://", "disk"])
def test_window_offsets_pickle(tmp_path, uri):
    table = lancedb.connect(tmp_path if uri == "disk" else uri).create_table(
        "frames", _frames()
    )
    table.delete("episode = 11")
    windows = Permutation.from_tables(table, _offset_plan(table).execute())
    before = windows.__getitems__(range(len(windows)))
    copy = pickle.loads(pickle.dumps(windows))
    assert copy.__getitems__(range(len(copy))) == before


def test_window_offsets_dataloader(tmp_path):
    torch = pytest.importorskip("torch")
    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    windows = Permutation.from_tables(table, _offset_plan(table).execute())
    loader = torch.utils.data.DataLoader(windows.with_format("torch"), batch_size=8)
    batch = next(iter(loader))
    assert batch["episode"].shape == (8,)
    assert batch["id"].shape == batch["pad.time.id"].shape == (8, 4)
    assert batch["pad.time.id"].dtype == torch.bool
    expected = [sample["pad.time.id"] for sample in _lerobot_samples()[:8]]
    assert batch["pad.time.id"].tolist() == expected


def test_window_offsets_streaming(frames):
    """StreamingDataset yields the same samples, and resumes only on the same plan."""

    def plan(key):
        return _offset_plan(frames, key=key, time_column=None).execute()

    expected = _lerobot_samples()
    samples = list(_streaming(frames, plan("episode"), transform=None))
    assert samples == expected

    dataset = _streaming(frames, plan("episode"), transform=None)
    iterator = iter(dataset)
    head = [next(iterator) for _ in range(5)]
    state = dataset.state_dict()
    iterator.close()
    resumed = _streaming(frames, plan("episode"), transform=None)
    resumed.load_state_dict(state)
    assert head + list(resumed) == expected
    # The same anchors in other runs are padded differently.
    with pytest.raises(ValueError, match="permutation mismatch"):
        _streaming(frames, plan(None)).load_state_dict(state)


@pytest.mark.parametrize(
    "columns",
    [["id", "pad.time.id"], {"x": "id", "m": "pad.time.id"}],
    ids=["list", "dict"],
)
def test_window_offsets_streaming_resumes_with_masks(frames, columns):
    plan = _offset_plan(frames).execute()
    names = columns if isinstance(columns, dict) else {name: name for name in columns}
    expected = [
        {name: sample[source] for name, source in names.items()}
        for sample in _lerobot_samples()
    ]

    dataset = _streaming(frames, plan, columns=columns, transform=None)
    iterator = iter(dataset)
    head = [next(iterator) for _ in range(5)]
    state = dataset.state_dict()
    iterator.close()
    resumed = _streaming(frames, plan, columns=columns, transform=None)
    resumed.load_state_dict(state)
    assert head == expected[:5]
    assert list(resumed) == expected[5:]


def _streaming(frames, plan, **kwargs):
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    kwargs.setdefault("transform", _ids)
    return StreamingDataset(frames, permutation_table=plan, read_batch_size=3, **kwargs)


def _streaming_plan(frames, seed=5):
    return (
        permutation_builder(frames)
        .windows(3, stride=1, key="episode")
        .split_random(fixed=2, seed=seed)
        .execute()
    )


def test_streaming_dataset_yields_one_window_per_sample(frames):
    plan = _streaming_plan(frames)
    samples = list(_streaming(frames, plan))
    halves = [_windows(frames, plan, split) for split in (0, 1)]
    # Round-robin over the splits, one window each.
    assert samples == [
        _ids(half[i])[0] for i in range(len(halves[0])) for half in halves
    ]
    window = next(iter(_streaming(frames, plan, transform=None)))
    assert window["id"] == samples[0]


def test_streaming_resume_keeps_window_order(frames):
    plan = _streaming_plan(frames)
    expected = list(_streaming(frames, plan))

    dataset = _streaming(frames, plan)
    iterator = iter(dataset)
    head = [next(iterator) for _ in range(6)]
    state = dataset.state_dict()
    iterator.close()

    # A rebuilt plan with the same seed is the same plan.
    resumed = _streaming(frames, _streaming_plan(frames))
    resumed.load_state_dict(state)
    assert head + list(resumed) == expected

    with pytest.raises(ValueError, match="permutation mismatch"):
        _streaming(frames, _streaming_plan(frames, seed=6)).load_state_dict(state)
    # The same starts with another length are other windows.
    data = plan.to_arrow()
    shorter = data.replace_schema_metadata(
        {**data.schema.metadata, b"window_length": b"2"}
    )
    shorter = lancedb.connect("memory://").create_table("plan", shorter)
    with pytest.raises(ValueError, match="permutation mismatch"):
        _streaming(frames, shorter).load_state_dict(state)


def test_streaming_split_strategy_builds_windows(frames):
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    dataset = StreamingDataset(
        frames,
        num_splits=2,
        split_strategy=lambda builder: builder.windows(3, key="episode").split_random(
            fixed=2, seed=1
        ),
        transform=_ids,
    )
    samples = list(dataset)
    # Fixed splits have equal sizes, so one of the 13 windows is left out.
    assert len(samples) == 12
    every_window = [[s, s + 1, s + 2] for s in _expected_starts(3, 3)]
    assert [w for w in every_window if w in samples] == sorted(samples)


def test_streaming_transform_errors_are_per_window(frames):
    plan = permutation_builder(frames).windows(3, key="episode").execute()

    def transform(windows):
        if any(4 in window for window in _ids(windows)):
            raise RuntimeError("bad window")
        return _ids(windows)

    repaired = _streaming(
        frames,
        plan,
        transform=transform,
        on_transform_error="fill",
        repair=lambda error, window: ["repaired", *_ids(window)[0]],
    )
    samples = list(repaired)
    assert samples[0] == [0, 1, 2]
    assert samples[1] == ["repaired", 3, 4, 5]
    assert samples[2] == [6, 7, 8]
    assert repaired.rows_filled == 1


def test_streaming_rejects_packing_windows(frames):
    pytest.importorskip("torch")
    plan = permutation_builder(frames).windows(3, key="episode").execute()
    with pytest.raises(ValueError, match="windows"), contextlib.suppress(KeyError):
        _streaming(
            frames,
            plan,
            transform=None,
            columns=["id"],
            pack_sequences=8,
            eos_id=0,
            pad_id=1,
            blocks_per_epoch=2,
        )


def test_streaming_block_reads_use_ranges(tmp_path, monkeypatch):
    """A remote table refuses ordered scans, so its blocks are range reads."""
    pytest.importorskip("torch")
    from lancedb.streaming import StreamingDataset

    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    server = TableServer(table)
    with mock_remote_table(server) as remote:

        def no_listed_offsets(*_args, **_kwargs):
            raise AssertionError("ordered blocks must be read as ranges")

        monkeypatch.setattr(type(remote), "take_offsets", no_listed_offsets)
        for columns in (None, ["id"], {"id": "id + 0"}):
            dataset = StreamingDataset(
                remote, num_splits=1, shuffle=False, block_size=7, columns=columns
            )
            assert [row["id"] for row in dataset] == list(range(40))
        server.missing = {9}
        with pytest.raises(ValueError, match="offset 9"):
            list(StreamingDataset(remote, num_splits=1, shuffle=False, block_size=7))


def _assert_same(actual, expected):
    """Equal in type, shape and value, for anything a format returns."""
    assert type(actual) is type(expected)
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys()
        for key in expected:
            _assert_same(actual[key], expected[key])
    elif isinstance(expected, list):
        assert len(actual) == len(expected)
        for pair in zip(actual, expected):
            _assert_same(*pair)
    elif isinstance(expected, pa.RecordBatch):
        assert actual.schema.equals(expected.schema, check_metadata=True)
        assert actual.equals(expected)
    elif hasattr(expected, "dtype"):
        assert actual.dtype == expected.dtype
        assert actual.shape == expected.shape
        assert (actual == expected).all()
    else:
        assert actual == expected


@pytest.mark.parametrize("remote", [False, True])
@pytest.mark.parametrize("shuffle", [False, True])
def test_shared_rows_are_read_and_transformed_once(tmp_path, remote, shuffle):
    """Windows of 16 rows, one row apart, in batches of 8, over two episodes."""
    data = pa.table({"episode": [0] * 24 + [1] * 40, "id": range(64)})
    table = lancedb.connect(tmp_path).create_table("frames", data)
    server = TableServer(table)
    with mock_remote_table(server) as remote_table:
        frames = remote_table if remote else table
        builder = permutation_builder(frames).windows(16, stride=1, key="episode")
        plan = (builder.shuffle(seed=1) if shuffle else builder).execute()
        windows = _windows(frames, plan)
        expected = list(windows.iter(8))
        assert sum(len(batch) for batch in expected) == 9 + 25

        transformed = []

        def transform(rows):
            transformed.append(rows.column("id").to_pylist())
            return rows

        def rows_requested():
            filters = [body.get("filter") or "" for body in server.query_bodies]
            return [f.count(",") + 1 for f in filters if " IN " in f.upper()]

        server.query_bodies.clear()
        shared = windows.with_shared_rows().with_transform(transform)
        batches = list(shared.iter(8))

    distinct = [sorted({i for w in _ids(batch) for i in w}) for batch in expected]
    assert transformed == distinct
    assert [batch.rows.num_rows for batch in batches] == [len(ids) for ids in distinct]
    if remote:
        assert rows_requested() == [len(ids) for ids in distinct]
    if not shuffle:
        # Two episodes meet in the second batch: 1 window of one, 7 of the other.
        assert [len(ids) for ids in distinct] == [23, 16 + 22, 23, 23, 17]
    for batch, windows_of_batch in zip(batches, expected):
        _assert_same(batch.assemble(), windows_of_batch)


@pytest.mark.parametrize(
    "format", ["arrow", "python", "python_col", "torch", "torch_dict", "map"]
)
def test_shared_rows_assemble_into_the_usual_batch(tmp_path, format):
    if format.startswith("torch"):
        pytest.importorskip("torch")
    vectors = pa.array(np.arange(80, dtype=np.float32))
    data = pa.table(
        {
            "id": range(40),
            "valid": [i % 3 != 0 for i in range(40)],
            "state": pa.FixedSizeListArray.from_arrays(vectors, 2),
            "text": [None if i % 5 == 0 else f"frame {i}" for i in range(40)],
            "image": [bytes([i]) * i for i in range(40)],
            "boxes": [None if i % 7 == 0 else [i] * (i % 4) for i in range(40)],
            "pose": [{"x": i, "name": f"pose {i}"} for i in range(40)],
        }
    )
    frames = lancedb.connect(tmp_path).create_table("frames", data)
    plan = permutation_builder(frames).windows(4, stride=1).shuffle(seed=2).execute()
    windows = Permutation.from_tables(frames, plan)
    if format == "map":
        windows = windows.map(lambda row: {**row, "copy": row["id"]})
    else:
        if format.startswith("torch"):
            windows = windows.select_columns(["id", "valid", "state"])
        windows = windows.with_format(format)
    shared = windows.with_shared_rows()
    assert shared.schema == windows.schema
    assert len(shared) == len(windows) == 37
    for offsets in ([3, 0, 1, 3], [5], list(range(37))):
        batch = shared.take_offsets(offsets)
        assert len(batch) == len(offsets)
        assert batch.indices["id"].shape == (len(offsets), 4)
        _assert_same(batch.assemble(), windows.take_offsets(offsets))
    _assert_same(shared[-1].assemble(), windows.take_offsets([36]))
    assert [len(batch) for batch in shared.iter(10)] == [10, 10, 10, 7]
    assert [len(batch) for batch in shared.with_batch_size(10)] == [10, 10, 10]
    assert isinstance(
        shared.with_shared_rows(False).take_offsets([0]), type(batch.rows)
    )


def test_shared_rows_carry_masks(frames):
    """Masks and per-column windows match LeRobot at both ends of every episode."""
    windows = Permutation.from_tables(frames, _offset_plan(frames).execute())
    expected = _lerobot_samples()
    received = []

    def transform(rows):
        received.append(rows)
        return rows.to_pylist()

    shared = windows.with_transform(transform).with_shared_rows()
    order = [39, 0, 11, 12, 39]
    batch = shared.take_offsets(order)
    assert len(batch) == len(order)
    _assert_same(batch.assemble(), [expected[i] for i in order])

    ids = [row["id"] for row in batch.rows]
    used = [expected[i]["id"] + expected[i]["t"] for i in order]
    assert ids == sorted(set(ids)) and len(ids) < sum(map(len, used))
    # Masks belong to windows, so the transform gets ordinary rows without them.
    assert received[0].schema.names == ["episode", "t", "id"]
    assert batch.indices["episode"].shape == (len(order),)
    for name in ("t", "id"):
        mask = [expected[i][f"pad.time.{name}"] for i in order]
        assert batch.masks[f"pad.time.{name}"].dtype == bool
        assert batch.masks[f"pad.time.{name}"].tolist() == mask
        assert batch.indices[name].shape == (len(order), len(OFFSETS[name]))

    samples = [sample for part in shared.iter(7) for sample in part.assemble()]
    assert samples == expected
    assert shared[11].assemble() == [expected[11]]
    assert shared.take_offsets([]).assemble() == []


@pytest.mark.parametrize("at_ends", ["pad", "drop"])
@pytest.mark.parametrize(
    "format", ["arrow", "python", "python_col", "torch", "torch_dict"]
)
def test_shared_rows_with_offsets_assemble_into_the_usual_batch(
    tmp_path, format, at_ends
):
    if format.startswith("torch"):
        pytest.importorskip("torch")
    vectors = pa.array(np.arange(40, dtype=np.float32))
    data = pa.table(
        {
            "id": range(20),
            "valid": [i % 3 != 0 for i in range(20)],
            "state": pa.FixedSizeListArray.from_arrays(vectors, 2),
            "note": [None if i % 5 == 0 else f"note {i}" for i in range(20)],
            "task": [f"task {i}" for i in range(20)],
        }
    )
    frames = lancedb.connect(tmp_path).create_table("frames", data)
    offsets = {"state": [-2, 0], "valid": [0, 1, 2], "note": [1, 5]}
    builder = permutation_builder(frames).windows(offsets=offsets, at_ends=at_ends)
    windows = Permutation.from_tables(frames, builder.shuffle(seed=3).execute())
    masks = ["pad.time.valid", "pad.time.state"] if at_ends == "pad" else []
    if format.startswith("torch"):
        columns = ["id", *masks[:1], "state", "valid", *masks[1:]]
        windows = windows.select_columns(columns)
    windows = windows.with_format(format)
    everything = list(range(len(windows)))
    # Masks can be anywhere in the selection, and have other names.
    selections = [windows, windows.select_columns(["valid", *masks, "id"])]
    if masks:
        renamed = {"m": "pad.time.state", "double": "id * 2", "s": "state"}
        selections.append(windows.select_columns(renamed))
    for selected in selections:
        for order in ([3, 0, 1, 3], [5], everything):
            batch = selected.with_shared_rows().take_offsets(order)
            _assert_same(batch.assemble(), selected.take_offsets(order))


def test_shared_rows_with_offsets_take_one_read(tmp_path):
    """Every row that any column needs is requested once, in a single request."""
    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    server = TableServer(table)
    with mock_remote_table(server) as remote:
        windows = Permutation.from_tables(remote, _offset_plan(remote).execute())
        shared = windows.with_shared_rows()
        shared[0]
        server.query_bodies.clear()
        batch = shared.take_offsets([12, 13, 14, 15])
        takes = [body for body in server.query_bodies if is_row_offset_take(body)]
    rows = [sorted(parse_in_list(body["filter"])) for body in takes]
    needed = set()
    for sample in _lerobot_samples()[12:16]:
        needed.update(sample["id"])
        # The offsets of t start at the first row of this episode.
        needed.update(12 + step for step in sample["t"])
    assert rows == [sorted(needed)]
    assert [row["id"] for row in batch.rows] == sorted(needed)


def test_shared_rows_with_offsets_need_the_names_of_columns(frames):
    windows = Permutation.from_tables(frames, _offset_plan(frames).execute())
    expected = _lerobot_samples()[:2]

    def rename(rows):
        return {"x": rows["id"].to_pylist()}

    both = windows.select_columns(["id", "t"]).with_shared_rows()
    with pytest.raises(ValueError, match=r"\['x'\].*did not receive"):
        both.with_transform(rename).take_offsets([0, 1])
    dropped = both.with_transform(lambda rows: {"id": rows["id"].to_pylist()})
    assert dropped.take_offsets([0, 1]).assemble() == {
        "id": [s["id"] for s in expected]
    }
    # With one column there is only one window it can be.
    one = windows.select_columns(["id", "pad.time.id"]).with_shared_rows()
    assert one.with_transform(rename).take_offsets([0, 1]).assemble() == {
        "x": [s["id"] for s in expected],
        "pad.time.id": [s["pad.time.id"] for s in expected],
    }
    with pytest.raises(ValueError, match="named like masks"):
        named = one.with_transform(lambda rows: {"pad.time.id": rows["id"].to_pylist()})
        named.take_offsets([0])
    with pytest.raises(ValueError, match="not only masks"):
        windows.select_columns(["pad.time.id"]).with_shared_rows().take_offsets([0])


def test_shared_rows_of_no_windows(frames):
    plan = permutation_builder(frames).windows(3, key="episode").execute()
    windows = _windows(frames, plan)
    batch = windows.with_shared_rows().take_offsets([])
    assert len(batch) == 0
    _assert_same(batch.assemble(), windows.take_offsets([]))


def test_shared_rows_survive_pickle(tmp_path):
    frames = lancedb.connect(tmp_path).create_table("frames", _frames())
    plan = permutation_builder(frames).windows(4, stride=1, key="episode").execute()
    shared = _windows(frames, plan).with_shared_rows()
    batch = pickle.loads(pickle.dumps(shared)).take_offsets([0, 1])
    assert batch.rows["id"].to_pylist() == [0, 1, 2, 3, 4]
    assert pickle.loads(pickle.dumps(batch)).assemble() == batch.assemble()


def test_shared_rows_in_a_dataloader(tmp_path):
    torch = pytest.importorskip("torch")
    frames = lancedb.connect(tmp_path).create_table("frames", _frames())
    plan = permutation_builder(frames).windows(3, stride=1, key="episode").execute()
    windows = Permutation.from_tables(frames, plan).with_format("torch_dict")
    seen = []
    for batch in torch.utils.data.DataLoader(
        windows.with_shared_rows(), batch_size=4, collate_fn=WindowBatch.assemble
    ):
        seen += batch["id"].tolist()
    assert seen == [[start, start + 1, start + 2] for start in _expected_starts(3, 1)]


def test_shared_rows_reject_what_they_cannot_assemble(frames):
    with pytest.raises(ValueError, match="windows"):
        Permutation.identity(frames).with_shared_rows()
    rows = permutation_builder(frames).execute()
    with pytest.raises(ValueError, match="windows"):
        Permutation.from_tables(frames, rows).with_shared_rows()

    plan = permutation_builder(frames).windows(3, key="episode").execute()
    shared = _windows(frames, plan).with_shared_rows()
    batch = shared.with_transform(lambda rows: rows["id"].to_numpy()).take_offsets([0])
    assert batch.rows[batch.indices["id"]].tolist() == [[0, 1, 2]]
    with pytest.raises(TypeError, match="indices"):
        batch.assemble()
    with pytest.raises(ValueError, match="positions"):
        rows = shared.take_offsets([0]).rows
        past_the_end = dict.fromkeys(rows.schema.names, np.array([[3]]))
        WindowBatch(rows, past_the_end).assemble()


def _decode(rows: pa.RecordBatch) -> list[dict]:
    """A transform of rows that renames what it decodes."""
    return [{"pixels": np.full((2, 2), i)} for i in rows["id"].to_pylist()]


def test_streaming_shared_rows_give_the_same_samples(frames):
    plan = _streaming_plan(frames)
    usual = _streaming(frames, plan, transform=None)
    shared = _streaming(frames, plan, transform=None, shared_rows=True)
    assert list(shared) == list(usual)
    assert 0 < shared.bytes_loaded < usual.bytes_loaded

    decoded = []

    def decode(rows):
        decoded.append(rows["id"].to_pylist())
        return _decode(rows)

    dataset = _streaming(frames, plan, transform=decode, shared_rows=True)
    samples = [sample["pixels"] for sample in dataset]
    assert all(sample.shape == (3, 2, 2) for sample in samples)
    ids = [sample[:, 0, 0].tolist() for sample in samples]
    assert ids == list(_streaming(frames, plan))
    assert all(rows == sorted(set(rows)) for rows in decoded)

    rows_plan = permutation_builder(frames).split_random(fixed=2, seed=1).execute()
    with pytest.raises(ValueError, match="shared_rows"):
        _streaming(frames, rows_plan, shared_rows=True)


@pytest.mark.parametrize("before", [False, True])
def test_streaming_shared_rows_carry_masks(frames, before):
    """The samples and checkpoints are the same with shared rows and without."""
    plan = _offset_plan(frames).execute()
    expected = _lerobot_samples()

    def stream(shared_rows):
        return _streaming(frames, plan, transform=None, shared_rows=shared_rows)

    dataset = stream(before)
    iterator = iter(dataset)
    head = [next(iterator) for _ in range(13)]
    state = dataset.state_dict()
    iterator.close()
    resumed = stream(not before)
    resumed.load_state_dict(state)
    assert head == expected[:13]
    assert list(resumed) == expected[13:]


@pytest.mark.parametrize("mode", ["fill", "skip"])
def test_streaming_shared_rows_with_masks_fail_by_window(frames, mode):
    """A bad row fails the windows that use it in any column, padding included."""
    plan = _offset_plan(frames).execute()

    def transform(rows):
        if 11 in rows["id"].to_pylist():
            raise RuntimeError("bad row")
        return rows.to_pylist()

    failed = []

    def repair(error, window):
        failed.extend(window.to_pylist())
        return "repaired"

    options = {"repair": repair} if mode == "fill" else {}
    dataset = _streaming(
        frames,
        plan,
        transform=transform,
        shared_rows=True,
        on_transform_error=mode,
        **options,
    )
    windows, start = [], 0
    for length in EPISODES.values():
        end = start + length
        for row in range(start, end):
            used = {row}
            for deltas in OFFSETS.values():
                used.update(_lerobot_window(row, start, end, list(deltas))[0])
            windows.append(11 in used)
        start = end
    pairs = list(zip(windows, _lerobot_samples()))
    good = [sample for is_bad, sample in pairs if not is_bad]
    bad = [sample for is_bad, sample in pairs if is_bad]
    assert good and bad
    samples = list(dataset)
    if mode == "fill":
        assert samples == ["repaired" if is_bad else s for is_bad, s in pairs]
        assert failed == bad
    else:
        assert samples == good
        assert dataset.rows_skipped == len(bad)


@pytest.mark.parametrize("before", [False, True])
def test_streaming_shared_rows_do_not_change_checkpoints(frames, before):
    """A checkpoint can be resumed with or without shared rows."""
    plan = _streaming_plan(frames)
    expected = list(_streaming(frames, plan, transform=None))
    for stop in (1, 6, 7):
        states = []
        for shared_rows in (before, not before):
            dataset = _streaming(frames, plan, transform=None, shared_rows=shared_rows)
            iterator = iter(dataset)
            head = [next(iterator) for _ in range(stop)]
            states.append(dataset.state_dict())
            iterator.close()
            assert head == expected[:stop]
        assert states[0] == states[1]
        resumed = _streaming(frames, plan, transform=None, shared_rows=not before)
        resumed.load_state_dict(states[0])
        assert head + list(resumed) == expected


@pytest.mark.parametrize("mode", ["fill", "skip"])
def test_streaming_shared_rows_fail_every_window_of_a_bad_row(frames, mode):
    plan = permutation_builder(frames).windows(3, stride=1, key="episode").execute()
    calls = []

    def transform(rows):
        ids = rows["id"].to_pylist()
        calls.append(ids)
        if 4 in ids:
            raise RuntimeError("bad row")
        return [{"id": i} for i in ids]

    options = {}
    if mode == "fill":
        options["repair"] = lambda error, window: {"repaired": _ids(window)[0]}
    dataset = _streaming(
        frames,
        plan,
        transform=transform,
        shared_rows=True,
        on_transform_error=mode,
        **options,
    )
    samples = list(dataset)
    bad = [2, 3, 4]
    expected = [
        {"repaired": [s, s + 1, s + 2]} if s in bad else {"id": [s, s + 1, s + 2]}
        for s in _expected_starts(3, 1)
        if mode == "fill" or s not in bad
    ]
    assert samples == expected
    assert (dataset.rows_filled, dataset.rows_skipped) == (
        (3, 0) if mode == "fill" else (0, 3)
    )
    # The first two fetches, of windows 0-2 and 3-5, fail and are retried by row.
    assert calls.count([4]) == 2

    with pytest.raises(RuntimeError, match="bad row"):
        list(_streaming(frames, plan, transform=transform, shared_rows=True))


def test_shared_rows_indices_use_output_names(frames):
    plan = permutation_builder(frames).windows(3, stride=1, key="episode").execute()
    shared = _windows(frames, plan).select_columns(["id"]).with_shared_rows()
    expected = [[0, 1, 2], [1, 2, 3]]

    renamed = shared.rename_column("id", "frame").take_offsets([0, 1])
    assert list(renamed.indices) == ["frame"]
    assert renamed.indices["frame"].tolist() == expected

    def add_column(rows):
        ids = rows["id"].to_numpy()
        return {"id": ids, "double": ids * 2}

    added = shared.with_transform(add_column).take_offsets([0, 1])
    assert list(added.indices) == ["id", "double"]
    double = added.rows["double"][added.indices["double"]]
    assert double.tolist() == [[0, 2, 4], [2, 4, 6]]

    decoded = shared.with_transform(_decode).take_offsets([0, 1])
    assert list(decoded.indices) == ["pixels"]
    assert decoded.assemble()[1]["pixels"][:, 0, 0].tolist() == expected[1]


@pytest.mark.parametrize("labeled", [0, 1])
def test_shared_rows_reject_rows_with_different_keys(frames, labeled):
    """Whether or not the first row has the extra key."""
    plan = permutation_builder(frames).windows(3, stride=1, key="episode").execute()
    shared = Permutation.from_tables(frames, plan).with_shared_rows()
    batch = shared.map(
        lambda row: {**row, "label": 1} if row["id"] % 2 == labeled else row
    ).take_offsets([0, 1])
    with pytest.raises(ValueError, match="same keys"):
        batch.assemble()


@pytest.mark.parametrize("mode", ["fill", "skip"])
@pytest.mark.parametrize("problem", ["shapes", "keys"])
def test_streaming_shared_rows_isolate_windows_that_cannot_be_built(
    frames, mode, problem
):
    """Row 4 does not fit with its neighbors, so only its windows fail."""
    plan = permutation_builder(frames).windows(3, stride=1, key="episode").execute()

    def transform(rows):
        out = []
        for i in rows["id"].to_pylist():
            size = 3 if i == 4 and problem == "shapes" else 2
            row = {"pixels": np.full(size, i)}
            if i == 4 and problem == "keys":
                row["label"] = 1
            out.append(row)
        return out

    options = {"repair": lambda _, window: _ids(window)[0]} if mode == "fill" else {}
    dataset = _streaming(
        frames,
        plan,
        transform=transform,
        shared_rows=True,
        on_transform_error=mode,
        **options,
    )
    samples = [
        ("repaired", sample)
        if isinstance(sample, list)
        else ("built", sample["pixels"][:, 0].tolist())
        for sample in dataset
    ]
    bad = [2, 3, 4]
    assert samples == [
        ("repaired" if s in bad else "built", [s, s + 1, s + 2])
        for s in _expected_starts(3, 1)
        if mode == "fill" or s not in bad
    ]
    assert (dataset.rows_filled, dataset.rows_skipped) == (
        (3, 0) if mode == "fill" else (0, 3)
    )

    with pytest.raises(ValueError):
        list(_streaming(frames, plan, transform=transform, shared_rows=True))


def test_streaming_shared_rows_do_not_skip_a_wrong_return_type(frames):
    dataset = _streaming(
        frames,
        _streaming_plan(frames),
        transform=lambda rows: rows["id"].to_pylist(),
        shared_rows=True,
        on_transform_error="skip",
    )
    with pytest.raises(TypeError, match="one dict per row"):
        list(dataset)


def test_streaming_shared_rows_allow_other_keys_in_other_windows(frames):
    """Only frames of episode 12 have a label, and no window spans two episodes."""
    plan = permutation_builder(frames).windows(3, stride=1, key="episode").execute()
    calls = []

    def transform(rows):
        calls.append(rows["id"].to_pylist())
        return [
            {"id": row["id"], **({"label": 1} if row["episode"] == 12 else {})}
            for row in rows.to_pylist()
        ]

    samples = list(_streaming(frames, plan, transform=transform, shared_rows=True))
    assert samples == [
        {"id": [s, s + 1, s + 2], **({"label": [1, 1, 1]} if 12 <= s < 24 else {})}
        for s in _expected_starts(3, 1)
    ]
    # One fetch holds frames of both episode 11 and episode 12.
    assert any(11 in ids and 12 in ids for ids in calls)


@pytest.mark.parametrize("kind", ["numpy", "torch"])
def test_shared_rows_stack_only_windows_without_missing_values(tmp_path, kind):
    """Row 2 has no image. It is last, in the middle and first in windows 0 to 2."""
    if kind == "torch":
        full = pytest.importorskip("torch").full
    else:
        full = np.full
    data = pa.table({"id": range(6)})
    frames = lancedb.connect(tmp_path).create_table("frames", data)
    plan = permutation_builder(frames).windows(3, stride=1).execute()
    windows = Permutation.from_tables(frames, plan).with_shared_rows()
    batch = windows.map(
        lambda row: {"pixels": None if row["id"] == 2 else full((2,), row["id"])}
    ).take_offsets([0, 1, 2, 3])
    *with_missing, complete = [window["pixels"] for window in batch.assemble()]
    assert [
        [None if value is None else value.tolist() for value in pixels]
        for pixels in with_missing
    ] == [
        [[0, 0], [1, 1], None],
        [[1, 1], None, [3, 3]],
        [None, [3, 3], [4, 4]],
    ]
    assert all(isinstance(pixels, list) for pixels in with_missing)
    assert complete.shape == (3, 2)
    assert complete.tolist() == [[3, 3], [4, 4], [5, 5]]


@pytest.mark.parametrize("columns", [False, True])
@pytest.mark.parametrize("kind", ["numpy", "torch"])
def test_shared_rows_copy_arrays_that_are_not_stacked(tmp_path, kind, columns):
    """Changing a window in place does not change windows that share its rows."""
    if kind == "torch":
        full = pytest.importorskip("torch").full
    else:
        full = np.full
    data = pa.table({"id": range(4)})
    frames = lancedb.connect(tmp_path).create_table("frames", data)
    plan = permutation_builder(frames).windows(3, stride=1).execute()

    def decode(rows):
        # Without an image for row 2, no window can be one stacked array.
        ids = rows["id"].to_pylist()
        pixels = [None if i == 2 else full((2,), i) for i in ids]
        return {"pixels": pixels} if columns else [{"pixels": p} for p in pixels]

    windows = Permutation.from_tables(frames, plan).with_transform(decode)
    batch = windows.with_shared_rows().take_offsets([0, 1])

    def assemble():
        windows = batch.assemble()
        return windows["pixels"] if columns else [w["pixels"] for w in windows]

    first, second = assemble()
    assert first[1].tolist() == second[0].tolist() == [1, 1]
    first[1] += 10
    assert first[1].tolist() == [11, 11]
    assert second[0].tolist() == [1, 1]
    assert assemble()[0][1].tolist() == [1, 1]


def test_streaming_shared_rows_pass_every_error_of_a_window_to_the_handler(tmp_path):
    """Rows 3 and 4 fail in different ways, and only window [2, 3, 4] has row 4."""
    data = pa.table({"id": range(5)})
    frames = lancedb.connect(tmp_path).create_table("frames", data)
    plan = permutation_builder(frames).windows(3, stride=1).execute()

    def transform(rows):
        ids = rows["id"].to_pylist()
        if 3 in ids:
            raise ValueError("row 3")
        if 4 in ids:
            raise RuntimeError("row 4")
        return [{"id": i} for i in ids]

    def stream(handler):
        return _streaming(
            frames,
            plan,
            transform=transform,
            shared_rows=True,
            on_transform_error=handler,
        )

    with pytest.raises(RuntimeError, match="row 4"):
        list(stream(lambda error: isinstance(error, ValueError)))

    seen = []
    dataset = stream(lambda error: seen.append(str(error)) or True)
    assert list(dataset) == [{"id": [0, 1, 2]}]
    assert dataset.rows_skipped == 2
    # The whole fetch, then window [1, 2, 3], then both errors of window [2, 3, 4].
    assert seen == ["row 3", "row 3", "row 3", "row 4"]
