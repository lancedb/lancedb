# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Permutations whose samples are windows of rows, on embedded and remote tables."""

import contextlib
import pickle

import lancedb
import pyarrow as pa
import pytest
from lancedb.permutation import Permutation, Permutations, permutation_builder

from utils import TableServer, mock_remote_table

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


def _ids(window: pa.RecordBatch) -> list[int]:
    return window.column("id").to_pylist()


def _windows(frames, plan, split=0) -> Permutation:
    return Permutation.from_tables(frames, plan, split).with_format("arrow")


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

    items = windows.__getitems__(list(range(len(windows))))
    assert [_ids(item) for item in items] == [
        list(range(start, start + length)) for start in starts
    ]
    assert all(len(set(item["episode"].to_pylist())) == 1 for item in items)


def test_each_item_is_one_window(frames):
    """The transform sees one window at a time, however windows are read."""
    plan = permutation_builder(frames).windows(3, key="episode").execute()
    calls = []

    def transform(window):
        calls.append(window.num_rows)
        return _ids(window)

    windows = Permutation.from_tables(frames, plan).with_transform(transform)
    assert windows[1] == [3, 4, 5]
    assert windows[-1] == [36, 37, 38]
    assert windows.__getitems__([2, 0]) == [[6, 7, 8], [0, 1, 2]]
    assert windows.take_offsets([0]) == [[0, 1, 2]]
    assert calls == [3] * 5

    batches = list(windows.iter(batch_size=5))
    assert [len(batch) for batch in batches] == [5, 5, 3]
    assert [item for batch in batches for item in batch] == windows.__getitems__(
        range(13)
    )
    assert [len(b) for b in windows.iter(batch_size=5, skip_last_batch=True)] == [5, 5]
    with pytest.raises(IndexError):
        windows[13]
    with pytest.raises(Exception, match="outside the permutation window"):
        windows.__getitems__([13])


def test_default_format_and_projection(frames):
    plan = permutation_builder(frames).windows(1, key="episode").execute()
    windows = Permutation.from_tables(frames, plan)
    # A one-row window is still a window, not a bare row.
    assert windows[0] == [{"episode": 10, "t": 0, "id": 0}]
    doubled = windows.select_columns({"twice": "id * 2"})
    assert doubled[3] == [{"twice": 6}]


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
    window = pa.Table.from_batches([windows[1]])
    assert window["doc"].to_pylist() == docs[2:]
    take = table.take_offsets([2, 3]).select(projection).to_arrow()
    assert window.schema.equals(take.schema, check_metadata=True)
    assert window.equals(take)


def test_skip_and_take_count_windows(frames):
    plan = permutation_builder(frames).windows(4, stride=2, key="episode").execute()
    windows = _windows(frames, plan)
    everything = [_ids(w) for w in windows.__getitems__(range(len(windows)))]
    part = windows.with_skip(2).with_take(3)
    assert len(part) == 3
    assert [_ids(w) for w in part.__getitems__([0, 1, 2])] == everything[2:5]
    assert _ids(part[-1]) == everything[4]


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
        _ids(window)[0]
        for part in (train, val)
        for window in part.__getitems__(range(len(part)))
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
        for item in windows.__getitems__(range(len(windows))):
            for episode in item["episode"].to_pylist():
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
    items = _windows(frames, plan).__getitems__(range(plan.count_rows()))
    assert [item["t"].to_pylist() for item in items] == [
        # episode 10 has t = 1..8, 11 has 1..2, 13 has 1..5, 14 has 1..9
        *([t, t + 1] for t in (1, 3, 5, 7)),
        [1, 2],
        *([t, t + 1] for t in (1, 3)),
        *([t, t + 1] for t in (1, 3, 5, 7)),
    ]


def test_windows_from_table(frames, tmp_path):
    episodes, first = [], 0
    for episode, length in EPISODES.items():
        split = int(episode == 12)
        episodes.append(
            {"episode": episode, "from": first, "to": first + length, "split": split}
        )
        first += length
    listing = lancedb.connect(tmp_path / "meta").create_table("episodes", episodes)
    plan = (
        permutation_builder(frames)
        .windows_from_table(listing, start="from", length="`to` - `from`")
        .split_calculated("split")
        .shuffle(seed=1)
        .execute()
    )
    train = _windows(frames, plan, 0)
    # Whole episodes, of different lengths.
    assert sorted(train[i].num_rows for i in range(len(train))) == [3, 6, 9, 10]
    assert _windows(frames, plan, 1)[0]["t"].to_pylist() == list(range(12))

    with pytest.raises(ValueError, match="window_start must be an integer"):
        permutation_builder(frames).windows_from_table(
            listing, start="`from` * 0.5", length="`to` - `from`"
        ).execute()


def test_builder_rejects_invalid_windows(frames):
    with pytest.raises(ValueError, match="length"):
        permutation_builder(frames).windows(0)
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
            before = [_ids(w) for w in _windows(frames, plan).__getitems__(range(8))]
            table.delete("t < 2")
            table.optimize()
            after = _windows(frames, plan)
            assert after.base_version is not None
            assert [_ids(w) for w in after.__getitems__(range(8))] == before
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

    unversioned = plan.to_arrow().replace_schema_metadata(None)
    stripped = lancedb.connect("memory://").create_table("plan", unversioned)
    with pytest.raises(ValueError, match="base_version"):
        Permutation.from_tables(table, stripped)


def test_missing_remote_row_raises(tmp_path):
    table = lancedb.connect(tmp_path).create_table("frames", _frames())
    with mock_remote_table(TableServer(table, missing=[5])) as remote:
        plan = permutation_builder(remote).windows(3).execute()
        windows = _windows(remote, plan)
        assert _ids(windows[0]) == [0, 1, 2]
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
    before = [_ids(w) for w in windows.__getitems__(range(len(windows)))]
    table.delete("t = 0")
    copy = pickle.loads(pickle.dumps(windows))
    assert [_ids(w) for w in copy.__getitems__(range(len(copy)))] == before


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
    assert [_ids(w) for w in copy.__getitems__(range(8))] == [
        _ids(w) for w in windows.__getitems__(range(8))
    ]


def test_dataloader_over_windows(frames):
    """The end-to-end example: shuffled, collated windows from a DataLoader."""
    torch = pytest.importorskip("torch")
    plan = permutation_builder(frames).windows(3, stride=1, key="episode").execute()
    windows = Permutation.from_tables(frames, plan).with_format("torch_dict")
    sampler = torch.utils.data.BatchSampler(
        torch.utils.data.RandomSampler(
            windows, generator=torch.Generator().manual_seed(0)
        ),
        batch_size=4,
        drop_last=False,
    )
    seen = []
    for batch in torch.utils.data.DataLoader(windows, batch_sampler=sampler):
        ids = batch["id"]
        assert ids.shape[1] == 3 and ids.shape[0] <= 4
        assert (ids[:, 1:] - ids[:, :-1] == 1).all()
        assert (batch["episode"] == batch["episode"][:, :1]).all()
        seen += ids[:, 0].tolist()
    assert sorted(seen) == _expected_starts(3, 1)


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
    assert samples == [_ids(half[i]) for i in range(len(halves[0])) for half in halves]
    rows = next(iter(_streaming(frames, plan, transform=None)))
    assert [row["id"] for row in rows] == samples[0]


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

    def transform(window):
        if 4 in _ids(window):
            raise RuntimeError("bad window")
        return _ids(window)

    repaired = _streaming(
        frames,
        plan,
        transform=transform,
        on_transform_error="fill",
        repair=lambda error, window: ["repaired", window.num_rows],
    )
    samples = list(repaired)
    assert samples[0] == [0, 1, 2]
    assert samples[1] == ["repaired", 3]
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
