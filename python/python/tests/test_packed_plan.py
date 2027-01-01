# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import math
import pickle
from collections import Counter
from types import SimpleNamespace

import lancedb
import pyarrow as pa
import pytest

torch = pytest.importorskip("torch")

from lancedb import packed_plan  # noqa: E402
from lancedb.packed_plan import PackedPlanDataset  # noqa: E402
from utils import TableServer, mock_remote_tables  # noqa: E402

NUM_SLOTS = 4
NUM_STEPS = 5

PLAN_FIELDS = [
    pa.field("slot", pa.int16(), nullable=False),
    pa.field("step", pa.int32(), nullable=False),
    pa.field("row_id", pa.list_(pa.uint64()), nullable=False),
    # Columns the reader does not use are ignored.
    pa.field("notes", pa.binary()),
]


def _row_ids(table):
    rows = table.search().with_row_id(True).select(["id"]).limit(None).to_arrow()
    return dict(zip(rows["id"].to_pylist(), rows["_rowid"].to_pylist()))


def _bins(num_steps=NUM_STEPS, num_slots=NUM_SLOTS, split=0):
    """Two rows per bin, every id once; the last step cannot fill the last slot."""
    bins = {}
    next_id = 100 * split
    for step in range(num_steps):
        for slot in range(num_slots):
            if step == num_steps - 1 and slot == num_slots - 1:
                bins[(slot, step)] = []
                continue
            # Out of id order, so a reader that sorted rows would be caught.
            bins[(slot, step)] = [next_id + 1, next_id]
            next_id += 2
    return bins


def _plan_table(
    db, name, base, bins_by_split, *, num_slots=NUM_SLOTS, ids=None, **metadata
):
    ids = _row_ids(base) if ids is None else ids
    split_plan = len(bins_by_split) > 1
    rows = []
    for split, bins in bins_by_split.items():
        for (slot, step), batch in bins.items():
            row = {
                "slot": slot,
                "step": step,
                "row_id": [ids[i] for i in batch],
                "notes": None,
            }
            if split_plan:
                row["split_id"] = split
            rows.append(row)
    # Stored in no useful order: a reader has to sort by step.
    rows.reverse()
    fields = PLAN_FIELDS
    about = {
        "plan_format": "packed/2" if split_plan else "packed/1",
        "sample": "row",
        "num_slots": str(num_slots),
        "base_version": str(base.version),
    }
    if split_plan:
        fields = [pa.field("split_id", pa.uint64(), nullable=False), *fields]
        steps = [max(step for _, step in bins) + 1 for bins in bins_by_split.values()]
        about["split_steps"] = json.dumps(steps)
        about["num_steps"] = str(sum(steps))
    else:
        about["num_steps"] = str(NUM_STEPS)
    about.update(metadata)
    schema = pa.schema(fields, metadata=about)
    return db.create_table(name, pa.Table.from_pylist(rows, schema=schema))


@pytest.fixture
def tables(tmp_path):
    db = lancedb.connect(tmp_path)
    base = db.create_table(
        "frames",
        pa.table({"id": range(400), "label": [f"frame-{i}" for i in range(400)]}),
    )
    plan = _plan_table(db, "plan", base, {0: _bins()})
    return db, base, plan


def _read(dataset):
    return [
        (batch.step, batch.slot, batch.rows["id"].to_pylist(), batch.last_in_step)
        for batch in dataset
    ]


def _expected(slots, bins=None, start=(0, None)):
    bins = _bins() if bins is None else bins
    out = []
    first_step, first_slot = start
    for step in range(first_step, NUM_STEPS):
        for index, slot in enumerate(slots):
            if step == first_step and first_slot is not None and slot < first_slot:
                continue
            out.append((step, slot, bins[(slot, step)], index == len(slots) - 1))
    return out


def test_each_rank_reads_its_slots_in_step_order(tables):
    _, base, plan = tables
    for world_size in (1, 2, 4):
        share = NUM_SLOTS // world_size
        for rank in range(world_size):
            dataset = PackedPlanDataset(
                base, plan, rank=rank, world_size=world_size, columns=["id"]
            )
            slots = list(range(rank * share, (rank + 1) * share))
            assert dataset.slots == tuple(slots)
            assert dataset.num_slots == NUM_SLOTS
            assert dataset.num_steps == NUM_STEPS
            assert _read(dataset) == _expected(slots)


def test_empty_bin_has_the_selected_schema(tables):
    _, base, plan = tables
    dataset = PackedPlanDataset(
        base, plan, rank=3, world_size=4, columns=["label", "id"]
    )
    last = list(dataset)[-1]
    assert (last.step, last.slot) == (NUM_STEPS - 1, 3)
    assert last.rows.num_rows == 0
    assert last.rows.schema.names == ["label", "id"]


def test_batches_are_the_same_at_every_world_size(tables):
    _, base, plan = tables

    def by_bin(world_size):
        batches = {}
        for rank in range(world_size):
            dataset = PackedPlanDataset(base, plan, rank=rank, world_size=world_size)
            for batch in dataset:
                batches[(batch.step, batch.slot)] = batch.rows.to_pylist()
        return batches

    one = by_bin(1)
    assert len(one) == NUM_SLOTS * NUM_STEPS
    assert by_bin(2) == one
    assert by_bin(4) == one


def test_world_size_must_divide_slots(tables):
    _, base, plan = tables
    with pytest.raises(ValueError, match="must divide the plan's 4 slots"):
        PackedPlanDataset(base, plan, rank=0, world_size=3)


def test_resume_exactly_in_the_middle_of_a_step(tables):
    _, base, plan = tables
    dataset = PackedPlanDataset(base, plan, rank=1, world_size=2, columns=["id"])
    everything = _expected([2, 3])
    iterator = iter(dataset)
    consumed = [next(iterator) for _ in range(3)]
    # After step 1, slot 2: the next batch is step 1, slot 3.
    state = dataset.state_dict()
    assert (state["next_step"], state["next_slot"]) == (1, 3)
    assert dataset.state_dict(after=consumed[-1]) == state

    resumed = PackedPlanDataset(base, plan, rank=1, world_size=2, columns=["id"])
    resumed.load_state_dict(state)
    assert _read(resumed) == everything[3:]

    # Iterating again continues where the last iteration stopped.
    assert _read(dataset) == everything[3:]
    assert _read(dataset) == []
    assert dataset.state_dict()["next_step"] == NUM_STEPS


def test_resize_resumes_from_a_step_boundary(tables):
    _, base, plan = tables
    dataset = PackedPlanDataset(base, plan, rank=0, world_size=2, columns=["id"])
    batches = iter(dataset)
    first = [next(batches) for _ in range(3)]
    middle = dataset.state_dict()
    assert (middle["next_step"], middle["next_slot"]) == (1, 1)
    boundary = dataset.state_dict(after=first[1])
    assert first[1].last_in_step
    assert (boundary["next_step"], boundary["next_slot"]) == (1, None)

    # One rank owning every slot, and four ranks owning one each.
    for world_size in (1, 4):
        share = NUM_SLOTS // world_size
        for rank in range(world_size):
            resized = PackedPlanDataset(
                base, plan, rank=rank, world_size=world_size, columns=["id"]
            )
            resized.load_state_dict(boundary)
            slots = list(range(rank * share, (rank + 1) * share))
            assert _read(resized) == _expected(slots, start=(1, None))
            with pytest.raises(ValueError, match="middle of step 1"):
                resized.load_state_dict(middle)

    # The same world size but another rank cannot take a mid-step position.
    other = PackedPlanDataset(base, plan, rank=1, world_size=2)
    with pytest.raises(ValueError, match="middle of step 1"):
        other.load_state_dict(middle)


def test_pins_plan_and_base_versions(tables):
    db, base, plan = tables
    dataset = PackedPlanDataset(base, plan, rank=0, world_size=4, columns=["id"])
    state = dataset.state_dict()
    expected = _expected([0])

    # New versions of both tables change nothing for the dataset.
    base.delete("id < 50")
    plan.delete("step = 0")
    assert _read(dataset) == expected

    # A new dataset over the plan's new version is another plan.
    replanned = PackedPlanDataset(base, plan, rank=0, world_size=4)
    with pytest.raises(ValueError, match="the checkpoint is of plan"):
        replanned.load_state_dict(state)
    with pytest.raises(ValueError, match="exactly one row for each slot and step"):
        list(replanned)

    # Reading an earlier version takes a handle checked out to it.
    old_plan = db.open_table("plan")
    old_plan.checkout(state["plan_version"])
    again = PackedPlanDataset(base, old_plan, rank=0, world_size=4, columns=["id"])
    again.load_state_dict(state)
    assert _read(again) == expected


def test_missing_rows_stop_the_read(tmp_path):
    db = lancedb.connect(tmp_path)
    base = db.create_table("frames", pa.table({"id": range(400)}))
    ids = _row_ids(base)
    # The plan's version of the base has lost a row that slot 3 reads at step 0.
    base.delete("id = 7")
    plan = _plan_table(db, "plan", base, {0: _bins()}, ids=ids)
    dataset = PackedPlanDataset(base, plan, rank=3, world_size=4)
    with pytest.raises(ValueError, match="slot 3, step 0: read 1 of 2 rows"):
        list(dataset)
    # Other slots read as planned.
    assert len(list(PackedPlanDataset(base, plan, rank=2, world_size=4))) == NUM_STEPS


def test_splits(tmp_path):
    db = lancedb.connect(tmp_path)
    base = db.create_table("frames", pa.table({"id": range(400)}))
    train, validation = _bins(), _bins(num_steps=2, split=1)
    plan = _plan_table(
        db,
        "plan",
        base,
        {0: train, 1: validation},
        split_names=json.dumps(["train", "validation"]),
    )
    dataset = PackedPlanDataset(
        base, plan, rank=1, world_size=2, split="validation", columns=["id"]
    )
    assert dataset.num_steps == 2
    assert _read(dataset) == [
        (step, slot, validation[(slot, step)], slot == 3)
        for step in range(2)
        for slot in (2, 3)
    ]
    by_number = PackedPlanDataset(base, plan, rank=0, world_size=1, split=0)
    assert by_number.num_steps == NUM_STEPS
    assert len(list(by_number)) == NUM_SLOTS * NUM_STEPS

    with pytest.raises(ValueError, match="choose one with split="):
        PackedPlanDataset(base, plan)
    with pytest.raises(ValueError, match="no split named 'test'"):
        PackedPlanDataset(base, plan, split="test")
    with pytest.raises(ValueError, match="no split 2"):
        PackedPlanDataset(base, plan, split=2)


@pytest.mark.parametrize(
    ("metadata", "message"),
    [
        ({"plan_format": "packed/9"}, "format 'packed/9'"),
        ({"plan_format": "packed/2"}, "must have a 'split_id' column"),
        ({"sample": "window"}, "samples are 'window'"),
        ({"num_slots": "zero"}, "invalid 'num_slots'"),
    ],
)
def test_rejects_plans_it_cannot_read(tmp_path, metadata, message):
    db = lancedb.connect(tmp_path)
    base = db.create_table("frames", pa.table({"id": range(400)}))
    plan = _plan_table(db, "plan", base, {0: _bins()}, **metadata)
    with pytest.raises(ValueError, match=message):
        PackedPlanDataset(base, plan)


def test_rejects_other_columns(tmp_path):
    db = lancedb.connect(tmp_path)
    base = db.create_table("frames", pa.table({"id": range(4)}))
    about = {"num_slots": "1", "num_steps": "1"}
    wrong = pa.table(
        {"slot": [0], "step": [0], "row_id": [[0]]},
        schema=pa.schema(
            [
                ("slot", pa.int16()),
                ("step", pa.int32()),
                ("row_id", pa.list_(pa.int64())),
            ],
            metadata=about,
        ),
    )
    with pytest.raises(ValueError, match="'row_id' column must be a list of uint64"):
        PackedPlanDataset(base, db.create_table("wrong", wrong))
    with pytest.raises(TypeError, match="plan_table must be a LanceDB Table"):
        PackedPlanDataset(base, "plan")


def test_pickle_copies_no_rows_and_keeps_position(tables):
    _, base, plan = tables
    dataset = PackedPlanDataset(base, plan, rank=0, world_size=2, columns=["id"])
    iterator = iter(dataset)
    next(iterator)
    payload = pickle.dumps(dataset)
    assert len(payload) < 16 * 1024, len(payload)

    # Later writes to the plan's name do not reach the pickled copy.
    plan.delete("step = 0")
    restored = pickle.loads(payload)
    assert _read(restored) == _expected([0, 1], start=(0, 1))


# 5 workers neither divide the 4 slots nor are fewer than them.
@pytest.mark.parametrize("num_workers", [2, 5])
def test_dataloader_workers_keep_the_plan_order(tables, num_workers):
    _, base, plan = tables
    dataset = PackedPlanDataset(base, plan, rank=0, world_size=1, columns=["id"])
    loader = torch.utils.data.DataLoader(
        dataset,
        batch_size=None,
        num_workers=num_workers,
        multiprocessing_context="spawn",
    )
    batches = list(loader)
    assert [
        (batch.step, batch.slot, batch.rows["id"].to_pylist(), batch.last_in_step)
        for batch in batches
    ] == _expected([0, 1, 2, 3])

    # A worker's batch tells the parent where to resume.
    state = dataset.state_dict(after=batches[5])
    assert (state["next_step"], state["next_slot"]) == (1, 2)
    resumed = PackedPlanDataset(base, plan, rank=0, world_size=1, columns=["id"])
    resumed.load_state_dict(state)
    loader = torch.utils.data.DataLoader(
        resumed,
        batch_size=None,
        num_workers=num_workers,
        multiprocessing_context="spawn",
    )
    assert [(batch.step, batch.slot) for batch in loader] == [
        (step, slot) for step, slot, _, _ in _expected([0, 1, 2, 3], start=(1, 2))
    ]


def test_enterprise_tables(tables):
    _, base, plan = tables
    base_server, plan_server = TableServer(base), TableServer(plan)
    with mock_remote_tables(base_server, plan_server) as (remote_base, remote_plan):
        dataset = PackedPlanDataset(
            remote_base,
            remote_plan,
            rank=1,
            world_size=2,
            columns=["id"],
            steps_per_read=2,
        )
        iterator = iter(dataset)
        consumed = [next(iterator) for _ in range(3)]
        assert [(b.step, b.slot) for b in consumed] == [(0, 2), (0, 3), (1, 2)]
        state = dataset.state_dict()

        # Reopens both tables by reference and resumes exactly.
        restored = pickle.loads(pickle.dumps(dataset))
        assert _read(restored) == _expected([2, 3])[3:]
        resumed = PackedPlanDataset(
            remote_base, remote_plan, rank=1, world_size=2, columns=["id"]
        )
        resumed.load_state_dict(state)
        assert _read(resumed) == _expected([2, 3])[3:]

    # The plan is read for this rank's slots only, and at the pinned version of
    # each table.
    plan_reads = plan_server.query_bodies
    assert plan_reads
    for body in plan_reads:
        assert {slot for slot, _ in _plan_rows_read(plan, body)} <= {2, 3}, body
        assert body.get("version") == plan.version
    assert base_server.takes
    for body in base_server.takes:
        assert body.get("version") == base.version


def _plan_rows_read(plan, body):
    """The (slot, step) rows of the plan that one query to the server selects."""
    rows = (
        plan.search()
        .where(body["filter"])
        .select(["slot", "step"])
        .limit(None)
        .to_arrow()
    )
    return list(zip(rows["slot"].to_pylist(), rows["step"].to_pylist()))


@pytest.mark.parametrize("num_workers", [1, 2, 3, 5])
def test_each_plan_row_is_read_once_in_one_query_per_block(
    tables, monkeypatch, num_workers
):
    _, base, plan = tables
    base_server, plan_server = TableServer(base), TableServer(plan)
    with mock_remote_tables(base_server, plan_server) as (remote_base, remote_plan):
        dataset = PackedPlanDataset(
            remote_base,
            remote_plan,
            rank=1,
            world_size=2,
            columns=["id"],
            steps_per_read=2,
        )
        streams, reads = [], []
        for worker_id in range(num_workers):
            worker = SimpleNamespace(id=worker_id, num_workers=num_workers)
            monkeypatch.setattr(packed_plan, "get_worker_info", lambda w=worker: w)
            before = len(plan_server.query_bodies)
            streams.append(_read(dataset))
            reads.append(plan_server.query_bodies[before:])

    # A DataLoader takes one batch from each worker in turn.
    interleaved = [
        stream[turn]
        for turn in range(max(map(len, streams)))
        for stream in streams
        if turn < len(stream)
    ]
    assert interleaved == _expected([2, 3])

    rows_read = Counter(
        row
        for worker_reads in reads
        for body in worker_reads
        for row in _plan_rows_read(plan, body)
    )
    assert rows_read == Counter(
        (slot, step) for slot in (2, 3) for step in range(NUM_STEPS)
    )
    # Without workers, a block of two steps of both slots takes one query.
    if num_workers == 1:
        assert len(reads[0]) == math.ceil(NUM_STEPS / 2)
    for worker_reads in reads:
        assert len(worker_reads) <= math.ceil(NUM_STEPS / 2)


def test_memory_plan_is_read_from_one_snapshot():
    """Writes to an in-memory plan after the dataset is created do not change
    its batches, as for a plan in storage."""
    db = lancedb.connect("memory://")
    base = db.create_table("base", pa.table({"id": [10, 11]}))
    bins = {(0, 0): [10], (0, 1): [11]}
    plan = _plan_table(db, "plan", base, {0: bins}, num_slots=1, num_steps="2")
    it = iter(PackedPlanDataset(base, plan, rank=0, world_size=1, steps_per_read=1))
    assert next(it).rows["id"].to_pylist() == [10]
    plan.update(where="step = 1", values_sql={"row_id": f"[{_row_ids(base)[10]}]"})
    second = next(it).rows["id"].to_pylist()
    assert second == [11], second


def test_empty_batch_of_a_nested_projection_has_the_batch_schema():
    db = lancedb.connect("memory://")
    base = db.create_table("base", pa.table({"id": [0], "nested": [{"z": 1}]}))
    bins = {(0, 0): [0], (0, 1): []}
    plan = _plan_table(db, "plan", base, {0: bins}, num_slots=1, num_steps="2")
    it = iter(PackedPlanDataset(base, plan, rank=0, world_size=1, columns=["nested.z"]))
    first = next(it).rows
    assert first.num_rows == 1
    empty = next(it).rows
    assert empty.num_rows == 0 and empty.schema == first.schema


def test_checkpoint_rejects_a_different_base(tables):
    db, base, plan = tables
    source = PackedPlanDataset(base, plan, rank=0, world_size=4, columns=["id"])
    next(iter(source))
    state = source.state_dict()
    other = db.create_table("other", pa.table({"id": range(1000, 1400)}))
    target = PackedPlanDataset(other, plan, rank=0, world_size=4, columns=["id"])
    with pytest.raises(ValueError, match="differs in tables"):
        target.load_state_dict(state)


def test_checkpoint_rejects_a_same_named_plan_elsewhere_or_a_recreated_base(
    tables, tmp_path
):
    db, base, plan = tables
    source = PackedPlanDataset(base, plan, rank=0, world_size=4, columns=["id"])
    next(iter(source))
    state = source.state_dict()

    # The same plan and base, written to another database at the same versions.
    elsewhere = lancedb.connect(tmp_path / "elsewhere")
    other_base = elsewhere.create_table("frames", base.to_arrow())
    other_plan = elsewhere.create_table("plan", plan.to_arrow())
    assert (other_base.version, other_plan.version) == (base.version, plan.version)
    target = PackedPlanDataset(
        other_base, other_plan, rank=0, world_size=4, columns=["id"]
    )
    with pytest.raises(ValueError, match="differs in tables"):
        target.load_state_dict(state)

    # The base dropped and created again, at the same version and with the same
    # rows.
    rows = base.to_arrow()
    db.drop_table("frames")
    recreated = db.create_table("frames", rows)
    assert recreated.version == base.version
    target = PackedPlanDataset(recreated, plan, rank=0, world_size=4, columns=["id"])
    with pytest.raises(ValueError, match="differs in tables"):
        target.load_state_dict(state)


@pytest.mark.parametrize("rte_on", ["base", "plan"])
def test_packed_plan_reads_the_published_rte_base(tmp_path, rte_on):
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    base = db.create_table("base", pa.table({"id": range(400)}, schema=schema))
    ids = _row_ids(base)
    if rte_on == "base":
        base.set_unenforced_primary_key("id")
        base.enable_rte(lancedb.RTEWriteSpec.unsharded())
    plan = _plan_table(db, "plan", base, {0: _bins()}, ids=ids)
    if rte_on == "plan":
        plan.set_unenforced_primary_key("step")
        plan.enable_rte(lancedb.RTEWriteSpec.unsharded())
    batch = next(iter(PackedPlanDataset(base, plan, rank=0, world_size=4)))
    assert batch.rows["id"].to_pylist() == [1, 0]


def test_empty_nested_projection_reads_published_rte_schema(tmp_path):
    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("nested", pa.struct([pa.field("z", pa.int64())])),
        ]
    )
    base = db.create_table(
        "base", pa.table({"id": [0], "nested": [{"z": 1}]}, schema=schema)
    )
    ids = _row_ids(base)
    base.set_unenforced_primary_key("id")
    base.enable_rte(lancedb.RTEWriteSpec.unsharded())
    plan = _plan_table(
        db, "plan", base, {0: {(0, 0): []}}, ids=ids, num_slots=1, num_steps="1"
    )
    batch = next(
        iter(PackedPlanDataset(base, plan, rank=0, world_size=1, columns=["nested.z"]))
    )
    assert batch.rows.num_rows == 0
