# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Tests for elastic dataloader properties.

Two properties are verified:

1. **Elastic determinism** — for a fixed (num_splits, shuffle_seed, epoch), the
   set of samples that forms each global training step is identical regardless of
   the training topology (world_size).  This mirrors the MDS guarantee described
   in dataloader.md: "the global batch at a given step will always contain the
   same samples."

2. **Resumability** — after calling state_dict() and load_state_dict(), a fresh
   dataset continues from exactly where the previous run stopped: no sample is
   skipped, no sample is repeated.  The checkpoint is topology-independent (it
   captures per-split consumption counts), so resumption works even when
   world_size changes between runs.

Most tests use explicit rank / world_size constructor parameters rather than
torch.distributed, so they run in a single process without a distributed process
group.  The rank_safety tests spawn real gloo ranks.  The import guard below
causes the whole module to be skipped when lancedb.streaming does not yet exist,
which keeps CI green while the implementation is in progress.

Parameters used throughout:
  NUM_ROWS        = 120   (divisible by all tested world_sizes and num_splits)
  NUM_SPLITS      = 12    (divides cleanly by world_sizes 1,2,3,4,6,12)
  GLOBAL_BATCH_SIZE = 12  (= num_splits → each split contributes 1 sample/step)
  STEPS_PER_EPOCH = 10    (= NUM_ROWS / GLOBAL_BATCH_SIZE)
"""

import contextlib
import dataclasses
import functools
import json
import logging
import multiprocessing as mp
import os
import pickle
import sys
import threading
import warnings
from unittest.mock import patch

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from utils import (
    MockPermutationServer,
    assert_server_safe_row_id_requests,
    mock_remote_table,
    parse_in_list,
)

torch = pytest.importorskip("torch")
streaming = pytest.importorskip("lancedb.streaming")
StreamingDataset = streaming.StreamingDataset
StreamingDataLoader = streaming.StreamingDataLoader

# ---------------------------------------------------------------------------
# Dataset parameters
# ---------------------------------------------------------------------------

NUM_ROWS = 120
NUM_SPLITS = 12
GLOBAL_BATCH_SIZE = NUM_SPLITS  # one sample per split per step
STEPS_PER_EPOCH = NUM_ROWS // GLOBAL_BATCH_SIZE  # = 10
SHUFFLE_SEED = 42

# world_sizes compatible with NUM_SPLITS (i.e. NUM_SPLITS % world_size == 0)
COMPATIBLE_WORLD_SIZES = [1, 2, 3, 4, 6, 12]

# Parameters for the "large global batch" tests where global_batch_size is a
# multiple of num_splits rather than equal to it.  Using 3× gives 3 samples per
# split per step, which exercises the path where each rank drains more than one
# sample per split per global step.
LARGE_GLOBAL_BATCH_SIZE = 36  # = 3 * NUM_SPLITS
LARGE_NUM_ROWS = 360  # must be divisible by LARGE_GLOBAL_BATCH_SIZE (360/36=10)

# (world_size, num_workers) pairs used in multi-worker tests.
# Constraint: num_splits % (world_size * num_workers) == 0, i.e. world_size *
# num_workers must divide NUM_SPLITS (12).
MULTI_WORKER_TOPOLOGIES = [
    (1, 2),
    (1, 3),
    (1, 4),
    (2, 2),
    (2, 3),
]


@dataclasses.dataclass
class FakeWorkerInfo:
    """Stand-in for torch.utils.data.WorkerInfo, accepted by worker_info_override.

    Mirrors the attributes that StreamingDataset reads from the real WorkerInfo:
      id          — this worker's index (0-based)
      num_workers — total workers for this rank's DataLoader
    """

    id: int
    num_workers: int


def _collate_with_first_batch_error(samples):
    ids = [sample["id"] for sample in samples]
    if ids == [0, 1]:
        raise ValueError("first batch fails")
    return ids


def _collate_with_first_batch_stop(samples):
    ids = [sample["id"] for sample in samples]
    if ids == [0, 1]:
        raise StopIteration("first batch stopped")
    return ids


def _collate_with_first_batch_interrupt(samples):
    ids = [sample["id"] for sample in samples]
    if ids == [0, 1]:
        raise KeyboardInterrupt("first batch interrupted")
    return ids


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def lance_table(tmp_path):
    """A simple LanceDB table with integer IDs 0 .. NUM_ROWS-1."""
    db = lancedb.connect(tmp_path)
    return db.create_table("data", pa.table({"id": list(range(NUM_ROWS))}))


@pytest.fixture
def lance_table_large(tmp_path):
    """A larger table for tests where global_batch_size > num_splits.

    Uses LARGE_NUM_ROWS rows.
    """
    db = lancedb.connect(tmp_path)
    return db.create_table("data", pa.table({"id": list(range(LARGE_NUM_ROWS))}))


# ---------------------------------------------------------------------------
# Simulation helpers
# ---------------------------------------------------------------------------


def _make_dataset(
    table,
    rank: int,
    world_size: int,
    *,
    num_splits: int = NUM_SPLITS,
    shuffle_seed: int = SHUFFLE_SEED,
    epoch: int = 0,
    worker_info_override: FakeWorkerInfo | None = None,
) -> StreamingDataset:
    """Create a StreamingDataset configured for a specific rank in a simulated
    distributed run.  rank and world_size are passed explicitly so we do not
    need an actual torch.distributed process group.

    Pass worker_info_override to simulate a specific DataLoader worker without
    spawning real worker processes.
    """
    return StreamingDataset(
        table,
        num_splits=num_splits,
        shuffle_seed=shuffle_seed,
        epoch=epoch,
        rank=rank,
        world_size=world_size,
        worker_info_override=worker_info_override,
    )


def _collect_global_batches(
    table,
    world_size: int,
    *,
    num_splits: int = NUM_SPLITS,
    global_batch_size: int = GLOBAL_BATCH_SIZE,
    shuffle_seed: int = SHUFFLE_SEED,
    epoch: int = 0,
) -> list[frozenset[int]]:
    """Drain a full epoch and return one frozenset of sample IDs per global step.

    Each rank is represented by one StreamingDataset.  A "global step" consumes
    (global_batch_size // world_size) samples from every rank, so the global batch
    at step k is the union of all per-rank micro-batches at that step.  frozensets
    are used so comparisons are order-independent within a batch.

    global_batch_size must be a multiple of num_splits (each split contributes
    global_batch_size // num_splits samples per step).

    Raises AssertionError if the per-rank iterators exhaust at different times,
    which would indicate a padding/truncation bug in the implementation.
    """
    assert num_splits % world_size == 0, (
        f"world_size={world_size} does not divide num_splits={num_splits}"
    )
    assert global_batch_size % num_splits == 0, (
        f"global_batch_size={global_batch_size} is not a multiple of "
        f"num_splits={num_splits}"
    )
    micro = global_batch_size // world_size  # samples per rank per global step

    datasets = [
        _make_dataset(
            table,
            rank,
            world_size,
            num_splits=num_splits,
            shuffle_seed=shuffle_seed,
            epoch=epoch,
        )
        for rank in range(world_size)
    ]
    iters = [iter(ds) for ds in datasets]

    _STOP = object()
    global_batches: list[frozenset[int]] = []
    while True:
        step_samples: set[int] = set()
        exhausted = 0
        for it in iters:
            for _ in range(micro):
                val = next(it, _STOP)
                if val is _STOP:
                    exhausted += 1
                    break
                step_samples.add(val["id"])
        if exhausted == len(iters):
            # All iterators exhausted at the same step — end of epoch.
            break
        assert exhausted == 0, (
            "Rank iterators exhausted at different steps. "
            "StreamingDataset must produce equal-length sequences across ranks."
        )
        global_batches.append(frozenset(step_samples))

    return global_batches


def _advance_and_checkpoint(
    table,
    world_size: int,
    steps: int,
    *,
    num_splits: int = NUM_SPLITS,
    global_batch_size: int = GLOBAL_BATCH_SIZE,
    shuffle_seed: int = SHUFFLE_SEED,
    epoch: int = 0,
) -> tuple[list[frozenset[int]], dict]:
    """Run `steps` global steps, then snapshot the dataset state.

    Returns (batches_consumed, checkpoint) where checkpoint is the state_dict
    from rank 0's dataset.  Every rank takes the same number of steps here, so
    rank 0's estimates for the splits it does not own are also right.
    """
    assert num_splits % world_size == 0
    assert global_batch_size % num_splits == 0
    micro = global_batch_size // world_size

    datasets = [
        _make_dataset(
            table,
            rank,
            world_size,
            num_splits=num_splits,
            shuffle_seed=shuffle_seed,
            epoch=epoch,
        )
        for rank in range(world_size)
    ]
    iters = [iter(ds) for ds in datasets]

    seen: list[frozenset[int]] = []
    for _ in range(steps):
        step_samples: set[int] = set()
        for it in iters:
            for _ in range(micro):
                step_samples.add(next(it)["id"])
        seen.append(frozenset(step_samples))

    checkpoint = datasets[0].state_dict()
    return seen, checkpoint


def _resume_and_collect(
    table,
    world_size: int,
    checkpoint: dict,
    *,
    num_splits: int = NUM_SPLITS,
    global_batch_size: int = GLOBAL_BATCH_SIZE,
    shuffle_seed: int = SHUFFLE_SEED,
    epoch: int = 0,
) -> list[frozenset[int]]:
    """Create fresh datasets, load checkpoint, and drain to epoch end.

    world_size may differ from the run that produced the checkpoint,
    exercising the elastic-resume path.
    """
    assert num_splits % world_size == 0
    assert global_batch_size % num_splits == 0
    micro = global_batch_size // world_size

    datasets = [
        _make_dataset(
            table,
            rank,
            world_size,
            num_splits=num_splits,
            shuffle_seed=shuffle_seed,
            epoch=epoch,
        )
        for rank in range(world_size)
    ]
    for ds in datasets:
        ds.load_state_dict(checkpoint)

    iters = [iter(ds) for ds in datasets]
    _STOP2 = object()
    remaining: list[frozenset[int]] = []
    while True:
        step_samples: set[int] = set()
        exhausted = 0
        for it in iters:
            for _ in range(micro):
                val = next(it, _STOP2)
                if val is _STOP2:
                    exhausted += 1
                    break
                step_samples.add(val["id"])
        if exhausted == len(iters):
            break
        assert exhausted == 0
        remaining.append(frozenset(step_samples))

    return remaining


# ---------------------------------------------------------------------------
# Elastic determinism tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("world_size", COMPATIBLE_WORLD_SIZES)
def test_elastic_det_full_coverage(lance_table, world_size):
    """Every sample ID appears exactly once across all steps of an epoch."""
    batches = _collect_global_batches(lance_table, world_size)
    all_seen = sorted(sid for b in batches for sid in b)
    assert all_seen == list(range(NUM_ROWS)), (
        f"world_size={world_size}: expected IDs 0..{NUM_ROWS - 1} but got {all_seen}"
    )


@pytest.mark.parametrize("world_size", COMPATIBLE_WORLD_SIZES)
def test_elastic_det_correct_step_count(lance_table, world_size):
    """Number of global steps equals NUM_ROWS // GLOBAL_BATCH_SIZE."""
    batches = _collect_global_batches(lance_table, world_size)
    assert len(batches) == STEPS_PER_EPOCH, (
        f"world_size={world_size}: expected {STEPS_PER_EPOCH} steps, got {len(batches)}"
    )


@pytest.mark.parametrize("world_size", COMPATIBLE_WORLD_SIZES)
def test_elastic_det_no_intra_batch_duplicates(lance_table, world_size):
    """Within a single global batch, every sample ID is distinct."""
    batches = _collect_global_batches(lance_table, world_size)
    for step, batch in enumerate(batches):
        assert len(batch) == GLOBAL_BATCH_SIZE, (
            f"world_size={world_size} step {step}: "
            f"expected {GLOBAL_BATCH_SIZE} samples, got {len(batch)}"
        )


def test_elastic_det_same_batches_across_world_sizes(lance_table):
    """The global batch at each step is identical for every compatible world_size.

    This is the core elastic-determinism guarantee from the design doc.
    """
    reference = _collect_global_batches(lance_table, world_size=1)
    for ws in COMPATIBLE_WORLD_SIZES[1:]:
        batches = _collect_global_batches(lance_table, world_size=ws)
        assert len(batches) == len(reference), (
            f"world_size={ws} produced {len(batches)} steps; "
            f"world_size=1 produced {len(reference)}"
        )
        for step, (ref_batch, batch) in enumerate(zip(reference, batches)):
            assert ref_batch == batch, (
                f"Global batch at step {step} differs between world_size=1 and "
                f"world_size={ws}.\n"
                f"  world_size=1  → {sorted(ref_batch)}\n"
                f"  world_size={ws} → {sorted(batch)}"
            )


@pytest.mark.parametrize("world_size", COMPATIBLE_WORLD_SIZES)
def test_elastic_det_reproducible(lance_table, world_size):
    """Two independent runs with the same parameters produce identical epochs."""
    batches_a = _collect_global_batches(lance_table, world_size)
    batches_b = _collect_global_batches(lance_table, world_size)
    assert batches_a == batches_b, (
        f"world_size={world_size}: second run produced different batches"
    )


@pytest.mark.parametrize("epoch_a,epoch_b", [(0, 1), (1, 2), (0, 2)])
def test_elastic_det_different_epochs_differ(lance_table, epoch_a, epoch_b):
    """Different epochs use different shuffles and therefore produce different
    step sequences.  (Both cover all samples; they just appear in different order.)
    """
    batches_a = _collect_global_batches(lance_table, world_size=1, epoch=epoch_a)
    batches_b = _collect_global_batches(lance_table, world_size=1, epoch=epoch_b)
    # Same set of samples overall...
    assert sorted(sid for b in batches_a for sid in b) == list(range(NUM_ROWS))
    assert sorted(sid for b in batches_b for sid in b) == list(range(NUM_ROWS))
    # ...but a different step-by-step ordering.
    assert batches_a != batches_b, (
        f"Epoch {epoch_a} and epoch {epoch_b} produced identical step sequences; "
        "shuffle_seed should incorporate the epoch number."
    )


def test_elastic_det_different_seeds_differ(lance_table):
    """Different shuffle seeds produce different sample orderings."""
    batches_seed0 = _collect_global_batches(lance_table, world_size=1, shuffle_seed=0)
    batches_seed1 = _collect_global_batches(lance_table, world_size=1, shuffle_seed=1)
    assert batches_seed0 != batches_seed1, (
        "Different shuffle_seed values must produce different sample orderings."
    )


# ---------------------------------------------------------------------------
# Resumability tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "checkpoint_at_step", [0, 1, 4, STEPS_PER_EPOCH - 1, STEPS_PER_EPOCH]
)
def test_resumability_same_world_size(lance_table, checkpoint_at_step):
    """Resuming on the same world_size produces the same global batches as a
    reference full-epoch run, split at the checkpoint step.

    Combined (before + after resume):
    - No sample is repeated.
    - No sample is skipped.
    - Each global batch matches the reference exactly.
    """
    world_size = 2
    reference = _collect_global_batches(lance_table, world_size)

    seen_before, checkpoint = _advance_and_checkpoint(
        lance_table, world_size, checkpoint_at_step
    )
    seen_after = _resume_and_collect(lance_table, world_size, checkpoint)

    # Correct total number of steps.
    assert len(seen_before) + len(seen_after) == STEPS_PER_EPOCH, (
        f"Expected {STEPS_PER_EPOCH} total steps; "
        f"got {len(seen_before)} + {len(seen_after)}"
    )

    # Each pre-checkpoint batch matches the reference.
    for step, (ref, got) in enumerate(zip(reference, seen_before)):
        assert ref == got, (
            f"Pre-checkpoint batch {step} doesn't match reference.\n"
            f"  reference: {sorted(ref)}\n"
            f"  got:       {sorted(got)}"
        )

    # Each post-resume batch matches the reference (continuing from
    # checkpoint_at_step).
    for offset, (ref, got) in enumerate(
        zip(reference[checkpoint_at_step:], seen_after)
    ):
        step = checkpoint_at_step + offset
        assert ref == got, (
            f"Post-resume batch {step} doesn't match reference.\n"
            f"  reference: {sorted(ref)}\n"
            f"  got:       {sorted(got)}"
        )

    # Full coverage: every sample seen exactly once.
    all_seen = sorted(sid for b in seen_before + seen_after for sid in b)
    assert all_seen == list(range(NUM_ROWS))


@pytest.mark.parametrize(
    "initial_world_size,resume_world_size",
    [
        (1, 2),
        (1, 4),
        (1, 12),
        (2, 1),
        (2, 4),
        (4, 2),
        (4, 1),
        (3, 6),
        (6, 3),
        (12, 1),
    ],
)
def test_resumability_elastic_world_size_change(
    lance_table, initial_world_size, resume_world_size
):
    """Resuming on a *different* world_size (elastic resume) produces the same
    global batches as the reference epoch for both the pre- and post-checkpoint
    phases.  No sample is skipped or repeated.

    This is the central elastic-resume guarantee: because state is stored
    per-split (not per-rank), the checkpoint is topology-independent.
    """
    checkpoint_at_step = 4
    reference = _collect_global_batches(lance_table, world_size=initial_world_size)

    seen_before, checkpoint = _advance_and_checkpoint(
        lance_table, initial_world_size, checkpoint_at_step
    )
    seen_after = _resume_and_collect(lance_table, resume_world_size, checkpoint)

    # Pre-checkpoint batches match reference.
    for step, (ref, got) in enumerate(zip(reference, seen_before)):
        assert ref == got, (
            f"Pre-checkpoint batch {step} differs "
            f"(initial_world_size={initial_world_size}).\n"
            f"  reference: {sorted(ref)}\n"
            f"  got:       {sorted(got)}"
        )

    # Post-resume batches match reference (elastic determinism also holds
    # for the resumed phase with the new world_size).
    for offset, (ref, got) in enumerate(
        zip(reference[checkpoint_at_step:], seen_after)
    ):
        step = checkpoint_at_step + offset
        assert ref == got, (
            f"Post-resume batch {step} differs "
            f"(resume_world_size={resume_world_size}).\n"
            f"  reference: {sorted(ref)}\n"
            f"  got:       {sorted(got)}"
        )

    # No overlap and full coverage.
    before_ids = {sid for b in seen_before for sid in b}
    after_ids = {sid for b in seen_after for sid in b}
    assert before_ids.isdisjoint(after_ids), (
        f"Samples seen before and after resume overlap: "
        f"{sorted(before_ids & after_ids)}"
    )
    assert before_ids | after_ids == set(range(NUM_ROWS)), (
        f"Not all samples covered. Missing: "
        f"{sorted(set(range(NUM_ROWS)) - (before_ids | after_ids))}"
    )


def test_resumability_state_dict_is_topology_independent(lance_table):
    """When every rank has taken the same number of steps, state_dict() must be
    identical across ranks, except for ``rank`` and ``owned_splits``.
    """
    checkpoint_at_step = 4
    world_size = 4
    micro = NUM_SPLITS // world_size

    datasets = [
        _make_dataset(lance_table, rank, world_size) for rank in range(world_size)
    ]
    iters = [iter(ds) for ds in datasets]

    for _ in range(checkpoint_at_step):
        for it in iters:
            for _ in range(micro):
                next(it)

    state_dicts = [ds.state_dict() for ds in datasets]
    for state in state_dicts:
        del state["rank"], state["owned_splits"]
    for rank in range(1, world_size):
        assert state_dicts[rank] == state_dicts[0], (
            f"state_dict from rank {rank} differs from rank 0.\n"
            f"  rank 0:    {state_dicts[0]}\n"
            f"  rank {rank}: {state_dicts[rank]}"
        )


def test_one_ranks_state_resumes_every_rank_in_lockstep(lance_table):
    """Rank 0's unmerged state is enough when both ranks took the same steps."""
    world_size, steps = 2, 4
    rows = steps * NUM_SPLITS // world_size
    states = [
        _checkpoint_after(_make_dataset(lance_table, rank, world_size), rows)
        for rank in range(world_size)
    ]
    for rank in range(world_size):
        expected = _samples(_make_dataset(lance_table, rank, world_size))[rows:]
        resumed = _make_dataset(lance_table, rank, world_size)
        resumed.load_state_dict(states[0])
        assert _samples(resumed) == expected


def test_resumability_round_trip_is_deterministic(lance_table):
    """Loading the same checkpoint twice produces identical post-resume sequences."""
    world_size = 2
    checkpoint_at_step = 3

    _, checkpoint = _advance_and_checkpoint(lance_table, world_size, checkpoint_at_step)
    remaining_a = _resume_and_collect(lance_table, world_size, checkpoint)
    remaining_b = _resume_and_collect(lance_table, world_size, checkpoint)

    assert remaining_a == remaining_b, (
        "Same checkpoint produced different sequences on two separate resumes."
    )


def test_resumability_at_epoch_start(lance_table):
    """A checkpoint taken before any samples are consumed resumes as a full epoch."""
    world_size = 2
    reference = _collect_global_batches(lance_table, world_size)

    seen_before, checkpoint = _advance_and_checkpoint(lance_table, world_size, steps=0)
    seen_after = _resume_and_collect(lance_table, world_size, checkpoint)

    assert seen_before == []
    assert seen_after == reference


def test_resumability_at_epoch_end(lance_table):
    """A checkpoint taken after all steps are consumed yields an empty resume."""
    world_size = 2

    _, checkpoint = _advance_and_checkpoint(lance_table, world_size, STEPS_PER_EPOCH)
    remaining = _resume_and_collect(lance_table, world_size, checkpoint)

    assert remaining == [], (
        f"Expected no remaining samples after epoch-end checkpoint, "
        f"but got {len(remaining)} batches: {remaining}"
    )


def test_resumability_state_dict_contains_required_keys(lance_table):
    """state_dict() must contain the keys the design doc mandates.

    From the design doc:
      - shuffle_seed    (must match on resume)
      - num_splits      (must match on resume)
      - epoch           (current epoch)
      - samples_consumed_per_split  (per-split counter, topology-independent)
    """
    _, checkpoint = _advance_and_checkpoint(lance_table, world_size=1, steps=3)
    required_keys = {
        "shuffle_seed",
        "num_splits",
        "epoch",
        "samples_consumed_per_split",
    }
    missing = required_keys - checkpoint.keys()
    assert not missing, (
        f"state_dict() is missing required keys: {missing}\n"
        f"Got keys: {set(checkpoint.keys())}"
    )


def test_resumability_mismatched_num_splits_raises(lance_table):
    """Loading a checkpoint with a different num_splits must raise an error.

    Changing num_splits invalidates the split partitioning and mid-epoch resume
    is no longer meaningful.
    """
    _, checkpoint = _advance_and_checkpoint(lance_table, world_size=1, steps=3)

    different_splits = NUM_SPLITS * 2
    ds = StreamingDataset(
        lance_table,
        num_splits=different_splits,
        shuffle_seed=SHUFFLE_SEED,
        rank=0,
        world_size=1,
    )
    with pytest.raises((ValueError, RuntimeError)):
        ds.load_state_dict(checkpoint)


def test_resumability_mismatched_shuffle_seed_raises(lance_table):
    """Loading a checkpoint with a different shuffle_seed must raise an error.

    A different seed produces a different sample ordering, so the per-split
    consumption counts in the checkpoint no longer refer to the same samples.
    """
    _, checkpoint = _advance_and_checkpoint(lance_table, world_size=1, steps=3)

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED + 1,
        rank=0,
        world_size=1,
    )
    with pytest.raises((ValueError, RuntimeError)):
        ds.load_state_dict(checkpoint)


# ---------------------------------------------------------------------------
# Large global batch size tests (global_batch_size is a multiple of num_splits)
# ---------------------------------------------------------------------------
# These tests use LARGE_GLOBAL_BATCH_SIZE = 36 = 3 * NUM_SPLITS, so each split
# contributes 3 samples per global step instead of 1.  The elastic-determinism
# and resumability properties must hold regardless of this multiplier.


@pytest.mark.parametrize("world_size", COMPATIBLE_WORLD_SIZES)
def test_large_batch_elastic_det_full_coverage(lance_table_large, world_size):
    """Every sample appears exactly once per epoch regardless of global_batch_size."""
    batches = _collect_global_batches(
        lance_table_large,
        world_size,
        global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
    )
    all_seen = sorted(sid for b in batches for sid in b)
    assert all_seen == list(range(LARGE_NUM_ROWS))


@pytest.mark.parametrize("world_size", COMPATIBLE_WORLD_SIZES)
def test_large_batch_elastic_det_correct_step_count(lance_table_large, world_size):
    """Steps per epoch = LARGE_NUM_ROWS // LARGE_GLOBAL_BATCH_SIZE."""
    expected_steps = LARGE_NUM_ROWS // LARGE_GLOBAL_BATCH_SIZE
    batches = _collect_global_batches(
        lance_table_large,
        world_size,
        global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
    )
    assert len(batches) == expected_steps, (
        f"world_size={world_size}: expected {expected_steps} steps, got {len(batches)}"
    )


@pytest.mark.parametrize("world_size", COMPATIBLE_WORLD_SIZES)
def test_large_batch_elastic_det_correct_batch_size(lance_table_large, world_size):
    """Each global batch contains exactly LARGE_GLOBAL_BATCH_SIZE distinct samples."""
    batches = _collect_global_batches(
        lance_table_large,
        world_size,
        global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
    )
    for step, batch in enumerate(batches):
        assert len(batch) == LARGE_GLOBAL_BATCH_SIZE, (
            f"world_size={world_size} step {step}: "
            f"expected {LARGE_GLOBAL_BATCH_SIZE} samples, got {len(batch)}"
        )


def test_large_batch_elastic_det_same_across_topologies(lance_table_large):
    """Global batch k is identical for every compatible world_size when
    global_batch_size (36) is a 3× multiple of num_splits (12)."""
    reference = _collect_global_batches(
        lance_table_large,
        world_size=1,
        global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
    )
    for ws in COMPATIBLE_WORLD_SIZES[1:]:
        batches = _collect_global_batches(
            lance_table_large,
            world_size=ws,
            global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
        )
        assert len(batches) == len(reference)
        for step, (ref, got) in enumerate(zip(reference, batches)):
            assert ref == got, (
                f"Global batch at step {step} differs between world_size=1 and "
                f"world_size={ws} (global_batch_size={LARGE_GLOBAL_BATCH_SIZE}).\n"
                f"  world_size=1  → {sorted(ref)}\n"
                f"  world_size={ws} → {sorted(got)}"
            )


@pytest.mark.parametrize(
    "initial_world_size,resume_world_size",
    [(1, 4), (2, 4), (4, 2), (4, 1), (3, 6), (6, 3)],
)
def test_large_batch_resumability_elastic_world_size_change(
    lance_table_large, initial_world_size, resume_world_size
):
    """Elastic resume with global_batch_size=36 (3× num_splits): combined
    samples before and after the checkpoint match the reference epoch exactly."""
    checkpoint_at_step = 4
    reference = _collect_global_batches(
        lance_table_large,
        world_size=initial_world_size,
        global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
    )

    seen_before, checkpoint = _advance_and_checkpoint(
        lance_table_large,
        initial_world_size,
        checkpoint_at_step,
        global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
    )
    seen_after = _resume_and_collect(
        lance_table_large,
        resume_world_size,
        checkpoint,
        global_batch_size=LARGE_GLOBAL_BATCH_SIZE,
    )

    for step, (ref, got) in enumerate(zip(reference, seen_before)):
        assert ref == got, (
            f"Pre-checkpoint batch {step} differs "
            f"(initial_world_size={initial_world_size}, "
            f"global_batch_size={LARGE_GLOBAL_BATCH_SIZE}).\n"
            f"  reference: {sorted(ref)}\n"
            f"  got:       {sorted(got)}"
        )

    for offset, (ref, got) in enumerate(
        zip(reference[checkpoint_at_step:], seen_after)
    ):
        step = checkpoint_at_step + offset
        assert ref == got, (
            f"Post-resume batch {step} differs "
            f"(resume_world_size={resume_world_size}, "
            f"global_batch_size={LARGE_GLOBAL_BATCH_SIZE}).\n"
            f"  reference: {sorted(ref)}\n"
            f"  got:       {sorted(got)}"
        )

    before_ids = {sid for b in seen_before for sid in b}
    after_ids = {sid for b in seen_after for sid in b}
    assert before_ids.isdisjoint(after_ids), (
        f"Samples overlap across checkpoint: {sorted(before_ids & after_ids)}"
    )
    assert before_ids | after_ids == set(range(LARGE_NUM_ROWS))


# ---------------------------------------------------------------------------
# Multi-worker tests (num_workers > 1)
# ---------------------------------------------------------------------------
# PyTorch DataLoader collects a full batch from each worker before moving to the
# next (batch-level, not item-level, round-robin).  For the dataset's batches to
# be consistent across num_workers, the dataset must assign each worker a
# contiguous block of splits.  Worker k owns splits in the range:
#   [k * (num_splits // num_workers), (k+1) * (num_splits // num_workers))
# (within a single rank's split allocation).
#
# Tests in this section use worker_info_override to simulate multiple workers
# without spawning real DataLoader worker processes.


def _collect_global_batches_multi_worker(
    table,
    world_size: int,
    num_workers: int,
    *,
    num_splits: int = NUM_SPLITS,
    global_batch_size: int = GLOBAL_BATCH_SIZE,
    shuffle_seed: int = SHUFFLE_SEED,
    epoch: int = 0,
) -> list[frozenset[int]]:
    """Drain a full epoch using multiple simulated workers per rank.

    Creates one StreamingDataset per (rank, worker_id) pair, each configured
    via worker_info_override.  Samples from all (rank, worker_id) pairs at the
    same global step are combined into one frozenset, mirroring the contiguous
    batch-level collection that PyTorch DataLoader performs.

    Constraint: num_splits % (world_size * num_workers) == 0
    """
    assert num_splits % (world_size * num_workers) == 0, (
        f"num_splits={num_splits} must be divisible by "
        f"world_size * num_workers = {world_size * num_workers}"
    )
    assert global_batch_size % (world_size * num_workers) == 0
    samples_per_worker_per_step = global_batch_size // (world_size * num_workers)

    # Collect all samples from every (rank, worker_id) pair.
    worker_samples: dict[tuple[int, int], list[int]] = {}
    for rank in range(world_size):
        for worker_id in range(num_workers):
            ds = _make_dataset(
                table,
                rank,
                world_size,
                num_splits=num_splits,
                shuffle_seed=shuffle_seed,
                epoch=epoch,
                worker_info_override=FakeWorkerInfo(
                    id=worker_id, num_workers=num_workers
                ),
            )
            worker_samples[(rank, worker_id)] = [item["id"] for item in ds]

    lengths = {len(s) for s in worker_samples.values()}
    assert len(lengths) == 1, (
        f"Workers produced unequal sample counts: "
        f"{dict(zip(worker_samples, (len(s) for s in worker_samples.values())))}"
    )
    n_per_worker = lengths.pop()
    assert n_per_worker % samples_per_worker_per_step == 0
    n_steps = n_per_worker // samples_per_worker_per_step

    global_batches: list[frozenset[int]] = []
    for step in range(n_steps):
        batch: set[int] = set()
        for samples in worker_samples.values():
            start = step * samples_per_worker_per_step
            batch.update(samples[start : start + samples_per_worker_per_step])
        global_batches.append(frozenset(batch))

    return global_batches


def _advance_and_checkpoint_multi_worker(
    table,
    world_size: int,
    num_workers: int,
    steps: int,
    *,
    num_splits: int = NUM_SPLITS,
    global_batch_size: int = GLOBAL_BATCH_SIZE,
    shuffle_seed: int = SHUFFLE_SEED,
    epoch: int = 0,
) -> tuple[list[frozenset[int]], dict]:
    """Run `steps` global steps with multiple workers per rank, then checkpoint."""
    assert num_splits % (world_size * num_workers) == 0
    assert global_batch_size % (world_size * num_workers) == 0
    samples_per_worker_per_step = global_batch_size // (world_size * num_workers)

    datasets: dict[tuple[int, int], StreamingDataset] = {}
    iters: dict[tuple[int, int], object] = {}
    for rank in range(world_size):
        for worker_id in range(num_workers):
            ds = _make_dataset(
                table,
                rank,
                world_size,
                num_splits=num_splits,
                shuffle_seed=shuffle_seed,
                epoch=epoch,
                worker_info_override=FakeWorkerInfo(
                    id=worker_id, num_workers=num_workers
                ),
            )
            datasets[(rank, worker_id)] = ds
            iters[(rank, worker_id)] = iter(ds)

    seen: list[frozenset[int]] = []
    for _ in range(steps):
        batch: set[int] = set()
        for it in iters.values():
            for _ in range(samples_per_worker_per_step):
                batch.add(next(it)["id"])
        seen.append(frozenset(batch))

    # State is per-split → same across all rank/worker combinations.
    checkpoint = datasets[(0, 0)].state_dict()
    return seen, checkpoint


# ── Multi-worker correctness ──────────────────────────────────────────────────


@pytest.mark.parametrize("world_size,num_workers", MULTI_WORKER_TOPOLOGIES)
def test_multi_worker_full_coverage(lance_table, world_size, num_workers):
    """Every sample is seen exactly once across all workers and all steps."""
    batches = _collect_global_batches_multi_worker(lance_table, world_size, num_workers)
    all_seen = sorted(sid for b in batches for sid in b)
    assert all_seen == list(range(NUM_ROWS)), (
        f"world_size={world_size} num_workers={num_workers}: "
        f"expected IDs 0..{NUM_ROWS - 1}"
    )


@pytest.mark.parametrize("world_size,num_workers", MULTI_WORKER_TOPOLOGIES)
def test_multi_worker_correct_step_count(lance_table, world_size, num_workers):
    """Step count equals NUM_ROWS // GLOBAL_BATCH_SIZE regardless of topology."""
    batches = _collect_global_batches_multi_worker(lance_table, world_size, num_workers)
    assert len(batches) == STEPS_PER_EPOCH, (
        f"world_size={world_size} num_workers={num_workers}: "
        f"expected {STEPS_PER_EPOCH} steps, got {len(batches)}"
    )


@pytest.mark.parametrize("world_size,num_workers", MULTI_WORKER_TOPOLOGIES)
def test_multi_worker_no_cross_worker_overlap(lance_table, world_size, num_workers):
    """Workers within the same rank have disjoint sample sets."""
    for rank in range(world_size):
        per_worker: list[set[int]] = []
        for worker_id in range(num_workers):
            ds = _make_dataset(
                lance_table,
                rank,
                world_size,
                worker_info_override=FakeWorkerInfo(
                    id=worker_id, num_workers=num_workers
                ),
            )
            per_worker.append({item["id"] for item in ds})

        for i in range(num_workers):
            for j in range(i + 1, num_workers):
                overlap = per_worker[i] & per_worker[j]
                assert not overlap, (
                    f"rank={rank} workers {i} and {j} share samples: {sorted(overlap)}"
                )


# ── Elastic determinism with num_workers ─────────────────────────────────────


@pytest.mark.parametrize("world_size,num_workers", MULTI_WORKER_TOPOLOGIES)
def test_multi_worker_same_global_batches_as_single_worker(
    lance_table, world_size, num_workers
):
    """Global batches produced with num_workers > 1 match those from num_workers=1.

    PyTorch DataLoader collects a complete batch from each worker before moving
    to the next.  With contiguous split assignment, worker k's batch at step s
    contains the same samples as the corresponding segment of the single-worker
    batch at step s.  The union across all workers at step s is therefore the
    same global batch.
    """
    reference = _collect_global_batches(lance_table, world_size)
    batches = _collect_global_batches_multi_worker(lance_table, world_size, num_workers)

    assert len(batches) == len(reference)
    for step, (ref, got) in enumerate(zip(reference, batches)):
        assert ref == got, (
            f"Global batch at step {step} differs between num_workers=1 and "
            f"num_workers={num_workers} (world_size={world_size}).\n"
            f"  num_workers=1 → {sorted(ref)}\n"
            f"  num_workers={num_workers} → {sorted(got)}"
        )


def test_multi_worker_elastic_det_across_worker_counts(lance_table):
    """Global batches match for every compatible world_size / num_workers pair."""
    reference = _collect_global_batches(lance_table, world_size=1)
    for world_size, num_workers in MULTI_WORKER_TOPOLOGIES:
        batches = _collect_global_batches_multi_worker(
            lance_table, world_size, num_workers
        )
        assert batches == reference, (
            f"Mismatch for world_size={world_size}, num_workers={num_workers}"
        )


# ── Worker start method defaults ─────────────────────────────────────────────


def _loader_start_method(loader: StreamingDataLoader) -> str:
    context = loader.multiprocessing_context
    if isinstance(context, str):
        return context
    assert context is not None
    return context.get_start_method()


def _platform_worker_start_method() -> str:
    return "forkserver" if "forkserver" in mp.get_all_start_methods() else "spawn"


def test_default_worker_start_method_prefers_forkserver():
    with patch.object(
        streaming,
        "get_all_start_methods",
        return_value=["fork", "spawn", "forkserver"],
    ):
        assert streaming._default_worker_start_method() == "forkserver"


def test_streaming_dataloader_falls_back_to_spawn_without_forkserver(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    with patch.object(streaming, "get_all_start_methods", return_value=["spawn"]):
        loader = StreamingDataLoader(dataset, batch_size=2, num_workers=1)

    assert _loader_start_method(loader) == "spawn"


def test_streaming_dataloader_omitted_context_uses_platform_method(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=2, num_workers=1)

    assert _loader_start_method(loader) == _platform_worker_start_method()


def test_streaming_dataloader_treats_none_context_as_omitted(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=1,
        multiprocessing_context=None,
    )

    assert _loader_start_method(loader) == _platform_worker_start_method()


def test_streaming_dataloader_preserves_explicit_start_method(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=1,
        multiprocessing_context="spawn",
    )

    assert _loader_start_method(loader) == "spawn"


def test_streaming_dataloader_preserves_explicit_context_object(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    context = mp.get_context("spawn")
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=1,
        multiprocessing_context=context,
    )

    assert loader.multiprocessing_context is context


def test_streaming_dataloader_zero_workers_leave_context_unset(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=12, num_workers=0)

    assert loader.multiprocessing_context is None
    ids = [row_id for batch in loader for row_id in batch["id"].tolist()]
    assert sorted(ids) == list(range(NUM_ROWS))


def test_streaming_dataloader_default_context_runs_real_worker(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=12, num_workers=1)
    assert _loader_start_method(loader) == _platform_worker_start_method()

    iterator = iter(loader)
    try:
        ids = [row_id for batch in iterator for row_id in batch["id"].tolist()]
    finally:
        iterator._shutdown_workers()

    assert sorted(ids) == list(range(NUM_ROWS))


# ── Resumability with num_workers ─────────────────────────────────────────────


@pytest.mark.parametrize("block_size", [None, 2, 3])
def test_streaming_dataloader_commits_only_consumed_worker_batches(
    tmp_path, block_size
):
    """Prefetched worker state is committed only as the trainer receives it."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "worker_commit", pa.table({"id": [1, 2, 3, 4, 10, 20, 30, 40, 50]})
    )
    dataset = StreamingDataset(
        table, num_splits=2, shuffle=False, block_size=block_size
    )
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=2,
        multiprocessing_context="spawn",
        prefetch_factor=4,
    )
    iterator = iter(loader)
    try:
        first = next(iterator)["id"].tolist()

        assert first == [1, 2]
        assert dataset._checkpoint_snapshot()["samples_consumed_per_split"] == [2, 0]
        with pytest.raises(RuntimeError, match="complete logical step boundary"):
            dataset.state_dict()

        second = next(iterator)["id"].tolist()
        assert second == [10, 20]
        checkpoint = dataset.state_dict()
        assert checkpoint["samples_consumed_per_split"] == [2, 2]
        uninterrupted = [batch["id"].tolist() for batch in iterator]
    finally:
        iterator._shutdown_workers()

    resumed = StreamingDataset(
        table, num_splits=2, shuffle=False, block_size=block_size
    )
    resumed.load_state_dict(checkpoint)
    resumed_loader = StreamingDataLoader(
        resumed,
        batch_size=2,
        num_workers=2,
        multiprocessing_context="spawn",
        prefetch_factor=4,
    )
    resumed_iterator = iter(resumed_loader)
    try:
        remaining = [batch["id"].tolist() for batch in resumed_iterator]
    finally:
        resumed_iterator._shutdown_workers()
    assert remaining == uninterrupted == [[3, 4], [30, 40]]


def test_block_size_dataloader_workers_reconnect(tmp_path):
    """Block-mode datasets pickle with no permutation table and reopen per worker."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("block_workers", pa.table({"id": list(range(8))}))
    dataset = StreamingDataset(
        table,
        num_splits=2,
        shuffle=False,
        block_size=2,
    )
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=2,
        multiprocessing_context="spawn",
    )
    iterator = iter(loader)
    try:
        batches = [batch["id"].tolist() for batch in iterator]
    finally:
        iterator._shutdown_workers()

    assert sorted(row for batch in batches for row in batch) == list(range(8))


@pytest.mark.parametrize("filter", [None, "id % 2 = 0"])
@pytest.mark.parametrize("reshuffle_blocks_per_epoch", [True, False])
def test_block_size_pickle_does_not_grow_with_block_count(
    tmp_path, reshuffle_blocks_per_epoch, filter
):
    """Spawned workers start serially once the pickle outgrows a pipe buffer."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("block_pickle", pa.table({"id": list(range(1 << 16))}))

    def make(block_size):
        return StreamingDataset(
            table,
            num_splits=2,
            shuffle_seed=7,
            epoch=3,
            block_size=block_size,
            reshuffle_blocks_per_epoch=reshuffle_blocks_per_epoch,
            filter=filter,
        )

    def pickled_state(dataset):
        # The fixed-size shared-memory counters only pickle while spawning a
        # child, and their size does not depend on the block count.
        state = dataset.__getstate__()
        for key in ("_worker_stats", "_untracked_worker_iteration", "_filled_count"):
            del state[key]
        return pickle.dumps(state)

    few_blocks, many_blocks = make(1 << 12), make(4)
    few_size = len(pickled_state(few_blocks))
    many_size = len(pickled_state(many_blocks))
    assert many_size - few_size < 1024, (few_size, many_size)
    # A filter's per-live-row offsets must not ride along either.
    assert many_size < 64 * 1024, many_size

    restored = StreamingDataset.__new__(StreamingDataset)
    restored.__setstate__(pickle.loads(pickled_state(many_blocks)))
    assert restored._block_perm == many_blocks._block_perm
    assert restored._block_perm != sorted(restored._block_perm)
    if filter is not None:
        np.testing.assert_array_equal(restored._live_offsets, many_blocks._live_offsets)


def test_distributed_checkpoint_uses_rank_local_worker_boundary(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("rank_boundary", pa.table({"id": list(range(8))}))
    dataset = StreamingDataset(
        table,
        num_splits=4,
        shuffle=False,
        rank=0,
        world_size=2,
    )
    loader = StreamingDataLoader(
        dataset,
        batch_size=1,
        num_workers=2,
        multiprocessing_context="spawn",
    )
    iterator = iter(loader)
    try:
        assert next(iterator)["id"].tolist() == [0]
        assert dataset._checkpoint_snapshot()["samples_consumed_per_split"] == [
            1,
            0,
            0,
            0,
        ]
        with pytest.raises(RuntimeError, match="complete logical step boundary"):
            dataset.state_dict()

        assert next(iterator)["id"].tolist() == [2]
        checkpoint = dataset.state_dict()
        remaining = [batch["id"].tolist() for batch in iterator]
    finally:
        iterator._shutdown_workers()

    assert checkpoint["samples_consumed_per_split"] == [1, 1, 0, 0]
    assert remaining == [[1], [3]]


def test_standard_dataloader_rejects_stale_parent_checkpoint(tmp_path):
    """A standard DataLoader must not expose prefetched producer progress."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("untracked_workers", pa.table({"id": [1, 2, 10, 20]}))
    dataset = StreamingDataset(table, num_splits=2, shuffle=False)
    # Merely constructing the checkpoint-aware loader must not authorize a
    # later plain DataLoader's worker progress.
    StreamingDataLoader(dataset, batch_size=2, num_workers=0)
    loader = torch.utils.data.DataLoader(
        dataset,
        batch_size=2,
        num_workers=2,
        multiprocessing_context="spawn",
    )
    iterator = iter(loader)
    try:
        assert next(iterator)["id"].tolist() == [1, 2]
        with pytest.raises(RuntimeError, match="Use StreamingDataLoader"):
            dataset.state_dict()
        list(iterator)
    finally:
        iterator._shutdown_workers()


def test_collate_failure_invalidates_consumer_checkpoint(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "collate_failure", pa.table({"id": [0, 1, 2, 3, 100, 101, 102, 103]})
    )
    dataset = StreamingDataset(table, num_splits=2, shuffle=False)
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=2,
        multiprocessing_context="spawn",
        collate_fn=_collate_with_first_batch_error,
        prefetch_factor=2,
    )
    iterator = iter(loader)
    try:
        with pytest.raises(ValueError, match="first batch fails"):
            next(iterator)
        assert next(iterator) == [100, 101]
        assert next(iterator) == [2, 3]
        with pytest.raises(RuntimeError, match="failed before it was returned"):
            dataset.state_dict()
        list(iterator)
    finally:
        iterator._shutdown_workers()


def test_collate_stop_iteration_invalidates_consumer_checkpoint(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("collate_stop", pa.table({"id": list(range(6))}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=0,
        collate_fn=_collate_with_first_batch_stop,
    )
    iterator = iter(loader)

    with pytest.raises(RuntimeError, match="collate_fn raised StopIteration"):
        next(iterator)
    assert dataset._checkpoint_snapshot()["samples_consumed_per_split"] == [2]
    with pytest.raises(RuntimeError, match="failed before it was returned"):
        dataset.state_dict()
    assert list(iterator) == [[2, 3], [4, 5]]


def test_batch_base_exception_invalidates_consumer_checkpoint(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("collate_interrupt", pa.table({"id": list(range(6))}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=0,
        collate_fn=_collate_with_first_batch_interrupt,
    )
    iterator = iter(loader)

    with pytest.raises(KeyboardInterrupt, match="first batch interrupted"):
        next(iterator)
    assert dataset._checkpoint_snapshot()["samples_consumed_per_split"] == [2]
    with pytest.raises(RuntimeError, match="failed before it was returned"):
        dataset.state_dict()
    assert list(iterator) == [[2, 3], [4, 5]]


def test_parent_commit_base_exception_invalidates_consumer_checkpoint(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("commit_interrupt", pa.table({"id": list(range(4))}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=2, num_workers=0)
    iterator = iter(loader)
    real_commit = dataset._commit_worker_state

    def interrupt_after_commit(state, *, require_uniform):
        real_commit(state, require_uniform=require_uniform)
        raise KeyboardInterrupt("after parent commit")

    with patch.object(
        dataset, "_commit_worker_state", side_effect=interrupt_after_commit
    ):
        with pytest.raises(KeyboardInterrupt, match="after parent commit"):
            next(iterator)

    assert dataset._checkpoint_snapshot()["samples_consumed_per_split"] == [2]
    with pytest.raises(RuntimeError, match="failed before it was returned"):
        dataset.state_dict()


def test_direct_iteration_surfaces_prefetch_failure_before_committing_row(
    tmp_path, monkeypatch
):
    db = lancedb.connect(tmp_path)
    table = db.create_table("prefetch_failure", pa.table({"id": list(range(4))}))
    release = threading.Event()
    failed = threading.Event()
    real_getitems = streaming.Permutation.__getitems__

    def controlled_getitems(permutation, indices):
        if indices and indices[0] >= 2:
            assert release.wait(timeout=5)
            failed.set()
            raise RuntimeError("later prefetched I/O failed")
        return real_getitems(permutation, indices)

    class SignalDict(dict):
        def __setitem__(self, key, value):
            super().__setitem__(key, value)
            release.set()
            assert failed.wait(timeout=5)

    monkeypatch.setattr(streaming.Permutation, "__getitems__", controlled_getitems)
    dataset = StreamingDataset(
        table,
        num_splits=1,
        shuffle=False,
        read_batch_size=2,
        io_queue_depth=2,
    )
    dataset._resume_positions = SignalDict()
    iterator = iter(dataset)

    assert next(iterator)["id"] == 0
    with pytest.raises(RuntimeError, match="later prefetched I/O failed"):
        next(iterator)

    checkpoint = dataset.state_dict()
    assert checkpoint["samples_consumed_per_split"] == [1]
    assert checkpoint["positions_consumed_per_split"] == [1]


@pytest.mark.parametrize("workers", [0, 1, 2])
def test_streaming_dataloader_rejects_drop_last(tmp_path, workers):
    db = lancedb.connect(tmp_path)
    table = db.create_table("drop_last", pa.table({"id": [0, 1, 2]}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    worker_options = {"multiprocessing_context": "spawn"} if workers else {}

    with pytest.raises(ValueError, match="drop_last=True"):
        StreamingDataLoader(
            dataset,
            batch_size=2,
            num_workers=workers,
            drop_last=True,
            **worker_options,
        )


def test_streaming_dataloader_owns_one_iterator_until_teardown(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("iterator_owner", pa.table({"id": list(range(4))}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(
        dataset,
        batch_size=2,
        num_workers=1,
        multiprocessing_context="spawn",
    )

    first = iter(loader)
    try:
        assert next(first)["id"].tolist() == [0, 1]
        with pytest.raises(RuntimeError, match="concurrent iteration"):
            iter(loader)
    finally:
        first._shutdown_workers()

    second = iter(loader)
    try:
        assert [batch["id"].tolist() for batch in second] == [[2, 3]]
    except BaseException:
        second._shutdown_workers()
        raise

    # Natural exhaustion releases ownership too.
    third = iter(loader)
    try:
        assert list(third) == []
    finally:
        third._shutdown_workers()


def test_zero_worker_shutdown_closes_inner_iterator_before_release(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("zero_worker_shutdown", pa.table({"id": list(range(6))}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=2, num_workers=0)

    first = iter(loader)
    assert next(first)["id"].tolist() == [0, 1]
    first._shutdown_workers()

    assert dataset._consumer_iterator_active is False
    assert dataset._raw_batches_ref is None
    second = iter(loader)
    try:
        with pytest.raises(StopIteration):
            next(first)
        assert next(second)["id"].tolist() == [2, 3]
    finally:
        second._shutdown_workers()


def test_direct_and_loader_admission_share_one_atomic_lease(tmp_path, monkeypatch):
    db = lancedb.connect(tmp_path)
    table = db.create_table("direct_loader_lease", pa.table({"id": list(range(4))}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=2, num_workers=0)
    entered = threading.Event()
    release = threading.Event()
    direct_result = []
    direct_error = []
    contender = []
    real_resolve = dataset._resolve_my_splits

    def controlled_resolve():
        if threading.current_thread().name == "direct-start":
            entered.set()
            assert release.wait(timeout=5)
        return real_resolve()

    def advance_direct(iterator):
        try:
            direct_result.append(next(iterator)["id"])
        except BaseException as exc:
            direct_error.append(exc)

    monkeypatch.setattr(dataset, "_resolve_my_splits", controlled_resolve)
    direct = iter(dataset)
    thread = threading.Thread(
        target=advance_direct, args=(direct,), name="direct-start"
    )
    thread.start()
    assert entered.wait(timeout=5)
    try:
        with pytest.raises(RuntimeError, match="concurrent iteration"):
            contender.append(iter(loader))
    finally:
        release.set()
        thread.join(timeout=5)
        if contender:
            contender[0]._shutdown_workers()
        direct.close()

    assert not thread.is_alive()
    assert direct_error == []
    assert direct_result == [0]


def test_loader_acquires_before_snapshot_and_cleans_interrupted_acquire(
    tmp_path, monkeypatch
):
    db = lancedb.connect(tmp_path)
    table = db.create_table("lease_snapshot", pa.table({"id": list(range(4))}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=2, num_workers=0)
    first = iter(loader)
    assert next(first)["id"].tolist() == [0, 1]

    entered = threading.Event()
    release = threading.Event()
    pending = []
    pending_errors = []
    observed_snapshots = []
    real_acquire = dataset._acquire_consumer_iterator
    real_snapshot = dataset._checkpoint_snapshot

    def controlled_acquire():
        if threading.current_thread().name == "stale-start":
            entered.set()
            assert release.wait(timeout=5)
        return real_acquire()

    def recording_snapshot():
        state = real_snapshot()
        if threading.current_thread().name == "stale-start":
            observed_snapshots.append(state["samples_consumed_per_split"])
        return state

    def create_pending_iterator():
        try:
            pending.append(iter(loader))
        except BaseException as exc:
            pending_errors.append(exc)

    monkeypatch.setattr(dataset, "_acquire_consumer_iterator", controlled_acquire)
    monkeypatch.setattr(dataset, "_checkpoint_snapshot", recording_snapshot)
    thread = threading.Thread(target=create_pending_iterator, name="stale-start")
    thread.start()
    assert entered.wait(timeout=5)
    assert next(first)["id"].tolist() == [2, 3]
    with pytest.raises(StopIteration):
        next(first)
    release.set()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert pending_errors == []
    assert observed_snapshots == [[4]]
    assert len(pending) == 1
    assert list(pending[0]) == []
    assert dataset.state_dict()["samples_consumed_per_split"] == [4]

    def interrupted_acquire():
        real_acquire()
        raise KeyboardInterrupt("after acquire")

    monkeypatch.setattr(dataset, "_acquire_consumer_iterator", interrupted_acquire)
    with pytest.raises(KeyboardInterrupt, match="after acquire"):
        iter(loader)
    assert dataset._consumer_iterator_active is False


def test_consumer_iterator_lease_publication_is_atomic(tmp_path, monkeypatch):
    db = lancedb.connect(tmp_path)
    table = db.create_table("atomic_lease", pa.table({"id": [0, 1]}))
    dataset = StreamingDataset(table, num_splits=1, shuffle=False)
    loader = StreamingDataLoader(dataset, batch_size=1, num_workers=0)
    real_get_ident = streaming.threading.get_ident
    calls = 0

    def interrupt_during_publication():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise KeyboardInterrupt("during lease mutation")
        return real_get_ident()

    monkeypatch.setattr(streaming.threading, "get_ident", interrupt_during_publication)
    with pytest.raises(KeyboardInterrupt, match="during lease mutation"):
        iter(loader)
    monkeypatch.setattr(streaming.threading, "get_ident", real_get_ident)

    assert dataset._consumer_iterator_active is False
    iterator = iter(loader)
    try:
        assert next(iterator)["id"].tolist() == [0]
    finally:
        iterator._shutdown_workers()


def test_streaming_dataloader_rejects_dataset_iter_override(tmp_path):
    class CustomizedDataset(StreamingDataset):
        def __iter__(self):
            return iter([1000, 1001])

    db = lancedb.connect(tmp_path)
    table = db.create_table("custom_iteration", pa.table({"id": [0, 1, 2]}))
    dataset = CustomizedDataset(table, num_splits=1, shuffle=False)

    assert list(dataset) == [1000, 1001]
    with pytest.raises(TypeError, match="override __iter__"):
        StreamingDataLoader(
            dataset,
            batch_size=2,
            num_workers=0,
            collate_fn=list,
        )


def test_interleaved_adapters_do_not_authorize_plain_iteration(tmp_path):
    db = lancedb.connect(tmp_path)
    table_a = db.create_table("adapter_a", pa.table({"id": [0, 1]}))
    table_b = db.create_table("adapter_b", pa.table({"id": [10, 11]}))
    dataset_a = StreamingDataset(table_a, num_splits=1, shuffle=False)
    dataset_b = StreamingDataset(table_b, num_splits=1, shuffle=False)
    initial_state = dataset_a.state_dict()

    owner_a = dataset_a._acquire_consumer_iterator()
    owner_b = dataset_b._acquire_consumer_iterator()
    try:
        iterator_a = iter(streaming._StreamingDatasetAdapter(dataset_a))
        iterator_b = iter(streaming._StreamingDatasetAdapter(dataset_b))
        assert next(iterator_a).data["id"] == 0
        assert next(iterator_b).data["id"] == 10
        assert [sample.data["id"] for sample in iterator_a] == [1]
        assert [sample.data["id"] for sample in iterator_b] == [11]
    finally:
        dataset_a._release_consumer_iterator(owner_a)
        dataset_b._release_consumer_iterator(owner_b)

    dataset_a.load_state_dict(initial_state)
    with patch(
        "lancedb.streaming.get_worker_info",
        return_value=FakeWorkerInfo(id=0, num_workers=1),
    ):
        plain_iterator = iter(dataset_a)
        assert next(plain_iterator)["id"] == 0
        plain_iterator.close()

    assert dataset_a._untracked_worker_iteration[0] == 1
    with pytest.raises(RuntimeError, match="Use StreamingDataLoader"):
        dataset_a.state_dict()


def test_resume_from_partial_split_cycle_preserves_remaining_order(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table("partial_cycle", pa.table({"id": [1, 2, 10, 20]}))
    dataset = StreamingDataset(table, num_splits=2, shuffle=False)
    iterator = iter(dataset)

    assert next(iterator)["id"] == 1
    checkpoint = dataset.state_dict()
    iterator.close()
    assert checkpoint["samples_consumed_per_split"] == [1, 0]

    resumed = StreamingDataset(table, num_splits=2, shuffle=False)
    resumed.load_state_dict(checkpoint)
    assert [row["id"] for row in resumed] == [10, 2, 20]


def test_partial_cycle_resume_preserves_skip_truncation(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "partial_skip", pa.table({"id": [0, 1, 2, 3, 100, 101, 102, 103]})
    )
    kwargs = dict(
        num_splits=2,
        shuffle=False,
        transform=_failing_transform({1, 2, 3}),
        on_transform_error="skip",
    )
    dataset = StreamingDataset(table, **kwargs)
    iterator = iter(dataset)

    assert next(iterator)["id"] == 0
    checkpoint = dataset.state_dict()
    uninterrupted = [row["id"] for row in iterator]

    resumed = StreamingDataset(table, **kwargs)
    resumed.load_state_dict(checkpoint)
    assert [row["id"] for row in resumed] == uninterrupted == [100]


def test_multi_worker_resumability_same_topology(lance_table):
    """Checkpoint with num_workers=2, resume with num_workers=2: exact continuation."""
    world_size = 1
    num_workers = 2
    checkpoint_at_step = 4

    reference = _collect_global_batches_multi_worker(
        lance_table, world_size, num_workers
    )
    seen_before, checkpoint = _advance_and_checkpoint_multi_worker(
        lance_table, world_size, num_workers, checkpoint_at_step
    )

    # Resume: create new datasets, load checkpoint, collect remaining.
    remaining: list[frozenset[int]] = []
    samples_per_worker_per_step = GLOBAL_BATCH_SIZE // (world_size * num_workers)
    datasets = {}
    iters = {}
    for rank in range(world_size):
        for worker_id in range(num_workers):
            ds = _make_dataset(
                lance_table,
                rank,
                world_size,
                worker_info_override=FakeWorkerInfo(
                    id=worker_id, num_workers=num_workers
                ),
            )
            ds.load_state_dict(checkpoint)
            datasets[(rank, worker_id)] = ds
            iters[(rank, worker_id)] = iter(ds)

    _STOP3 = object()
    while True:
        batch: set[int] = set()
        exhausted = 0
        for it in iters.values():
            for _ in range(samples_per_worker_per_step):
                val = next(it, _STOP3)
                if val is _STOP3:
                    exhausted += 1
                    break
                batch.add(val["id"])
        if exhausted == len(iters):
            break
        assert exhausted == 0
        remaining.append(frozenset(batch))

    for step, (ref, got) in enumerate(zip(reference, seen_before)):
        assert ref == got, f"Pre-checkpoint step {step} doesn't match reference"
    for offset, (ref, got) in enumerate(zip(reference[checkpoint_at_step:], remaining)):
        step = checkpoint_at_step + offset
        assert ref == got, f"Post-resume step {step} doesn't match reference"

    all_seen = sorted(sid for b in seen_before + remaining for sid in b)
    assert all_seen == list(range(NUM_ROWS))


def test_multi_worker_resumability_worker_count_change(lance_table):
    """Checkpoint with num_workers=1, resume with num_workers=2.

    Because state is per-split, it is independent of num_workers just as it is
    independent of world_size.
    """
    world_size = 1
    checkpoint_at_step = 4
    reference = _collect_global_batches(lance_table, world_size=1)

    seen_before, checkpoint = _advance_and_checkpoint(
        lance_table, world_size=1, steps=checkpoint_at_step
    )

    # Resume with num_workers=2 using the checkpoint.
    num_workers = 2
    samples_per_worker_per_step = GLOBAL_BATCH_SIZE // (world_size * num_workers)
    iters = {}
    for worker_id in range(num_workers):
        ds = _make_dataset(
            lance_table,
            rank=0,
            world_size=world_size,
            worker_info_override=FakeWorkerInfo(id=worker_id, num_workers=num_workers),
        )
        ds.load_state_dict(checkpoint)
        iters[worker_id] = iter(ds)

    _STOP4 = object()
    remaining: list[frozenset[int]] = []
    while True:
        batch: set[int] = set()
        exhausted = 0
        for it in iters.values():
            for _ in range(samples_per_worker_per_step):
                val = next(it, _STOP4)
                if val is _STOP4:
                    exhausted += 1
                    break
                batch.add(val["id"])
        if exhausted == len(iters):
            break
        assert exhausted == 0
        remaining.append(frozenset(batch))

    for offset, (ref, got) in enumerate(zip(reference[checkpoint_at_step:], remaining)):
        step = checkpoint_at_step + offset
        assert ref == got, (
            f"Post-resume step {step} doesn't match reference when switching "
            f"from num_workers=1 to num_workers=2.\n"
            f"  reference: {sorted(ref)}\n"
            f"  got:       {sorted(got)}"
        )

    before_ids = {sid for b in seen_before for sid in b}
    after_ids = {sid for b in remaining for sid in b}
    assert before_ids.isdisjoint(after_ids)
    assert before_ids | after_ids == set(range(NUM_ROWS))


# ── worker_info_override warning behaviour ────────────────────────────────────


def test_worker_info_override_logs_warning_when_torch_worker_active(
    lance_table, caplog
):
    """When worker_info_override is set but get_worker_info() also returns a
    value (i.e. the dataset is being iterated inside a real DataLoader worker),
    the dataset must log a warning that the override takes precedence and that
    this may produce incorrect or duplicated data.

    The warning is important because silently ignoring the real worker assignment
    would cause all workers to read the same data.
    """
    override = FakeWorkerInfo(id=0, num_workers=2)
    ds = _make_dataset(lance_table, rank=0, world_size=1, worker_info_override=override)

    fake_torch_info = FakeWorkerInfo(id=0, num_workers=4)
    with patch("lancedb.streaming.get_worker_info", return_value=fake_torch_info):
        with caplog.at_level(logging.WARNING, logger="lancedb.streaming"):
            list(ds)

    warning_messages = [
        r.message for r in caplog.records if r.levelno >= logging.WARNING
    ]
    assert warning_messages, (
        "Expected at least one WARNING when worker_info_override is active inside "
        "a real DataLoader worker, but no warnings were logged."
    )
    combined = " ".join(warning_messages).lower()
    assert "override" in combined or "worker_info_override" in combined, (
        f"Warning message did not mention the override. Messages: {warning_messages}"
    )


def test_worker_info_override_no_warning_in_main_process(lance_table, caplog):
    """When get_worker_info() returns None (main process / num_workers=0),
    using worker_info_override is the normal testing path and must not warn.
    """
    override = FakeWorkerInfo(id=0, num_workers=2)
    ds = _make_dataset(lance_table, rank=0, world_size=1, worker_info_override=override)

    with patch("lancedb.streaming.get_worker_info", return_value=None):
        with caplog.at_level(logging.WARNING, logger="lancedb.streaming"):
            list(ds)

    warning_messages = [
        r.message for r in caplog.records if r.levelno >= logging.WARNING
    ]
    assert not warning_messages, (
        f"Unexpected warnings when override used in main process: {warning_messages}"
    )


# ---------------------------------------------------------------------------
# Prefetch queue depth tests
# ---------------------------------------------------------------------------


def test_concurrent_iteration_raises(lance_table):
    """Starting a second iterator while one is already active must raise."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    it1 = iter(ds)
    next(it1)  # advance it1 so the pipeline is live

    it2 = iter(ds)
    with pytest.raises(RuntimeError, match="concurrent"):
        next(it2)


def test_raw_queue_depth_zero_when_not_iterating(lance_table):
    """raw_queue_depth is 0 before iteration starts and after it ends."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    assert ds.raw_queue_depth == 0

    list(ds)  # drain the whole epoch

    assert ds.raw_queue_depth == 0


def test_prefetch_queue_depth_zero_when_not_iterating(lance_table):
    """prefetch_queue_depth is 0 before iteration starts and after it ends."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    assert ds.prefetch_queue_depth == 0

    list(ds)  # drain the whole epoch

    assert ds.prefetch_queue_depth == 0


def test_prefetch_queue_depth_positive_during_iteration(lance_table):
    """prefetch_queue_depth is > 0 while rows are being yielded."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    it = iter(ds)
    next(it)  # advance past the first yield; pipeline is now primed
    # The other splits still have their initial futures in flight.
    assert ds.prefetch_queue_depth > 0

    list(it)  # exhaust the remaining rows

    assert ds.prefetch_queue_depth == 0


# ---------------------------------------------------------------------------
# Transform tests
# ---------------------------------------------------------------------------


def test_fetch_and_transform_time_zero_before_iteration(lance_table):
    """fetch_time and transform_time start at 0."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    assert ds.fetch_time == 0.0
    assert ds.transform_time == 0.0


def test_fetch_and_transform_time_positive_after_iteration(lance_table):
    """Both timers are positive after a full epoch."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    list(ds)
    assert ds.fetch_time > 0.0
    assert ds.transform_time > 0.0


def test_fetch_time_excludes_transform(lance_table):
    """fetch_time does not include transform time: fetch + transform < total wall time,
    and neither counter bleeds into the other."""
    import pyarrow as pa
    import time

    def slow_transform(batch: pa.RecordBatch) -> list:
        time.sleep(0.01)  # 10 ms of artificial transform work
        return batch.to_pydict()["id"]

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform=slow_transform,
    )
    list(ds)

    # The slow transform should dominate transform_time.
    assert ds.transform_time > ds.fetch_time


def test_bytes_loaded_increases_after_iteration(lance_table):
    """bytes_loaded is 0 before iteration and positive after."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    assert ds.bytes_loaded == 0

    list(ds)

    assert ds.bytes_loaded > 0


def test_bytes_loaded_measured_before_transform(lance_table):
    """bytes_loaded measures raw Arrow size even when transform discards everything."""
    import pyarrow as pa

    # This transform throws away every value.  If bytes_loaded were measured
    # after the transform, it would see no Arrow data and stay at 0.
    def discard_everything(batch: pa.RecordBatch) -> list:
        return [None] * batch.num_rows

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform=discard_everything,
    )
    list(ds)

    assert ds.bytes_loaded > 0


def test_transform_is_applied(lance_table):
    """A custom transform passed to StreamingDataset is forwarded to the
    underlying Permutation and applied to every yielded item."""
    import pyarrow as pa

    def id_only(batch: pa.RecordBatch) -> list[int]:
        return batch.column("id").to_pylist()

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform=id_only,
    )
    items = list(ds)

    assert len(items) == NUM_ROWS
    assert all(isinstance(item, int) for item in items), (
        f"Expected ints from transform, got {type(items[0])}"
    )
    assert sorted(items) == list(range(NUM_ROWS))


def test_transform_none_yields_dicts(lance_table):
    """With no transform (the default), items are plain Python dicts."""
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
    )
    items = list(ds)

    assert len(items) == NUM_ROWS
    assert all(isinstance(item, dict) for item in items)
    assert all("id" in item for item in items)


def _record_sample_info(batch: pa.RecordBatch, samples) -> list[dict]:
    assert len(samples.seeds) == len(samples.positions) == batch.num_rows
    return [
        {"id": id_, "seed": seed, "position": position}
        for id_, seed, position in zip(
            batch["id"].to_pylist(), samples.seeds, samples.positions
        )
    ]


def _augment_with_generator(batch: pa.RecordBatch, samples) -> list[dict]:
    """Seed one generator per sample, so transform threads cannot interfere."""
    rows = []
    for id_, seed in zip(batch["id"].to_pylist(), samples.seeds):
        rng = torch.Generator().manual_seed(seed)
        rows.append({"id": id_, "noise": torch.rand(4, generator=rng)})
    return rows


def _augment_with_global_state(batch: pa.RecordBatch, samples) -> list[dict]:
    """Seed the global state, as torchvision's random transforms need."""
    rows = []
    for id_, seed in zip(batch["id"].to_pylist(), samples.seeds):
        torch.manual_seed(seed)
        rows.append({"id": id_, "noise": torch.rand(4)})
    return rows


def test_sample_seed_is_a_stable_function_of_its_arguments():
    # Changing these values would change the augmentations of a resumed run.
    assert streaming.sample_seed(0, 0, 0) == 6436203349130839549
    assert streaming.sample_seed(42, 3, 1_000_000) == 2404229692808440763

    keys = [(s, e, p) for s in (0, 1, 11) for e in (0, 1, 11) for p in range(200)]
    seeds = {streaming.sample_seed(*key) for key in keys}
    assert len(seeds) == len(keys)
    assert all(0 <= seed < 2**63 for seed in seeds)


@pytest.mark.parametrize("block_size", [None, 5])
def test_sample_info_is_the_same_on_every_topology(lance_table, block_size):
    def read(world_size, num_workers, epoch=0):
        return [
            row
            for rank in range(world_size)
            for worker in range(num_workers)
            for row in StreamingDataset(
                lance_table,
                num_splits=NUM_SPLITS,
                shuffle_seed=SHUFFLE_SEED,
                epoch=epoch,
                rank=rank,
                world_size=world_size,
                read_batch_size=3,
                block_size=block_size,
                transform=_record_sample_info,
                pass_sample_info=True,
                worker_info_override=FakeWorkerInfo(worker, num_workers),
            )
        ]

    def by_position(rows):
        return sorted(rows, key=lambda row: row["position"])

    expected = read(1, 1)
    # A single reader yields the samples in the order of their positions.
    assert [row["position"] for row in expected] == list(range(NUM_ROWS))
    assert [row["seed"] for row in expected] == [
        streaming.sample_seed(SHUFFLE_SEED, 0, position) for position in range(NUM_ROWS)
    ]
    for world_size, num_workers in [(3, 1), *MULTI_WORKER_TOPOLOGIES]:
        assert by_position(read(world_size, num_workers)) == expected

    next_epoch = read(1, 1, epoch=1)
    assert not {row["seed"] for row in next_epoch} & {row["seed"] for row in expected}


@pytest.mark.parametrize("block_size", [None, 5])
@pytest.mark.parametrize(
    ("num_workers", "augment", "transform_parallelism"),
    [
        (0, _augment_with_generator, None),
        (2, _augment_with_generator, None),
        (2, _augment_with_global_state, 1),
    ],
)
def test_sample_seed_repeats_augmentations_after_resume(
    lance_table, num_workers, augment, transform_parallelism, block_size
):
    batch_size, consumed_batches = 6, 4

    def make_loader(checkpoint=None):
        dataset = StreamingDataset(
            lance_table,
            num_splits=4,
            shuffle_seed=SHUFFLE_SEED,
            epoch=2,
            read_batch_size=4,
            block_size=block_size,
            transform=augment,
            transform_parallelism=transform_parallelism,
            pass_sample_info=True,
        )
        if checkpoint is not None:
            dataset.load_state_dict(checkpoint)
        return dataset, StreamingDataLoader(
            dataset, batch_size=batch_size, num_workers=num_workers
        )

    dataset, loader = make_loader()
    batches = iter(loader)
    for _ in range(consumed_batches):
        next(batches)
    checkpoint = dataset.state_dict()
    uninterrupted = list(batches)

    _, resumed_loader = make_loader(checkpoint)
    # The resumed process starts with a different global random state.
    torch.manual_seed(987)
    resumed = list(resumed_loader)

    assert len(resumed) == len(uninterrupted) == NUM_ROWS // batch_size - 4
    for actual, expected in zip(resumed, uninterrupted):
        assert actual["id"].tolist() == expected["id"].tolist()
        assert torch.equal(actual["noise"], expected["noise"])


@pytest.mark.parametrize("on_error", ["skip", "fill"])
def test_sample_info_survives_transform_errors(lance_table, on_error):
    """The single-row retry and the rows after a bad one keep their positions."""

    def read(bad_ids=(), **kwargs):
        def transform(batch, samples):
            if set(batch["id"].to_pylist()) & set(bad_ids):
                raise ValueError("bad row")
            return _record_sample_info(batch, samples)

        rows = StreamingDataset(
            lance_table,
            num_splits=2,
            shuffle_seed=SHUFFLE_SEED,
            read_batch_size=8,
            transform=transform,
            pass_sample_info=True,
            **kwargs,
        )
        return {row["id"]: row for row in rows if row["id"] is not None}

    expected = read()
    # One bad row per split, so that no other row is left out of the epoch.
    bad_ids = [id_ for id_, row in expected.items() if row["position"] in (20, 21)]
    kwargs = {"fill_value": {"id": None}} if on_error == "fill" else {}
    actual = read(bad_ids, on_transform_error=on_error, **kwargs)

    for id_ in bad_ids:
        del expected[id_]
    assert actual == expected


def test_sample_info_with_permutation_table_uses_seed_and_epoch_zero(lance_table):
    plan = (
        lancedb.permutation.permutation_builder(lance_table)
        .split_random(fixed=4, seed=1)
        .execute()
    )
    rows = StreamingDataset(
        lance_table,
        permutation_table=plan,
        transform=_record_sample_info,
        pass_sample_info=True,
    )
    assert [row["seed"] for row in rows] == [
        streaming.sample_seed(0, 0, position) for position in range(NUM_ROWS)
    ]


def test_pass_sample_info_requires_transform(lance_table):
    with pytest.raises(ValueError, match="pass_sample_info requires transform"):
        StreamingDataset(lance_table, pass_sample_info=True)


def test_pass_sample_info_rejects_shared_rows(lance_table):
    """A row shared by several windows has no single seed or position."""
    plan = (
        lancedb.permutation.permutation_builder(lance_table)
        .windows(4)
        .split_random(fixed=1, seed=1)
        .execute()
    )
    with pytest.raises(ValueError, match="cannot be combined with shared_rows"):
        StreamingDataset(
            lance_table,
            permutation_table=plan,
            transform=_record_sample_info,
            pass_sample_info=True,
            shared_rows=True,
        )


@pytest.mark.parametrize(
    ("configured", "detected", "expected"),
    [(2, 8, 2), (None, 3, 3), (None, None, 1)],
)
def test_transform_parallelism_configures_executor(
    lance_table, monkeypatch, configured, detected, expected
):
    """Explicit transform parallelism overrides the detected CPU count."""
    real_executor = streaming.ThreadPoolExecutor
    monkeypatch.setattr(streaming.os, "cpu_count", lambda: detected)

    with patch.object(streaming, "ThreadPoolExecutor", wraps=real_executor) as executor:
        list(
            StreamingDataset(
                lance_table,
                num_splits=NUM_SPLITS,
                shuffle_seed=SHUFFLE_SEED,
                transform_parallelism=configured,
            )
        )

    assert executor.call_args_list[-1].kwargs["max_workers"] == expected


@pytest.mark.parametrize("transform_parallelism", [0, -1])
def test_transform_parallelism_must_be_positive(lance_table, transform_parallelism):
    with pytest.raises(
        ValueError, match="transform_parallelism must be greater than 0"
    ):
        StreamingDataset(
            lance_table,
            num_splits=NUM_SPLITS,
            transform_parallelism=transform_parallelism,
        )


# ---------------------------------------------------------------------------
# Backpressure / transform_queue_depth tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("transform_queue_depth", [0, -1])
def test_transform_queue_depth_must_be_positive(lance_table, transform_queue_depth):
    """transform_queue_depth=0 or negative must raise ValueError."""
    with pytest.raises(
        ValueError, match="transform_queue_depth must be greater than 0"
    ):
        StreamingDataset(
            lance_table,
            num_splits=NUM_SPLITS,
            transform_queue_depth=transform_queue_depth,
        )


@pytest.mark.parametrize("transform_queue_depth", [1, 2, 4])
def test_transform_queue_depth_correctness(lance_table, transform_queue_depth):
    """With backpressure enabled, every row is still yielded exactly once."""
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform_queue_depth=transform_queue_depth,
        read_batch_size=8,
    )
    items = list(ds)
    assert sorted(item["id"] for item in items) == list(range(NUM_ROWS))


def test_transform_queue_depth_matches_no_backpressure(lance_table):
    """With backpressure enabled the same samples are produced as without it."""
    ds_unlimited = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform_queue_depth=None,
    )
    ds_limited = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform_queue_depth=1,
    )
    assert [item["id"] for item in ds_unlimited] == [
        item["id"] for item in ds_limited
    ], "transform_queue_depth must not affect the sample ordering or set"


def _pickle_round_trip(dataset):
    # The shared-memory counters only pickle while spawning a child process.
    state = dataset.__getstate__()
    shared = {
        key: state.pop(key)
        for key in ("_worker_stats", "_untracked_worker_iteration", "_filled_count")
    }
    restored = StreamingDataset.__new__(StreamingDataset)
    restored.__setstate__({**pickle.loads(pickle.dumps(state)), **shared})
    return restored


def _peak_read_ahead(dataset):
    peak = 0
    for consumed, _ in enumerate(dataset, start=1):
        peak = max(peak, NUM_ROWS - dataset.unscanned_rows - consumed)
    return peak


@pytest.mark.parametrize("pickled", [False, True])
@pytest.mark.parametrize(
    ("num_splits", "transform_parallelism", "depth"),
    [(1, 1, 4), (1, 16, 17), (4, 16, 5), (4, 18, 6)],
)
def test_default_transform_queue_depth_bounds_read_ahead(
    lance_table, monkeypatch, num_splits, transform_parallelism, depth, pickled
):
    from concurrent.futures import Future

    def submit_immediately(executor, fn, *args, **kwargs):
        # Simulate I/O and transforms that always finish between training steps.
        future = Future()
        future.set_result(fn(*args, **kwargs))
        return future

    monkeypatch.setattr(streaming.ThreadPoolExecutor, "submit", submit_immediately)
    read_batch_size = 2
    io_queue_depth = 2

    def make(**kwargs):
        dataset = StreamingDataset(
            lance_table,
            num_splits=num_splits,
            shuffle_seed=SHUFFLE_SEED,
            read_batch_size=read_batch_size,
            io_queue_depth=io_queue_depth,
            transform_parallelism=transform_parallelism,
            **kwargs,
        )
        return _pickle_round_trip(dataset) if pickled else dataset

    limit = num_splits * (io_queue_depth + depth) * read_batch_size
    assert _peak_read_ahead(make()) <= limit
    assert _peak_read_ahead(make(transform_queue_depth=None)) > limit


@pytest.mark.parametrize(
    ("num_splits", "worker_info", "options", "expected"),
    [
        (1, None, {}, 32),
        (4, None, {}, 32),
        (4, FakeWorkerInfo(id=1, num_workers=4), {}, 32),
        (1, None, {"transform_queue_depth": None}, 32),
        # One of the two batches is finished and partly consumed.
        (1, None, {"transform_queue_depth": 2}, 1),
    ],
)
def test_transform_queue_depth_and_concurrent_transforms(
    tmp_path, monkeypatch, num_splits, worker_info, options, expected
):
    transform_parallelism = 32
    read_batch_size = 2
    table = lancedb.connect(tmp_path).create_table(
        "data", pa.table({"id": list(range(400))})
    )

    class ImmediateIOExecutor(streaming.ThreadPoolExecutor):
        def __init__(self, max_workers):
            super().__init__(max_workers=max_workers)
            self.immediate = max_workers != transform_parallelism

        def submit(self, fn, *args, **kwargs):
            future = super().submit(fn, *args, **kwargs)
            if self.immediate:
                future.exception()
            return future

    monkeypatch.setattr(streaming, "ThreadPoolExecutor", ImmediateIOExecutor)
    lock = threading.Lock()
    reached, release = threading.Event(), threading.Event()
    running = 0

    def transform(batch, samples):
        nonlocal running
        # Each split's first batch finishes, so the consumer can start.
        if samples.positions[0] >= num_splits:
            with lock:
                running += 1
                if running == expected:
                    reached.set()
            release.wait(30)
        return batch.to_pylist()

    dataset = StreamingDataset(
        table,
        num_splits=num_splits,
        shuffle_seed=SHUFFLE_SEED,
        read_batch_size=read_batch_size,
        io_queue_depth=40,
        transform=transform,
        pass_sample_info=True,
        transform_parallelism=transform_parallelism,
        worker_info_override=worker_info,
        **options,
    )
    with contextlib.closing(iter(dataset)) as samples:
        try:
            next(samples)
            assert reached.wait(10), f"Only {running} transforms ran at once"
            if options.get("transform_queue_depth") is not None:
                assert not release.wait(0.2)
                assert running == expected
        finally:
            release.set()


def test_transform_queue_depth_bounds_cooked_rows(lance_table):
    """prefetch_queue_depth stays within transform_queue_depth * read_batch_size
    per split when observed from the main thread during iteration."""
    n_splits = 4
    batch_size = 8
    cooked_depth = 2
    # max cooked rows across all 4 splits: 4 * 2 * 8 = 64
    max_allowed = n_splits * cooked_depth * batch_size

    ds = StreamingDataset(
        lance_table,
        num_splits=n_splits,
        shuffle_seed=SHUFFLE_SEED,
        transform_queue_depth=cooked_depth,
        read_batch_size=batch_size,
        transform_parallelism=1,
        world_size=1,
    )

    peak = 0
    for _ in ds:
        depth = ds.prefetch_queue_depth
        if depth > peak:
            peak = depth

    # The main thread observes depth *after* popping a row, so the peak is at
    # most max_allowed (one row already popped from the split just served).
    assert peak <= max_allowed, (
        f"prefetch_queue_depth peaked at {peak}, expected <= {max_allowed}"
    )


def test_raw_queue_depth_bounded_when_transform_is_the_bottleneck(tmp_path):
    """io_queue_depth bounds raw_batches even when transform is the bottleneck.

    Regression test for a bug where Stage 1 (I/O) applied no backpressure at
    all: _fill_io only capped io_pending (in-flight fetches) at
    io_queue_depth, but every completed fetch was drained into raw_batches
    unconditionally (_drain_io) and immediately replaced by a new fetch
    (_fill_io again), so I/O kept racing arbitrarily far ahead of a slow
    transform stage -- raw_batches had no cap of its own.
    transform_queue_depth did not help either: its admission check in
    _try_submit_tx only counts cooked rows and in-flight transform futures
    (`len(cooked[i]) + len(tx_pending[i]) * batch_size`); it never looks at
    len(raw_batches[i]), so it cannot throttle Stage 1.

    The fix makes _fill_io count both io_pending and raw_batches against the
    io_queue_depth budget, so raw_queue_depth should never exceed
    io_queue_depth * read_batch_size per split, regardless of how slow the
    transform stage is.

    I/O is forced to run synchronously (same technique as
    test_transform_queue_depth_does_not_admit_at_capacity_minus_one) so the
    assertion is deterministic regardless of machine load, rather than
    relying on a real-time race between I/O and transform threads.  Only the
    transform runs on a real background thread (with a short sleep) so the
    consumer genuinely blocks waiting for it, letting Stage 1 attempt to run
    ahead between blocking waits.
    """
    import concurrent.futures as cf
    from concurrent.futures import ThreadPoolExecutor
    from unittest.mock import patch
    import pyarrow as pa
    import time

    n_rows = 200
    read_batch_size = 10
    io_queue_depth = 2
    transform_queue_depth = 2
    max_allowed = io_queue_depth * read_batch_size

    db = lancedb.connect(tmp_path)
    table = db.create_table("t", pa.table({"id": list(range(n_rows))}))

    def slow_transform(batch: pa.RecordBatch) -> list:
        time.sleep(0.005)
        return batch.column("id").to_pylist()

    original_submit = ThreadPoolExecutor.submit

    def synchronous_io_submit(self, fn, *args, **kwargs):
        if getattr(fn, "__name__", "") == "_io_call":
            fut = cf.Future()
            try:
                fut.set_result(fn(*args, **kwargs))
            except Exception as exc:
                fut.set_exception(exc)
            return fut
        return original_submit(self, fn, *args, **kwargs)

    with patch.object(ThreadPoolExecutor, "submit", synchronous_io_submit):
        ds = StreamingDataset(
            table,
            num_splits=1,
            shuffle_seed=SHUFFLE_SEED,
            read_batch_size=read_batch_size,
            io_queue_depth=io_queue_depth,
            transform_queue_depth=transform_queue_depth,
            transform_parallelism=1,
            transform=slow_transform,
        )

        peak_raw = 0
        ids = []
        for item in ds:
            ids.append(item)  # slow_transform yields bare ids, not dicts
            if ds.raw_queue_depth > peak_raw:
                peak_raw = ds.raw_queue_depth

    assert peak_raw <= max_allowed, (
        f"raw_queue_depth peaked at {peak_raw}, expected <= {max_allowed} "
        "(io_queue_depth * read_batch_size)"
    )
    # The backpressure fix must not come at the cost of dropping or
    # duplicating rows.
    assert sorted(ids) == list(range(n_rows))


def test_transform_queue_depth_does_not_admit_at_capacity_minus_one(tmp_path):
    """Admission requires a full read_batch_size of free space, not just one slot.

    The test intercepts ThreadPoolExecutor.submit to make I/O calls execute
    synchronously on the main thread.  This ensures all raw batches land in
    raw_batches (via _drain_io) before _try_submit_tx evaluates the admission
    predicate for the first time.  Without this, the I/O future for batch N+1
    might still be in io_pending at the capacity-minus-one transition, leaving
    raw_batches empty and causing _try_submit_tx to skip the admission check
    entirely — so both the correct and the broken predicate produce depth=0
    observations and the test cannot distinguish them.

    With all raw batches pre-loaded in raw_batches the 4→3 cooked transition
    (consuming one row from a full cooked queue) always triggers _try_submit_tx
    against a non-empty raw_batches.

    With transform_queue_depth=1 and batch_size=4, max_cooked_rows=4.
    A transform may only be submitted when in_pipeline + batch_size <= 4, i.e.
    when in_pipeline == 0 (cooked is completely empty).  Under the old broken
    predicate (in_pipeline >= max_cooked_rows) the second transform would be
    admitted with cooked containing batch_size-1 rows still unconsumed.
    """
    import concurrent.futures as cf
    from concurrent.futures import ThreadPoolExecutor
    from unittest.mock import patch

    db = lancedb.connect(tmp_path)
    batch_size = 4
    # Four full batches → four transform submissions to observe.
    table = db.create_table("t", pa.table({"id": list(range(batch_size * 4))}))

    cooked_at_submit: list[int] = []

    original_submit = ThreadPoolExecutor.submit

    def tracking_submit(self, fn, *args, **kwargs):
        name = getattr(fn, "__name__", "")
        if name == "_io_call":
            # Run I/O synchronously on the calling (main) thread and return an
            # already-completed Future.  _drain_io checks fut.done(), so a
            # completed Future is moved to raw_batches immediately on the next
            # _advance call — making raw-batch readiness deterministic at the
            # capacity-minus-one transition instead of depending on I/O thread
            # scheduling.
            fut = cf.Future()
            try:
                fut.set_result(fn(*args, **kwargs))
            except Exception as exc:
                fut.set_exception(exc)
            return fut
        if name == "_tx_call_guarded":
            # Capture cooked depth synchronously on the main thread before the
            # transform worker can drain the queue.
            ref = ds._cooked_ref
            cooked_at_submit.append(len(ref[0]) if ref is not None else -1)
        return original_submit(self, fn, *args, **kwargs)

    with patch.object(ThreadPoolExecutor, "submit", tracking_submit):
        ds = StreamingDataset(
            table,
            num_splits=1,
            shuffle_seed=42,
            read_batch_size=batch_size,
            transform_queue_depth=1,
            transform_parallelism=1,
        )
        list(ds)

    assert len(cooked_at_submit) == 4, (
        f"Expected 4 transform submissions (one per batch), got {len(cooked_at_submit)}"
    )
    # With full-batch backpressure each transform is only admitted when the
    # cooked queue is completely empty (depth == 0).  The old broken predicate
    # would admit at depth == batch_size - 1 == 3.
    assert all(depth == 0 for depth in cooked_at_submit), (
        "Transform admitted with non-empty cooked queue; full-batch backpressure "
        "requires in_pipeline + batch_size <= max_cooked_rows before admission. "
        f"Cooked depths at each submission: {cooked_at_submit}"
    )


# ---------------------------------------------------------------------------
# Deprecated parameter name tests
# ---------------------------------------------------------------------------


def test_prefetch_batches_deprecated_warns(lance_table, caplog):
    """prefetch_batches logs a deprecation warning and behaves like io_queue_depth."""
    with caplog.at_level(logging.WARNING, logger="lancedb.streaming"):
        ds = StreamingDataset(
            lance_table,
            num_splits=NUM_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            prefetch_batches=2,
        )
    messages = [r.message for r in caplog.records if r.levelno >= logging.WARNING]
    assert any("deprecated" in m.lower() and "io_queue_depth" in m for m in messages), (
        f"Expected deprecation warning mentioning io_queue_depth; got: {messages}"
    )
    assert sorted(item["id"] for item in ds) == list(range(NUM_ROWS))


def test_filter_limits_rows(tmp_path):
    """A filter expression is applied to the permutation so only matching rows
    are yielded.  IDs 0..59 pass ``id < 60``; the other 60 are excluded."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("data", pa.table({"id": list(range(NUM_ROWS))}))

    ds = StreamingDataset(
        table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        filter="id < 60",
    )
    items = list(ds)

    ids = [item["id"] for item in items]
    assert sorted(ids) == list(range(60)), f"Expected ids 0-59, got {sorted(ids)}"


def test_filter_too_few_rows_raises(tmp_path):
    """A filter that leaves fewer rows than num_splits raises ValueError at
    construction time because each split must have at least one row."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("data", pa.table({"id": list(range(NUM_ROWS))}))

    with pytest.raises(ValueError, match="at least 1 row per split"):
        StreamingDataset(
            table,
            num_splits=NUM_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            filter="id < 0",
        )


def test_columns_limits_output_columns(tmp_path):
    """Only the requested columns are present in each yielded row."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "data",
        pa.table({"id": list(range(NUM_ROWS)), "val": list(range(NUM_ROWS))}),
    )

    ds = StreamingDataset(
        table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        columns=["id"],
    )
    items = list(ds)

    assert len(items) == NUM_ROWS
    assert all(list(item.keys()) == ["id"] for item in items), (
        "Expected only 'id' column in each row"
    )
    assert sorted(item["id"] for item in items) == list(range(NUM_ROWS))


@pytest.mark.parametrize("block_size", [None, 3])
def test_projected_schema_reads_are_independent_of_width(
    tmp_path, monkeypatch, block_size
):
    columns = [f"f{i}" for i in range(64)]
    table = lancedb.connect(tmp_path).create_table(
        "data", pa.table({name: np.arange(12) for name in columns})
    )
    schema = type(table).schema
    reads = 0

    def count_schema(table):
        nonlocal reads
        reads += 1
        return schema.fget(table)

    monkeypatch.setattr(type(table), "schema", property(count_schema))
    counts = []
    for projection in (columns[:4], columns):
        reads = 0
        dataset = StreamingDataset(
            table,
            num_splits=1,
            shuffle=False,
            block_size=block_size,
            columns=projection,
        )
        assert list(dataset) == [dict.fromkeys(projection, i) for i in range(12)]
        counts.append(reads)
    assert counts[0] == counts[1], counts


@pytest.mark.parametrize("filter", [None, "id >= 0"])
@pytest.mark.parametrize("block_size", [None, 8])
def test_columns_selects_nested_fields(tmp_path, block_size, filter):
    """A struct field path reads the same with and without block_size."""
    db = lancedb.connect(tmp_path)
    meta = [{"a": i, "with-dash": -i} if i % 5 else None for i in range(NUM_ROWS)]
    table = db.create_table("data", pa.table({"id": range(NUM_ROWS), "meta": meta}))
    columns = ["id", "meta.a", "meta.with-dash"]

    ds = StreamingDataset(
        table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        columns=columns,
        filter=filter,
        block_size=block_size,
    )

    assert sorted(ds, key=lambda row: row["id"]) == [
        dict(zip(columns, (i, i, -i) if i % 5 else (i, None, None)))
        for i in range(NUM_ROWS)
    ]


@pytest.mark.parametrize("filter", [None, "id >= 0"])
@pytest.mark.parametrize("block_size", [None, 8])
def test_columns_selects_quoted_names(tmp_path, block_size, filter):
    """A quoted name reads the same with and without block_size."""
    db = lancedb.connect(tmp_path)
    values = pa.table({"id": range(NUM_ROWS), "user name": range(NUM_ROWS)})
    table = db.create_table("data", values)

    ds = StreamingDataset(
        table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        columns=["id", "`user name`"],
        filter=filter,
        block_size=block_size,
    )

    assert sorted(ds, key=lambda row: row["id"]) == [
        {"id": i, "`user name`": i} for i in range(NUM_ROWS)
    ]


@pytest.mark.parametrize("block_size", [None, 8])
def test_pack_sequences_reads_nested_tokens(tmp_path, block_size):
    db = lancedb.connect(tmp_path)
    docs = [{"tokens": [i + 1, i + 1]} for i in range(NUM_ROWS)]
    table = db.create_table("data", pa.table({"doc": docs}))

    ds = StreamingDataset(
        table,
        num_splits=1,
        shuffle=False,
        columns=["doc.tokens"],
        pack_sequences=3,
        eos_id=0,
        pad_id=0,
        blocks_per_epoch=2,
        block_size=block_size,
    )

    assert [block["input_ids"].tolist() for block in ds] == [[1, 1, 0], [2, 2, 0]]


def test_columns_invalid_column_raises(tmp_path):
    """Requesting a column that does not exist raises an error at iteration time."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("data", pa.table({"id": list(range(NUM_ROWS))}))

    ds = StreamingDataset(
        table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        columns=["nonexistent"],
    )
    with pytest.raises(ValueError):
        list(ds)


def test_shuffle_clump_size_yields_all_rows(lance_table):
    """shuffle_clump_size still produces a complete epoch with no duplicates or
    omissions — clumping affects I/O locality, not correctness."""
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        shuffle_clump_size=4,
    )
    items = list(ds)

    assert sorted(item["id"] for item in items) == list(range(NUM_ROWS)), (
        "Expected every row exactly once with shuffle_clump_size set"
    )


# ---------------------------------------------------------------------------
# on_transform_error tests
# ---------------------------------------------------------------------------


class BadRowError(ValueError):
    """Raised by the failing transforms below when a batch contains a bad id."""


def _failing_transform(bad_ids: set):
    """A transform that raises BadRowError whenever the batch has a bad id.

    Raises on the full batch and on any single-row slice containing a bad id,
    so per-row isolation drops exactly the bad rows.
    """

    def transform(batch: pa.RecordBatch) -> list:
        ids = batch.column("id").to_pylist()
        bad = sorted(set(ids) & bad_ids)
        if bad:
            raise BadRowError(f"bad ids in batch: {bad}")
        return [{"id": i} for i in ids]

    return transform


def _fill_workers_transform(batch: pa.RecordBatch) -> list[dict]:
    ids = batch.column("id").to_pylist()
    if 0 in ids or 60 in ids:
        raise BadRowError("bad row")
    return [{"id": row_id} for row_id in ids]


def _skip_one_row_per_split_transform(batch: pa.RecordBatch) -> list[dict]:
    if any(row_id % 10 == 5 for row_id in batch.column("id").to_pylist()):
        raise BadRowError("bad row")
    return batch.to_pylist()


def _sequential_split_members(table) -> list[list[int]]:
    """Return each split's ids in yield order for shuffle=False.

    With a single rank and no workers the round-robin yields one row per split
    per cycle, so item k of a clean run belongs to split k % NUM_SPLITS.
    """
    ds = StreamingDataset(table, num_splits=NUM_SPLITS, shuffle=False)
    members: list[list[int]] = [[] for _ in range(NUM_SPLITS)]
    for k, row in enumerate(ds):
        members[k % NUM_SPLITS].append(row["id"])
    return members


def test_on_transform_error_default_raises(lance_table):
    """By default a transform exception propagates and aborts iteration."""
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform=_failing_transform({7}),
    )
    with pytest.raises(BadRowError):
        list(ds)


def test_on_transform_error_invalid_value(lance_table):
    with pytest.raises(ValueError, match="on_transform_error"):
        StreamingDataset(lance_table, num_splits=NUM_SPLITS, on_transform_error="bogus")


def test_on_transform_error_fill_requires_one_replacement(lance_table):
    kwargs = dict(num_splits=NUM_SPLITS, on_transform_error="fill")
    with pytest.raises(ValueError, match="exactly one"):
        StreamingDataset(lance_table, **kwargs)
    with pytest.raises(ValueError, match="exactly one"):
        StreamingDataset(
            lance_table, **kwargs, fill_value={"id": -1}, repair=lambda exc, row: row
        )
    with pytest.raises(ValueError, match="require on_transform_error='fill'"):
        StreamingDataset(lance_table, num_splits=NUM_SPLITS, fill_value=None)
    StreamingDataset(lance_table, **kwargs, fill_value=None)


def test_on_transform_error_fill_preserves_rows_and_positions(lance_table):
    """Uneven failures are replaced in place, including an entirely bad split."""
    members = _sequential_split_members(lance_table)
    bad_ids = set(members[0]) | {members[5][7]}
    clean = [
        row["id"]
        for row in StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    ]
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="fill",
        fill_value={"id": -1, "vector": [0.0, 0.0]},
    )
    assert ds.rows_filled == 0
    rows = list(ds)
    assert [row["id"] for row in rows] == [
        -1 if row_id in bad_ids else row_id for row_id in clean
    ]
    assert len(rows) == NUM_ROWS
    assert ds.rows_filled == len(bad_ids)
    assert ds.rows_skipped == 0

    placeholders = [row for row in rows if row["id"] == -1]
    placeholders[0]["vector"][0] = 1.0
    assert all(row["vector"] == [0.0, 0.0] for row in placeholders[1:])


def test_on_transform_error_fill_repair_receives_failed_row(lance_table):
    bad_ids = {5, 17, 46}
    repaired = []

    def repair(exc: Exception, row_batch: pa.RecordBatch) -> dict:
        assert isinstance(exc, BadRowError)
        assert row_batch.num_rows == 1
        row_id = row_batch.column("id")[0].as_py()
        repaired.append(row_id)
        return {"id": row_id, "repaired": True}

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="fill",
        repair=repair,
    )
    rows = list(ds)
    assert sorted(row["id"] for row in rows) == list(range(NUM_ROWS))
    assert set(repaired) == bad_ids
    assert {row["id"] for row in rows if row.get("repaired")} == bad_ids
    assert ds.rows_filled == len(bad_ids)


def test_on_transform_error_fill_repair_error_propagates(lance_table):
    def broken_repair(exc: Exception, row_batch: pa.RecordBatch):
        raise RuntimeError("repair failed")

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        transform=_failing_transform({5}),
        on_transform_error="fill",
        repair=broken_repair,
    )
    with pytest.raises(RuntimeError, match="repair failed"):
        list(ds)


def test_on_transform_error_fill_counts_across_workers(lance_table):
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_fill_workers_transform,
        on_transform_error="fill",
        fill_value={"id": -1},
    )
    loader = StreamingDataLoader(
        ds,
        batch_size=6,
        num_workers=2,
        multiprocessing_context="spawn",
    )
    iterator = iter(loader)
    try:
        ids = [row_id for batch in iterator for row_id in batch["id"].tolist()]
    finally:
        iterator._shutdown_workers()
    assert len(ids) == NUM_ROWS
    assert ids.count(-1) == 2
    assert ds.rows_filled == 2


@pytest.mark.parametrize("num_workers", [0, 2])
def test_statistics_count_every_thread_worker_and_iteration(lance_table, num_workers):
    baseline = StreamingDataset(
        lance_table, num_splits=1, read_batch_size=2, io_queue_depth=1, shuffle=False
    )
    list(baseline)

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        read_batch_size=2,
        shuffle=False,
        transform=_skip_one_row_per_split_transform,
        on_transform_error="skip",
    )
    start = ds.state_dict()
    loader = StreamingDataLoader(
        ds,
        batch_size=6,
        num_workers=num_workers,
        multiprocessing_context="spawn" if num_workers else None,
    )
    fetch_time = transform_time = 0
    for iteration in (1, 2):
        ds.load_state_dict(start)
        rows = sum(len(batch["id"]) for batch in loader)
        assert rows == NUM_ROWS - NUM_SPLITS
        # Only consumed_rows starts again with each iteration.
        assert ds.consumed_rows == rows
        assert ds.rows_skipped == NUM_SPLITS * iteration
        assert ds.bytes_loaded == baseline.bytes_loaded * iteration
        assert ds.fetch_time > fetch_time
        assert ds.transform_time > transform_time
        fetch_time, transform_time = ds.fetch_time, ds.transform_time


def test_on_transform_error_skip_drops_bad_rows(lance_table):
    """With one bad row per split, 'skip' yields every good row exactly once
    and counts the dropped rows in rows_skipped."""
    members = _sequential_split_members(lance_table)
    bad_ids = {members[i][4] for i in range(NUM_SPLITS)}

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="skip",
    )
    assert ds.rows_skipped == 0

    ids = [row["id"] for row in ds]

    assert sorted(ids) == sorted(set(range(NUM_ROWS)) - bad_ids)
    assert ds.rows_skipped == NUM_SPLITS


def test_on_transform_error_skip_uneven_ends_at_last_complete_cycle(lance_table):
    """When one split loses more rows than the others, the epoch ends at the
    last cycle where every split still has a row — no crash, no bad rows, and
    every step remains one sample per split."""
    members = _sequential_split_members(lance_table)
    bad_ids = set(members[0][:3])  # all 3 bad rows in split 0

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="skip",
    )
    items = [row["id"] for row in ds]

    rows_per_split = NUM_ROWS // NUM_SPLITS
    expected_cycles = rows_per_split - len(bad_ids)
    assert len(items) == expected_cycles * NUM_SPLITS
    assert len(set(items)) == len(items), "duplicate samples yielded"
    assert not set(items) & bad_ids, "a bad row was yielded"
    # Split 0 contributed exactly its surviving rows, in order, one per cycle.
    survivors = [i for i in members[0] if i not in bad_ids]
    assert items[0::NUM_SPLITS] == survivors[:expected_cycles]


def test_on_transform_error_warn_logs(lance_table, caplog):
    """'warn' skips like 'skip' but logs a warning for the failing batch."""
    members = _sequential_split_members(lance_table)
    bad_ids = {members[i][3] for i in range(NUM_SPLITS)}

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="warn",
    )
    with caplog.at_level(logging.WARNING, logger="lancedb.streaming"):
        items = list(ds)

    assert len(items) == NUM_ROWS - NUM_SPLITS
    assert ds.rows_skipped == NUM_SPLITS
    assert "Skipped" in caplog.text
    assert "BadRowError" in caplog.text


def test_on_transform_error_callable_selective(lance_table):
    """A callable handler can skip expected errors and re-raise the rest."""
    members = _sequential_split_members(lance_table)
    bad_ids = {members[i][0] for i in range(NUM_SPLITS)}

    handled: list[Exception] = []

    def handler(exc: Exception) -> bool:
        handled.append(exc)
        return isinstance(exc, BadRowError)

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error=handler,
    )
    items = list(ds)
    assert len(items) == NUM_ROWS - NUM_SPLITS
    assert handled and all(isinstance(exc, BadRowError) for exc in handled)

    def broken_transform(batch: pa.RecordBatch) -> list:
        raise TypeError("boom")

    ds2 = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=broken_transform,
        on_transform_error=handler,
    )
    with pytest.raises(TypeError, match="boom"):
        list(ds2)


@pytest.mark.parametrize("on_error", ["skip", "fill"])
def test_transform_wrong_row_count_raises(lance_table, on_error):
    """A transform that returns the wrong number of rows is an error even with
    error recovery enabled — silent shrinkage would corrupt accounting."""

    def drops_rows(batch: pa.RecordBatch) -> list:
        return batch.column("id").to_pylist()[:-1]

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        transform=drops_rows,
        on_transform_error=on_error,
        **({"fill_value": {"id": -1}} if on_error == "fill" else {}),
    )
    with pytest.raises(ValueError, match="one output row per input row"):
        list(ds)


def test_skip_deterministic_across_runs(lance_table):
    """With a fixed seed, skipping produces the identical sample sequence on
    every run — skips are data-dependent, not run-dependent."""
    bad_ids = {5, 17, 46}

    def run() -> tuple[list[int], int]:
        ds = StreamingDataset(
            lance_table,
            num_splits=NUM_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            transform=_failing_transform(bad_ids),
            on_transform_error="skip",
        )
        return [row["id"] for row in ds], ds.rows_skipped

    ids_a, skipped_a = run()
    ids_b, skipped_b = run()
    assert ids_a == ids_b
    assert skipped_a == skipped_b
    assert not set(ids_a) & bad_ids


def test_skip_elastic_det_across_world_sizes(lance_table):
    """With equal bad-row counts per split, skipping preserves the full
    elastic-determinism guarantee: identical global batches at every step for
    every compatible world_size."""
    members = _sequential_split_members(lance_table)
    bad_ids = {members[i][6] for i in range(NUM_SPLITS)}

    def collect(world_size: int) -> list[frozenset[int]]:
        micro = GLOBAL_BATCH_SIZE // world_size
        iters = [
            iter(
                StreamingDataset(
                    lance_table,
                    num_splits=NUM_SPLITS,
                    shuffle=False,
                    rank=rank,
                    world_size=world_size,
                    transform=_failing_transform(bad_ids),
                    on_transform_error="skip",
                )
            )
            for rank in range(world_size)
        ]
        _STOP = object()
        batches: list[frozenset[int]] = []
        while True:
            step_samples: set[int] = set()
            exhausted = 0
            for it in iters:
                for _ in range(micro):
                    val = next(it, _STOP)
                    if val is _STOP:
                        exhausted += 1
                        break
                    step_samples.add(val["id"])
            if exhausted == len(iters):
                break
            assert exhausted == 0, (
                "Rank iterators exhausted at different steps despite equal "
                "bad-row counts per split"
            )
            batches.append(frozenset(step_samples))
        return batches

    reference = collect(1)
    assert len(reference) == NUM_ROWS // NUM_SPLITS - 1
    for ws in (2, 3, 4):
        assert collect(ws) == reference, f"world_size={ws} diverged"


def test_fill_elastic_determinism_and_checkpoint(lance_table):
    """Uneven fills keep every global step and resume across world sizes."""
    members = _sequential_split_members(lance_table)
    bad_ids = {members[0][0], members[0][2], members[6][1]}
    kwargs = dict(
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="fill",
        fill_value={"id": -1},
    )
    reference = [row["id"] for row in StreamingDataset(lance_table, **kwargs)]
    ref_steps = [
        sorted(reference[start : start + GLOBAL_BATCH_SIZE])
        for start in range(0, len(reference), GLOBAL_BATCH_SIZE)
    ]
    assert len(ref_steps) == STEPS_PER_EPOCH

    for world_size in (1, 2, 3, 4):
        micro = GLOBAL_BATCH_SIZE // world_size
        datasets = [
            StreamingDataset(lance_table, rank=rank, world_size=world_size, **kwargs)
            for rank in range(world_size)
        ]
        iters = [iter(ds) for ds in datasets]
        steps = [
            sorted(next(it)["id"] for it in iters for _ in range(micro))
            for _ in range(STEPS_PER_EPOCH)
        ]
        assert steps == ref_steps
        assert all(next(it, None) is None for it in iters)

    world_size = 2
    micro = GLOBAL_BATCH_SIZE // world_size
    datasets = [
        StreamingDataset(lance_table, rank=rank, world_size=world_size, **kwargs)
        for rank in range(world_size)
    ]
    iters = [iter(ds) for ds in datasets]
    for _ in range(3):
        for it in iters:
            for _ in range(micro):
                next(it)
    states = [ds.state_dict() for ds in datasets]
    for it in iters:
        it.close()
    merged = StreamingDataset.merge_state_dicts(states)
    assert merged["positions_consumed_per_split"] == [3] * NUM_SPLITS
    assert merged["samples_consumed_per_split"] == [3] * NUM_SPLITS

    resumed = StreamingDataset(lance_table, **kwargs)
    resumed.load_state_dict(merged)
    assert [row["id"] for row in resumed] == reference[3 * NUM_SPLITS :]


def test_resumability_with_skips_same_topology(lance_table):
    """Checkpointing mid-epoch with skipped rows resumes exactly: no sample
    repeated, no sample lost, skipped rows stay skipped."""
    members = _sequential_split_members(lance_table)
    # Uneven skips: positions diverge across splits (2 bad in split 0, 1 in
    # split 5), which only a position-based checkpoint can resume exactly.
    bad_ids = {members[0][2], members[0][3], members[5][7]}
    kwargs = dict(
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="skip",
    )

    reference = [row["id"] for row in StreamingDataset(lance_table, **kwargs)]
    rows_per_split = NUM_ROWS // NUM_SPLITS
    assert len(reference) == (rows_per_split - 2) * NUM_SPLITS

    steps = 3
    ds = StreamingDataset(lance_table, **kwargs)
    it = iter(ds)
    consumed = [next(it)["id"] for _ in range(steps * NUM_SPLITS)]
    checkpoint = ds.state_dict()
    it.close()

    # Split 0 skipped positions 2 and 3 within its first 3 yields; split 5's
    # bad row is beyond the checkpoint.  Everything else is at 3 = the sample
    # count.
    positions = checkpoint["positions_consumed_per_split"]
    assert positions[0] == 5
    assert positions[1:] == [3] * (NUM_SPLITS - 1)
    assert checkpoint["samples_consumed_per_split"] == [3] * NUM_SPLITS

    ds2 = StreamingDataset(lance_table, **kwargs)
    ds2.load_state_dict(checkpoint)
    resumed = [row["id"] for row in ds2]

    assert consumed == reference[: steps * NUM_SPLITS]
    assert resumed == reference[steps * NUM_SPLITS :]


def test_resumability_with_skips_elastic_merge(lance_table):
    """Elastic resume with skips: each rank's checkpoint knows exact positions
    only for its own splits; merge_state_dicts recovers the global state, and
    a run on a different world_size continues exactly."""
    members = _sequential_split_members(lance_table)
    # Bad rows early in split 0 (rank 0) and split 6 (rank 1 of a ws=2 run) so
    # both ranks' position vectors diverge before the checkpoint.
    bad_ids = {members[0][0], members[0][2], members[6][1]}
    kwargs = dict(
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="skip",
    )

    reference = [row["id"] for row in StreamingDataset(lance_table, **kwargs)]

    steps = 3
    world_size = 2
    micro = GLOBAL_BATCH_SIZE // world_size
    datasets = [
        StreamingDataset(lance_table, rank=rank, world_size=world_size, **kwargs)
        for rank in range(world_size)
    ]
    iters = [iter(ds) for ds in datasets]
    seen: list[frozenset[int]] = []
    for _ in range(steps):
        step_samples = set()
        for it in iters:
            for _ in range(micro):
                step_samples.add(next(it)["id"])
        seen.append(frozenset(step_samples))
    states = [ds.state_dict() for ds in datasets]
    for it in iters:
        it.close()

    merged = StreamingDataset.merge_state_dicts(states)
    expected_positions = [3] * NUM_SPLITS
    expected_positions[0] = 5  # skipped positions 0 and 2
    expected_positions[6] = 4  # skipped position 1
    assert merged["positions_consumed_per_split"] == expected_positions

    # The first 3 global batches match the world_size=1 reference.
    ref_batches = [
        frozenset(reference[s * NUM_SPLITS : (s + 1) * NUM_SPLITS])
        for s in range(len(reference) // NUM_SPLITS)
    ]
    assert seen == ref_batches[:steps]

    # Resume on world_size=1 from the merged state.
    ds_resume = StreamingDataset(lance_table, **kwargs)
    ds_resume.load_state_dict(merged)
    resumed = [row["id"] for row in ds_resume]
    assert resumed == reference[steps * NUM_SPLITS :]


def test_rows_skipped_flushed_when_split_entirely_bad(lance_table):
    """A split whose rows all fail never completes a cycle, so the epoch ends
    immediately — but rows_skipped must still report the drops after the
    iterator exits (the shared-memory counter is flushed on exhaustion)."""
    members = _sequential_split_members(lance_table)
    bad_ids = set(members[0])  # every row of split 0 is bad

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
        transform=_failing_transform(bad_ids),
        on_transform_error="skip",
    )
    assert list(ds) == []
    assert ds.rows_skipped == len(bad_ids)


def test_merge_state_dicts_validates_consistency(lance_table):
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    state = ds.state_dict()
    other = dict(state, shuffle_seed=SHUFFLE_SEED + 1)
    with pytest.raises(ValueError, match="shuffle_seed mismatch"):
        StreamingDataset.merge_state_dicts([state, other])
    with pytest.raises(ValueError, match="at least one"):
        StreamingDataset.merge_state_dicts([])


@pytest.mark.parametrize(
    ("use_loader", "rank1_rows", "split_ranks"),
    [(False, 4, None), (True, 0, None), (False, 4, [1, 0])],
)
def test_merge_state_dicts_preserves_each_ranks_resume(
    lance_table, use_loader, rank1_rows, split_ranks
):
    def reader(rank):
        return StreamingDataset(
            lance_table,
            num_splits=2,
            rank=rank,
            world_size=2,
            split_ranks=split_ranks,
            shuffle_seed=SHUFFLE_SEED,
        )

    datasets = [reader(0), reader(1)]
    if use_loader:
        batches = [iter(StreamingDataLoader(ds, batch_size=8)) for ds in datasets]
        try:
            next(batches[0])
            states = [ds.state_dict() for ds in datasets]
        finally:
            for it in batches:
                it._shutdown_workers()
    else:
        states = [
            _checkpoint_after(datasets[0], 8),
            _checkpoint_after(datasets[1], rank1_rows),
        ]
    merged = StreamingDataset.merge_state_dicts(states)

    for rank, rows in enumerate((8, rank1_rows)):
        expected = _samples(reader(rank))[rows:]
        resumed = reader(rank)
        resumed.load_state_dict(merged)
        assert _samples(resumed) == expected
    for rank, state in enumerate(states):
        owned = (split_ranks or [0, 1]).index(rank)
        assert state["rank"] == rank
        assert state["owned_splits"] == [owned]


@pytest.mark.parametrize("num_workers", [None, 0, 1, 2])
def test_merge_state_dicts_rejects_out_of_step_shared_readers(lance_table, num_workers):
    def checkpoint(rounds):
        splits_per_rank = max(1, num_workers or 0)
        dataset = StreamingDataset(
            lance_table,
            rank=0,
            world_size=2,
            num_splits=2 * splits_per_rank,
            shuffle_seed=SHUFFLE_SEED,
        )
        if num_workers is None:
            return _checkpoint_after(dataset, rounds * 4)

        loader = StreamingDataLoader(
            dataset,
            batch_size=4,
            num_workers=num_workers,
            multiprocessing_context="spawn" if num_workers else None,
        )
        batches = iter(loader)
        try:
            for _ in range(rounds * splits_per_rank):
                next(batches)
            return dataset.state_dict()
        finally:
            batches._shutdown_workers()

    states = [checkpoint(2), checkpoint(1)]
    with pytest.raises(ValueError, match=r"split 0.*ranks 0 and 0"):
        StreamingDataset.merge_state_dicts(states)


def test_merge_state_dicts_ignores_loaded_progress_on_unowned_splits(lance_table):
    kwargs = dict(num_splits=2, shuffle=False, shuffle_seed=SHUFFLE_SEED)
    baseline = _checkpoint_after(StreamingDataset(lance_table, **kwargs), 12)
    rank0 = StreamingDataset(lance_table, rank=0, world_size=2, **kwargs)
    rank1 = StreamingDataset(lance_table, rank=1, world_size=2, **kwargs)
    rank0.load_state_dict(baseline)
    state0 = _checkpoint_after(rank0, 2)
    state1 = _checkpoint_after(rank1, 4)
    assert state0["samples_consumed_per_split"] == [8, 6]
    assert state0["positions_consumed_per_split"] == [8, 6]

    with pytest.raises(ValueError, match=r"no owner for split 1.*ranks \[0\]"):
        StreamingDataset.merge_state_dicts([state0])

    merged = StreamingDataset.merge_state_dicts([state0, state1])
    assert merged["samples_consumed_per_split"] == [8, 4]
    assert merged["positions_consumed_per_split"] == [8, 4]
    assert merged["owned_splits"] is None
    assert "rank" not in merged
    with pytest.raises(ValueError, match="already merged"):
        StreamingDataset.merge_state_dicts([merged, state1])


def test_merge_state_dicts_compares_replica_positions_when_counts_match(lance_table):
    dataset = StreamingDataset(
        lance_table, num_splits=1, shuffle=False, shuffle_seed=SHUFFLE_SEED
    )
    state = _checkpoint_after(dataset, 4)
    assert StreamingDataset.merge_state_dicts([state, state])[
        "positions_consumed_per_split"
    ] == [4]
    replica = dict(state, positions_consumed_per_split=[5])
    with pytest.raises(ValueError, match=r"split 0.*ranks 0 and 0"):
        StreamingDataset.merge_state_dicts([state, replica])


def test_merge_state_dicts_keeps_legacy_maxima_with_warning(lance_table):
    dataset = StreamingDataset(
        lance_table, num_splits=2, shuffle=False, shuffle_seed=SHUFFLE_SEED
    )
    state = dataset.state_dict()
    legacy = {
        key: value
        for key, value in state.items()
        if key not in {"rank", "owned_splits"}
    }
    rank0 = dict(legacy, samples_consumed_per_split=[2, 0])
    del rank0["positions_consumed_per_split"]
    rank1 = dict(
        legacy, samples_consumed_per_split=[0, 2], positions_consumed_per_split=[0, 3]
    )

    with pytest.warns(UserWarning, match="legacy.*without split ownership"):
        merged = StreamingDataset.merge_state_dicts([rank0, rank1])

    assert merged["samples_consumed_per_split"] == [2, 2]
    assert merged["positions_consumed_per_split"] == [2, 3]
    for states in ([rank0, state], [state, rank0]):
        with pytest.raises(ValueError, match="legacy.*ownership-aware"):
            StreamingDataset.merge_state_dicts(states)


def test_load_state_dict_without_positions_key(lance_table):
    """Checkpoints from before positions_consumed_per_split existed still
    resume exactly (positions equal sample counts when nothing is skipped)."""
    reference = [
        row["id"]
        for row in StreamingDataset(
            lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED
        )
    ]

    steps = 4
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    it = iter(ds)
    for _ in range(steps * NUM_SPLITS):
        next(it)
    checkpoint = ds.state_dict()
    it.close()
    del checkpoint["positions_consumed_per_split"]

    ds2 = StreamingDataset(
        lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED
    )
    ds2.load_state_dict(checkpoint)
    resumed = [row["id"] for row in ds2]
    assert resumed == reference[steps * NUM_SPLITS :]


def test_num_splits_defaults_to_world_size(lance_table):
    """Omitting num_splits gives world_size splits (one per rank)."""
    ds = StreamingDataset(
        lance_table,
        shuffle_seed=SHUFFLE_SEED,
    )
    assert ds._num_splits == 1  # world_size defaults to 1

    ds_ws2 = StreamingDataset(
        lance_table,
        rank=0,
        world_size=2,
        shuffle_seed=SHUFFLE_SEED,
    )
    assert ds_ws2._num_splits == 2


def test_shuffle_false_sequential_and_deterministic(lance_table):
    """shuffle=False produces identical ordering across two fresh instances."""
    ds1 = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    ds2 = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    first = [item["id"] for item in ds1]
    second = [item["id"] for item in ds2]
    assert first == second, "shuffle=False must be deterministic"
    assert sorted(first) == list(range(NUM_ROWS)), "All rows must be present"


def test_shuffle_false_vs_true_differ(lance_table):
    """shuffle=True and shuffle=False produce different orderings."""
    ds_shuf = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=True,
        shuffle_seed=SHUFFLE_SEED,
    )
    ds_seq = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle=False,
    )
    shuffled = [item["id"] for item in ds_shuf]
    sequential = [item["id"] for item in ds_seq]
    assert shuffled != sequential, "Shuffled and sequential orderings should differ"


def test_shuffle_seed_none_generates_stable_seed(lance_table):
    """shuffle_seed=None resolves to a concrete integer at construction time.

    A second dataset built with the same resolved seed must produce the same ordering.
    """
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=None,
    )
    assert isinstance(ds._shuffle_seed, int), (
        "shuffle_seed=None must resolve to an integer"
    )
    first = [item["id"] for item in ds]

    ds2 = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=ds._shuffle_seed,
    )
    second = [item["id"] for item in ds2]
    assert first == second, "Same resolved seed must produce the same ordering"


# Sequence packing tests


def _create_token_table(tmp_path, documents):
    db = lancedb.connect(tmp_path)
    tokens = pa.array(documents, type=pa.list_(pa.int64()))
    return db.create_table("tokens", pa.table({"tokens": tokens}))


def _packed_dataset(table, pack_sequences, *, blocks_per_epoch, pad_id=0, **kwargs):
    return StreamingDataset(
        table,
        shuffle=False,
        columns=["tokens"],
        pack_sequences=pack_sequences,
        eos_id=9,
        pad_id=pad_id,
        blocks_per_epoch=blocks_per_epoch,
        **kwargs,
    )


# One row per split, or one block with every row: the sample covers every row.
@pytest.mark.parametrize("num_splits, block_size", [(4, None), (1, 4)])
@pytest.mark.parametrize(
    "on_error, extra, blocks",
    [
        ("skip", {}, 12),
        ("warn", {}, 12),
        (lambda exc: True, {}, 12),
        ("fill", {"fill_value": [5, 5, 5]}, 16),
    ],
)
def test_pack_auto_blocks_with_null_token_lists(
    tmp_path, on_error, extra, blocks, num_splits, block_size
):
    docs = [None, [1, 2, 3], [4, 5, 6], [7, 8, 9]]
    options = dict(
        blocks_per_epoch="auto", num_splits=num_splits, block_size=block_size
    )
    table = _create_token_table(tmp_path / "some", docs)
    with (
        pytest.warns(UserWarning, match="approximate"),
        pytest.raises(ValueError, match="null token lists"),
    ):
        _packed_dataset(table, 1, **options)

    options.update(on_transform_error=on_error, **extra)
    with pytest.warns(UserWarning, match="approximate"):
        dataset = _packed_dataset(table, 1, **options)
    assert dataset.state_dict()["blocks_per_epoch"] == blocks
    assert len(list(dataset)) == blocks

    all_null = _create_token_table(tmp_path / "all", [None] * 4)
    with pytest.warns(UserWarning, match="approximate"):
        dataset = _packed_dataset(all_null, 1, **options)
    assert dataset.state_dict()["blocks_per_epoch"] == num_splits


@pytest.mark.parametrize("list_kind", ["list", "large_list", "fixed_size_list"])
@pytest.mark.parametrize("labeled", [False, True])
@pytest.mark.parametrize("token_type", [pa.uint16(), pa.uint64()])
def test_pack_integer_list_layouts_and_checkpoint(
    tmp_path, list_kind, labeled, token_type
):
    # Every split crosses document and read-batch boundaries. The last cycle
    # has padding, and the first document's tail survives a checkpoint.
    docs = [list(range(10 + row * 12, 10 + row * 12 + 12)) for row in range(6)]
    labels = [[token if i % 3 else -100 for i, token in enumerate(doc)] for doc in docs]
    if list_kind != "fixed_size_list":
        docs[1] = []
        labels[1] = []
        docs[4] = docs[4][:3]
        labels[4] = labels[4][:3]
    make_type = {
        "list": lambda value_type: pa.list_(value_type),
        "large_list": lambda value_type: pa.large_list(value_type),
        "fixed_size_list": lambda value_type: pa.list_(value_type, 12),
    }[list_kind]
    cols = {
        "tokens": pa.array(docs, type=make_type(token_type)),
        "targets": pa.array(labels, type=make_type(pa.int32())),
    }
    table = lancedb.connect(tmp_path).create_table("docs", pa.table(cols))
    pack_len = 5
    blocks_per_split = 9
    kwargs = dict(
        num_splits=2,
        read_batch_size=2,
        columns=["targets", "tokens"] if labeled else ["tokens"],
        pack_label_column="targets" if labeled else None,
        shuffle=False,
        pack_sequences=pack_len,
        blocks_per_epoch=blocks_per_split * 2,
        eos_id=9,
        pad_id=0,
    )

    # Independent scalar reference: split in storage order and insert an EOS
    # after every document, then partition the flattened streams into blocks.
    expected_by_split = []
    for split in range(2):
        tokens, targets, starts = [], [], []
        for row in range(split * 3, (split + 1) * 3):
            starts.append(len(tokens))
            tokens.extend(docs[row] + [9])
            targets.extend(labels[row] + [-100])
        budget = blocks_per_split * pack_len
        tokens.extend([0] * (budget - len(tokens)))
        targets.extend([-100] * (budget - len(targets)))
        blocks = []
        for start in range(0, budget, pack_len):
            end = start + pack_len
            doc_ids = [
                sum(start < boundary <= pos for boundary in starts)
                for pos in range(start, end)
            ]
            block = {"input_ids": tokens[start:end], "doc_ids": doc_ids}
            if labeled:
                block["labels"] = targets[start:end]
            blocks.append(block)
        expected_by_split.append(blocks)
    expected = [
        expected_by_split[split][step]
        for step in range(blocks_per_split)
        for split in range(2)
    ]

    def as_lists(block):
        assert all(value.dtype == torch.int64 for value in block.values())
        return {key: value.tolist() for key, value in block.items()}

    ds = StreamingDataset(table, **kwargs)
    it = iter(ds)
    first = [next(it), next(it)]
    checkpoint = ds.state_dict()
    saved = pickle.loads(pickle.dumps(checkpoint))
    assert checkpoint == saved
    assert checkpoint["pack_buffers"][0]["tokens"] == docs[0][5:] + [9]
    assert type(checkpoint["pack_buffers"][0]["tokens"]) is list
    if labeled:
        assert checkpoint["pack_buffers"][0]["labels"] == labels[0][5:] + [-100]
        assert type(checkpoint["pack_buffers"][0]["labels"]) is list

    assert [as_lists(b) for b in first] == expected[:2]
    assert [as_lists(b) for b in it] == expected[2:]
    # Emitting later blocks cannot modify either the caller's prior tensors
    # or the ordinary list-valued checkpoint.
    assert [as_lists(b) for b in first] == expected[:2]
    assert checkpoint == saved
    resumed = StreamingDataset(table, **kwargs)
    resumed.load_state_dict(saved)
    assert [as_lists(b) for b in resumed] == expected[2:]


@pytest.mark.parametrize("list_kind", ["list", "large_list", "fixed_size_list"])
def test_packed_rows_use_sliced_arrow_offsets(list_kind):
    docs = [[11, None, 13], [21, 22, 23], [31, 32, 33], [41, 42, None]]
    make_type = {
        "list": pa.list_(pa.int16()),
        "large_list": pa.large_list(pa.int16()),
        "fixed_size_list": pa.list_(pa.int16(), 3),
    }[list_kind]
    array = pa.array(docs, type=make_type)
    # Values outside the selected range are irrelevant to this read.
    selected = array.slice(1, 2)
    rows = streaming._packed_rows(selected)
    assert [row.tolist() for row in rows] == docs[1:3]
    assert all(not row.flags.writeable for row in rows)
    assert all(np.shares_memory(row, selected.flatten().to_numpy()) for row in rows)


def test_pack_sequences_checkpoint_with_block_size(tmp_path):
    table = _create_token_table(
        tmp_path,
        [[1], [2], [10, 11, 12, 13, 14, 15, 16, 17], [20]],
    )
    kwargs = dict(
        pack_sequences=5,
        blocks_per_epoch=4,
        num_splits=2,
        block_size=2,
    )
    reference = [
        block["input_ids"].tolist() for block in _packed_dataset(table, **kwargs)
    ]

    dataset = _packed_dataset(table, **kwargs)
    iterator = iter(dataset)
    first_cycle = [next(iterator), next(iterator)]
    checkpoint = dataset.state_dict()
    iterator.close()

    resumed = _packed_dataset(table, **kwargs)
    resumed.load_state_dict(checkpoint)
    remaining = [block["input_ids"].tolist() for block in resumed]

    assert [block["input_ids"].tolist() for block in first_cycle] == reference[:2]
    assert checkpoint["blocks_emitted_per_split"] == [1, 1]
    assert remaining == reference[2:]


def test_pack_sequences_emits_blocks_and_pads_final_tail(tmp_path):
    table = _create_token_table(tmp_path, [[1, 2], [3, 4], [5]])
    dataset = _packed_dataset(table, 6, blocks_per_epoch=2)

    blocks = list(dataset)

    assert len(blocks) == 2
    assert blocks[0]["input_ids"].tolist() == [1, 2, 9, 3, 4, 9]
    assert blocks[0]["doc_ids"].tolist() == [0, 0, 0, 1, 1, 1]
    assert blocks[1]["input_ids"].tolist() == [5, 9, 0, 0, 0, 0]
    assert blocks[1]["doc_ids"].tolist() == [0, 0, 0, 0, 0, 0]
    assert blocks[0]["input_ids"].dtype == torch.int64
    assert blocks[0]["doc_ids"].dtype == torch.int64


@pytest.mark.parametrize("block_size", [None, 2])
@pytest.mark.parametrize("labels_first", [False, True])
def test_packed_labels_align_and_resume_after_rank_change(
    tmp_path, block_size, labels_first
):
    # Token 7 has different labels even within the same document. Labels cannot
    # be reconstructed by looking up token IDs or by tracking document boundaries.
    documents = [[7, 7, 2, 3, 4, 5], [], [7], [3, 4]]
    labels = [[-100, 7, 2, -100, 4, 5], [], [-100], [3, -100]]
    table = lancedb.connect(tmp_path).create_table(
        "docs", pa.table({"tokens": documents, "targets": labels})
    )
    columns = ["targets", "tokens"] if labels_first else ["tokens", "targets"]
    kwargs = dict(
        columns=columns,
        pack_label_column="targets",
        pack_sequences=4,
        blocks_per_epoch=6,
        num_splits=2,
        block_size=block_size,
        eos_id=9,
        pad_id=0,
        shuffle=False,
    )

    def reference(parts, sep, pad):
        # Independently flatten each logical split, then interleave fixed blocks.
        streams = [sum((row + [sep] for row in parts[i : i + 2]), []) for i in (0, 2)]
        padded = [x + [pad] * (12 - len(x)) for x in streams]
        return [x[j : j + 4] for j in (0, 4, 8) for x in padded]

    expected_ids = reference(documents, 9, 0)
    expected_labels = reference(labels, -100, -100)
    ranks = [StreamingDataset(table, world_size=2, rank=i, **kwargs) for i in range(2)]
    iters = [iter(ds) for ds in ranks]
    blocks = [next(it) for it in iters]
    state = StreamingDataset.merge_state_dicts([ds.state_dict() for ds in ranks])
    for it in iters:
        it.close()
    assert state["blocks_emitted_per_split"] == [1, 1]
    assert state["owned_splits"] is None
    assert state["pack_buffers"][0]["labels"] == [4, 5, -100]
    resumed = StreamingDataset(table, **kwargs)
    resumed.load_state_dict(state)
    blocks.extend(resumed)
    assert [b["input_ids"].tolist() for b in blocks] == expected_ids
    assert [b["labels"].tolist() for b in blocks] == expected_labels
    assert all(b["labels"].dtype == torch.int64 for b in blocks)
    legacy = _packed_dataset(
        table, 4, blocks_per_epoch=6, num_splits=2, block_size=block_size
    )
    assert "pack_label_column" not in legacy.state_dict()
    assert [b["doc_ids"].tolist() for b in blocks] == [
        b["doc_ids"].tolist() for b in legacy
    ]


@pytest.mark.parametrize(
    "targets,message",
    [
        ([[5]], "one label per input token"),
        ([[None, 5]], "null labels"),
        ([None], "null labels"),
    ],
)
def test_packed_labels_reject_misaligned_rows(tmp_path, targets, message):
    table = lancedb.connect(tmp_path).create_table(
        "docs",
        pa.table(
            {"tokens": [[5, 5]], "targets": pa.array(targets, pa.list_(pa.int64()))}
        ),
    )
    ds = StreamingDataset(
        table,
        shuffle=False,
        columns=["tokens", "targets"],
        pack_label_column="targets",
        pack_sequences=4,
        eos_id=9,
        pad_id=0,
        blocks_per_epoch=1,
    )
    with pytest.raises(ValueError, match=message):
        list(ds)


@pytest.mark.parametrize("replacement", [([1], [10, 11]), ([1, 2], [10])])
@pytest.mark.parametrize("use_repair", [False, True])
def test_packed_labels_reject_misaligned_fill(tmp_path, replacement, use_repair):
    table = lancedb.connect(tmp_path).create_table(
        "docs", pa.table({"tokens": [[1, 2]], "targets": [[10]]})
    )
    fill = (
        {"repair": lambda exc, row: replacement}
        if use_repair
        else {"fill_value": replacement}
    )
    ds = StreamingDataset(
        table,
        shuffle=False,
        num_splits=1,
        columns=["tokens", "targets"],
        pack_label_column="targets",
        pack_sequences=2,
        eos_id=9,
        pad_id=0,
        blocks_per_epoch=2,
        on_transform_error="fill",
        **fill,
    )
    with pytest.raises(ValueError, match="one label per"):
        next(iter(ds))


@pytest.mark.parametrize("use_repair", [False, True])
def test_packed_labels_aligned_fill_checkpoint(tmp_path, use_repair):
    table = lancedb.connect(tmp_path).create_table(
        "docs", pa.table({"tokens": [[1, 2]], "targets": [[10]]})
    )
    replacement = ([3, 4], [30, 40])
    fill = (
        {"repair": lambda exc, row: replacement}
        if use_repair
        else {"fill_value": replacement}
    )
    kwargs = dict(
        shuffle=False,
        num_splits=1,
        columns=["tokens", "targets"],
        pack_label_column="targets",
        pack_sequences=2,
        eos_id=9,
        pad_id=0,
        blocks_per_epoch=2,
        on_transform_error="fill",
        **fill,
    )
    ds = StreamingDataset(table, **kwargs)
    it = iter(ds)
    block = next(it)
    assert block["input_ids"].tolist() == [3, 4]
    assert block["labels"].tolist() == [30, 40]
    state = ds.state_dict()
    assert state["pack_buffers"][0]["tokens"] == [9]
    assert state["pack_buffers"][0]["labels"] == [-100]
    it.close()
    resumed = StreamingDataset(table, **kwargs)
    resumed.load_state_dict(state)
    block = next(iter(resumed))
    assert block["input_ids"].tolist() == [9, 0]
    assert block["labels"].tolist() == [-100, -100]


@pytest.mark.parametrize("block_size", [None, 2])
def test_packed_labels_support_projected_columns_and_validate_types(
    tmp_path, block_size
):
    table = lancedb.connect(tmp_path).create_table(
        "docs",
        pa.table(
            {
                "tokens": [[4, 5], [1, 2]],
                "targets": [[-100, 5], [1, -100]],
                "floats": [[0.5, 1.0], [0.1, 0.2]],
            }
        ),
    )
    opts = dict(
        pack_label_column="supervision",
        pack_sequences=3,
        eos_id=9,
        pad_id=0,
        block_size=block_size,
        shuffle=False,
    )
    with pytest.warns(UserWarning, match="approximate token-count sample"):
        ds = StreamingDataset(
            table,
            columns={"supervision": "targets", "ids": "tokens"},
            blocks_per_epoch="auto",
            **opts,
        )
    assert [item["labels"].tolist() for item in ds] == [
        [-100, 5, -100],
        [1, -100, -100],
    ]
    with pytest.raises(ValueError, match="label column with integer values"):
        StreamingDataset(
            table,
            columns={"supervision": "floats", "ids": "tokens"},
            blocks_per_epoch=1,
            **opts,
        )


def test_packed_labels_bind_checkpoint_to_column(tmp_path):
    table = lancedb.connect(tmp_path).create_table(
        "docs", pa.table({"a": [[1, 2, 3]], "b": [[2, 3, 4]]})
    )
    opts = dict(
        columns=["a", "b"],
        pack_sequences=2,
        blocks_per_epoch=2,
        eos_id=9,
        pad_id=0,
        shuffle=False,
    )
    ds = StreamingDataset(table, pack_label_column="a", **opts)
    it = iter(ds)
    next(it)
    state = ds.state_dict()
    it.close()
    with pytest.raises(ValueError, match="pack_label_column"):
        StreamingDataset(table, pack_label_column="b", **opts).load_state_dict(state)
    state["pack_buffers"][0]["labels"].pop()
    with pytest.raises(ValueError, match="one label per buffered token"):
        ds.load_state_dict(state)


def test_pack_sequences_pads_lagging_splits(tmp_path):
    table = _create_token_table(
        tmp_path,
        [[1], [2], [10, 11, 12, 13, 14, 15, 16, 17], [20]],
    )
    dataset = _packed_dataset(table, 5, blocks_per_epoch=6, num_splits=2)
    iterator = iter(dataset)
    first = next(iterator)
    # The second split is already filled but has not emitted its first block.
    partial = dataset._checkpoint_snapshot()
    assert partial["pack_buffers"][1]["tokens"] == list(range(10, 18)) + [9]
    second = next(iterator)
    assert dataset.state_dict()["pack_buffers"][1]["tokens"] == [15, 16, 17, 9]
    input_ids = [block["input_ids"].tolist() for block in (first, second, *iterator)]
    # Split 0 has four real tokens including EOS markers, while split 1 has
    # eleven. Packing must emit three complete two-split cycles.
    assert input_ids == [
        [1, 9, 2, 9, 0],
        [10, 11, 12, 13, 14],
        [0, 0, 0, 0, 0],
        [15, 16, 17, 9, 20],
        [0, 0, 0, 0, 0],
        [9, 0, 0, 0, 0],
    ]

    per_rank = []
    for rank in range(2):
        rank_dataset = _packed_dataset(
            table,
            5,
            blocks_per_epoch=6,
            num_splits=2,
            world_size=2,
            rank=rank,
        )
        per_rank.append([block["input_ids"].tolist() for block in rank_dataset])

    assert [len(blocks) for blocks in per_rank] == [3, 3]
    sharded = [block for cycle in zip(*per_rank) for block in cycle]
    assert sharded == input_ids


@pytest.mark.parametrize("block_size", [None, 2])
def test_pack_sequences_uses_sql_projection_for_budget_and_reads(tmp_path, block_size):
    table = _create_token_table(tmp_path, [[1], [2], [3]])
    with pytest.warns(UserWarning, match="approximate token-count sample"):
        dataset = StreamingDataset(
            table,
            shuffle=False,
            columns={"ids": "array_append(tokens, CAST(8 AS BIGINT))"},
            pack_sequences=3,
            eos_id=9,
            pad_id=0,
            blocks_per_epoch="auto",
            block_size=block_size,
        )

    assert dataset.state_dict()["blocks_per_epoch"] == 3
    assert [block["input_ids"].tolist() for block in dataset] == [
        [1, 8, 9],
        [2, 8, 9],
        [3, 8, 9],
    ]


def test_pack_sequences_auto_estimates_filtered_token_column(tmp_path):
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "tokens",
        pa.table(
            {
                "tokens": pa.array([[1] * 4, [2] * 9], type=pa.list_(pa.int64())),
                "keep": [True, False],
            }
        ),
    )
    table.add(
        pa.table(
            {
                "tokens": pa.array([[3] * 4, [4] * 9], type=pa.list_(pa.int64())),
                "keep": [True, False],
            }
        )
    )

    with pytest.warns(UserWarning, match="approximate token-count sample"):
        dataset = _packed_dataset(
            table,
            5,
            blocks_per_epoch="auto",
            num_splits=2,
            filter="keep",
        )

    # Two kept documents contain 8 tokens plus 2 EOS tokens: two blocks.
    assert dataset.state_dict()["blocks_per_epoch"] == 2


def test_pack_sequences_checkpoint_resumes_on_new_topology(tmp_path):
    table = _create_token_table(
        tmp_path,
        [[1], [2], [10, 11, 12, 13, 14, 15, 16, 17], [20]],
    )
    kwargs = dict(pack_sequences=5, blocks_per_epoch=6, num_splits=2)
    reference = list(_packed_dataset(table, **kwargs))

    datasets = [
        _packed_dataset(table, world_size=2, rank=rank, **kwargs) for rank in range(2)
    ]
    iterators = [iter(dataset) for dataset in datasets]
    first_cycle = [next(iterator) for iterator in iterators]
    checkpoint = StreamingDataset.merge_state_dicts(
        [dataset.state_dict() for dataset in datasets]
    )
    for iterator in iterators:
        iterator.close()

    resumed = _packed_dataset(table, **kwargs)
    resumed.load_state_dict(checkpoint)
    actual_remaining = list(resumed)

    assert [block["input_ids"].tolist() for block in first_cycle] == [
        [1, 9, 2, 9, 0],
        [10, 11, 12, 13, 14],
    ]
    assert checkpoint["blocks_emitted_per_split"] == [1, 1]
    assert [block["input_ids"].tolist() for block in actual_remaining] == [
        block["input_ids"].tolist() for block in reference[2:]
    ]
    assert [block["doc_ids"].tolist() for block in actual_remaining] == [
        block["doc_ids"].tolist() for block in reference[2:]
    ]


def _packed_rank_checkpoint(table, rank, blocks):
    dataset = _packed_dataset(
        table, 5, blocks_per_epoch=6, num_splits=2, rank=rank, world_size=2
    )
    return _checkpoint_after(dataset, blocks)


@pytest.fixture
def packed_merge_table(tmp_path):
    return _create_token_table(
        tmp_path, [[1], [2], [10, 11, 12, 13, 14, 15, 16, 17], [20]]
    )


def test_packed_merge_rejects_out_of_step_shared_readers(packed_merge_table):
    ahead, behind, *rank1 = [
        _packed_rank_checkpoint(packed_merge_table, rank, blocks)
        for rank, blocks in ((0, 2), (0, 1), (1, 2), (1, 2))
    ]
    for states in ([ahead, behind, *rank1], [behind, ahead, *rank1]):
        with pytest.raises(
            ValueError, match=r"split 0 between ranks 0 and 0: blocks emitted"
        ):
            StreamingDataset.merge_state_dicts(states)

    merged = StreamingDataset.merge_state_dicts([ahead, ahead, *rank1])
    assert merged["blocks_emitted_per_split"] == [2, 2]


@pytest.mark.parametrize("field", ["samples consumed", "pack buffer"])
def test_packed_merge_rejects_replicas_with_equal_blocks(packed_merge_table, field):
    rank0, rank1 = [
        _packed_rank_checkpoint(packed_merge_table, rank, 1) for rank in range(2)
    ]
    replica = pickle.loads(pickle.dumps(rank1))
    if field == "samples consumed":
        replica["samples_consumed_per_split"][1] += 1
    else:
        replica["pack_buffers"][1]["tokens"][0] += 1
    with pytest.raises(ValueError, match=rf"split 1 between ranks 1 and 1: {field}"):
        StreamingDataset.merge_state_dicts([rank0, rank1, replica])


def test_packed_merge_uses_only_owner_progress(packed_merge_table):
    kwargs = dict(blocks_per_epoch=6, num_splits=2)
    baseline = _checkpoint_after(_packed_dataset(packed_merge_table, 5, **kwargs), 4)
    rank0 = _packed_dataset(packed_merge_table, 5, rank=0, world_size=2, **kwargs)
    rank0.load_state_dict(baseline)
    state0 = rank0.state_dict()
    state1 = _packed_rank_checkpoint(packed_merge_table, 1, 1)
    assert state0["blocks_emitted_per_split"] == [2, 2]

    with pytest.raises(ValueError, match=r"no owner for split 1.*ranks \[0\]"):
        StreamingDataset.merge_state_dicts([state0])
    with pytest.raises(ValueError, match="same global step"):
        StreamingDataset.merge_state_dicts([state0, state1])


def test_packed_merge_copies_buffers_and_accepts_string_keys(packed_merge_table):
    states = [_packed_rank_checkpoint(packed_merge_table, rank, 1) for rank in range(2)]
    replica = dict(
        states[1],
        pack_buffers={
            str(split): buffer for split, buffer in states[1]["pack_buffers"].items()
        },
    )
    merged = StreamingDataset.merge_state_dicts([*states, replica])
    states[1]["pack_buffers"][1]["tokens"].clear()
    assert merged["pack_buffers"][1]["tokens"] == [15, 16, 17, 9]


def test_packed_merge_keeps_legacy_maximum_with_warning(packed_merge_table):
    states = [
        _packed_rank_checkpoint(packed_merge_table, rank, blocks)
        for rank, blocks in ((0, 1), (0, 2), (1, 2))
    ]
    legacy = [
        {
            key: value
            for key, value in state.items()
            if key not in {"rank", "owned_splits"}
        }
        for state in states
    ]
    with pytest.warns(UserWarning, match="legacy.*without split ownership"):
        merged = StreamingDataset.merge_state_dicts(legacy)
    assert merged["blocks_emitted_per_split"] == [2, 2]
    for mixed in ([legacy[1], states[2]], [states[1], legacy[2]]):
        with pytest.raises(ValueError, match="legacy.*ownership-aware"):
            StreamingDataset.merge_state_dicts(mixed)


def test_rte_packed_projection_uses_the_plan_branch(tmp_path):
    from lancedb import RTEWriteSpec
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("tokens", pa.list_(pa.int64())),
        ]
    )
    main = db.create_table(
        "documents",
        pa.Table.from_pylist(
            [{"id": 1, "tokens": [10, 11]}, {"id": 2, "tokens": [20, 21]}],
            schema=schema,
        ),
    )
    training = main.branches.create("training")
    training.set_unenforced_primary_key("id")
    training.enable_rte(RTEWriteSpec.unsharded())
    main.drop_columns(["tokens"])
    main.add_columns({"tokens": "id"})
    assert main.version == training.version
    assert pa.types.is_integer(main.schema.field("tokens").type)

    kwargs = dict(
        columns={"ids": "tokens"},
        pack_sequences=3,
        eos_id=9,
        pad_id=0,
        blocks_per_epoch=2,
        num_splits=1,
    )
    training.checkout(training.version)
    explicit = StreamingDataset(training, shuffle=False, **kwargs)
    plan = permutation_builder(training).split_sequential(fixed=1).execute()
    external = StreamingDataset(main, permutation_table=plan, **kwargs)
    expected = [[10, 11, 9], [20, 21, 9]]
    assert [row["input_ids"].tolist() for row in explicit] == expected
    assert [row["input_ids"].tolist() for row in external] == expected
    fingerprint = explicit.state_dict()["output_schema_fingerprint"]
    # A deferred schema lookup must resolve the same historical projection.
    external._output_schema_fingerprint = None
    assert external.state_dict()["output_schema_fingerprint"] == fingerprint


def test_packed_checkpoint_requires_complete_split_cycle(tmp_path):
    table = _create_token_table(tmp_path, [[1], [2], [10], [20]])
    dataset = _packed_dataset(table, pack_sequences=3, blocks_per_epoch=4, num_splits=2)
    iterator = iter(dataset)

    next(iterator)
    with pytest.raises(RuntimeError, match="complete logical step boundary"):
        dataset.state_dict()

    next(iterator)
    assert dataset.state_dict()["blocks_emitted_per_split"] == [1, 1]
    iterator.close()


@pytest.mark.parametrize("labeled", [False, True])
def test_streaming_dataloader_commits_consumed_packed_batches(tmp_path, labeled):
    documents = [[1, 2, 3, 4, 5], [6], [10, 20, 30, 40, 50], [60]]
    values = {"tokens": documents}
    columns = ["tokens"]
    if labeled:
        values["targets"] = [[-100, -100, 3, 4, 5], [6], [-100] * 5, [60]]
        columns.append("targets")
    table = lancedb.connect(tmp_path).create_table("docs", pa.table(values))
    kwargs = dict(
        pack_sequences=4,
        blocks_per_epoch=4,
        num_splits=2,
        columns=columns,
        pack_label_column="targets" if labeled else None,
        shuffle=False,
        eos_id=9,
        pad_id=0,
    )
    dataset = StreamingDataset(table, **kwargs)
    loader = StreamingDataLoader(
        dataset,
        batch_size=1,
        num_workers=2,
        multiprocessing_context="spawn",
        prefetch_factor=2,
    )
    iterator = iter(loader)
    try:
        next(iterator)
        with pytest.raises(RuntimeError, match="complete logical step boundary"):
            dataset.state_dict()

        next(iterator)
        checkpoint = dataset.state_dict()
        uninterrupted = [{k: v.tolist() for k, v in b.items()} for b in iterator]
    finally:
        iterator._shutdown_workers()

    resumed = StreamingDataset(table, **kwargs)
    resumed.load_state_dict(checkpoint)
    resumed_loader = StreamingDataLoader(
        resumed,
        batch_size=1,
        num_workers=2,
        multiprocessing_context="spawn",
        prefetch_factor=2,
    )
    resumed_iterator = iter(resumed_loader)
    try:
        remaining = [{k: v.tolist() for k, v in b.items()} for b in resumed_iterator]
    finally:
        resumed_iterator._shutdown_workers()

    assert checkpoint["blocks_emitted_per_split"] == [1, 1]
    if labeled:
        assert checkpoint["pack_buffers"][0]["labels"] == [5, -100]
        assert checkpoint["pack_buffers"][1]["labels"] == [-100, -100]
    assert remaining == uninterrupted


def test_pack_sequences_validates_configuration_and_tokens(tmp_path):
    table = _create_token_table(tmp_path, [[1, 2]])

    with pytest.raises(ValueError, match="pad_id is required"):
        StreamingDataset(
            table,
            shuffle=False,
            columns=["tokens"],
            pack_sequences=4,
            eos_id=9,
        )

    with pytest.raises(ValueError, match="blocks_per_epoch is required"):
        StreamingDataset(
            table,
            shuffle=False,
            columns=["tokens"],
            pack_sequences=4,
            eos_id=9,
            pad_id=0,
        )

    with pytest.raises(ValueError, match="must be divisible"):
        _packed_dataset(table, 4, blocks_per_epoch=3, num_splits=2)

    with pytest.raises(ValueError, match="positive integer or 'auto'"):
        _packed_dataset(table, 4, blocks_per_epoch="estimate")

    checkpoint = _packed_dataset(table, 4, blocks_per_epoch=1).state_dict()
    resumed = _packed_dataset(table, 4, blocks_per_epoch=1, pad_id=8)
    with pytest.raises(ValueError, match="pad_id mismatch"):
        resumed.load_state_dict(checkpoint)

    float_db = lancedb.connect(tmp_path / "float")
    float_table = float_db.create_table(
        "tokens",
        pa.table({"tokens": pa.array([[1.5, 2.5]], type=pa.list_(pa.float64()))}),
    )
    with pytest.raises(ValueError, match="token column with integer values"):
        _packed_dataset(float_table, 4, blocks_per_epoch=1)

    null_db = lancedb.connect(tmp_path / "null")
    null_table = null_db.create_table(
        "tokens",
        pa.table({"tokens": pa.array([None], type=pa.list_(pa.int64()))}),
    )
    with pytest.raises(ValueError, match="does not support null token lists"):
        list(_packed_dataset(null_table, 4, blocks_per_epoch=1))

    null_value_db = lancedb.connect(tmp_path / "null_value")
    null_value_table = null_value_db.create_table(
        "tokens",
        pa.table(
            {"tokens": pa.array([[1], [2, None], [3]], type=pa.list_(pa.int64()))}
        ),
    )
    blocks = list(
        _packed_dataset(
            null_value_table,
            2,
            blocks_per_epoch=2,
            on_transform_error="skip",
        )
    )
    assert [block["input_ids"].tolist() for block in blocks] == [[1, 9], [3, 9]]


# ---------------------------------------------------------------------------
# Doc examples — each test mirrors the code snippet in index.mdx so that
# broken doc examples are caught before they ship.
# ---------------------------------------------------------------------------


def test_doc_example_basic(tmp_path):
    """doc: Basic Data loading — StreamingDataset with default params."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "some_table",
        pa.table({"feature": [float(i) for i in range(24)], "label": ["cat"] * 24}),
    )

    ds = StreamingDataset(table, shuffle_seed=42)
    samples = list(ds)

    assert len(samples) == 24
    assert all(isinstance(s, dict) for s in samples)
    assert all("feature" in s and "label" in s for s in samples)


def test_doc_example_prefetch_params(tmp_path):
    """doc: Prefetching — read_batch_size and io_queue_depth still cover all rows."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", pa.table({"id": list(range(NUM_ROWS))}))

    ds = StreamingDataset(
        table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        read_batch_size=8,
        io_queue_depth=2,
    )
    assert sorted(s["id"] for s in ds) == list(range(NUM_ROWS))


def test_doc_example_transform(tmp_path):
    """doc: Transformation — normalize scales values into [0, 1]."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", pa.table({"value": list(range(NUM_ROWS))}))

    def normalize(batch: pa.RecordBatch) -> list[dict]:
        rows = batch.to_pylist()
        for row in rows:
            row["value"] = row["value"] / 255.0
        return rows

    ds = StreamingDataset(
        table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED, transform=normalize
    )
    samples = list(ds)

    assert len(samples) == NUM_ROWS
    assert all(0.0 <= s["value"] <= 1.0 for s in samples)


def test_doc_example_observability(lance_table):
    """doc: Observability — counters are zero before and positive after iteration."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)

    assert ds.unscanned_rows == 0
    assert ds.raw_queue_depth == 0
    assert ds.prefetch_queue_depth == 0
    assert ds.consumed_rows == 0
    assert ds.bytes_loaded == 0
    assert ds.fetch_time == 0.0
    assert ds.transform_time == 0.0

    list(ds)

    assert ds.bytes_loaded > 0
    assert ds.fetch_time >= 0.0
    assert ds.transform_time >= 0.0


def test_doc_example_columns_and_filter(tmp_path):
    """doc: Filtering data — columns + filter reduce both dimensions independently."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        pa.table(
            {
                "id": list(range(NUM_ROWS)),
                "value": list(range(NUM_ROWS)),
                "category": ["train"] * 60 + ["val"] * 60,
            }
        ),
    )

    ds = StreamingDataset(
        table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        columns=["id"],
        filter="category = 'train'",
    )
    samples = list(ds)

    assert all(list(s.keys()) == ["id"] for s in samples), "Only 'id' column expected"
    assert len(samples) == 60, "Only train rows expected"
    assert all(s["id"] < 60 for s in samples)


@pytest.mark.parametrize("filter", [None, "quantity > 1"])
@pytest.mark.parametrize("reader", ["permutation", "block_scan", "block_take"])
def test_sql_projection_before_python_transform(tmp_path, monkeypatch, reader, filter):
    table = lancedb.connect(tmp_path).create_table(
        "sales", pa.table({"price": [7, 3, 5], "quantity": [2, 4, 1]})
    )
    if reader == "block_take":
        monkeypatch.setattr(StreamingDataset, "_pinned_lance_dataset", lambda *_: None)

    def totals(batch):
        assert batch.schema.names == ["total"]
        return batch.column("total").to_pylist()

    ds = StreamingDataset(
        table,
        shuffle=False,
        block_size=None if reader == "permutation" else 2,
        filter=filter,
        columns={"total": "price * quantity"},
        transform=totals,
    )
    assert list(ds) == ([14, 12, 5] if filter is None else [14, 12])


def test_doc_example_epoch_shuffle(lance_table):
    """doc: Shuffling rows — different epochs produce different orderings."""
    ids_e0 = [
        s["id"]
        for s in StreamingDataset(
            lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED, epoch=0
        )
    ]
    ids_e1 = [
        s["id"]
        for s in StreamingDataset(
            lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED, epoch=1
        )
    ]

    assert sorted(ids_e0) == list(range(NUM_ROWS))
    assert sorted(ids_e1) == list(range(NUM_ROWS))
    assert ids_e0 != ids_e1, "Different epochs must produce different orderings"


def test_doc_example_shuffle_false_eval(lance_table):
    """doc: Shuffling rows — shuffle=False gives deterministic sequential order."""
    ids_a = [
        s["id"]
        for s in StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    ]
    ids_b = [
        s["id"]
        for s in StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle=False)
    ]

    assert ids_a == ids_b, "shuffle=False must produce identical orderings"
    assert sorted(ids_a) == list(range(NUM_ROWS))


def test_doc_example_shuffle_clump_size(lance_table):
    """doc: Shuffling rows (Note) — shuffle_clump_size still covers every row."""
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        shuffle_clump_size=16,
    )
    assert sorted(s["id"] for s in ds) == list(range(NUM_ROWS))


def test_doc_example_elastic_ddp(lance_table):
    """doc: Data splits and elasticity — rank/world_size/num_splits covers all rows."""
    # Use a highly composite num_splits that works across many world sizes
    ELASTIC_SPLITS = 12  # works with world_size 1, 2, 3, 4, 6, 12

    all_ids: set[int] = set()
    for rank in range(4):
        ds = StreamingDataset(
            lance_table,
            num_splits=ELASTIC_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            rank=rank,
            world_size=4,
        )
        all_ids.update(s["id"] for s in ds)

    assert all_ids == set(range(NUM_ROWS)), "All ranks together must cover every row"


def test_doc_example_checkpoint(lance_table):
    """doc: state_dict/load_state_dict checkpointing resumes without gaps or repeats."""
    STEPS_BEFORE_CHECKPOINT = 4  # consume 4 full cycles then checkpoint

    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    it = iter(ds)
    consumed = [next(it)["id"] for _ in range(STEPS_BEFORE_CHECKPOINT * NUM_SPLITS)]
    checkpoint = ds.state_dict()
    remaining_original = [s["id"] for s in it]  # drain the rest

    # Resume from checkpoint on a fresh dataset
    ds_resumed = StreamingDataset(
        lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED
    )
    ds_resumed.load_state_dict(checkpoint)
    remaining_resumed = [s["id"] for s in ds_resumed]

    assert remaining_original == remaining_resumed, (
        "Resumed dataset must continue from exactly the same position"
    )
    assert sorted(consumed + remaining_original) == list(range(NUM_ROWS)), (
        "Consumed + remaining must cover every row exactly once"
    )


def test_streaming_dataset_over_table_with_schema_metadata(tmp_path):
    """StreamingDataset builds its permutation at construction; base table schema
    metadata (e.g. Hugging Face's `source-column-name-map`) must not break it."""
    schema = pa.schema(
        [pa.field("id", pa.int64())],
        metadata={b"source-column-name-map": b"{}", b"huggingface": b"{}"},
    )
    table = lancedb.connect(tmp_path).create_table(
        "data", pa.table({"id": list(range(NUM_ROWS))}, schema=schema)
    )

    ds = StreamingDataset(table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)

    assert sorted(s["id"] for s in ds) == list(range(NUM_ROWS))


# ---------------------------------------------------------------------------
# Remote tables (LanceDB Cloud / Enterprise)
# ---------------------------------------------------------------------------


def test_streaming_dataset_over_remote_table():
    """StreamingDataset reads a remote table, with server-safe requests.

    Builds a permutation over a remote table, then fetches batches from it by row id.
    """
    server = MockPermutationServer()

    with mock_remote_table(server) as table:
        ds = StreamingDataset(table, num_splits=2, shuffle_seed=SHUFFLE_SEED)
        ids = [row["id"] for row in ds]

    assert sorted(ids) == list(range(server.num_rows)), (
        "Every row of the remote table must be yielded exactly once"
    )
    assert len(server.scans) == 1, "the permutation is built with one row-id scan"
    assert server.takes, "rows must be fetched with row-id takes"
    assert_server_safe_row_id_requests(server)


@pytest.mark.parametrize("start_method", ["spawn", "forkserver"])
def test_streaming_dataset_over_remote_table_in_dataloader_workers(start_method):
    """Each DataLoader worker reopens the remote table before reading from it."""
    if start_method not in mp.get_all_start_methods():
        pytest.skip(f"{start_method} start method is not available")
    server = MockPermutationServer()

    with mock_remote_table(server) as table:
        loader = torch.utils.data.DataLoader(
            StreamingDataset(table, num_splits=2, shuffle_seed=SHUFFLE_SEED),
            batch_size=2,
            num_workers=2,
            multiprocessing_context=start_method,
        )
        ids = [i for batch in loader for i in batch["id"].tolist()]

    assert sorted(ids) == list(range(server.num_rows)), (
        "Every row of the remote table must be yielded exactly once"
    )


class _WeightScanServer(MockPermutationServer):
    """Also answers the scan that evaluates each row's weight, which is its id."""

    def _query(self, request, body):
        if body.get("columns") != {"sample_weight": "id", "_rowid": "_rowid"}:
            return super()._query(request, body)
        self.query_bodies.append(body)
        row_ids = list(range(self.num_rows))
        weights = pa.table(
            {
                "sample_weight": pa.array(row_ids, pa.int64()),
                "_rowid": pa.array(row_ids, pa.uint64()),
            }
        )
        return self._arrow(request, weights)


def test_weighted_sample_over_remote_table_in_dataloader_workers():
    """Workers read each occurrence of a repeated row, and ask the server for a
    row once per fetch."""
    server = _WeightScanServer()

    def strategy(builder):
        return builder.weighted_sample(32, "id", fixed=2, seed=SHUFFLE_SEED)

    with mock_remote_table(server) as table:
        dataset = StreamingDataset(table, split_strategy=strategy, num_splits=2)
        plan = dataset._perm_table.to_arrow()
        loader = torch.utils.data.DataLoader(
            dataset, batch_size=4, num_workers=2, multiprocessing_context="spawn"
        )
        ids = [i for batch in loader for i in batch["id"].tolist()]

    assert len(ids) == 32
    assert 0 not in ids
    # Each row's id equals its row id.
    assert sorted(ids) == sorted(plan["row_id"].to_pylist())
    requested = [parse_in_list(body["filter"]) for body in server.takes]
    assert requested
    assert all(len(row_ids) == len(set(row_ids)) for row_ids in requested)


class _ReorderingOffsetScanServer(MockPermutationServer):
    """Answers offset/limit pages as if the table's two fragments complete in a
    different order on each request, which remote scans are allowed to do."""

    def _query(self, request, body):
        if "offset" in body and not body.get("filter"):
            rows = list(range(self.num_rows))
            half = self.num_rows // 2
            if body["offset"] >= half:
                rows = rows[half:] + rows[:half]
            start = body["offset"]
            return self._arrow(
                request, pa.table({"id": rows[start : start + body["k"]]})
            )
        return super()._query(request, body)


def test_two_phase_over_remote_table():
    """Unfiltered 2-phase reads of a remote table name each block's rows by
    _rowoffset: offset/limit pages have no cross-request order guarantee."""
    server = _ReorderingOffsetScanServer(num_rows=16)

    with mock_remote_table(server) as table:
        ds = StreamingDataset(table, num_splits=2, block_size=4, shuffle=False)
        ids = [row["id"] for row in ds]

    assert sorted(ids) == list(range(server.num_rows)), (
        "Every row of the remote table must be yielded exactly once"
    )


def test_two_phase_over_remote_table_filtered_and_shuffled():
    """2-phase's filtered live-offset precompute and take_offsets-based
    block reads both work against a remote table, including restoring
    take_offsets' unspecified order via the _rowoffset it also selects."""
    server = MockPermutationServer(num_rows=20)
    live_ids = list(range(16))  # 16 live rows -> 4 blocks, divides num_splits=2

    with mock_remote_table(server) as table:
        ds = StreamingDataset(
            table,
            num_splits=2,
            block_size=4,
            shuffle=True,
            shuffle_seed=SHUFFLE_SEED,
            filter="id IN (" + ",".join(str(i) for i in live_ids) + ")",
            columns=["id"],
        )
        ids = [row["id"] for row in ds]

    assert sorted(ids) == live_ids, "only live rows, each exactly once"


def test_two_phase_over_remote_table_does_not_pin_callers_handle():
    """_open_pinned_table() must not mutate the caller's own RemoteTable.

    Without a connection_factory, the reopen helpers used for local/memory
    tables return the *same* RemoteTable object for the remote case (correct
    for their original cross-process pickling purpose, wrong for same-process
    reuse here).  Checking that object out to the block-mode pin would
    therefore pin -- and, since checkout_version != None marks a handle
    version-pinned -- effectively make read-only the caller's own live table,
    not an unrelated copy.
    """
    server = MockPermutationServer(num_rows=8)

    with mock_remote_table(server) as table:
        assert table._checkout_version is None, "caller's table starts unpinned"
        ds = StreamingDataset(table, num_splits=1, block_size=4, shuffle=False)
        list(ds)  # drive at least one _open_pinned_table() call
        assert table._checkout_version is None, (
            "iterating a 2-phase dataset must not pin the caller's own "
            "table handle to a fixed version"
        )


@functools.lru_cache
def _cached_open_table(uri, name):
    return lancedb.connect(uri).open_table(name)


@functools.lru_cache
def _cached_open_table_with_session(uri, name):
    return lancedb.connect(uri, session=lancedb.Session()).open_table(name)


class _ReturnsTable:
    def __init__(self, table):
        self.table = table

    def __call__(self, name):
        return self.table


@pytest.mark.parametrize("connection", ["local", "session", "memory"])
def test_two_phase_does_not_pin_cached_factory_handle(tmp_path, connection):
    """A connection_factory may return a cached, caller-owned handle: pinning
    the dataset's snapshot must leave that handle writable, must not need a
    picklable connection, and must keep reading the construction snapshot
    after the handle's table changes."""
    if connection == "memory":
        table = lancedb.connect("memory://").create_table(
            "t", pa.table({"id": list(range(8))})
        )
        table.add(pa.table({"id": [100]}))
        table.delete("id = 100")  # the snapshot is at a version above 1
        factory = _ReturnsTable(table)
    else:
        lancedb.connect(tmp_path).create_table("t", pa.table({"id": list(range(8))}))
        open_table = (
            _cached_open_table_with_session
            if connection == "session"
            else _cached_open_table
        )
        factory = functools.partial(open_table, str(tmp_path))
        table = factory("t")

    ds = StreamingDataset(
        table, block_size=4, shuffle=False, connection_factory=factory
    )
    table.delete("id = 0")
    table.add(pa.table({"id": [8]}))

    assert table.count_rows() == 8
    assert [row["id"] for row in ds] == list(range(8))


# ---------------------------------------------------------------------------
# 2-phase shuffled reads (block_size)
# ---------------------------------------------------------------------------
# block_size switches StreamingDataset from 1-phase (per-row permutation) to
# 2-phase (block-granularity shuffle + a row-level shuffle bounded by
# max_shuffle_distance).  NUM_ROWS=120 with block_size=10 gives 12 blocks,
# which divides NUM_SPLITS=12 evenly, so most tests below reuse lance_table
# and those constants without the runt blocks and mid-block split boundaries
# covered explicitly by their own tests.


def test_two_phase_full_coverage_no_duplicates(lance_table):
    """Every sample ID appears exactly once across a full 2-phase epoch."""
    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        block_size=10,
    )
    ids = [s["id"] for s in ds]
    assert len(ids) == NUM_ROWS
    assert sorted(ids) == list(range(NUM_ROWS)), "every row must appear exactly once"


def test_two_phase_reads_runt_block(lance_table):
    """A trailing partial block (block_size doesn't evenly divide the row
    count) is read like any other block."""
    ds = StreamingDataset(
        lance_table,
        num_splits=1,
        shuffle_seed=SHUFFLE_SEED,
        block_size=13,  # NUM_ROWS=120 -> 9 full blocks and a 3-row runt
        shuffle=False,
    )
    ids = [s["id"] for s in ds]
    assert ids == list(range(NUM_ROWS))


@pytest.mark.parametrize("reshuffle_blocks_per_epoch", [True, False])
@pytest.mark.parametrize(
    "block_size,num_splits,filter",
    [
        # 12 blocks over 5 splits: split boundaries fall mid-block.
        pytest.param(10, 5, None, id="whole_blocks_uneven_splits"),
        # 9 full blocks plus a 3-row runt over 7 splits: 120 // 7 = 17 rows
        # per split, so exactly 1 row is dropped.
        pytest.param(13, 7, None, id="runt_and_uneven_splits"),
        # 60 live rows in 9 blocks of 7 (the last a 4-row runt) over 4 splits.
        pytest.param(7, 4, "id % 2 = 0", id="filtered"),
    ],
)
def test_two_phase_drops_fewer_rows_than_splits(
    lance_table, block_size, num_splits, filter, reshuffle_blocks_per_epoch
):
    """Splits are cut by rows, not whole blocks, so each epoch drops fewer than
    num_splits rows (as 1-phase does) and every split serves the same count."""
    live_ids = set(range(NUM_ROWS)) if filter is None else set(range(0, NUM_ROWS, 2))
    rows_per_split = len(live_ids) // num_splits
    for epoch in range(2):
        ds = StreamingDataset(
            lance_table,
            num_splits=num_splits,
            shuffle_seed=SHUFFLE_SEED,
            epoch=epoch,
            block_size=block_size,
            filter=filter,
            reshuffle_blocks_per_epoch=reshuffle_blocks_per_epoch,
        )
        for split in range(num_splits):
            assert sum(b.stop - b.start for b in ds._split_blocks(split)) == (
                rows_per_split
            )
        ids = [s["id"] for s in ds]
        assert len(ids) == len(set(ids)) == rows_per_split * num_splits
        assert set(ids) <= live_ids
        assert len(live_ids) - len(ids) < num_splits


def test_two_phase_no_shuffle_preserves_order(lance_table):
    """shuffle=False yields rows in exact original storage order."""
    ds = StreamingDataset(
        lance_table,
        num_splits=1,
        shuffle_seed=SHUFFLE_SEED,
        block_size=10,
        shuffle=False,
    )
    ids = [s["id"] for s in ds]
    assert ids == list(range(NUM_ROWS)), (
        "shuffle=False must preserve original row order block-by-block"
    )


def test_two_phase_unshuffled_allocates_only_requested_block_slices(
    tmp_path, monkeypatch
):
    table = lancedb.connect(tmp_path).create_table(
        "data", pa.table({"id": np.arange(65_536)})
    )
    block_slice = streaming._BlockSlice
    allocations = 0

    def count_slice(*args, **kwargs):
        nonlocal allocations
        allocations += 1
        return block_slice(*args, **kwargs)

    monkeypatch.setattr(streaming, "_BlockSlice", count_slice)
    dataset = StreamingDataset(
        table,
        num_splits=1,
        block_size=2,
        shuffle=False,
        read_batch_size=4,
        io_queue_depth=1,
        transform_queue_depth=1,
    )
    with contextlib.closing(iter(dataset)) as rows:
        assert next(rows) == {"id": 0}
    assert allocations <= 12


def test_two_phase_unshuffled_reads_out_of_order_batches_after_skip():
    reads = []

    def read_block(block):
        reads.append(block.block_id)
        start = block.block_id * 4
        return pa.table({"id": range(start + block.start, start + block.stop)})

    with contextlib.closing(
        streaming._TwoPhaseSplitReader(
            block_ids=streaming._UnshuffledBlockSlices(range(3, 14), 4),
            block_live_counts=None,
            shuffle=False,
            max_shuffle_distance=1,
            seed=SHUFFLE_SEED,
            read_block_fn=read_block,
            columns=None,
            skip=2,
        )
    ) as reader:
        assert reader.__getitems__([2, 3, 4]).column("id").to_pylist() == [7, 8, 9]
        assert reader.__getitems__([0, 1]).column("id").to_pylist() == [5, 6]
        assert reader.__getitems__([5, 6, 7, 8]).column("id").to_pylist() == [
            10,
            11,
            12,
            13,
        ]
    assert sorted(reads) == [1, 2, 3]


def test_two_phase_respects_max_shuffle_distance(lance_table):
    """No row moves farther than max_shuffle_distance from its natural
    (block, then row) position within its split's own block assignment.

    White-box: reconstructs the expected natural-rank order directly from
    ds._block_perm (the shuffled block order), since that's the reference
    frame the displacement bound is defined against, not raw table order.
    """
    block_size = 10  # NUM_ROWS=120 -> 12 blocks
    max_shuffle_distance = 25

    ds = StreamingDataset(
        lance_table,
        num_splits=1,
        shuffle_seed=SHUFFLE_SEED,
        block_size=block_size,
        max_shuffle_distance=max_shuffle_distance,
    )
    ids = [s["id"] for s in ds]

    natural_order = [
        row_id
        for bp in ds._block_perm
        for row_id in range(bp * block_size, (bp + 1) * block_size)
    ]
    assert sorted(ids) == list(range(NUM_ROWS))
    assert sorted(natural_order) == list(range(NUM_ROWS))

    natural_rank = {row_id: rank for rank, row_id in enumerate(natural_order)}
    for output_pos, row_id in enumerate(ids):
        displacement = abs(output_pos - natural_rank[row_id])
        assert displacement < max_shuffle_distance, (
            f"row {row_id} displaced {displacement} positions from its natural "
            f"rank, exceeding max_shuffle_distance={max_shuffle_distance}"
        )


@pytest.mark.parametrize(
    "kwargs,expected_window,expected_distance",
    [
        pytest.param({}, 8, 80, id="defaults"),
        pytest.param({"window_blocks": 2}, 2, 20, id="window_override"),
        pytest.param({"max_shuffle_distance": 15}, 8, 15, id="distance_override"),
    ],
)
def test_two_phase_window_defaults(
    lance_table, kwargs, expected_window, expected_distance
):
    ds = StreamingDataset(
        lance_table, num_splits=1, shuffle_seed=SHUFFLE_SEED, block_size=10, **kwargs
    )
    assert ds._window_blocks == expected_window
    assert ds._max_shuffle_distance == expected_distance


def test_two_phase_filter_counts_live_rows(tmp_path):
    """block_size counts only rows passing filter; dead rows never appear."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "t",
        pa.table(
            {
                "id": list(range(NUM_ROWS)),
                "category": ["train"] * 60 + ["val"] * 60,
            }
        ),
    )
    ds = StreamingDataset(
        table,
        num_splits=1,
        shuffle_seed=SHUFFLE_SEED,
        block_size=10,  # 60 live (train) rows -> 6 blocks exactly, no runt
        filter="category = 'train'",
    )
    ids = [s["id"] for s in ds]
    assert all(i < 60 for i in ids), "only live (train) rows should appear"
    assert sorted(ids) == list(range(60))


def test_two_phase_resume_checkpoint_round_trip(lance_table):
    """state_dict/load_state_dict resumes a 2-phase dataset without gaps or
    repeats, the same guarantee test_doc_example_checkpoint verifies for
    1-phase."""
    steps_before_checkpoint = 5
    block_size = 10  # NUM_ROWS=120 -> 12 blocks, divides NUM_SPLITS=12 evenly

    ds = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        block_size=block_size,
    )
    it = iter(ds)
    consumed = [next(it)["id"] for _ in range(steps_before_checkpoint * NUM_SPLITS)]
    checkpoint = ds.state_dict()
    remaining_original = [s["id"] for s in it]

    ds_resumed = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
        block_size=block_size,
    )
    ds_resumed.load_state_dict(checkpoint)
    remaining_resumed = [s["id"] for s in ds_resumed]

    assert remaining_original == remaining_resumed, (
        "Resumed 2-phase dataset must continue from exactly the same position"
    )
    assert sorted(consumed + remaining_original) == list(range(NUM_ROWS)), (
        "Consumed + remaining must cover every row exactly once"
    )


@pytest.mark.parametrize(
    "saved,resumed,mismatched_key",
    [
        pytest.param(
            {"block_size": 10}, {"block_size": 5}, "block_size", id="block_size"
        ),
        pytest.param(
            {"block_size": 10}, {}, "block_size", id="two_phase_into_one_phase"
        ),
        pytest.param(
            {}, {"block_size": 10}, "block_size", id="one_phase_into_two_phase"
        ),
        pytest.param(
            {"block_size": 10},
            {"block_size": 10, "max_shuffle_distance": 15},
            "max_shuffle_distance",
            id="max_shuffle_distance",
        ),
        pytest.param(
            {"block_size": 10},
            {"block_size": 10, "reshuffle_blocks_per_epoch": False},
            "reshuffle_blocks_per_epoch",
            id="reshuffle_blocks_per_epoch",
        ),
        pytest.param(
            {"block_size": 10},
            {"block_size": 10, "shuffle": False},
            "shuffle",
            id="shuffle",
        ),
    ],
)
def test_two_phase_checkpoint_rejects_different_read_order(
    lance_table, saved, resumed, mismatched_key
):
    """Saved positions index one 2-phase read order; resuming them under
    another would replay consumed rows and skip unread ones. The error names
    the setting to change."""

    def make(options):
        return StreamingDataset(
            lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED, **options
        )

    source = make(saved)
    it = iter(source)
    for _ in range(2 * NUM_SPLITS):
        next(it)
    checkpoint = source.state_dict()

    with pytest.raises(ValueError, match=f"^{mismatched_key} mismatch: checkpoint"):
        make(resumed).load_state_dict(checkpoint)
    with pytest.raises(ValueError, match=f"^{mismatched_key} mismatch across"):
        StreamingDataset.merge_state_dicts([checkpoint, make(resumed).state_dict()])


def test_two_phase_failed_reader_build_closes_built_readers(lance_table, monkeypatch):
    """A resume position past a split's end fails while building readers; the
    readers built before it must still release their prefetch executors."""
    ds = StreamingDataset(
        lance_table, num_splits=2, shuffle_seed=SHUFFLE_SEED, block_size=10
    )
    checkpoint = ds.state_dict()
    checkpoint["positions_consumed_per_split"] = [0, NUM_ROWS]
    ds.load_state_dict(checkpoint)

    closed = []
    close = streaming._TwoPhaseSplitReader.close

    def counting_close(reader):
        closed.append(reader)
        close(reader)

    monkeypatch.setattr(streaming._TwoPhaseSplitReader, "close", counting_close)
    with pytest.raises(ValueError, match="out of range"):
        list(ds)
    assert len(closed) == 1


def test_two_phase_pinned_version_survives_concurrent_write(tmp_path):
    """The block plan is pinned to the table version at construction; a
    write between construction and iteration must not change what an
    in-progress epoch reads."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", pa.table({"id": list(range(8))}))

    ds = StreamingDataset(table, num_splits=1, block_size=4, shuffle=False)
    table.delete("id = 0")  # mutate after construction, before iteration

    ids = [s["id"] for s in ds]
    assert ids == list(range(8)), (
        "must read the version pinned at construction, not the live, since-mutated one"
    )


def test_two_phase_pinned_memory_table_survives_concurrent_write():
    """Same guarantee as the on-disk test above, but for a memory:// table.

    A memory table's "pickle state" is its row data (to_arrow()), not just
    reopen coordinates, so it must be captured once at construction -- not
    recomputed from the live table on every _open_pinned_table() call --
    or a write made after construction would leak into every later read.
    """
    db = lancedb.connect("memory://")
    table = db.create_table("t", pa.table({"id": list(range(8))}))

    ds = StreamingDataset(table, num_splits=1, block_size=4, shuffle=False)
    table.delete("id = 0")
    table.add(pa.table({"id": [8]}))

    ids = [s["id"] for s in ds]
    assert ids == list(range(8)), (
        "must read the snapshot captured at construction, not the live, "
        "since-mutated one"
    )


def test_two_phase_memory_table_keeps_row_ids():
    """The snapshot is a new table, but its rows keep the ids of the original."""
    table = lancedb.connect("memory://").create_table(
        "t", pa.table({"id": list(range(8))})
    )
    table.delete("id < 2")

    ds = StreamingDataset(
        table, columns=["id", "_rowid"], num_splits=1, block_size=2, shuffle=False
    )
    assert [(s["id"], s["_rowid"]) for s in ds] == [(i, i) for i in range(2, 8)]
    ds = StreamingDataset(
        table, filter="_rowid >= 4", num_splits=1, block_size=2, shuffle=False
    )
    assert [s["id"] for s in ds] == [4, 5, 6, 7]


def test_two_phase_memory_table_already_at_a_later_version():
    """Constructing over a memory table already past version 1 must not
    fail: the pin is the snapshot's data, not a version number to replay
    against a freshly rebuilt (always version-1) in-memory table."""
    db = lancedb.connect("memory://")
    table = db.create_table("t", pa.table({"id": list(range(4))}))
    table.add(pa.table({"id": [4, 5, 6, 7]}))  # now at version 2, 8 live rows

    ds = StreamingDataset(table, num_splits=1, block_size=4, shuffle=False)
    ids = [s["id"] for s in ds]
    assert sorted(ids) == list(range(8))


def test_two_phase_reader_plan_arrays_are_int32(lance_table):
    """_plan_block_pos/_plan_local_offset are retained for the reader's
    whole lifetime, one entry per row in the entire split (the open
    whole-split-memory review thread) -- so their dtype is a real, constant
    memory-footprint decision, not an implementation detail. Pinned here at
    int32 (half of int64) so a future change can't silently regress it."""
    ds = StreamingDataset(
        lance_table, num_splits=1, shuffle_seed=SHUFFLE_SEED, block_size=10
    )
    reader = ds._make_two_phase_reader(0, ds._open_pinned_table(), None)
    assert reader._plan_block_pos.dtype == np.int32
    assert reader._plan_local_offset.dtype == np.int32
    # Values must still be correct, not just narrower -- e.g. a block index
    # silently wrapping around int32 would be a far worse regression than
    # the memory this dtype choice saves.
    assert reader._plan_block_pos.max() < len(ds._split_blocks(0))
    assert reader._plan_local_offset.max() < 10  # block_size


class _LookupCountingDict(dict):
    def __init__(self, *args):
        super().__init__(*args)
        self.lookups = 0

    def __getitem__(self, key):
        self.lookups += 1
        return super().__getitem__(key)

    def get(self, key, default=None):
        self.lookups += 1
        return super().get(key, default)


@pytest.mark.parametrize(
    "skip,swap_calls",
    [
        pytest.param(0, False, id="fresh"),
        pytest.param(1500, False, id="resumed"),
        # io_queue_depth lets calls take the reader's lock out of order.
        pytest.param(0, True, id="out_of_order"),
    ],
)
def test_two_phase_reader_sequential_read_is_linear_in_blocks(skip, swap_calls):
    """A sequential read must fetch each block once and keep per-call
    bookkeeping bounded by the resident window, not by how many blocks the
    split has already passed -- otherwise prefetch cost grows quadratically
    with split size."""
    num_blocks, block_size, batch = 400, 8, 8
    block_ids = list(range(1000, 1000 + num_blocks))
    reads = []

    def read_block(block_id):
        reads.append(block_id)
        # Two record batches per block, as a multi-batch scan returns.
        half = block_size // 2
        return pa.concat_tables(
            pa.table({"block": [block_id] * half, "row": range(lo, lo + half)})
            for lo in (0, half)
        )

    reader = streaming._TwoPhaseSplitReader(
        block_ids=block_ids,
        block_live_counts=[block_size] * num_blocks,
        shuffle=True,
        max_shuffle_distance=4 * block_size,
        seed=SHUFFLE_SEED,
        read_block_fn=read_block,
        columns=None,
        skip=skip,
        prefetch_depth=2,
    )
    try:
        # Later positions overwrite earlier ones, leaving each block's last.
        expected_last_pos = {
            bp: pos for pos, bp in enumerate(reader._plan_block_pos.tolist())
        }
        assert reader._block_last_pos == expected_last_pos

        reader._block_last_pos = _LookupCountingDict(reader._block_last_pos)
        starts = list(range(0, reader.num_rows, batch))
        if swap_calls:
            starts[0::2], starts[1::2] = starts[1::2], starts[0::2]
        outputs = {}
        for start in starts:
            out = reader.__getitems__(range(start, min(start + batch, reader.num_rows)))
            outputs[start] = list(
                zip(out.column("block").to_pylist(), out.column("row").to_pylist())
            )
            assert all(
                t.column("block").num_chunks == 1 for t in reader._loaded.values()
            )
        rows = [row for start in sorted(outputs) for row in outputs[start]]
        num_calls = len(starts)
    finally:
        reader.close()

    expected_rows = [
        (block_ids[bp], off)
        for bp, off in zip(
            reader._plan_block_pos.tolist(), reader._plan_local_offset.tolist()
        )
    ]
    assert rows == expected_rows
    if skip == 0:
        assert sorted(rows) == [
            (bid, off) for bid in block_ids for off in range(block_size)
        ]
    needed_blocks = {block_ids[bp] for bp in expected_last_pos}
    assert sorted(reads) == sorted(needed_blocks)
    # Rescanning every already-passed block on each prefetch top-up grows
    # quadratically (~29k lookups fresh here); a bounded walk stays linear
    # (~2k).
    assert reader._block_last_pos.lookups < 10 * (num_calls + num_blocks)


def test_two_phase_auto_blocks_per_epoch_reads_only_sampled_blocks(
    tmp_path, monkeypatch
):
    """blocks_per_epoch='auto' must sample whole blocks: a scattered row
    sample touches nearly every block and so reads the whole token column."""
    table = _create_token_table(tmp_path, [[1, 2, 3]] * 1000)
    reads = []
    read_block = StreamingDataset._read_block

    def counting_read_block(self, pinned_table, block, columns):
        reads.append(block)
        return read_block(self, pinned_table, block, columns)

    monkeypatch.setattr(StreamingDataset, "_read_block", counting_read_block)
    with pytest.warns(UserWarning, match="approximate token-count sample"):
        dataset = _packed_dataset(
            table, 4, blocks_per_epoch="auto", num_splits=2, block_size=10
        )

    # 1% of each 500-row split rounds up to a single 10-row block per split.
    assert len(reads) == 2
    assert reads[0] in dataset._split_blocks(0)
    assert reads[1] in dataset._split_blocks(1)
    # Every document is 3 tokens plus EOS, so the sample is exact: 4000 / 4.
    assert dataset.state_dict()["blocks_per_epoch"] == 1000


def test_two_phase_rejects_rte_write_spec_table(tmp_path):
    """An RTE write spec means some acknowledged writes live only in the
    MemWAL, invisible to a version-pinned read; block_size must refuse the
    table at construction rather than silently reading stale base-table
    values."""
    from lancedb import RTEWriteSpec

    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("value", pa.int64(), nullable=False),
        ]
    )
    table = db.create_table(
        "t",
        pa.Table.from_pydict({"id": list(range(8)), "value": [0] * 8}, schema=schema),
    )
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.bucket("id", 1))
    table.merge_insert(
        "id"
    ).when_matched_update_all().when_not_matched_insert_all().execute(
        pa.Table.from_pydict({"id": list(range(8)), "value": [99] * 8}, schema=schema)
    )

    with pytest.raises(ValueError, match="RTE write spec"):
        StreamingDataset(table, num_splits=1, block_size=4, shuffle=False)


def test_two_phase_rejects_fingerprinted_checkpoint(lance_table):
    """A checkpoint tied to a split_strategy permutation cannot resume block mode."""
    source = StreamingDataset(
        lance_table,
        split_strategy=lambda b: b.bootstrap_sample(
            2 * NUM_ROWS, fixed=NUM_SPLITS, seed=SHUFFLE_SEED
        ),
        num_splits=NUM_SPLITS,
    )
    checkpoint = source.state_dict()
    assert "perm_fingerprint" in checkpoint

    target = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=checkpoint["shuffle_seed"],
        block_size=10,
    )
    with pytest.raises(ValueError, match="no permutation table"):
        target.load_state_dict(checkpoint)


def test_two_phase_reshuffle_blocks_per_epoch_toggle(lance_table):
    """reshuffle_blocks_per_epoch=False keeps each split's blocks fixed
    across epochs; the default (True) reassigns them every epoch."""
    block_size = 10  # NUM_ROWS=120 -> 12 blocks

    def block_perm_for(epoch, reshuffle):
        ds = StreamingDataset(
            lance_table,
            num_splits=1,
            shuffle_seed=SHUFFLE_SEED,
            block_size=block_size,
            epoch=epoch,
            reshuffle_blocks_per_epoch=reshuffle,
        )
        return list(ds._block_perm)

    assert block_perm_for(0, False) == block_perm_for(1, False), (
        "blocks must stay pinned to the same split across epochs when disabled"
    )
    assert block_perm_for(0, True) != block_perm_for(1, True), (
        "blocks should be reassigned across epochs by default"
    )


def test_two_phase_too_few_blocks_for_num_splits_raises(tmp_path):
    """Fewer blocks than num_splits would leave some splits with no data."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("t", pa.table({"id": list(range(20))}))  # 2 blocks
    with pytest.raises(ValueError):
        StreamingDataset(table, num_splits=4, shuffle_seed=SHUFFLE_SEED, block_size=10)


@pytest.mark.parametrize(
    "extra_kwargs",
    [
        pytest.param(
            {"block_size": 10, "shuffle_clump_size": 5},
            id="shuffle_clump_size_with_block_size",
        ),
        pytest.param(
            {
                "block_size": 10,
                "split_strategy": lambda b: b.split_sequential(fixed=NUM_SPLITS),
            },
            id="split_strategy_with_block_size",
        ),
        pytest.param({"block_size": 1}, id="block_size_too_small"),
        pytest.param({"window_blocks": 2}, id="window_blocks_without_block_size"),
        pytest.param(
            {"max_shuffle_distance": 5}, id="max_shuffle_distance_without_block_size"
        ),
        pytest.param(
            {"reshuffle_blocks_per_epoch": True},
            id="reshuffle_blocks_per_epoch_without_block_size",
        ),
    ],
)
def test_two_phase_constructor_validation_raises(lance_table, extra_kwargs):
    """Invalid 2-phase parameter combinations raise ValueError at construction."""
    with pytest.raises(ValueError):
        StreamingDataset(
            lance_table,
            num_splits=NUM_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            **extra_kwargs,
        )


# ---------------------------------------------------------------------------
# reshuffle_splits_per_epoch
# ---------------------------------------------------------------------------


def _split_order(ds):
    """Row ids of each split, in read order."""
    row_ids, split_ids = (
        ds._perm_table.to_arrow().column(name).to_pylist()
        for name in ("row_id", "split_id")
    )
    order = [[] for _ in range(ds._num_splits)]
    for row_id, split_id in zip(row_ids, split_ids):
        order[split_id].append(row_id)
    return order


@pytest.mark.parametrize("clump_size", [None, 5])
@pytest.mark.parametrize("num_rows", [NUM_ROWS, NUM_ROWS + 7])
def test_reshuffle_splits_per_epoch_false_keeps_rows(tmp_path, num_rows, clump_size):
    """Only the row order inside each split depends on the epoch, including
    when some rows are left over."""
    from lancedb.permutation import permutation_builder

    table = lancedb.connect(tmp_path).create_table(
        "t", pa.table({"id": list(range(num_rows))})
    )

    def order(epoch, seed=SHUFFLE_SEED, **kwargs):
        ds = StreamingDataset(
            table,
            num_splits=NUM_SPLITS,
            shuffle_seed=seed,
            epoch=epoch,
            shuffle_clump_size=clump_size,
            **kwargs,
        )
        return _split_order(ds)

    def rows(splits):
        return [sorted(split) for split in splits]

    fixed = [order(epoch, reshuffle_splits_per_epoch=False) for epoch in range(3)]
    assert rows(fixed[0]) == rows(fixed[1]) == rows(fixed[2])
    assert fixed[0] != fixed[1] != fixed[2] != fixed[0]
    assert fixed[1] == order(1, reshuffle_splits_per_epoch=False)
    assert all(len(split) == num_rows // NUM_SPLITS for split in fixed[0])
    assert len({row for split in fixed[0] for row in split}) == NUM_ROWS
    if clump_size and num_rows == NUM_ROWS:
        # Both the assignment and the reordering move whole clumps.
        for split in fixed[1]:
            for start in range(0, len(split), clump_size):
                clump = split[start : start + clump_size]
                assert clump == list(range(clump[0], clump[0] + clump_size))
    # The seed still decides which rows each split holds.
    other_seed = order(0, seed=SHUFFLE_SEED + 1, reshuffle_splits_per_epoch=False)
    assert rows(other_seed) != rows(fixed[0])

    # The default is unchanged and still moves rows between splits.
    assert rows(order(0)) != rows(order(1))
    assert order(1) == order(1, reshuffle_splits_per_epoch=True)
    builder = permutation_builder(table).split_random(
        fixed=NUM_SPLITS,
        seed=SHUFFLE_SEED + streaming._EPOCH_PRIME,
        clump_size=clump_size,
    )
    expected = builder.execute().to_arrow().column("row_id").to_pylist()
    assert [row for split in order(1) for row in split] == expected


@pytest.mark.parametrize("pack_sequences", [None, 4])
def test_reshuffle_splits_per_epoch_checkpoint(tmp_path, pack_sequences):
    """The setting changes the read order, so a checkpoint resumes only under
    the same value. Checkpoints saved before the option existed have no such
    field and keep loading into a default dataset."""
    table = lancedb.connect(tmp_path).create_table(
        "t", pa.table({"id": [[i, i, i] for i in range(NUM_ROWS)]})
    )
    packing = (
        {
            "pack_sequences": pack_sequences,
            "eos_id": 0,
            "pad_id": 0,
            "blocks_per_epoch": "auto",
            "columns": ["id"],
        }
        if pack_sequences
        else {}
    )

    def make(**kwargs):
        return StreamingDataset(
            table,
            num_splits=NUM_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            epoch=1,
            **packing,
            **kwargs,
        )

    def rows(it):
        return [str(row) for row in it]

    full = rows(make(reshuffle_splits_per_epoch=False))
    source = make(reshuffle_splits_per_epoch=False)
    it = iter(source)
    consumed = [str(next(it)) for _ in range(2 * NUM_SPLITS)]
    fixed_state = source.state_dict()
    default_state = make().state_dict()
    assert fixed_state["reshuffle_splits_per_epoch"] is False
    assert "reshuffle_splits_per_epoch" not in default_state
    # Readers without the option accept versions 1 and 2 only and ignore the
    # field, so the version alone has to stop them.
    assert fixed_state["checkpoint_version"] == 3
    assert default_state["checkpoint_version"] == 2

    resumed = make(reshuffle_splits_per_epoch=False)
    resumed.load_state_dict(fixed_state)
    assert consumed + rows(resumed) == full
    make(reshuffle_splits_per_epoch=True).load_state_dict(default_state)

    mismatch = "reshuffle_splits_per_epoch mismatch"
    with pytest.raises(ValueError, match=mismatch):
        make().load_state_dict(fixed_state)
    with pytest.raises(ValueError, match=mismatch):
        make(reshuffle_splits_per_epoch=False).load_state_dict(default_state)
    for states in ([fixed_state, default_state], [default_state, fixed_state]):
        with pytest.raises(ValueError, match=mismatch):
            StreamingDataset.merge_state_dicts(states)
    merged = StreamingDataset.merge_state_dicts([fixed_state, fixed_state])
    assert merged["reshuffle_splits_per_epoch"] is False
    assert merged["checkpoint_version"] == 3
    resumed = make(reshuffle_splits_per_epoch=False)
    resumed.load_state_dict(merged)
    assert consumed + rows(resumed) == full

    # Without the field, version 3 does not say which row order was saved.
    incomplete = dict(fixed_state)
    del incomplete["reshuffle_splits_per_epoch"]
    for bad in (incomplete, dict(fixed_state, reshuffle_splits_per_epoch=True)):
        with pytest.raises(ValueError, match="must have reshuffle_splits_per_epoch"):
            make().load_state_dict(bad)
        with pytest.raises(ValueError, match="must have reshuffle_splits_per_epoch"):
            StreamingDataset.merge_state_dicts([bad, bad])


@pytest.mark.parametrize("pack_sequences", [None, 4])
def test_reshuffle_splits_per_epoch_checkpoint_rejected_by_older_reader(
    tmp_path, monkeypatch, pack_sequences
):
    """A reader that supports only versions 1 and 2 rejects fixed-split
    checkpoints on load and merge, and still accepts default ones."""
    table = lancedb.connect(tmp_path).create_table(
        "t", pa.table({"id": [[i, i, i] for i in range(NUM_ROWS)]})
    )
    kwargs = {"num_splits": NUM_SPLITS, "shuffle_seed": SHUFFLE_SEED, "epoch": 1}
    if pack_sequences:
        kwargs.update(
            pack_sequences=pack_sequences,
            eos_id=0,
            pad_id=0,
            blocks_per_epoch="auto",
            columns=["id"],
        )

    def advanced_state(**extra):
        ds = StreamingDataset(table, **kwargs, **extra)
        it = iter(ds)
        for _ in range(NUM_SPLITS):
            next(it)
        state = ds.state_dict()
        it.close()
        return state

    fixed_state = advanced_state(reshuffle_splits_per_epoch=False)
    default_state = advanced_state()

    monkeypatch.setattr(streaming, "_SUPPORTED_CHECKPOINT_VERSIONS", (1, 2))
    reader = StreamingDataset(table, **kwargs)
    before = reader.state_dict()
    unsupported = "Unsupported checkpoint_version.*: 3"
    with pytest.raises(ValueError, match=unsupported):
        reader.load_state_dict(fixed_state)
    assert reader.state_dict() == before
    for states in (
        [fixed_state, fixed_state],
        [fixed_state, default_state],
        [default_state, fixed_state],
    ):
        with pytest.raises(ValueError, match=unsupported):
            StreamingDataset.merge_state_dicts(states)

    reader.load_state_dict(
        StreamingDataset.merge_state_dicts([default_state, default_state])
    )
    assert reader.state_dict() == default_state


def test_reshuffle_splits_per_epoch_first_epoch_is_shuffled(tmp_path):
    """The split and the order within it use different seeds, also at epoch 0.
    With one seed for both, two clumps are swapped twice, back to table order."""
    table = lancedb.connect(tmp_path).create_table("t", pa.table({"id": range(4)}))
    orders = {
        tuple(
            row["id"]
            for row in StreamingDataset(
                table,
                num_splits=1,
                shuffle_seed=seed,
                shuffle_clump_size=2,
                reshuffle_splits_per_epoch=False,
            )
        )
        for seed in range(20)
    }
    assert orders == {(0, 1, 2, 3), (2, 3, 0, 1)}


def test_reshuffle_splits_per_epoch_resumes_after_compaction(tmp_path):
    table = lancedb.connect(tmp_path).create_table(
        "t", pa.table({"id": list(range(NUM_ROWS // 2))})
    )
    table.add(pa.table({"id": list(range(NUM_ROWS // 2, NUM_ROWS))}))

    def make():
        return StreamingDataset(
            table,
            num_splits=NUM_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            epoch=1,
            reshuffle_splits_per_epoch=False,
        )

    full = [row["id"] for row in make()]
    source = make()
    it = iter(source)
    consumed = [next(it)["id"] for _ in range(NUM_SPLITS)]
    version = table.version
    table.optimize()
    assert table.version > version

    resumed = make()
    resumed.load_state_dict(source.state_dict())
    assert consumed + [row["id"] for row in resumed] == full


def test_reshuffle_splits_per_epoch_without_shuffle(lance_table):
    """Sequential splits ignore the epoch, so the setting changes nothing."""

    def make(**kwargs):
        return StreamingDataset(
            lance_table, num_splits=NUM_SPLITS, shuffle=False, **kwargs
        )

    ds = make(reshuffle_splits_per_epoch=False)
    assert _split_order(ds) == _split_order(make())
    make().load_state_dict(ds.state_dict())

    # Against a shuffled checkpoint, the error names the setting that differs.
    shuffled = StreamingDataset(
        lance_table,
        num_splits=NUM_SPLITS,
        shuffle_seed=ds._shuffle_seed,
        reshuffle_splits_per_epoch=False,
    )
    with pytest.raises(ValueError, match="^shuffle mismatch"):
        ds.load_state_dict(shuffled.state_dict())


@pytest.mark.parametrize("value", [True, False])
@pytest.mark.parametrize("conflict", ["block_size", "split_strategy", "plan"])
def test_reshuffle_splits_per_epoch_rejects_conflicts(lance_table, conflict, value):
    from lancedb.permutation import permutation_builder

    def split(builder):
        return builder.split_sequential(fixed=NUM_SPLITS)

    kwargs = {
        "block_size": {"block_size": 10},
        "split_strategy": {"split_strategy": split},
        "plan": {
            "permutation_table": split(permutation_builder(lance_table)).execute()
        },
    }[conflict]
    with pytest.raises(ValueError, match="reshuffle_splits_per_epoch"):
        StreamingDataset(
            lance_table,
            num_splits=NUM_SPLITS,
            reshuffle_splits_per_epoch=value,
            **kwargs,
        )


# ---------------------------------------------------------------------------
# split_strategy escape hatch
# ---------------------------------------------------------------------------


def test_split_strategy_bootstrap_sample(lance_table):
    """split_strategy lets StreamingDataset use bootstrap_sample directly, producing
    more rows than the base table has (sampling with replacement)."""
    num_samples = 4 * NUM_ROWS
    ds = StreamingDataset(
        lance_table,
        split_strategy=lambda b: b.bootstrap_sample(
            num_samples, fixed=NUM_SPLITS, seed=SHUFFLE_SEED
        ),
        num_splits=NUM_SPLITS,
    )
    ids = [row["id"] for row in ds]

    assert len(ids) == num_samples
    # 4x oversampling a small table must produce at least one repeat.
    assert len(set(ids)) < len(ids)
    assert set(ids).issubset(set(range(NUM_ROWS)))


def _weighted_strategy(builder):
    """Every id has itself as its weight, so 0 is never drawn."""
    return builder.weighted_sample(4 * NUM_ROWS, "id", fixed=NUM_SPLITS, seed=7)


def test_split_strategy_weighted_sample_in_workers(lance_table):
    """DataLoader workers together read every occurrence of every sampled row."""
    make_dataset = functools.partial(
        StreamingDataset,
        lance_table,
        split_strategy=_weighted_strategy,
        num_splits=NUM_SPLITS,
    )
    expected = [row["id"] for row in make_dataset()]
    assert len(expected) == 4 * NUM_ROWS
    assert len(set(expected)) < len(expected)
    assert 0 not in expected

    loader = torch.utils.data.DataLoader(
        make_dataset(), batch_size=8, num_workers=2, multiprocessing_context="spawn"
    )
    ids = [i for batch in loader for i in batch["id"].tolist()]
    assert sorted(ids) == sorted(expected)


def test_split_strategy_weighted_sample_resumes(lance_table):
    """A checkpoint of a plan with repeated rows continues at the same position."""

    def make_dataset():
        return StreamingDataset(
            lance_table, split_strategy=_weighted_strategy, num_splits=NUM_SPLITS
        )

    dataset = make_dataset()
    rows = iter(dataset)
    for _ in range(3 * NUM_SPLITS):
        next(rows)
    checkpoint = dataset.state_dict()
    remaining = [row["id"] for row in rows]
    assert len(remaining) == 4 * NUM_ROWS - 3 * NUM_SPLITS

    resumed = make_dataset()
    resumed.load_state_dict(checkpoint)
    assert [row["id"] for row in resumed] == remaining


def test_split_strategy_matches_direct_permutation_builder_use(lance_table):
    """StreamingDataset(split_strategy=...), read single-process (no DataLoader
    workers, so this one process owns every split and round-robins across all of
    them), must yield exactly what calling the same strategy directly on a
    PermutationBuilder would read, interleaved one row per split per cycle.

    Reads each split via __getitems__ (explicit indices), not plain iteration:
    Permutation's sequential __iter__ returns empty for a permutation with repeated
    row_ids (confirmed directly -- len() is correct, __getitems__ returns the right
    rows, but `for row in perm` yields nothing). That's a pre-existing limitation of
    Permutation's iterator, unrelated to Bootstrap sampling's correctness: it doesn't
    affect StreamingDataset or this benchmark, since both only ever read via
    explicit-index batched fetches (take_offsets/__getitems__), never the plain
    iterator -- flagged separately, not fixed here (out of scope for this change).
    """
    from lancedb.permutation import Permutation, permutation_builder

    def strategy(builder):
        return builder.bootstrap_sample(2 * NUM_ROWS, fixed=NUM_SPLITS, seed=1)

    direct_perm_tbl = strategy(permutation_builder(lance_table)).execute()
    expected_by_split = []
    for split in range(NUM_SPLITS):
        perm = Permutation.from_tables(lance_table, direct_perm_tbl, split=split)
        rows = perm.__getitems__(list(range(len(perm))))
        expected_by_split.append([row["id"] for row in rows])
    samples_per_split = len(expected_by_split[0])
    expected = [
        expected_by_split[split][cycle]
        for cycle in range(samples_per_split)
        for split in range(NUM_SPLITS)
    ]

    ds = StreamingDataset(lance_table, split_strategy=strategy, num_splits=NUM_SPLITS)
    actual = [row["id"] for row in ds]
    assert actual == expected


def test_split_strategy_is_reproducible_across_instances(lance_table):
    def strategy(builder):
        return builder.bootstrap_sample(3 * NUM_ROWS, fixed=NUM_SPLITS, seed=99)

    ds1 = StreamingDataset(lance_table, split_strategy=strategy, num_splits=NUM_SPLITS)
    ds2 = StreamingDataset(lance_table, split_strategy=strategy, num_splits=NUM_SPLITS)

    assert [row["id"] for row in ds1] == [row["id"] for row in ds2]


def test_split_strategy_num_splits_mismatch_raises(lance_table):
    """StreamingDataset(split_strategy=...) must reject a strategy whose split
    count doesn't match num_splits. `_rank_splits` assumes split ids are exactly
    0..num_splits-1 with no gaps; a mismatch would otherwise silently drop rows
    (split ids >= num_splits) or leave some ranks reading an empty split (missing
    ids < num_splits)."""
    with pytest.raises(ValueError, match="num_splits"):
        StreamingDataset(
            lance_table,
            split_strategy=lambda b: b.bootstrap_sample(
                2 * NUM_ROWS, fixed=NUM_SPLITS, seed=SHUFFLE_SEED
            ),
            num_splits=NUM_SPLITS + 1,  # the strategy above always builds NUM_SPLITS
        )


def test_split_strategy_unequal_split_sizes_raises(lance_table):
    """StreamingDataset(split_strategy=...) must reject a strategy whose splits
    all exist (ids 0..num_splits-1) but aren't the same size. The round-robin
    iteration (see _iter_owned) assumes every owned split has the same row count
    and stops as soon as any one is exhausted -- `ratios`/`counts` (unlike
    `fixed`) can produce unequal split sizes, which would otherwise silently
    drop rows from the larger splits."""
    with pytest.raises(ValueError, match="unequal split sizes"):
        StreamingDataset(
            lance_table,
            split_strategy=lambda b: b.bootstrap_sample(
                100, ratios=[0.7, 0.3], seed=SHUFFLE_SEED
            ),
            num_splits=2,
        )


def test_split_strategy_permutation_mismatch_on_resume_raises(lance_table):
    """load_state_dict must reject resuming against a different permutation than
    the one that produced the checkpoint. num_splits/shuffle_seed alone can't catch
    this for split_strategy, since that path ignores shuffle_seed entirely: a
    bootstrap_sample reseeded differently resamples completely differently while
    shuffle_seed keeps whatever value the caller passed either way, so the
    pre-existing checks would pass despite the mismatch."""

    def strategy(seed):
        return lambda b: b.bootstrap_sample(2 * NUM_ROWS, fixed=NUM_SPLITS, seed=seed)

    ds1 = StreamingDataset(
        lance_table,
        split_strategy=strategy(1),
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
    )
    it = iter(ds1)
    for _ in range(NUM_SPLITS):  # one full cycle: every split advances uniformly
        next(it)
    checkpoint = ds1.state_dict()

    ds2 = StreamingDataset(
        lance_table,
        split_strategy=strategy(2),  # different seed -> a different permutation
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,  # unchanged -- irrelevant on this path
    )
    with pytest.raises(ValueError, match="permutation mismatch"):
        ds2.load_state_dict(checkpoint)


def test_split_strategy_resume_with_matching_permutation_succeeds(lance_table):
    """The common case: resuming against the same split_strategy (same seed) must
    work exactly like the non-split_strategy checkpoint/resume path, continuing
    from exactly the same position with no gaps or repeats."""

    def strategy(b):
        return b.bootstrap_sample(2 * NUM_ROWS, fixed=NUM_SPLITS, seed=7)

    ds1 = StreamingDataset(
        lance_table,
        split_strategy=strategy,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
    )
    it = iter(ds1)
    for _ in range(NUM_SPLITS):
        next(it)
    checkpoint = ds1.state_dict()
    remaining_original = [row["id"] for row in it]

    ds2 = StreamingDataset(
        lance_table,
        split_strategy=strategy,
        num_splits=NUM_SPLITS,
        shuffle_seed=SHUFFLE_SEED,
    )
    ds2.load_state_dict(checkpoint)  # must not raise
    remaining_resumed = [row["id"] for row in ds2]

    assert remaining_original == remaining_resumed


def test_default_checkpoint_omits_perm_fingerprint(lance_table):
    """split_random/split_sequential checkpoints must not carry a
    perm_fingerprint -- see test_default_checkpoint_resumes_after_compaction for
    why checking one on this path would be wrong, not just unnecessary."""
    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    assert "perm_fingerprint" not in ds.state_dict()


def test_split_strategy_checkpoint_includes_perm_fingerprint(lance_table):
    ds = StreamingDataset(
        lance_table,
        split_strategy=lambda b: b.bootstrap_sample(
            2 * NUM_ROWS, fixed=NUM_SPLITS, seed=SHUFFLE_SEED
        ),
        num_splits=NUM_SPLITS,
    )
    assert "perm_fingerprint" in ds.state_dict()


def test_default_checkpoint_resumes_after_compaction(lance_table):
    """split_random/split_sequential checkpoints must resume normally even after
    the table is compacted between save and load. Lance row ids are not stable
    across compaction by default (confirmed empirically: a 2-fragment table's
    row ids differ before and after `optimize()`), so fingerprinting raw row ids
    on this path -- instead of relying on shuffle_seed/num_splits alone, as it
    does -- would reject this resume even though the seeded permutation itself
    is unchanged."""
    pytest.importorskip("lance")
    lance_table.add(pa.table({"id": [NUM_ROWS]}))  # a second fragment to compact

    ds = StreamingDataset(lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED)
    it = iter(ds)
    for _ in range(NUM_SPLITS):
        next(it)
    checkpoint = ds.state_dict()
    assert "perm_fingerprint" not in checkpoint

    before_compaction = set(
        lance_table.to_lance()
        .to_table(columns=[], with_row_id=True)["_rowid"]
        .to_pylist()
    )
    lance_table.optimize()
    after_compaction = set(
        lance_table.to_lance()
        .to_table(columns=[], with_row_id=True)["_rowid"]
        .to_pylist()
    )
    assert before_compaction != after_compaction, (
        "test setup didn't actually renumber row ids -- fix the fixture, not "
        "the assertion below"
    )

    ds_resumed = StreamingDataset(
        lance_table, num_splits=NUM_SPLITS, shuffle_seed=SHUFFLE_SEED
    )
    ds_resumed.load_state_dict(checkpoint)  # must not raise


# ---------------------------------------------------------------------------
# Persisted / prebuilt permutation_table reuse
# ---------------------------------------------------------------------------


class _UriTableFactory:
    """Top-level picklable connection_factory for spawned worker tests."""

    def __init__(self, uri: str):
        self.uri = uri

    def __call__(self, table_name: str):
        return lancedb.connect(self.uri).open_table(table_name)


def _drain_spawned_loader(dataset, *, batch_size: int = 2, num_workers: int = 2):
    loader = StreamingDataLoader(
        dataset,
        batch_size=batch_size,
        num_workers=num_workers,
        multiprocessing_context="spawn",
    )
    iterator = iter(loader)
    try:
        return [row_id for batch in iterator for row_id in batch["id"].tolist()]
    finally:
        iterator._shutdown_workers()


def test_persisted_plan_matches_internal_build_single_and_multi_rank(tmp_path):
    """A persisted plan on another connection matches internal planning across ranks."""
    from lancedb.permutation import permutation_builder

    base_db = lancedb.connect(tmp_path / "base")
    plan_db = lancedb.connect(tmp_path / "plans")
    base = base_db.create_table("data", pa.table({"id": list(range(48))}))

    persisted_direct = (
        permutation_builder(base)
        .split_random(fixed=4, seed=SHUFFLE_SEED)
        .persist(plan_db, "train_plan")
        .execute()
    )
    persisted_reopened = plan_db.open_table("train_plan")
    in_memory_plan = (
        permutation_builder(base).split_random(fixed=4, seed=SHUFFLE_SEED).execute()
    )

    expected_single = [
        row["id"]
        for row in StreamingDataset(base, num_splits=4, shuffle_seed=SHUFFLE_SEED)
    ]

    for plan_handle in (persisted_direct, persisted_reopened, in_memory_plan):
        ds_explicit = StreamingDataset(
            base, permutation_table=plan_handle, num_splits=4
        )
        assert [row["id"] for row in ds_explicit] == expected_single

    # Omitting num_splits infers the split count from the plan.
    ds_inferred = StreamingDataset(base, permutation_table=persisted_reopened)
    assert ds_inferred._num_splits == 4
    assert [row["id"] for row in ds_inferred] == expected_single

    # Multi-rank datasets opening the same plan receive identical split assignments.
    for rank in range(2):
        expected_rank = [
            row["id"]
            for row in StreamingDataset(
                base,
                num_splits=4,
                shuffle_seed=SHUFFLE_SEED,
                rank=rank,
                world_size=2,
            )
        ]
        ds_rank = StreamingDataset(
            base,
            permutation_table=plan_db.open_table("train_plan"),
            num_splits=4,
            rank=rank,
            world_size=2,
        )
        assert [row["id"] for row in ds_rank] == expected_rank


@pytest.mark.parametrize("mode", ["generated", "supplied", "on_disk", "block"])
def test_streaming_spawn_preserves_base_snapshot_after_deletion(tmp_path, mode):
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path / "base" if mode == "on_disk" else "memory://")
    table = db.create_table("items", pa.table({"id": [10, 20, 30, 40]}))
    table.delete("id = 10")

    if mode == "supplied":
        plan_db = lancedb.connect(tmp_path / "plans")
        plan = (
            permutation_builder(table)
            .filter("id = 20")
            .split_sequential(fixed=1)
            .persist(plan_db, "training_plan")
            .execute()
        )
    else:
        plan = None

    def make_dataset():
        kwargs = dict(num_splits=1, read_batch_size=1, transform_parallelism=1)
        if plan is not None:
            return StreamingDataset(table, permutation_table=plan, **kwargs)
        return StreamingDataset(
            table,
            filter="id IN (20, 30)" if mode == "block" else "id = 20",
            shuffle=False,
            block_size=2 if mode == "block" else None,
            **kwargs,
        )

    in_process = make_dataset()
    spawned = make_dataset()
    # The plan points at the row's original address, not its position
    # in Arrow. A later deletion must not change the snapshot either.
    table.delete("id = 20")

    expected = [20, 30] if mode == "block" else [20]
    assert [row["id"] for row in in_process] == expected
    assert _drain_spawned_loader(spawned, batch_size=1, num_workers=1) == expected


def test_rte_versioned_plan_survives_spawn_and_restore(tmp_path):
    from lancedb import RTEWriteSpec
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("value", pa.int64())]
    )

    def rows(ids, values):
        return pa.Table.from_pydict({"id": ids, "value": values}, schema=schema)

    table = db.create_table("rte", rows([1, 2, 3], [10, 20, 30]))
    table.set_unenforced_primary_key("id")
    table.enable_rte(RTEWriteSpec.unsharded())
    table.merge_insert(
        "id"
    ).when_matched_update_all().when_not_matched_insert_all().execute(
        rows([2, 4], [200, 40])
    )
    plan = (
        permutation_builder(table)
        .filter("id >= 2")
        .split_sequential(fixed=1)
        .persist(db, "training_plan")
        .execute()
    )
    dataset = StreamingDataset(table, permutation_table=plan)
    loader = StreamingDataLoader(
        dataset, batch_size=1, num_workers=1, multiprocessing_context="spawn"
    )
    iterator = iter(loader)
    try:
        assert next(iterator)["value"].tolist() == [20]
        state = dataset.state_dict()
        assert [batch["value"].tolist() for batch in iterator] == [[30]]
    finally:
        iterator._shutdown_workers()

    restored = StreamingDataset(table, permutation_table=db.open_table("training_plan"))
    restored.load_state_dict(state)
    assert [(row["id"], row["value"]) for row in restored] == [(3, 30)]


@pytest.mark.parametrize("rte_at_plan_pin", [True, False])
def test_rte_memory_plan_refuses_arrow_export_for_workers(monkeypatch, rte_at_plan_pin):
    from lancedb import RTEWriteSpec
    from lancedb.permutation import Permutation, permutation_builder

    schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
    db = lancedb.connect("memory://")
    table = db.create_table(
        "rte_base", pa.Table.from_pydict({"id": [1, 2]}, schema=schema)
    )
    table.set_unenforced_primary_key("id")
    version_before_rte = table.version
    if rte_at_plan_pin:
        table.enable_rte(RTEWriteSpec.unsharded())
    plan = permutation_builder(table).split_sequential(fixed=1).execute()
    permutation = Permutation.from_tables(table, plan)
    dataset = StreamingDataset(table, permutation_table=plan)
    assert [row["id"] for row in dataset] == [1, 2]

    # Check each snapshot independently: only the plan pin or the snapshot
    # that would be materialized is RTE-enabled.
    if rte_at_plan_pin:
        table.checkout(version_before_rte)
    else:
        table.enable_rte(RTEWriteSpec.unsharded())

    to_arrow = type(table).to_arrow

    def check_no_base_export(handle):
        if handle.name == table.name:
            pytest.fail("the RTE base must be rejected before Arrow export")
        return to_arrow(handle)

    monkeypatch.setattr(type(table), "to_arrow", check_no_base_export)
    for loader in (permutation, dataset):
        with pytest.raises(ValueError, match="in-memory RTE table"):
            loader.__getstate__()


def test_persisted_plan_zero_base_scan_and_remote_base_snapshot(tmp_path):
    """Reusing a local persisted plan over a remote base performs zero scans."""
    from lancedb import deserialize_conn
    from lancedb.permutation import permutation_builder

    server = MockPermutationServer(num_rows=16)
    plan_db = lancedb.connect(tmp_path / "local_nvme_plans")

    with mock_remote_table(server) as remote:
        (
            permutation_builder(remote)
            .split_random(fixed=4, seed=SHUFFLE_SEED)
            .persist(plan_db, "remote_plan")
            .execute()
        )
        scans_after_build = len(server.scans)
        assert scans_after_build == 1
        assert server.count_bodies[-1]["use_rte"] is False
        assert server.count_bodies[-1]["version"] == 1
        assert server.scans[-1]["use_rte"] is False

        # Publish a new version on the remote base; the persisted plan pins v1.
        server.publish_version(2, list(range(100, 116)))
        fresh_remote = deserialize_conn(
            remote._serialized_connection_state()
        ).open_table(server.name)
        assert fresh_remote.version == 2

        seen_ids = []
        for rank in range(2):
            ds = StreamingDataset(
                fresh_remote,
                permutation_table=plan_db.open_table("remote_plan"),
                num_splits=4,
                rank=rank,
                world_size=2,
            )
            seen_ids.extend(row["id"] for row in ds)

    assert len(server.scans) == scans_after_build, (
        "reusing a persisted plan must not scan the remote base table again"
    )
    assert sorted(seen_ids) == list(range(16))
    assert server.takes
    for body in server.takes:
        assert body["use_rte"] is False
        assert body.get("version") == 1
        assert body.get("branch") is None
    assert all(body["use_rte"] is False for body in server.query_bodies)
    assert_server_safe_row_id_requests(server)


@pytest.mark.parametrize(
    "bad_kwargs",
    [
        {"filter": "id >= 0"},
        {"shuffle": False},
        {"shuffle": True},
        {"shuffle_seed": 7},
        {"shuffle_seed": None},
        {"epoch": 0},
        {"epoch": 1},
        {"shuffle_clump_size": 4},
        {"split_strategy": lambda b: b.split_sequential(fixed=2)},
        {"block_size": 4},
    ],
)
def test_persisted_plan_rejects_incompatible_planning_args(tmp_path, bad_kwargs):
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    base = db.create_table("base", pa.table({"id": list(range(16))}))
    plan = (
        permutation_builder(base)
        .split_sequential(fixed=2)
        .persist(db, "plan")
        .execute()
    )

    with pytest.raises(ValueError, match="permutation_table cannot be combined with"):
        StreamingDataset(base, permutation_table=plan, num_splits=2, **bad_kwargs)


def test_persisted_plan_validates_type_schema_splits_and_metadata(tmp_path):
    """Construction rejects invalid handles, schemas, split manifests, and metadata."""
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    base = db.create_table("base", pa.table({"id": list(range(24))}))

    # Wrong handle types fail immediately during construction.
    with pytest.raises(TypeError, match="LanceDB Table"):
        StreamingDataset(base, permutation_table="persisted_plan", num_splits=2)
    with pytest.raises(TypeError, match="LanceDB Table"):
        StreamingDataset(base, permutation_table=123, num_splits=2)

    # Unnamed 4-split plan (no split_names metadata) must reject num_splits=2.
    plan4 = (
        permutation_builder(base)
        .split_sequential(fixed=4)
        .persist(db, "plan4")
        .execute()
    )
    assert b"split_names" not in (plan4.schema.metadata or {})
    with pytest.raises(ValueError, match="split ids"):
        StreamingDataset(base, permutation_table=plan4, num_splits=2)

    # Inferred num_splits must still satisfy divisibility by world_size.
    plan3 = (
        permutation_builder(base)
        .split_sequential(fixed=3)
        .persist(db, "plan3")
        .execute()
    )
    with pytest.raises(ValueError, match="divisible by world_size"):
        StreamingDataset(base, permutation_table=plan3, rank=0, world_size=2)

    # Unequal split sizes are rejected.
    unequal = (
        permutation_builder(base)
        .split_sequential(ratios=[0.75, 0.25])
        .persist(db, "unequal")
        .execute()
    )
    with pytest.raises(ValueError, match="unequal split sizes"):
        StreamingDataset(base, permutation_table=unequal, num_splits=2)

    # Missing required columns.
    missing_row_id = db.create_table(
        "missing_row_id", pa.table({"split_id": pa.array([0, 1], type=pa.uint64())})
    )
    with pytest.raises(ValueError, match="row_id"):
        StreamingDataset(base, permutation_table=missing_row_id, num_splits=2)

    missing_split_id = db.create_table(
        "missing_split_id", pa.table({"row_id": pa.array([0, 1], type=pa.uint64())})
    )
    with pytest.raises(ValueError, match="split_id"):
        StreamingDataset(base, permutation_table=missing_split_id, num_splits=2)

    # Wrong column types.
    bad_row_type = db.create_table(
        "bad_row_type",
        pa.table(
            {
                "row_id": pa.array([0, 1], type=pa.int64()),
                "split_id": pa.array([0, 1], type=pa.uint64()),
            }
        ),
    )
    with pytest.raises(ValueError, match="uint64"):
        StreamingDataset(base, permutation_table=bad_row_type, num_splits=2)

    bad_split_type = db.create_table(
        "bad_split_type",
        pa.table(
            {
                "row_id": pa.array([0, 1], type=pa.uint64()),
                "split_id": pa.array(["0", "1"], type=pa.utf8()),
            }
        ),
    )
    with pytest.raises(ValueError, match="integer"):
        StreamingDataset(base, permutation_table=bad_split_type, num_splits=2)

    # Null values in row_id / split_id.
    null_row = db.create_table(
        "null_row",
        pa.table(
            {
                "row_id": pa.array([0, None], type=pa.uint64()),
                "split_id": pa.array([0, 1], type=pa.uint64()),
            }
        ),
    )
    with pytest.raises(ValueError, match="null"):
        StreamingDataset(base, permutation_table=null_row, num_splits=2)

    null_split = db.create_table(
        "null_split",
        pa.table(
            {
                "row_id": pa.array([0, 1], type=pa.uint64()),
                "split_id": pa.array([0, None], type=pa.uint64()),
            }
        ),
    )
    with pytest.raises(ValueError, match="null"):
        StreamingDataset(base, permutation_table=null_split, num_splits=2)

    # Empty plan table.
    empty_plan = db.create_table(
        "empty_plan",
        schema=pa.schema(
            [
                pa.field("row_id", pa.uint64()),
                pa.field("split_id", pa.uint64()),
            ]
        ),
    )
    with pytest.raises(ValueError, match="empty"):
        StreamingDataset(base, permutation_table=empty_plan, num_splits=2)

    # Non-contiguous split IDs and negative split IDs.
    gap_splits = db.create_table(
        "gap_splits",
        pa.table(
            {
                "row_id": pa.array([0, 1], type=pa.uint64()),
                "split_id": pa.array([0, 2], type=pa.uint64()),
            }
        ),
    )
    with pytest.raises(ValueError, match="split ids"):
        StreamingDataset(base, permutation_table=gap_splits, num_splits=2)

    neg_split = db.create_table(
        "neg_split",
        pa.table(
            {
                "row_id": pa.array([0, 1], type=pa.uint64()),
                "split_id": pa.array([-1, 0], type=pa.int64()),
            }
        ),
    )
    with pytest.raises(ValueError, match="non-negative"):
        StreamingDataset(base, permutation_table=neg_split, num_splits=2)

    # Malformed or mismatched schema metadata.
    base_plan_tbl = pa.table(
        {
            "row_id": pa.array([0, 1], type=pa.uint64()),
            "split_id": pa.array([0, 1], type=pa.uint64()),
        }
    )
    for idx, (meta, pattern) in enumerate(
        [
            ({b"split_names": b"[not-json"}, "split_names"),
            ({b"split_names": b'{"a": 1}'}, "split_names"),
            ({b"split_names": b'["only_one"]'}, "split_names"),
            ({b"base_version": b"not-an-int"}, "base_version"),
            ({b"base_version": b"-3"}, "base_version"),
            ({b"base_branch": b""}, "base_branch"),
        ]
    ):
        bad_meta = db.create_table(
            f"bad_meta_{idx}", base_plan_tbl.replace_schema_metadata(meta)
        )
        with pytest.raises(ValueError, match=pattern):
            StreamingDataset(base, permutation_table=bad_meta, num_splits=2)


def test_persisted_plan_snapshot_pinned_against_overwrite_and_branch_checkout(tmp_path):
    """Overwriting or switching plan branches does not shift an active dataset."""
    from datetime import timedelta
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path, read_consistency_interval=timedelta(0))
    base = db.create_table("base", pa.table({"id": list(range(32))}))

    plan_handle = (
        permutation_builder(base)
        .filter("id < 16")
        .split_sequential(fixed=2)
        .persist(db, "splits")
        .execute()
    )
    plan_handle.branches.create("exp", from_version=1)
    branch_plan = db.open_table("splits", branch="exp")
    branch_plan.add(
        pa.table(
            {
                "row_id": pa.array([16, 17], type=pa.uint64()),
                "split_id": pa.array([0, 1], type=pa.uint64()),
            }
        )
    )
    branch_plan = db.open_table("splits", branch="exp")
    branch_plan.tags.create("exp_v2", branch_plan.version)

    ds_inproc = StreamingDataset(base, permutation_table=plan_handle, num_splits=2)
    ds_spawn = StreamingDataset(base, permutation_table=plan_handle, num_splits=2)

    # Overwrite main with disjoint rows and move caller's handle onto the other branch.
    (
        permutation_builder(base)
        .filter("id >= 16")
        .split_sequential(fixed=2)
        .persist(db, "splits", mode="overwrite")
        .execute()
    )
    plan_handle.checkout("exp_v2")

    # Both in-process and spawned workers still read the original v1 snapshot (0..15).
    assert sorted(row["id"] for row in ds_inproc) == list(range(16))
    spawned_ids = _drain_spawned_loader(ds_spawn, batch_size=2, num_workers=2)
    assert sorted(spawned_ids) == list(range(16))

    # A fresh dataset opened on latest sees the overwritten v2 plan (16..31).
    fresh = StreamingDataset(
        base, permutation_table=db.open_table("splits"), num_splits=2
    )
    assert sorted(row["id"] for row in fresh) == list(range(16, 32))


def test_persisted_plan_in_enterprise_table(tmp_path):
    """A plan in an Enterprise table is pinned, reads in stored order, keeps one
    identity however the server orders a scan, and reaches workers by reference."""
    from lancedb.permutation import permutation_builder
    from utils import TableServer, mock_remote_tables

    db = lancedb.connect(tmp_path)
    base = db.create_table("base", pa.table({"id": list(range(24))}))
    plan = (
        permutation_builder(base)
        .split_random(fixed=2, seed=SHUFFLE_SEED)
        .persist(db, "plan")
        .execute()
    )
    expected = [
        [
            row["id"]
            for row in StreamingDataset(
                base, permutation_table=plan, rank=rank, world_size=2
            )
        ]
        for rank in range(2)
    ]

    # The stand-in server answers scans in reverse storage order.
    plan_server = TableServer(plan)
    with mock_remote_tables(TableServer(base), plan_server) as (
        remote_base,
        remote_plan,
    ):

        def dataset(rank):
            return StreamingDataset(
                remote_base, permutation_table=remote_plan, rank=rank, world_size=2
            )

        state = dataset(0).__getstate__()
        assert "_perm_table" not in state
        assert state["_perm_table_state"]["kind"] == "remote"
        assert state["_perm_table_state"]["checkout_version"] == plan.version
        for key in ("_worker_stats", "_untracked_worker_iteration", "_filled_count"):
            del state[key]
        restored = StreamingDataset.__new__(StreamingDataset)
        restored.__setstate__(pickle.loads(pickle.dumps(state)))
        assert restored._plan_version == plan.version
        assert restored._perm_table._checkout_version == plan.version
        # Spawned workers reopen the plan by reference and read their splits.
        spawned = _drain_spawned_loader(dataset(0), batch_size=2, num_workers=1)
        assert spawned == expected[0]

        assert [[row["id"] for row in dataset(rank)] for rank in range(2)] == expected
        first = dataset(0)
        plan_server.scan_order = "ascending"
        assert dataset(0)._perm_fingerprint == first._perm_fingerprint

    assert plan_server.query_bodies
    for body in plan_server.query_bodies:
        assert body.get("version") == plan.version, body


def test_enterprise_plan_with_memory_base_reaches_spawned_workers(tmp_path):
    """An Enterprise plan whose base is in memory is sent to workers with its
    rows, read through the query API in stored order, not with to_arrow()."""
    from lancedb.permutation import permutation_builder
    from utils import TableServer, mock_remote_tables

    base = lancedb.connect("memory://").create_table(
        "base", pa.table({"id": list(range(12))})
    )
    plan = (
        permutation_builder(base)
        .split_random(fixed=2, seed=SHUFFLE_SEED)
        .persist(lancedb.connect(tmp_path), "plan")
        .execute()
    )
    # The stand-in server answers scans in reverse storage order.
    with mock_remote_tables(TableServer(plan)) as (enterprise_plan,):
        dataset = StreamingDataset(
            base, permutation_table=enterprise_plan, rank=0, world_size=2
        )
        expected = [row["id"] for row in dataset]
        assert expected
        spawned = _drain_spawned_loader(
            StreamingDataset(
                base, permutation_table=enterprise_plan, rank=0, world_size=2
            ),
            batch_size=2,
            num_workers=1,
        )
        assert spawned == expected


def test_persisted_plan_at_an_earlier_rte_version_reads_the_base_table(tmp_path):
    """StreamingDataset reads a plan checked out to an earlier version of an
    Enterprise table with RTE enabled from the base table only."""
    from lancedb.permutation import permutation_builder
    from utils import TableServer, mock_remote_tables

    db = lancedb.connect(tmp_path)
    base = db.create_table("base", pa.table({"id": list(range(24))}))
    plan = (
        permutation_builder(base)
        .split_random(fixed=2, seed=SHUFFLE_SEED)
        .persist(db, "plan")
        .execute()
    )
    earlier = plan.version
    expected = [
        row["id"]
        for row in StreamingDataset(base, permutation_table=plan, rank=0, world_size=2)
    ]
    plan.delete("split_id = 0")

    plan_server = TableServer(plan)
    plan_server.historical_rte = True
    with mock_remote_tables(TableServer(base), plan_server) as (
        remote_base,
        remote_plan,
    ):
        remote_plan.checkout(earlier)
        dataset = StreamingDataset(
            remote_base, permutation_table=remote_plan, rank=0, world_size=2
        )
        assert [row["id"] for row in dataset] == expected

    assert plan_server.query_bodies
    for body in plan_server.count_bodies + plan_server.query_bodies:
        assert body.get("version") == earlier, body
        assert body.get("use_rte") is False, body


def test_persisted_plan_pickle_reopens_by_reference_without_arrow_copy(tmp_path):
    """Persisted plan pickles drop _perm_table and stay O(1) in plan row count."""
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    small_base = db.create_table("small", pa.table({"id": list(range(16))}))
    large_base = db.create_table("large", pa.table({"id": list(range(1 << 16))}))

    small_plan = (
        permutation_builder(small_base)
        .split_sequential(fixed=2)
        .persist(db, "small_plan")
        .execute()
    )
    large_plan = (
        permutation_builder(large_base)
        .split_sequential(fixed=2)
        .persist(db, "large_plan")
        .execute()
    )

    small_ds = StreamingDataset(small_base, permutation_table=small_plan, num_splits=2)
    large_ds = StreamingDataset(large_base, permutation_table=large_plan, num_splits=2)

    def stripped_pickle(dataset):
        state = dataset.__getstate__()
        assert "_perm_table" not in state
        assert "_perm_table_state" in state
        nested = state["_perm_table_state"]["state"]
        assert nested["checkout_version"] == dataset._plan_version
        assert nested["branch"] is None
        for key in ("_worker_stats", "_untracked_worker_iteration", "_filled_count"):
            del state[key]
        return pickle.dumps(state)

    small_size = len(stripped_pickle(small_ds))
    large_size = len(stripped_pickle(large_ds))
    assert abs(large_size - small_size) < 1024, (small_size, large_size)
    assert large_size < 64 * 1024, large_size


def test_persisted_plan_spawned_workers_with_connection_factory_and_multi_rank(
    tmp_path,
):
    """Spawned workers reopen base via connection_factory and plan by reference."""
    from lancedb.permutation import permutation_builder

    base_uri = str(tmp_path / "base_db")
    plan_uri = str(tmp_path / "plan_db")
    base_db = lancedb.connect(base_uri)
    plan_db = lancedb.connect(plan_uri)

    base = base_db.create_table("items", pa.table({"id": list(range(32))}))
    (
        permutation_builder(base)
        .split_random(fixed=4, seed=SHUFFLE_SEED)
        .persist(plan_db, "items_plan")
        .execute()
    )
    expected_per_rank = [
        [
            row["id"]
            for row in StreamingDataset(
                base,
                num_splits=4,
                shuffle_seed=SHUFFLE_SEED,
                rank=rank,
                world_size=2,
            )
        ]
        for rank in range(2)
    ]

    factory = _UriTableFactory(base_uri)
    rank_datasets = [
        StreamingDataset(
            base,
            permutation_table=plan_db.open_table("items_plan"),
            num_splits=4,
            rank=rank,
            world_size=2,
            connection_factory=factory,
        )
        for rank in range(2)
    ]

    # Confirm __getstate__ omits raw _perm_table even with connection_factory set.
    state0 = rank_datasets[0].__getstate__()
    assert state0["_table"] is None
    assert "_perm_table" not in state0
    assert "_perm_table_state" in state0

    # Overwrite the plan before workers spawn; the pinned v1 snapshot must hold.
    (
        permutation_builder(base)
        .split_random(fixed=4, seed=SHUFFLE_SEED + 99)
        .persist(plan_db, "items_plan", mode="overwrite")
        .execute()
    )

    all_ids = []
    for rank, ds in enumerate(rank_datasets):
        rank_ids = _drain_spawned_loader(ds, batch_size=2, num_workers=2)
        assert sorted(rank_ids) == sorted(expected_per_rank[rank])
        all_ids.extend(rank_ids)
    assert sorted(all_ids) == list(range(32))

    # Legacy inline _perm_table pickle state with connection_factory still restores.
    inline_ds = StreamingDataset(
        base,
        num_splits=2,
        shuffle=False,
        connection_factory=factory,
    )
    legacy_state = inline_ds.__getstate__()
    assert legacy_state["_table"] is None
    assert "_perm_table" in legacy_state
    assert "_perm_table_state" not in legacy_state
    for key in ("_worker_stats", "_untracked_worker_iteration", "_filled_count"):
        del legacy_state[key]
    restored_legacy = StreamingDataset.__new__(StreamingDataset)
    restored_legacy.__setstate__(pickle.loads(pickle.dumps(legacy_state)))
    assert restored_legacy._perm_table.count_rows() == 32

    # Memory base table with persisted plan falls back to inline Arrow.
    mem_db = lancedb.connect("memory://")
    mem_base = mem_db.create_table("mem_items", pa.table({"id": list(range(16))}))
    mem_plan = (
        permutation_builder(mem_base)
        .split_sequential(fixed=2)
        .persist(plan_db, "mem_plan")
        .execute()
    )
    mem_ds = StreamingDataset(mem_base, permutation_table=mem_plan, num_splits=2)
    mem_state = mem_ds.__getstate__()
    assert "_perm_table_state" not in mem_state
    assert "_perm_table" in mem_state
    assert sorted(_drain_spawned_loader(mem_ds, batch_size=2, num_workers=2)) == list(
        range(16)
    )


def test_persisted_plan_checkpoint_resume_elastic_and_mismatch_rejection(tmp_path):
    """Persisted-plan checkpoints support elastic resume and reject mismatches."""
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    base = db.create_table("data", pa.table({"id": list(range(24))}))
    plan_a = (
        permutation_builder(base)
        .split_random(fixed=4, seed=1)
        .persist(db, "plan_a")
        .execute()
    )
    plan_b = (
        permutation_builder(base)
        .split_random(fixed=4, seed=2)
        .persist(db, "plan_b")
        .execute()
    )

    # Full reference order across 2 ranks (world_size=2, num_splits=4).
    full_ids_by_rank = []
    for rank in range(2):
        ds_ref = StreamingDataset(
            base, permutation_table=plan_a, num_splits=4, rank=rank, world_size=2
        )
        full_ids_by_rank.append([row["id"] for row in ds_ref])
    assert sorted(full_ids_by_rank[0] + full_ids_by_rank[1]) == list(range(24))

    # Consume 2 rows per split per rank with real spawned StreamingDataLoader workers.
    consumed_ids = []
    rank_states = []
    for rank in range(2):
        ds_rank = StreamingDataset(
            base,
            permutation_table=db.open_table("plan_a"),
            num_splits=4,
            rank=rank,
            world_size=2,
        )
        loader = StreamingDataLoader(
            ds_rank,
            batch_size=2,
            num_workers=2,
            multiprocessing_context="spawn",
        )
        it = iter(loader)
        try:
            # 2 workers * 1 batch of size 2 => 2 samples consumed on each owned split.
            b0 = next(it)["id"].tolist()
            b1 = next(it)["id"].tolist()
            consumed_ids.extend(b0)
            consumed_ids.extend(b1)
            rank_states.append(ds_rank.state_dict())
        finally:
            it._shutdown_workers()

    assert "perm_fingerprint" in rank_states[0]
    assert rank_states[0]["plan_base_version"] == base.version
    assert rank_states[0]["plan_base_branch"] is None

    merged = StreamingDataset.merge_state_dicts(rank_states)
    assert merged["samples_consumed_per_split"] == [2, 2, 2, 2]

    # Elastic resume on world_size=1 with 2 spawned workers yields exact remaining rows.
    resumed = StreamingDataset(
        base, permutation_table=db.open_table("plan_a"), num_splits=4, world_size=1
    )
    resumed.load_state_dict(merged)
    remaining_ids = _drain_spawned_loader(resumed, batch_size=2, num_workers=2)
    assert len(consumed_ids) == 8
    assert len(remaining_ids) == 16
    assert sorted(consumed_ids + remaining_ids) == list(range(24))

    # Mismatch 1: Plan A checkpoint rejected by Plan B (and state stays untouched).
    ds_b = StreamingDataset(base, permutation_table=plan_b, num_splits=4)
    before_b = ds_b.state_dict()
    with pytest.raises(ValueError, match="permutation mismatch"):
        ds_b.load_state_dict(merged)
    assert ds_b.state_dict() == before_b

    # Mismatch 2: Worker commit from Plan A rejected by Plan B dataset.
    with pytest.raises(ValueError, match="permutation mismatch"):
        ds_b._commit_worker_state(merged, require_uniform=False)

    # Mismatch 3: merge_state_dicts rejects mismatched plans in either order.
    state_b = ds_b.state_dict()
    with pytest.raises(ValueError, match="perm_fingerprint mismatch"):
        StreamingDataset.merge_state_dicts([merged, state_b])
    with pytest.raises(ValueError, match="perm_fingerprint mismatch"):
        StreamingDataset.merge_state_dicts([state_b, merged])

    # Mismatch 4: An existing base version with the same row IDs still differs.
    base.update_field_metadata({"path": "id", "metadata": {"checkpoint_fixture": "v2"}})
    assert base.version > merged["plan_base_version"]
    plan_a_v2_meta = plan_a.to_arrow().replace_schema_metadata(
        {b"base_version": str(base.version).encode("utf-8")}
    )
    plan_a_v2 = db.create_table("plan_a_v2", plan_a_v2_meta)
    ds_v2 = StreamingDataset(base, permutation_table=plan_a_v2, num_splits=4)
    with pytest.raises(ValueError, match="plan_base_version"):
        ds_v2.load_state_dict(merged)

    # Mismatch 5: Seeded datasets cannot load/merge external-plan checkpoints.
    regular_ds = StreamingDataset(base, num_splits=4, shuffle_seed=0)
    regular_state = regular_ds.state_dict()
    with pytest.raises(ValueError, match="permutation mismatch"):
        regular_ds.load_state_dict(merged)
    with pytest.raises(ValueError, match="permutation mismatch"):
        ds_b.load_state_dict(regular_state)
    with pytest.raises(ValueError, match="mismatch across state dicts"):
        StreamingDataset.merge_state_dicts([merged, regular_state])
    with pytest.raises(ValueError, match="mismatch across state dicts"):
        StreamingDataset.merge_state_dicts([regular_state, merged])


def test_persisted_plan_with_sql_projection_and_pack_sequences(tmp_path):
    """Persisted plans compose with SQL column projections and sequence packing."""
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "docs",
        pa.table(
            {
                "id": list(range(8)),
                "tokens": [[i, i + 10] for i in range(8)],
            }
        ),
    )
    plan = (
        permutation_builder(table)
        .split_sequential(fixed=2)
        .persist(db, "docs_plan")
        .execute()
    )

    projected = StreamingDataset(
        table,
        permutation_table=plan,
        num_splits=2,
        columns={"doubled": "id * 2"},
    )
    assert sorted(row["doubled"] for row in projected) == [i * 2 for i in range(8)]

    packed = StreamingDataset(
        table,
        permutation_table=plan,
        num_splits=2,
        columns=["tokens"],
        pack_sequences=4,
        eos_id=99,
        pad_id=0,
        blocks_per_epoch=4,
    )
    blocks = list(packed)
    assert len(blocks) == 4
    assert all(b["input_ids"].shape == (4,) for b in blocks)


def test_split_strategy_serialization_keeps_persisted_snapshot(tmp_path):
    """Persisted plans returned by split_strategy stay pinned across overwrite."""
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(16))}))
    ds = StreamingDataset(
        table,
        num_splits=2,
        split_strategy=lambda b: (
            b.filter("id < 8").split_sequential(fixed=2).persist(db, "plan")
        ),
    )
    checkpoint = ds.state_dict()
    saved = ds.__getstate__()
    assert "_perm_table" not in saved
    assert saved["_perm_table_state"]["state"]["checkout_version"] == ds._plan_version

    # Overwrite the persisted plan before reopening the serialized dataset.
    (
        permutation_builder(table)
        .filter("id >= 8")
        .split_sequential(fixed=2)
        .persist(db, "plan", mode="overwrite")
        .execute()
    )

    worker = StreamingDataset.__new__(StreamingDataset)
    worker.__setstate__(saved)
    worker.load_state_dict(checkpoint)
    assert sorted(row["id"] for row in worker) == list(range(8))

    # A plan without a captured snapshot version falls back to inline Arrow.
    unpinned_ds = StreamingDataset(
        table,
        num_splits=2,
        split_strategy=lambda b: (
            b.filter("id < 8").split_sequential(fixed=2).persist(db, "plan_unpinned")
        ),
    )
    unpinned_ds._plan_version = None
    unpinned_state = unpinned_ds.__getstate__()
    assert "_perm_table_state" not in unpinned_state
    assert "_perm_table" in unpinned_state


# ---------------------------------------------------------------------------
# Checkpoint provenance and versioning tests (issue #4018)
# ---------------------------------------------------------------------------


def test_checkpoint_provenance_schema_fields_and_exact_resume(tmp_path):
    """v2 checkpoints record complete provenance and resume the exact sequence."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        pa.table({"id": list(range(24)), "val": [i * 10 for i in range(24)]}),
    )

    ds = StreamingDataset(
        table,
        num_splits=4,
        shuffle=True,
        shuffle_seed=17,
        epoch=2,
        shuffle_clump_size=2,
        filter="id >= 4",
        columns=["id", "val"],
        policy_fingerprint="mel-v2:accum=4",
    )
    it = iter(ds)
    seen = [next(it)["id"] for _ in range(8)]
    checkpoint = ds.state_dict()
    expected_remaining = [row["id"] for row in it]
    it.close()

    assert checkpoint["checkpoint_version"] == streaming.CHECKPOINT_VERSION
    assert checkpoint["table_id"] == table.id
    assert isinstance(checkpoint["table_uri_fingerprint"], str)
    assert len(checkpoint["table_uri_fingerprint"]) == 64
    assert isinstance(checkpoint["table_generation"], str)
    assert checkpoint["table_generation"].startswith("tx:1:")
    assert checkpoint["table_version"] == table.version
    assert checkpoint["table_branch"] is None
    assert checkpoint["filter"] == "id >= 4"
    assert checkpoint["columns"] == ["id", "val"]
    assert isinstance(checkpoint["output_schema_fingerprint"], str)
    assert len(checkpoint["output_schema_fingerprint"]) == 64
    assert checkpoint["shuffle"] is True
    assert checkpoint["shuffle_seed"] == 17
    assert checkpoint["epoch"] == 2
    assert checkpoint["shuffle_clump_size"] == 2
    assert checkpoint["num_splits"] == 4
    assert checkpoint["plan_mode"] == "default"
    assert checkpoint["on_transform_error"] == "raise"
    assert checkpoint["policy_fingerprint"] == "mel-v2:accum=4"

    resumed = StreamingDataset(
        table,
        num_splits=4,
        shuffle=True,
        shuffle_seed=17,
        epoch=2,
        shuffle_clump_size=2,
        filter="id >= 4",
        columns=["id", "val"],
        policy_fingerprint="mel-v2:accum=4",
    )
    resumed.load_state_dict(checkpoint)
    actual_remaining = [row["id"] for row in resumed]
    assert actual_remaining == expected_remaining
    assert sorted(seen + actual_remaining) == list(range(4, 24))


def test_checkpoint_provenance_rejects_table_identity_version_and_branch_mismatches(
    tmp_path,
):
    """load_state_dict rejects checkpoints from another table, version, or branch."""
    db = lancedb.connect(tmp_path)
    data = pa.table({"id": list(range(16))})
    table_a = db.create_table("table_a", data)
    table_b = db.create_table("table_b", data)

    ds_a = StreamingDataset(table_a, num_splits=2, shuffle_seed=5)
    it = iter(ds_a)
    for _ in range(2):
        next(it)
    checkpoint_v1 = ds_a.state_dict()
    it.close()

    # Different table identity with identical schema and rows.
    ds_b = StreamingDataset(table_b, num_splits=2, shuffle_seed=5)
    with pytest.raises(ValueError, match="table_id mismatch"):
        ds_b.load_state_dict(checkpoint_v1)

    # Mutating the table via add() bumps version -> rejected.
    table_a.add(pa.table({"id": list(range(16, 20))}))
    ds_v2 = StreamingDataset(table_a, num_splits=2, shuffle_seed=5)
    with pytest.raises(ValueError, match="table_version mismatch"):
        ds_v2.load_state_dict(checkpoint_v1)

    # Save at v2, then check out older v1 -> rejected.
    checkpoint_v2 = ds_v2.state_dict()
    table_a_v1 = db.open_table("table_a")
    table_a_v1.checkout(1)
    ds_back_v1 = StreamingDataset(table_a_v1, num_splits=2, shuffle_seed=5)
    with pytest.raises(ValueError, match="table_version mismatch"):
        ds_back_v1.load_state_dict(checkpoint_v2)

    # Mutating the table via delete() bumps version -> rejected.
    table_a.delete("id >= 18")
    ds_v3 = StreamingDataset(table_a, num_splits=2, shuffle_seed=5)
    with pytest.raises(ValueError, match="table_version mismatch"):
        ds_v3.load_state_dict(checkpoint_v2)

    # Different branch -> rejected.
    table_a.branches.create("exp", from_version=table_a.version)
    table_a_branch = db.open_table("table_a", branch="exp")
    ds_branch = StreamingDataset(table_a_branch, num_splits=2, shuffle_seed=5)
    with pytest.raises(ValueError, match="table_branch mismatch"):
        ds_branch.load_state_dict(ds_v3.state_dict())


def test_checkpoint_provenance_rejects_filter_columns_and_schema_mismatches(tmp_path):
    """load_state_dict rejects filter, projection, SQL, and schema changes."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        pa.table({"id": list(range(16)), "val": [i * 2 for i in range(16)]}),
    )

    ds_base = StreamingDataset(
        table, num_splits=2, shuffle_seed=3, filter="id >= 2", columns=["id", "val"]
    )
    cp_base = ds_base.state_dict()

    # Filter mismatch (None vs predicate, and different predicate).
    ds_no_filter = StreamingDataset(
        table, num_splits=2, shuffle_seed=3, columns=["id", "val"]
    )
    with pytest.raises(ValueError, match="filter mismatch"):
        ds_no_filter.load_state_dict(cp_base)

    ds_other_filter = StreamingDataset(
        table, num_splits=2, shuffle_seed=3, filter="id >= 4", columns=["id", "val"]
    )
    with pytest.raises(ValueError, match="filter mismatch"):
        ds_other_filter.load_state_dict(cp_base)

    # Column subset and column order mismatch.
    ds_subset = StreamingDataset(
        table, num_splits=2, shuffle_seed=3, filter="id >= 2", columns=["id"]
    )
    with pytest.raises(ValueError, match="columns mismatch"):
        ds_subset.load_state_dict(cp_base)

    ds_reordered = StreamingDataset(
        table, num_splits=2, shuffle_seed=3, filter="id >= 2", columns=["val", "id"]
    )
    with pytest.raises(ValueError, match="columns mismatch"):
        ds_reordered.load_state_dict(cp_base)

    # SQL projection expression mismatch.
    ds_sql_a = StreamingDataset(
        table, num_splits=2, shuffle_seed=3, columns={"id": "id", "x": "val + 1"}
    )
    ds_sql_b = StreamingDataset(
        table, num_splits=2, shuffle_seed=3, columns={"id": "id", "x": "val + 2"}
    )
    with pytest.raises(ValueError, match="columns mismatch"):
        ds_sql_b.load_state_dict(ds_sql_a.state_dict())

    # Same table identity/version/columns, but mismatched output schema fingerprint ->
    # output_schema_fingerprint mismatch.
    tampered_schema_cp = dict(cp_base, output_schema_fingerprint="0" * 64)
    with pytest.raises(ValueError, match="output_schema_fingerprint mismatch"):
        ds_base.load_state_dict(tampered_schema_cp)


def test_checkpoint_provenance_rejects_epoch_shuffle_clump_and_error_policy_mismatches(
    tmp_path,
):
    """load_state_dict rejects epoch, shuffle, clump size, and error-policy changes."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(24))}))

    ds = StreamingDataset(
        table,
        num_splits=2,
        shuffle=True,
        shuffle_seed=11,
        epoch=0,
        shuffle_clump_size=4,
        on_transform_error="raise",
    )
    checkpoint = ds.state_dict()

    # Epoch mismatch in row mode.
    ds_epoch = StreamingDataset(
        table,
        num_splits=2,
        shuffle=True,
        shuffle_seed=11,
        epoch=1,
        shuffle_clump_size=4,
    )
    with pytest.raises(ValueError, match="epoch mismatch"):
        ds_epoch.load_state_dict(checkpoint)

    # Shuffle mode mismatch in 1-phase row mode.
    ds_noshuffle = StreamingDataset(
        table,
        num_splits=2,
        shuffle=False,
        shuffle_seed=11,
        epoch=0,
        shuffle_clump_size=4,
    )
    with pytest.raises(ValueError, match="shuffle mismatch"):
        ds_noshuffle.load_state_dict(checkpoint)

    # Clump size mismatch.
    ds_clump = StreamingDataset(
        table,
        num_splits=2,
        shuffle=True,
        shuffle_seed=11,
        epoch=0,
        shuffle_clump_size=8,
    )
    with pytest.raises(ValueError, match="shuffle_clump_size mismatch"):
        ds_clump.load_state_dict(checkpoint)

    # on_transform_error mismatch.
    ds_skip = StreamingDataset(
        table,
        num_splits=2,
        shuffle=True,
        shuffle_seed=11,
        epoch=0,
        shuffle_clump_size=4,
        on_transform_error="skip",
    )
    with pytest.raises(ValueError, match="on_transform_error mismatch"):
        ds_skip.load_state_dict(checkpoint)


def test_checkpoint_provenance_policy_fingerprint_and_plan_mode_mismatches(tmp_path):
    """policy_fingerprint and plan_mode are validated on construction and resume."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(16))}))

    with pytest.raises(TypeError, match="policy_fingerprint must be a str"):
        StreamingDataset(table, num_splits=2, policy_fingerprint=123)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="policy_fingerprint must be a non-empty"):
        StreamingDataset(table, num_splits=2, policy_fingerprint="")

    ds_a = StreamingDataset(
        table,
        num_splits=2,
        shuffle_seed=9,
        policy_fingerprint="transform=v1:accum=4:workers=2:world=2",
    )
    cp_a = ds_a.state_dict()

    # Mismatched policy_fingerprint (e.g., changed worker/topology/accumulation policy).
    ds_b = StreamingDataset(
        table,
        num_splits=2,
        shuffle_seed=9,
        policy_fingerprint="transform=v1:accum=8:workers=4:world=4",
    )
    with pytest.raises(ValueError, match="policy_fingerprint mismatch"):
        ds_b.load_state_dict(cp_a)

    ds_none = StreamingDataset(table, num_splits=2, shuffle_seed=9)
    with pytest.raises(ValueError, match="policy_fingerprint mismatch"):
        ds_none.load_state_dict(cp_a)

    # plan_mode mismatch between default and split_strategy.
    ds_strategy = StreamingDataset(
        table,
        num_splits=2,
        shuffle_seed=9,
        split_strategy=lambda b: b.split_sequential(fixed=2),
    )
    cp_strategy = ds_strategy.state_dict()
    assert cp_strategy["plan_mode"] == "split_strategy"
    with pytest.raises(ValueError, match="permutation mismatch"):
        ds_none.load_state_dict(cp_strategy)

    tampered = dict(ds_none.state_dict(), plan_mode="split_strategy")
    with pytest.raises(ValueError, match="plan_mode mismatch"):
        ds_none.load_state_dict(tampered)


def test_checkpoint_provenance_worker_commit_and_topology_mismatches(tmp_path):
    """_commit_worker_state enforces provenance and rejects mismatched snapshots."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(16))}))

    ds = StreamingDataset(
        table,
        num_splits=4,
        shuffle_seed=7,
        filter="id >= 0",
        policy_fingerprint="workers=2:world=2",
    )
    before = ds.state_dict()
    valid_worker_state = dict(before)
    valid_worker_state["samples_consumed_per_split"] = [1, 1, 0, 0]
    valid_worker_state["positions_consumed_per_split"] = [1, 1, 0, 0]

    for field, bad_value in (
        ("table_version", before["table_version"] + 1),
        ("filter", "id >= 4"),
        ("policy_fingerprint", "workers=4:world=2"),
        ("num_splits", 2),
    ):
        bad_state = dict(valid_worker_state, **{field: bad_value})
        with pytest.raises(ValueError, match=f"{field} mismatch"):
            ds._commit_worker_state(bad_state, require_uniform=True)
        # Failed worker commit must not mutate parent state.
        assert ds.state_dict() == before


def test_checkpoint_version_validation_and_legacy_v1_backward_compatibility(tmp_path):
    """Legacy v1 checkpoints resume; unknown versions and incomplete v2 dicts fail."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(16))}))

    ds = StreamingDataset(table, num_splits=2, shuffle=False, shuffle_seed=0, epoch=0)
    it = iter(ds)
    seen = [next(it)["id"] for _ in range(4)]
    v2_cp = ds.state_dict()
    expected_remaining = [row["id"] for row in it]
    it.close()

    # Legacy v1 checkpoint (no checkpoint_version, no v2 provenance keys).
    legacy_v1 = {
        "shuffle_seed": 0,
        "num_splits": 2,
        "epoch": 0,
        "samples_consumed_per_split": list(v2_cp["samples_consumed_per_split"]),
        "positions_consumed_per_split": list(v2_cp["positions_consumed_per_split"]),
    }
    resumed_v1 = StreamingDataset(
        table, num_splits=2, shuffle=False, shuffle_seed=0, epoch=0
    )
    resumed_v1.load_state_dict(legacy_v1)
    assert [row["id"] for row in resumed_v1] == expected_remaining
    assert len(seen) == 4

    # Explicit checkpoint_version=1 is also accepted.
    explicit_v1 = dict(legacy_v1, checkpoint_version=1)
    resumed_explicit_v1 = StreamingDataset(
        table, num_splits=2, shuffle=False, shuffle_seed=0, epoch=0
    )
    resumed_explicit_v1.load_state_dict(explicit_v1)
    assert [row["id"] for row in resumed_explicit_v1] == expected_remaining

    # Legacy v1 checkpoint with mismatched epoch still fails.
    ds_epoch1 = StreamingDataset(
        table, num_splits=2, shuffle=False, shuffle_seed=0, epoch=1
    )
    with pytest.raises(ValueError, match="epoch mismatch"):
        ds_epoch1.load_state_dict(legacy_v1)

    # Unsupported checkpoint versions fail clearly.
    for bad_ver in (0, 99, "2", True):
        with pytest.raises(ValueError, match="Unsupported checkpoint_version"):
            resumed_v1.load_state_dict(dict(v2_cp, checkpoint_version=bad_ver))

    # v2 checkpoint missing a required provenance field fails clearly.
    corrupt_v2 = dict(v2_cp)
    del corrupt_v2["output_schema_fingerprint"]
    with pytest.raises(ValueError, match="missing required provenance field"):
        resumed_v1.load_state_dict(corrupt_v2)


def test_load_state_dict_is_atomic_on_validation_failure(tmp_path):
    """A rejected load_state_dict leaves the dataset's existing cursor intact."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        pa.table(
            {
                "id": list(range(16)),
                "tokens": [[i, i + 1, i + 2] for i in range(16)],
            }
        ),
    )

    ds = StreamingDataset(table, num_splits=2, shuffle=False, shuffle_seed=0)
    it = iter(ds)
    for _ in range(4):
        next(it)
    it.close()
    ds._consumer_checkpoint_requires_uniform = True
    snapshot_before = ds.state_dict()

    bad_cp = dict(snapshot_before, filter="id > 0")
    with pytest.raises(ValueError, match="filter mismatch"):
        ds.load_state_dict(bad_cp)
    assert ds.state_dict() == snapshot_before
    assert ds._consumer_checkpoint_requires_uniform is True

    bad_len_cp = dict(snapshot_before, samples_consumed_per_split=[1])
    with pytest.raises(ValueError, match="one entry per split"):
        ds.load_state_dict(bad_len_cp)
    assert ds.state_dict() == snapshot_before
    assert ds._consumer_checkpoint_requires_uniform is True

    # Packed mode atomicity on mismatch.
    packed = StreamingDataset(
        table,
        num_splits=2,
        shuffle=False,
        columns=["tokens"],
        pack_sequences=4,
        eos_id=99,
        pad_id=0,
        blocks_per_epoch=4,
    )
    pit = iter(packed)
    for _ in range(2):
        next(pit)
    pit.close()
    packed._consumer_checkpoint_requires_uniform = True
    packed_before = packed.state_dict()
    with pytest.raises(ValueError, match="pad_id mismatch"):
        packed.load_state_dict(dict(packed_before, pad_id=7))
    assert packed.state_dict() == packed_before
    assert packed._consumer_checkpoint_requires_uniform is True


def test_merge_state_dicts_enforces_provenance_order_independently(tmp_path):
    """merge_state_dicts rejects mismatched provenance regardless of input order."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(24))}))

    r0 = StreamingDataset(
        table,
        num_splits=4,
        shuffle=True,
        shuffle_seed=13,
        rank=0,
        world_size=2,
        policy_fingerprint="policy-v1",
    )
    r1 = StreamingDataset(
        table,
        num_splits=4,
        shuffle=True,
        shuffle_seed=13,
        rank=1,
        world_size=2,
        policy_fingerprint="policy-v1",
    )
    it0, it1 = iter(r0), iter(r1)
    for _ in range(2):
        next(it0)
        next(it1)
    s0, s1 = r0.state_dict(), r1.state_dict()
    it0.close()
    it1.close()

    # Valid merge preserves provenance and resumes cleanly on a new topology.
    merged = StreamingDataset.merge_state_dicts([s0, s1])
    assert merged["checkpoint_version"] == streaming.CHECKPOINT_VERSION
    assert merged["table_id"] == table.id
    assert merged["table_version"] == table.version
    assert merged["policy_fingerprint"] == "policy-v1"

    resumed_single = StreamingDataset(
        table,
        num_splits=4,
        shuffle=True,
        shuffle_seed=13,
        rank=0,
        world_size=1,
        policy_fingerprint="policy-v1",
    )
    resumed_single.load_state_dict(merged)
    assert len(list(resumed_single)) == 20

    # Mismatched provenance fields are rejected regardless of input order.
    for key, bad_val in (
        ("table_id", "other_table"),
        ("table_uri_fingerprint", "0" * 64),
        ("table_generation", "tx:1:00000000-0000-0000-0000-000000000000"),
        ("table_version", s0["table_version"] + 1),
        ("table_branch", "other_branch"),
        ("filter", "id >= 2"),
        ("columns", ["id"]),
        ("output_schema_fingerprint", "0" * 64),
        ("shuffle", False),
        ("shuffle_clump_size", 4),
        ("plan_mode", "split_strategy"),
        ("on_transform_error", "skip"),
        ("policy_fingerprint", "policy-v2"),
    ):
        other = dict(s1, **{key: bad_val})
        with pytest.raises(ValueError, match=f"{key} mismatch across"):
            StreamingDataset.merge_state_dicts([s0, other])
        with pytest.raises(ValueError, match=f"{key} mismatch across"):
            StreamingDataset.merge_state_dicts([other, s0])

    # Mixing v1 and v2 checkpoints is rejected regardless of order.
    legacy_v1 = {
        "shuffle_seed": 13,
        "num_splits": 4,
        "epoch": 0,
        "samples_consumed_per_split": [1, 1, 1, 1],
        "positions_consumed_per_split": [1, 1, 1, 1],
    }
    with pytest.raises(ValueError, match="checkpoint_version mismatch"):
        StreamingDataset.merge_state_dicts([s0, legacy_v1])
    with pytest.raises(ValueError, match="checkpoint_version mismatch"):
        StreamingDataset.merge_state_dicts([legacy_v1, s0])


def test_checkpoint_provenance_rejects_same_name_in_another_database(tmp_path):
    """Tables with the same name and schema in different databases are rejected."""
    table_a = lancedb.connect(tmp_path / "a").create_table(
        "items", pa.table({"id": list(range(8))})
    )
    table_b = lancedb.connect(tmp_path / "b").create_table(
        "items", pa.table({"id": list(range(100, 108))})
    )

    source = StreamingDataset(table_a, num_splits=1, shuffle=False)
    it = iter(source)
    assert [next(it)["id"] for _ in range(2)] == [0, 1]
    saved = source.state_dict()
    it.close()

    target = StreamingDataset(table_b, num_splits=1, shuffle=False)
    with pytest.raises(ValueError, match="table_uri_fingerprint mismatch"):
        target.load_state_dict(saved)

    # Separate in-memory databases with the same table name are also distinct.
    mem_a = lancedb.connect("memory://").create_table(
        "items", pa.table({"id": list(range(8))})
    )
    mem_b = lancedb.connect("memory://").create_table(
        "items", pa.table({"id": list(range(100, 108))})
    )
    mem_source = StreamingDataset(mem_a, num_splits=1, shuffle=False)
    mem_target = StreamingDataset(mem_b, num_splits=1, shuffle=False)
    with pytest.raises(ValueError, match="table_uri_fingerprint mismatch"):
        mem_target.load_state_dict(mem_source.state_dict())


def test_checkpoint_provenance_rejects_dropped_and_recreated_table(tmp_path):
    """Dropping and recreating a table with the same name/schema/version is rejected."""
    db = lancedb.connect(tmp_path)
    table_orig = db.create_table("items", pa.table({"id": list(range(8))}))
    source = StreamingDataset(table_orig, num_splits=1, shuffle=False)
    it = iter(source)
    assert [next(it)["id"] for _ in range(2)] == [0, 1]
    saved = source.state_dict()
    it.close()

    db.drop_table("items")
    table_recreated = db.create_table("items", pa.table({"id": list(range(100, 108))}))
    assert table_recreated.version == 1

    target = StreamingDataset(table_recreated, num_splits=1, shuffle=False)
    with pytest.raises(ValueError, match="table_generation mismatch"):
        target.load_state_dict(saved)


def test_checkpoint_provenance_uses_built_plan_snapshot_under_concurrent_write(
    tmp_path,
):
    """Provenance version/schema comes from the plan's pinned snapshot."""
    from lancedb.permutation import PermutationBuilder

    table = lancedb.connect(tmp_path).create_table(
        "items", pa.table({"id": list(range(8))})
    )
    execute = PermutationBuilder.execute

    def execute_then_update(builder):
        plan = execute(builder)
        table.update(values_sql={"id": "id + 100"})
        return plan

    with patch.object(PermutationBuilder, "execute", execute_then_update):
        source = StreamingDataset(table, num_splits=1, shuffle=False)

    it = iter(source)
    assert [next(it)["id"] for _ in range(2)] == [0, 1]
    saved = source.state_dict()
    it.close()

    assert saved["table_version"] == 1
    assert table.version == 2

    target = StreamingDataset(table, num_splits=1, shuffle=False)
    with pytest.raises(ValueError, match="table_version mismatch"):
        target.load_state_dict(saved)


def test_checkpoint_provenance_rejects_recreation_without_pylance(tmp_path):
    """Drop-and-recreate is still rejected when optional pylance is unavailable."""
    import builtins

    original_import = builtins.__import__

    def no_pylance(name, *args, **kwargs):
        if name == "lance" or name.startswith("lance."):
            raise ImportError("simulated missing optional pylance")
        return original_import(name, *args, **kwargs)

    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(8))}))
    with patch("builtins.__import__", side_effect=no_pylance):
        source = StreamingDataset(table, num_splits=1, shuffle=False)
        it = iter(source)
        assert [next(it)["id"] for _ in range(2)] == [0, 1]
        checkpoint = source.state_dict()
        it.close()
        assert checkpoint["table_generation"] is not None
        assert checkpoint["table_generation"].startswith("tx:1:")

        db.drop_table("items")
        replacement = db.create_table("items", pa.table({"id": list(range(100, 108))}))
        target = StreamingDataset(replacement, num_splits=1, shuffle=False)
        with pytest.raises(ValueError, match="table_generation mismatch"):
            target.load_state_dict(checkpoint)

        # Unavailable generation is rejected unless caller supplies policy_fingerprint.
        no_gen = dict(checkpoint, table_generation=None)
        with pytest.raises(ValueError, match="table_generation is unavailable"):
            source.load_state_dict(no_gen)


@pytest.mark.parametrize("filter", [None, "id % 2 = 0"])
def test_block_reads_fall_back_without_pylance(tmp_path, filter):
    """Block reads on an Embedded table use the query path when pylance is missing."""
    import builtins

    original_import = builtins.__import__

    def no_pylance(name, *args, **kwargs):
        if name == "lance" or name.startswith("lance."):
            raise ImportError("simulated missing optional pylance")
        return original_import(name, *args, **kwargs)

    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(10))}))
    expected = [i for i in range(10) if filter is None or i % 2 == 0]
    with patch("builtins.__import__", side_effect=no_pylance):
        ds = StreamingDataset(
            table, num_splits=1, shuffle=False, block_size=3, filter=filter
        )
        assert [row["id"] for row in ds] == expected
        assert getattr(ds, "_pinned_lance_ds_cache", None) is None


def _table_with_fragments_and_deletions(db):
    """Three fragments with deletes in two, so _rowoffset != physical row."""

    def rows(ids):
        return pa.table({"id": ids, "x": [f"r{i}" for i in ids]})

    table = db.create_table("items", rows(list(range(0, 10))))
    table.add(rows(list(range(10, 20))))
    table.add(rows(list(range(20, 30))))
    table.delete("id IN (3, 4, 12, 25)")
    return table


@pytest.mark.parametrize("storage", ["disk", "memory"])
@pytest.mark.parametrize(
    "columns",
    [None, ["x", "id"], {"label": "x", "double": "id * 2"}],
    ids=["all", "list", "sql"],
)
def test_unfiltered_block_reads_use_ordered_scan(
    tmp_path, monkeypatch, storage, columns
):
    """Unfiltered blocks of an Embedded table come from an ordered offset/limit
    scan, with the same rows, order and schema as reading explicit offsets."""
    db = lancedb.connect(tmp_path if storage == "disk" else "memory://")
    table = _table_with_fragments_and_deletions(db)
    live_ids = [i for i in range(30) if i not in (3, 4, 12, 25)]
    block_size = 4
    ds = StreamingDataset(
        table, num_splits=1, shuffle=False, block_size=block_size, columns=columns
    )
    pinned = ds._open_pinned_table()
    blocks = [
        streaming._BlockSlice(
            block_id=b, start=0, stop=min(block_size, ds._num_rows - b * block_size)
        )
        for b in range(ds._num_blocks)
    ]
    projection = ds._all_columns if columns is None else columns
    # Reference: the take_offsets path Enterprise tables use.
    expected = [
        pinned.take_offsets(
            list(range(b.block_id * block_size, b.block_id * block_size + b.stop)),
            preserve_order=True,
        )
        .select(projection)
        .to_arrow()
        for b in blocks
    ]
    if storage == "disk":
        # The pylance range scan this path replaces returns the same rows.
        lance_ds = pinned.to_lance()
        for b, want in zip(blocks, expected):
            old = lance_ds.scanner(
                offset=b.block_id * block_size, limit=b.stop, columns=columns
            ).to_table()
            assert old.to_pylist() == want.to_pylist()

    def must_not_run(*_args, **_kwargs):
        raise AssertionError("unfiltered Embedded blocks must use the ordered scan")

    # A blob-free table skips the sync query builder too.
    assert ds._native_block_read
    monkeypatch.setattr(StreamingDataset, "_pinned_lance_dataset", must_not_run)
    monkeypatch.setattr(lancedb.table.LanceTable, "take_offsets", must_not_run)
    monkeypatch.setattr(lancedb.table.LanceTable, "search", must_not_run)

    got = [ds._read_block(pinned, b, ds._columns) for b in blocks]
    for g, want in zip(got, expected):
        assert g.schema.names == want.schema.names
        assert g.to_pylist() == want.to_pylist()
    if columns is None:
        assert pa.concat_tables(got)["id"].to_pylist() == live_ids

    samples = list(ds)
    assert len(samples) == len(live_ids)
    if columns is None:
        assert [s["id"] for s in samples] == live_ids


def test_unfiltered_block_reads_of_blob_table_use_query_builder(tmp_path, monkeypatch):
    """A table with blob columns keeps the sync query builder, which prepares
    blob output, instead of the prepared native scan."""
    db = lancedb.connect(tmp_path)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    table = db.create_table("blobs", schema=schema)
    table.add([{"id": i, "image": bytes([i])} for i in range(10)])
    ds = StreamingDataset(
        table, num_splits=1, shuffle=False, block_size=4, columns=["id"]
    )
    assert not ds._native_block_read

    def must_not_run(*_args, **_kwargs):
        raise AssertionError("a blob table must not use the prepared native scan")

    monkeypatch.setattr(StreamingDataset, "_read_block_native", must_not_run)
    assert [row["id"] for row in ds] == list(range(10))


def test_unfiltered_block_reads_beyond_u32_offset_read_ranges(tmp_path, monkeypatch):
    """Blocks starting past the query builder's u32 offset bound are range reads;
    earlier blocks still use the ordered scan."""
    table = lancedb.connect(tmp_path).create_table(
        "items", pa.table({"id": list(range(10))})
    )
    ds = StreamingDataset(table, num_splits=1, shuffle=False, block_size=4)
    monkeypatch.setattr(streaming, "_U32_MAX", 3)
    calls = []
    original = StreamingDataset._read_block_range

    def spy(self, pinned_table, columns, offset, length):
        calls.append((offset, length))
        return original(self, pinned_table, columns, offset, length)

    monkeypatch.setattr(StreamingDataset, "_read_block_range", spy)
    assert [row["id"] for row in ds] == list(range(10))
    assert sorted(calls) == [(4, 4), (8, 2)]


def test_checkpoint_provenance_enterprise_databases_reject_each_other():
    """Enterprise tables in distinct databases with matching timestamps are rejected."""
    import contextlib
    import http.server
    from utils import _make_handler, start_server_thread

    class _VersionServer(MockPermutationServer):
        def __call__(self, request):
            if request.path == f"/v1/table/{self.name}/version/list/":
                self._read_body(request)
                return self._json(
                    request,
                    {"versions": [{"version": 1, "timestamp_millis": 1770000000000}]},
                )
            return super().__call__(request)

    @contextlib.contextmanager
    def _enterprise_table(server, database):
        with http.server.ThreadingHTTPServer(
            ("127.0.0.1", 0), _make_handler(server)
        ) as srv:
            thread = start_server_thread(srv)
            try:
                conn = lancedb.connect(
                    f"db://{database}",
                    api_key="fake",
                    host_override=f"http://127.0.0.1:{srv.server_address[1]}",
                    client_config={"timeout_config": {"connect_timeout": 5}},
                )
                yield conn.open_table(server.name)
            finally:
                srv.shutdown()
                thread.join()

    server_a = _VersionServer(name="items", num_rows=8)
    server_b = _VersionServer(name="items", num_rows=8)
    server_b.version_rows[1] = list(range(100, 108))
    with (
        _enterprise_table(server_a, "alpha") as table_a,
        _enterprise_table(server_b, "beta") as table_b,
    ):
        source = StreamingDataset(table_a, num_splits=1, shuffle=False)
        it = iter(source)
        assert [next(it)["id"] for _ in range(2)] == [0, 1]
        checkpoint = source.state_dict()
        it.close()

        target = StreamingDataset(table_b, num_splits=1, shuffle=False)
        with pytest.raises(ValueError, match="table_uri_fingerprint mismatch"):
            target.load_state_dict(checkpoint)


def test_checkpoint_provenance_survives_old_version_cleanup(tmp_path):
    """Pruning older manifests preserves the current snapshot's generation identity."""
    from datetime import timedelta

    table = lancedb.connect(tmp_path).create_table(
        "items", pa.table({"id": list(range(4))})
    )
    table.add(pa.table({"id": list(range(4, 8))}))

    source = StreamingDataset(table, num_splits=1, shuffle=False)
    it = iter(source)
    assert [next(it)["id"] for _ in range(2)] == [0, 1]
    checkpoint = source.state_dict()
    it.close()

    table.cleanup_old_versions(timedelta(seconds=0), delete_unverified=True)
    target = StreamingDataset(table, num_splits=1, shuffle=False)
    assert checkpoint["table_version"] == target.state_dict()["table_version"] == 2
    assert checkpoint["table_generation"] == target.state_dict()["table_generation"]
    target.load_state_dict(checkpoint)
    assert [row["id"] for row in target] == list(range(2, 8))


@contextlib.contextmanager
def _without_pylance():
    """Make ``import lance`` fail, as when the optional pylance is not installed."""
    import builtins

    original_import = builtins.__import__

    def no_pylance(name, *args, **kwargs):
        if name == "lance" or name.startswith("lance."):
            raise ImportError("simulated missing optional pylance")
        return original_import(name, *args, **kwargs)

    with patch("builtins.__import__", side_effect=no_pylance):
        yield


def _two_fragment_table(db):
    table = db.create_table("items", pa.table({"id": list(range(8))}))
    table.add(pa.table({"id": list(range(8, 16))}))
    return table


def _checkpoint_after(dataset, rows: int) -> dict:
    it = iter(dataset)
    for _ in range(rows):
        next(it)
    checkpoint = dataset.state_dict()
    it.close()
    return checkpoint


def test_checkpoint_generation_is_the_version_transaction_uuid(tmp_path):
    """The generation names the transaction that produced the pinned version."""
    table = _two_fragment_table(lancedb.connect(tmp_path))
    with _without_pylance():
        generation = StreamingDataset(table, num_splits=1).state_dict()[
            "table_generation"
        ]
    uuid = table.version_transaction(2)["transaction"]["uuid"]
    assert generation == f"tx:2:{uuid}"


def test_checkpoint_generation_matches_pylance_transaction_uuid(tmp_path):
    """Checkpoints saved when generations came from pylance still validate."""
    lance = pytest.importorskip("lance")
    table = _two_fragment_table(lancedb.connect(tmp_path))
    pylance_uuid = lance.dataset(table._dataset_uri).read_transaction(2).uuid
    assert table.version_transaction(2)["transaction"]["uuid"] == pylance_uuid


def test_checkpoint_generation_is_stable_across_reopen(tmp_path):
    """A checkpoint resumes on a table reopened through a new connection."""
    table = _two_fragment_table(lancedb.connect(tmp_path))
    options = dict(num_splits=1, shuffle=False)
    with _without_pylance():
        checkpoint = _checkpoint_after(StreamingDataset(table, **options), 3)
        reopened = lancedb.connect(tmp_path).open_table("items")
        target = StreamingDataset(reopened, **options)
        assert (
            target.state_dict()["table_generation"] == (checkpoint["table_generation"])
        )
        target.load_state_dict(checkpoint)
        assert [row["id"] for row in target] == list(range(3, 16))


def test_checkpoint_resumes_after_compaction_without_pylance(tmp_path):
    """Compaction between save and resume is maintenance, not a data change."""
    table = _two_fragment_table(lancedb.connect(tmp_path))
    options = dict(num_splits=4, shuffle_seed=SHUFFLE_SEED)
    with _without_pylance():
        checkpoint = _checkpoint_after(StreamingDataset(table, **options), 4)

    saved_version = checkpoint["table_version"]
    table.optimize()
    assert table.version > saved_version
    operations = {
        table.version_transaction(version)["transaction"]["operation"]
        for version in range(saved_version + 1, table.version + 1)
    }
    assert "Rewrite" in operations

    with _without_pylance():
        resumed = StreamingDataset(table, **options)
        assert resumed.state_dict()["table_version"] == table.version
        resumed.load_state_dict(checkpoint)  # must not raise


def _compact_deletions(table) -> None:
    """Rewrite only the fragments that lost rows, and leave the others alone."""
    table.optimize(compaction_options={"target_rows_per_fragment": 6})


def _table_with_movable_rows(uri, *, stable_row_ids=False):
    """`_compact_deletions` moves ids 2 to 7 behind 8 to 15 in this table."""
    options = {"new_table_enable_stable_row_ids": str(stable_row_ids).lower()}
    db = lancedb.connect(uri, storage_options=options)

    def rows(ids):
        # Token lists of different lengths make an estimated block budget
        # depend on which rows are sampled.
        return pa.table({"id": ids, "tokens": [[i + 1] * (i % 7 + 1) for i in ids]})

    table = db.create_table("items", rows(list(range(8))))
    table.add(rows(list(range(8, 16))))
    table.delete("id < 2")
    return table


def _samples(dataset) -> list:
    return [row["id"] if "id" in row else row["input_ids"].tolist() for row in dataset]


_PACKED = dict(columns=["tokens"], pack_sequences=5, eos_id=0, pad_id=0)


@pytest.mark.parametrize(
    ("kind", "options"),
    [
        ("plain", dict()),
        ("plain", dict(shuffle=False)),
        ("plain", dict(shuffle_clump_size=2, epoch=1)),
        ("plain", dict(reshuffle_splits_per_epoch=False, epoch=2)),
        ("plain", dict(shuffle=False, filter="id != 5", columns=["id"])),
        ("plain", dict(shuffle=False, blocks_per_epoch=12, **_PACKED)),
        ("plain", dict(blocks_per_epoch="auto", **_PACKED)),
        ("stable_row_ids", dict()),
        ("branch", dict()),
    ],
    ids=[
        "shuffled",
        "sequential",
        "clumps",
        "fixed_splits",
        "filter",
        "packed",
        "packed_auto",
        "stable_row_ids",
        "branch",
    ],
)
def test_checkpoint_resumes_after_compaction_that_moves_rows(tmp_path, kind, options):
    """The rest of the epoch is read from the saved version, in its order."""
    table = _table_with_movable_rows(tmp_path, stable_row_ids=kind == "stable_row_ids")
    if kind == "branch":
        table = table.branches.create("training")
    options = dict(num_splits=2, **options)
    source = StreamingDataset(table, **options)
    expected = _samples(source)
    if "pack_sequences" not in options:
        assert len(set(expected)) == len(expected) >= 12
    checkpoint = _checkpoint_after(StreamingDataset(table, **options), 4)

    _compact_deletions(table)
    current = table.version
    assert table.to_arrow()["id"].to_pylist() == [*range(8, 16), *range(2, 8)]
    resumed = StreamingDataset(table, **options)
    newer = resumed.state_dict()
    resumed.load_state_dict(checkpoint)
    assert _samples(resumed) == expected[4:]
    assert table.version == current
    resumed.load_state_dict(checkpoint)
    assert resumed.state_dict() == checkpoint
    it = iter(resumed)
    assert [_samples([next(it)])[0] for _ in range(2)] == expected[4:6]
    second = resumed.state_dict()
    it.close()

    table.optimize()
    assert table.version > current
    resumed_again = StreamingDataset(table, **options)
    resumed_again.load_state_dict(second)
    assert _samples(resumed_again) == expected[6:]

    # The same object can still load a checkpoint of the version it was built on.
    resumed.load_state_dict(newer)
    assert resumed.state_dict() == newer


@pytest.mark.parametrize("start_method", ["spawn", "fork"])
def test_ranks_and_workers_resume_after_compaction_that_moves_rows(
    tmp_path, start_method
):
    if start_method == "fork" and sys.platform != "linux":
        pytest.skip("fork() is unavailable on Windows and unsafe on macOS")
    table = _table_with_movable_rows(tmp_path)

    def ranks():
        return [
            StreamingDataset(
                table, num_splits=4, shuffle_seed=1, rank=rank, world_size=2
            )
            for rank in range(2)
        ]

    seen, states = [], []
    for dataset in ranks():
        it = iter(dataset)
        seen += [next(it)["id"] for _ in range(2)]
        states.append(dataset.state_dict())
        it.close()
    merged = StreamingDataset.merge_state_dicts(states)
    _compact_deletions(table)

    states = []
    for dataset in ranks():
        dataset.load_state_dict(merged)
        loader = StreamingDataLoader(
            dataset,
            batch_size=1,
            num_workers=2,
            multiprocessing_context=start_method,
        )
        seen += [row_id for batch in loader for row_id in batch["id"].tolist()]
        states.append(dataset.state_dict())
    # 14 rows in 4 equal splits leave 2 rows out.
    assert len(seen) == len(set(seen)) == 12
    assert {state["table_version"] for state in states} == {merged["table_version"]}


@pytest.mark.parametrize(
    ("consumed", "merge", "new_world_size"),
    [
        ((2, 0), False, 2),
        ((6, 0), False, 2),
        ((0, 0), False, 2),
        ((6, 6), False, 2),
        ((2, 2), True, 2),
        ((2, 2), True, 1),
        ((4,), False, 2),
    ],
    ids=[
        "part_way_and_zero",
        "finished_and_zero",
        "start",
        "finished",
        "merged",
        "two_to_one",
        "one_to_two",
    ],
)
def test_ranks_agree_on_row_order_after_compaction(
    tmp_path, consumed, merge, new_world_size
):
    """A rank that loads its own state cannot see how far the others are."""
    table = _table_with_movable_rows(tmp_path)

    def ranks(world_size):
        return [
            StreamingDataset(
                table, num_splits=4, shuffle_seed=1, rank=rank, world_size=world_size
            )
            for rank in range(world_size)
        ]

    def read(dataset, count):
        it = iter(dataset)
        seen.extend(next(it)["id"] for _ in range(count))
        state = dataset.state_dict()
        it.close()
        return state

    seen = []
    states = [read(*args) for args in zip(ranks(len(consumed)), consumed)]
    if merge:
        states = [StreamingDataset.merge_state_dicts(states)]
    _compact_deletions(table)
    resumed = ranks(new_world_size)
    for rank, dataset in enumerate(resumed):
        dataset.load_state_dict(states[rank % len(states)])
    new_states = [dataset.state_dict() for dataset in resumed]
    seen += [row_id for dataset in resumed for row_id in _samples(dataset)]
    # 14 rows in 4 equal splits leave 2 rows out.
    assert len(seen) == len(set(seen)) == 12
    merged = StreamingDataset.merge_state_dicts(new_states)
    assert merged["table_version"] == states[0]["table_version"]


def test_failed_resume_after_compaction_changes_nothing(tmp_path):
    """A cleaned-up saved version cannot be read, and a bad state is refused."""
    pytest.importorskip("lance")  # for cleanup_old_versions
    from datetime import timedelta

    table = _table_with_movable_rows(tmp_path)
    options = dict(num_splits=2, shuffle_seed=SHUFFLE_SEED)
    checkpoint = _checkpoint_after(StreamingDataset(table, **options), 4)
    _compact_deletions(table)
    target = StreamingDataset(table, **options)
    before = target.state_dict()
    plan = target._perm_table.to_arrow()
    with pytest.raises(ValueError, match="one entry per split"):
        target.load_state_dict(dict(checkpoint, samples_consumed_per_split=[2]))
    table.cleanup_old_versions(timedelta(seconds=0), delete_unverified=True)
    with pytest.raises(ValueError, match="can no longer be opened"):
        target.load_state_dict(checkpoint)
    with pytest.raises(ValueError, match=r"current dataset has \d+$"):
        target.load_state_dict(dict(checkpoint, table_version=0))
    assert target.state_dict() == before
    assert target._perm_table.to_arrow() == plan
    assert target._constructed_plan is None


def test_resume_cannot_change_the_version_under_a_running_iterator(tmp_path):
    table = _table_with_movable_rows(tmp_path)
    options = dict(num_splits=2, shuffle=False)
    old = _checkpoint_after(StreamingDataset(table, **options), 4)
    _compact_deletions(table)
    dataset = StreamingDataset(table, **options)
    new = dataset.state_dict()

    # First from the current version to the saved one, then back.
    for target, other in [(new, old), (old, new)]:
        dataset.load_state_dict(target)
        expected = _samples(dataset)
        dataset.load_state_dict(target)
        it = iter(dataset)
        rows = [next(it)["id"] for _ in range(2)]
        before = dataset.state_dict()
        with (
            patch.object(StreamingDataset, "_build_plan") as build_plan,
            pytest.raises(RuntimeError, match="running iterator"),
        ):
            dataset.load_state_dict(other)
        build_plan.assert_not_called()
        assert dataset.state_dict() == before
        # The same version is still accepted, as before.
        dataset.load_state_dict(before)
        assert rows + _samples(it) == expected
        assert dataset.state_dict()["table_version"] == target["table_version"]


def test_resume_after_a_write_reports_only_the_version_mismatch(tmp_path):
    pytest.importorskip("lance")  # for cleanup_old_versions
    from datetime import timedelta

    table = _table_with_movable_rows(tmp_path)
    checkpoint = _checkpoint_after(StreamingDataset(table, num_splits=2), 4)
    table.add(table.to_arrow().slice(0, 1))
    table.cleanup_old_versions(timedelta(seconds=0), delete_unverified=True)
    with pytest.raises(ValueError, match=r"current dataset has \d+$"):
        StreamingDataset(table, num_splits=2).load_state_dict(checkpoint)


def test_version_mismatch_on_enterprise_lists_no_versions():
    server = MockPermutationServer(latest_version=2)
    with mock_remote_table(server) as table:
        dataset = StreamingDataset(table, num_splits=2)
        checkpoint = dict(dataset.state_dict(), table_version=1)
        with (
            patch.object(type(table), "list_versions") as list_versions,
            pytest.raises(ValueError, match="current dataset has 2$"),
        ):
            dataset.load_state_dict(checkpoint)
    list_versions.assert_not_called()


def test_resume_after_compaction_reads_the_saved_generation_once(tmp_path):
    table = _table_with_movable_rows(tmp_path)
    checkpoint = StreamingDataset(table, num_splits=2).state_dict()
    _compact_deletions(table)
    dataset = StreamingDataset(table, num_splits=2)
    with patch.object(
        streaming, "_generation_for_version", wraps=streaming._generation_for_version
    ) as generation:
        dataset.load_state_dict(checkpoint)
    versions = [call.args[1] for call in generation.mock_calls if call.args[0] is table]
    assert versions == [checkpoint["table_version"]]


@pytest.mark.parametrize(
    ("deleted", "moves_rows"), [("id < 2", True), ("id >= 14", False)]
)
def test_checkpoints_of_a_cleaned_up_version(tmp_path, deleted, moves_rows):
    """A v1 checkpoint without a generation needs the version only for its order."""
    pytest.importorskip("lance")  # for cleanup_old_versions
    from datetime import timedelta

    table = _two_fragment_table(lancedb.connect(tmp_path))
    table.delete(deleted)
    options = dict(num_splits=2, shuffle_seed=SHUFFLE_SEED)
    expected = _samples(StreamingDataset(table, **options))
    checkpoint = _checkpoint_after(StreamingDataset(table, **options), 4)
    _compact_deletions(table)
    # The version just before the rewrite, so that no other version is missing.
    checkpoint["table_version"] = table.version - 1
    table.cleanup_old_versions(timedelta(seconds=0), delete_unverified=True)
    dataset = StreamingDataset(table, **options)
    before = dataset.state_dict()
    plan = dataset._perm_table.to_arrow()

    with pytest.raises(ValueError, match="can no longer be opened"):
        dataset.load_state_dict(checkpoint)
    del checkpoint["checkpoint_version"], checkpoint["table_generation"]
    if moves_rows:
        with pytest.raises(ValueError, match="can no longer be opened"):
            dataset.load_state_dict(checkpoint)
        assert dataset.state_dict() == before
        assert dataset._perm_table.to_arrow() == plan
    else:
        dataset.load_state_dict(checkpoint)
        assert _samples(dataset) == expected[4:]


def test_checkpoint_resumes_after_compactions_that_keep_row_order(tmp_path):
    """Rewriting the last fragment, building an index and then merging all
    fragments keep every row in place, so the current version is read."""
    table = _two_fragment_table(lancedb.connect(tmp_path))
    table.delete("id >= 14")
    options = dict(num_splits=2, shuffle_seed=SHUFFLE_SEED)
    expected = _samples(StreamingDataset(table, **options))
    checkpoint = _checkpoint_after(StreamingDataset(table, **options), 4)

    _compact_deletions(table)
    table.create_scalar_index("id")
    table.optimize()
    operations = [
        table.version_transaction(version)["transaction"]["operation"]
        for version in range(checkpoint["table_version"] + 1, table.version + 1)
    ]
    assert operations.count("Rewrite") == 2
    assert "CreateIndex" in operations
    assert table.to_arrow()["id"].to_pylist() == list(range(14))

    resumed = StreamingDataset(table, **options)
    resumed.load_state_dict(checkpoint)
    assert resumed.state_dict()["table_version"] == table.version
    assert _samples(resumed) == expected[4:]


def test_checkpoint_rejects_compaction_on_memory_table():
    """Compaction on a memory:// table still counts as a data change."""
    table = _two_fragment_table(lancedb.connect("memory://"))
    options = dict(num_splits=1, shuffle=False)
    checkpoint = _checkpoint_after(StreamingDataset(table, **options), 2)
    table.optimize()
    assert table.version > checkpoint["table_version"]
    target = StreamingDataset(table, **options)
    with pytest.raises(ValueError, match="table_version mismatch"):
        target.load_state_dict(checkpoint)


@pytest.mark.parametrize("backend", ["local", "memory"])
def test_checkpoint_rejects_append_after_save_without_pylance(tmp_path, backend):
    """Appending rows between save and resume is detected as a data change."""
    db = lancedb.connect(tmp_path if backend == "local" else "memory://")
    table = _two_fragment_table(db)
    options = dict(num_splits=1, shuffle=False)
    with _without_pylance():
        checkpoint = _checkpoint_after(StreamingDataset(table, **options), 2)
    table.add(pa.table({"id": [16]}))
    with _without_pylance():
        target = StreamingDataset(table, **options)
        with pytest.raises(ValueError, match="table_version mismatch"):
            target.load_state_dict(checkpoint)


def test_checkpoint_rejects_compaction_followed_by_append(tmp_path):
    """One data change among maintenance versions still rejects the resume."""
    table = _two_fragment_table(lancedb.connect(tmp_path))
    options = dict(num_splits=1, shuffle=False)
    checkpoint = _checkpoint_after(StreamingDataset(table, **options), 2)
    table.optimize()
    table.add(pa.table({"id": [16]}))
    target = StreamingDataset(table, **options)
    with pytest.raises(ValueError, match="table_version mismatch"):
        target.load_state_dict(checkpoint)


@pytest.mark.parametrize("pylance_installed", [True, False])
@pytest.mark.parametrize("row_filter", ["_rowid % 2 = 0", "_rowaddr % 2 = 0"])
def test_checkpoint_rejects_compaction_with_physical_row_id_filter(
    tmp_path, row_filter, pylance_installed
):
    """A filter on physical row ids can select other rows after compaction.

    Fragments [0, 1, 2] and [3, 4] select ids [0, 2, 3] (offsets restart per
    fragment); compacted into one fragment the same filter selects [0, 2, 4],
    so resuming after two rows would yield 4 and silently skip 3.
    """
    table = lancedb.connect(tmp_path).create_table("items", pa.table({"id": [0, 1, 2]}))
    table.add(pa.table({"id": [3, 4]}))
    options = dict(num_splits=1, shuffle=False, filter=row_filter)

    def pylance():
        return contextlib.nullcontext() if pylance_installed else _without_pylance()

    with pylance():
        assert [row["id"] for row in StreamingDataset(table, **options)] == [0, 2, 3]
        checkpoint = _checkpoint_after(StreamingDataset(table, **options), 2)
    table.optimize()
    assert table.version > checkpoint["table_version"]
    with pylance():
        target = StreamingDataset(table, **options)
        with pytest.raises(ValueError, match="table_version mismatch"):
            target.load_state_dict(checkpoint)


def test_checkpoint_resumes_after_compaction_with_column_filter(tmp_path):
    """A filter on ordinary columns still resumes across compaction."""
    table = lancedb.connect(tmp_path).create_table("items", pa.table({"id": [0, 1, 2]}))
    table.add(pa.table({"id": [3, 4]}))
    options = dict(num_splits=1, shuffle=False, filter="id % 2 = 0")
    with _without_pylance():
        checkpoint = _checkpoint_after(StreamingDataset(table, **options), 2)
    table.optimize()
    assert table.version > checkpoint["table_version"]
    with _without_pylance():
        target = StreamingDataset(table, **options)
        target.load_state_dict(checkpoint)
        assert [row["id"] for row in target] == [4]


@pytest.mark.parametrize(
    "operation", ["Append", "UpdateConfig", "Unknown", "CompositeOperation", None]
)
def test_compaction_check_treats_other_operations_as_data_changes(tmp_path, operation):
    """Only maintenance operations keep a checkpoint resumable.

    ``None`` is a version that recorded no transaction.
    """
    table = _two_fragment_table(lancedb.connect(tmp_path))
    table.optimize()
    assert streaming._is_compaction_only_version_advance(table, 2, table.version)

    original = type(table).version_transaction

    def replace_operation(self, version):
        record = original(self, version)
        if operation is None:
            record["transaction"] = None
        else:
            record["transaction"]["operation"] = operation
        return record

    with patch.object(type(table), "version_transaction", replace_operation):
        assert not streaming._is_compaction_only_version_advance(
            table, 2, table.version
        )


def test_checkpoint_version_without_transaction(tmp_path):
    """A version with no recorded transaction falls back to commit-time identity
    and is not treated as maintenance."""
    table = _two_fragment_table(lancedb.connect(tmp_path))
    options = dict(num_splits=1, shuffle=False)
    original = type(table).version_transaction

    def no_transaction(self, version):
        return dict(original(self, version), transaction=None)

    with patch.object(type(table), "version_transaction", no_transaction):
        source = StreamingDataset(table, **options)
        assert source.state_dict()["table_generation"].startswith("ts:2:")
        checkpoint = _checkpoint_after(source, 2)
        StreamingDataset(table, **options).load_state_dict(checkpoint)

        table.optimize()
        target = StreamingDataset(table, **options)
        with pytest.raises(ValueError, match="table_version mismatch"):
            target.load_state_dict(checkpoint)


@pytest.mark.parametrize("compacted", [False, True])
def test_checkpoint_with_timestamp_generation_still_resumes(tmp_path, compacted):
    """Checkpoints saved with commit-time generations remain resumable."""
    table = _two_fragment_table(lancedb.connect(tmp_path))
    options = dict(num_splits=1, shuffle=False)
    checkpoint = _checkpoint_after(StreamingDataset(table, **options), 2)
    assert checkpoint["table_generation"].startswith("tx:2:")
    entry = next(v for v in table.list_versions() if v["version"] == 2)
    legacy_ts = int(round(entry["timestamp"].timestamp() * 1_000_000))
    legacy = dict(checkpoint, table_generation=f"ts:2:{legacy_ts}")
    assert legacy["table_generation"].startswith("ts:2:")
    if compacted:
        table.optimize()

    target = StreamingDataset(table, **options)
    assert target.state_dict()["table_generation"].startswith("tx:")
    target.load_state_dict(legacy)
    if not compacted:
        assert [row["id"] for row in target] == list(range(2, 16))

    wrong_ts = dict(legacy, table_generation="ts:2:1")
    with pytest.raises(ValueError, match="table_generation mismatch"):
        StreamingDataset(table, **options).load_state_dict(wrong_ts)


@pytest.mark.parametrize("block_size", [None, 2])
def test_checkpoint_provenance_memory_table_unchanged_resumes(block_size):
    """Unchanged memory:// checkpoints resume in both 1-phase and 2-phase modes."""
    table = lancedb.connect("memory://").create_table(
        "items", pa.table({"id": list(range(8))})
    )
    options = dict(num_splits=1, shuffle=False, block_size=block_size)
    source = StreamingDataset(table, **options)
    it = iter(source)
    assert [next(it)["id"] for _ in range(2)] == [0, 1]
    checkpoint = source.state_dict()
    it.close()

    target = StreamingDataset(table, **options)
    target.load_state_dict(checkpoint)
    assert [row["id"] for row in target] == list(range(2, 8))


def test_checkpoint_provenance_policy_fingerprint_does_not_bypass_missing_generation(
    tmp_path,
):
    """Application policy_fingerprint must not bypass unavailable table_generation."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(8))}))
    policy = "mel-v2:accum=4:workers=4"

    with patch.object(streaming, "_generation_for_version", return_value=None):
        source = StreamingDataset(
            table, num_splits=1, shuffle=False, policy_fingerprint=policy
        )
        checkpoint = source.state_dict()
        assert checkpoint["table_generation"] is None

        db.drop_table("items")
        replacement = db.create_table("items", pa.table({"id": list(range(100, 108))}))
        target = StreamingDataset(
            replacement, num_splits=1, shuffle=False, policy_fingerprint=policy
        )
        with pytest.raises(ValueError, match="table_generation is unavailable"):
            target.load_state_dict(checkpoint)


def test_checkpoint_provenance_catalog_oauth_keeps_endpoint_identity():
    """Catalog OAuth Enterprise connections still distinguish endpoints."""
    from lancedb.remote.db import RemoteDBConnection

    class _VersionServer(MockPermutationServer):
        def __call__(self, request):
            if request.path == f"/v1/table/{self.name}/version/list/":
                self._read_body(request)
                return self._json(
                    request,
                    {"versions": [{"version": 1, "timestamp_millis": 1770000000000}]},
                )
            return super().__call__(request)

    def _catalog_table(table):
        original = table._connection_state.__self__
        conn = RemoteDBConnection._from_catalog(
            original._conn,
            original.db_name,
            original.host_override,
            "fake",
            None,
            object(),
            None,
            None,
        )
        return conn.open_table(table.name)

    server_a = _VersionServer(name="items", num_rows=8)
    server_b = _VersionServer(name="items", num_rows=8)
    server_b.version_rows[1] = list(range(100, 108))
    with mock_remote_table(server_a) as raw_a, mock_remote_table(server_b) as raw_b:
        table_a, table_b = _catalog_table(raw_a), _catalog_table(raw_b)
        with pytest.raises(ValueError, match="OAuth"):
            table_a._serialized_connection_state()

        source = StreamingDataset(table_a, num_splits=1, shuffle=False)
        it = iter(source)
        assert [next(it)["id"] for _ in range(2)] == [0, 1]
        checkpoint = source.state_dict()
        it.close()

        target = StreamingDataset(table_b, num_splits=1, shuffle=False)
        with pytest.raises(ValueError, match="table_uri_fingerprint mismatch"):
            target.load_state_dict(checkpoint)


def test_streaming_dataloader_yields_when_version_listing_is_unavailable():
    """Active StreamingDataLoader commits progress even when version listing fails."""
    server = MockPermutationServer(name="items", num_rows=8)
    with mock_remote_table(server) as table:
        dataset = StreamingDataset(table, num_splits=1, shuffle=False)
        assert dataset.state_dict()["table_generation"] is None

        loader = StreamingDataLoader(dataset, batch_size=2, num_workers=0)
        it = iter(loader)
        first = next(it)
        assert first["id"].tolist() == [0, 1]
        checkpoint = dataset.state_dict()
        assert checkpoint["samples_consumed_per_split"] == [2]

        # External checkpoint restoration remains strict when generation is unavailable.
        fresh = StreamingDataset(table, num_splits=1, shuffle=False)
        with pytest.raises(ValueError, match="table_generation is unavailable"):
            fresh.load_state_dict(checkpoint)


def test_checkpoint_provenance_generation_is_timezone_independent(monkeypatch):
    """Timestamp-based table_generation matches across process time zones."""
    import os
    import time

    if not hasattr(time, "tzset"):
        pytest.skip("time.tzset is unavailable on this platform")

    class _VersionServer(MockPermutationServer):
        def __call__(self, request):
            if request.path == f"/v1/table/{self.name}/version/list/":
                self._read_body(request)
                return self._json(
                    request,
                    {"versions": [{"version": 1, "timestamp_millis": 1770000000000}]},
                )
            return super().__call__(request)

    prev_tz = os.environ.get("TZ")
    try:
        server = _VersionServer(name="items", num_rows=8)
        with mock_remote_table(server) as table:
            monkeypatch.setenv("TZ", "UTC")
            time.tzset()
            source = StreamingDataset(table, num_splits=1, shuffle=False)
            it = iter(source)
            assert [next(it)["id"] for _ in range(2)] == [0, 1]
            checkpoint = source.state_dict()
            it.close()
            assert checkpoint["table_generation"] == "ts:1:1770000000000000"

            monkeypatch.setenv("TZ", "Asia/Shanghai")
            time.tzset()
            target = StreamingDataset(table, num_splits=1, shuffle=False)
            assert target.state_dict()["table_generation"] == "ts:1:1770000000000000"
            target.load_state_dict(checkpoint)
            assert [row["id"] for row in target] == list(range(2, 8))
    finally:
        if prev_tz is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = prev_tz
        time.tzset()


# ---------------------------------------------------------------------------
# Per-worker and per-rank data-ready latency metrics tests (issue #4019)
# ---------------------------------------------------------------------------


def test_latency_metrics_single_process_records_all_stages_and_excludes_setup(tmp_path):
    """Direct iteration records fetch, transform, queue, and consumer wait."""
    import time

    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(16))}))

    def slow_transform(batch: pa.RecordBatch):
        time.sleep(0.005)
        return batch.to_pylist()

    ds = StreamingDataset(
        table,
        num_splits=2,
        shuffle=False,
        rank=1,
        world_size=2,
        read_batch_size=4,
        transform=slow_transform,
    )
    # Construction/setup must not emit steady-state observations.
    assert ds.latency_observations == ()
    assert ds.worker_queue_depths == {}

    it = iter(ds)
    first = next(it)
    assert first["id"] is not None
    # Simulate trainer compute between steps; consumer_wait_ms must exclude it.
    time.sleep(0.03)
    second = next(it)
    assert second["id"] is not None
    remaining = list(it)
    assert len(remaining) == 6

    obs = ds.latency_observations
    assert len(obs) == 8
    assert [o.step for o in obs] == list(range(8))
    assert all(o.rank == 1 and o.worker_id == 0 for o in obs)
    assert all(o.batch_size == 1 for o in obs)
    assert all(o.fetch_ms >= 0.0 for o in obs)
    assert all(o.transform_ms >= 3.0 for o in obs)
    assert all(o.queue_wait_ms >= 0.0 for o in obs)
    assert all(o.consumer_wait_ms >= 0.0 for o in obs)
    # Step 1's consumer_wait_ms must not absorb the 30ms trainer sleep.
    assert obs[1].consumer_wait_ms < 25.0
    assert 0 in ds.worker_queue_depths
    assert set(ds.worker_queue_depths[0]) == {
        "raw_queue_depth",
        "prefetch_queue_depth",
    }


def test_latency_metrics_multiworker_reaches_parent_process(tmp_path):
    """Multi-worker StreamingDataLoader delivers per-worker metrics to the parent."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(32))}))

    callback_obs: list[streaming.BatchLatencyObservation] = []
    ds = StreamingDataset(
        table,
        num_splits=4,
        shuffle=False,
        rank=0,
        world_size=1,
        read_batch_size=4,
        metrics_callback=callback_obs.append,
    )
    loader = StreamingDataLoader(
        ds,
        batch_size=4,
        num_workers=2,
        multiprocessing_context="spawn",
    )
    batches = list(loader)
    assert len(batches) == 8

    obs = ds.latency_observations
    assert len(obs) == 8
    assert callback_obs == list(obs)
    assert [o.step for o in obs] == list(range(8))
    assert all(o.rank == 0 and o.batch_size == 4 for o in obs)
    # Both workers must be represented in observations and worker_queue_depths.
    worker_ids = {o.worker_id for o in obs}
    assert worker_ids == {0, 1}
    assert set(ds.worker_queue_depths) == {0, 1}

    summary = ds.latency_summary(warmup=2)
    assert summary.count == 6
    assert summary.warmup_skipped == 2
    assert set(summary.by_worker) == {0, 1}
    assert set(summary.by_rank) == {0}
    assert summary.overall.consumer_wait_ms.count == 6


def test_latency_metrics_bounded_history_callback_and_reset(tmp_path):
    """Ring buffer bounds memory, callback fires at size 0, and reset clears."""
    db = lancedb.connect(tmp_path)
    table = db.create_table("items", pa.table({"id": list(range(12))}))

    with pytest.raises(ValueError, match="metrics_history_size"):
        StreamingDataset(table, num_splits=1, metrics_history_size=-1)
    with pytest.raises(ValueError, match="metrics_history_size"):
        StreamingDataset(table, num_splits=1, metrics_history_size=True)
    with pytest.raises(TypeError, match="metrics_callback"):
        StreamingDataset(table, num_splits=1, metrics_callback="not_callable")  # type: ignore[arg-type]

    seen_by_cb: list[streaming.BatchLatencyObservation] = []
    ds_bounded = StreamingDataset(
        table,
        num_splits=1,
        shuffle=False,
        metrics_history_size=4,
        metrics_callback=seen_by_cb.append,
    )
    assert len(list(ds_bounded)) == 12
    assert len(seen_by_cb) == 12
    assert len(ds_bounded.latency_observations) == 4
    assert [o.step for o in ds_bounded.latency_observations] == [8, 9, 10, 11]

    ds_bounded.reset_latency_metrics()
    assert ds_bounded.latency_observations == ()
    assert ds_bounded.worker_queue_depths == {}
    assert ds_bounded.latency_summary().count == 0

    # History size 0 disables retention while still firing metrics_callback.
    zero_cb: list[streaming.BatchLatencyObservation] = []
    ds_zero = StreamingDataset(
        table,
        num_splits=1,
        shuffle=False,
        metrics_history_size=0,
        metrics_callback=zero_cb.append,
    )
    assert len(list(ds_zero)) == 12
    assert ds_zero.latency_observations == ()
    assert len(zero_cb) == 12


def test_summarize_latency_observations_percentiles_and_warmup():
    """summarize_latency_observations computes post-warmup p50/p95/p99 per scope."""
    obs = [
        streaming.BatchLatencyObservation(
            rank=rank,
            worker_id=step % 2,
            step=step,
            fetch_ms=float(step + 1),
            transform_ms=float((step + 1) * 2),
            queue_wait_ms=0.5,
            consumer_wait_ms=float((rank + 1) * (step + 1)),
            raw_queue_depth=step,
            prefetch_queue_depth=step + 2,
            batch_size=4,
        )
        for rank in (0, 1)
        for step in range(5)
    ]

    with pytest.raises(ValueError, match="warmup"):
        streaming.summarize_latency_observations(obs, warmup=-1)
    with pytest.raises(ValueError, match="warmup"):
        streaming.summarize_latency_observations(obs, warmup=True)

    summary = streaming.summarize_latency_observations(obs, warmup=2)
    # 5 steps per rank, warmup=2 skips 2 per rank -> 4 skipped, 6 kept.
    assert summary.warmup_skipped == 4
    assert summary.count == 6
    assert set(summary.by_rank) == {0, 1}
    assert set(summary.by_worker) == {0, 1}
    # Rank 0 kept steps 2, 3, 4 -> consumer_wait_ms = [3.0, 4.0, 5.0]
    r0 = summary.by_rank[0]
    assert r0.count == 3
    assert r0.consumer_wait_ms.p50_ms == pytest.approx(4.0)
    assert r0.consumer_wait_ms.max_ms == pytest.approx(5.0)
    assert r0.max_raw_queue_depth == 4
    assert r0.max_prefetch_queue_depth == 6
    # Rank 1 kept steps 2, 3, 4 -> consumer_wait_ms = [6.0, 8.0, 10.0]
    r1 = summary.by_rank[1]
    assert r1.consumer_wait_ms.p50_ms == pytest.approx(8.0)
    assert r1.consumer_wait_ms.p99_ms == pytest.approx(
        float(np.percentile([6.0, 8.0, 10.0], 99.0))
    )

    # Empty or fully-warmed-up input returns zeroed summary cleanly.
    empty_summary = streaming.summarize_latency_observations(obs, warmup=10)
    assert empty_summary.count == 0
    assert empty_summary.warmup_skipped == 10
    assert empty_summary.overall.consumer_wait_ms.p99_ms == 0.0
    assert empty_summary.by_rank == {}
    assert empty_summary.by_worker == {}


def test_latency_metrics_two_phase_and_packed_modes(tmp_path):
    """Latency observations work in 2-phase (block_size) and pack_sequences modes."""
    db = lancedb.connect(tmp_path)
    table = db.create_table(
        "items",
        pa.table(
            {
                "id": list(range(24)),
                "tokens": [[i, i + 1, i + 2] for i in range(24)],
            }
        ),
    )

    two_phase = StreamingDataset(
        table, num_splits=2, shuffle=True, shuffle_seed=7, block_size=4
    )
    assert len(list(two_phase)) == 24
    tp_summary = two_phase.latency_summary(warmup=4)
    assert tp_summary.count == 20
    assert tp_summary.warmup_skipped == 4

    packed = StreamingDataset(
        table,
        num_splits=2,
        shuffle=False,
        columns=["tokens"],
        pack_sequences=4,
        eos_id=99,
        pad_id=0,
        blocks_per_epoch=6,
    )
    assert len(list(packed)) == 6
    pk_summary = packed.latency_summary(warmup=1)
    assert pk_summary.count == 5
    assert pk_summary.warmup_skipped == 1


def test_latency_metrics_eight_rank_straggler_benchmark_consumer(tmp_path):
    """8-rank benchmark consumer reports slowest-rank data-ready distribution."""
    import time

    db = lancedb.connect(tmp_path)
    num_ranks = 8
    num_splits = 16
    rows_per_split = 8
    table = db.create_table(
        "bench_items",
        pa.table({"id": list(range(num_splits * rows_per_split))}),
    )

    straggler_rank = 5

    def make_transform(rank: int):
        if rank == straggler_rank:

            def slow_tx(batch: pa.RecordBatch):
                time.sleep(0.012)
                return batch.to_pylist()

            return slow_tx
        return None

    datasets = [
        StreamingDataset(
            table,
            num_splits=num_splits,
            shuffle=False,
            rank=rank,
            world_size=num_ranks,
            read_batch_size=2,
            io_queue_depth=1,
            transform_parallelism=1,
            transform_queue_depth=1,
            transform=make_transform(rank),
        )
        for rank in range(num_ranks)
    ]
    loaders = [StreamingDataLoader(ds, batch_size=2, num_workers=0) for ds in datasets]
    iters = [iter(loader) for loader in loaders]

    steps = 0
    while True:
        step_batches = []
        for it in iters:
            nxt = next(it, None)
            if nxt is not None:
                step_batches.append(nxt)
        if not step_batches:
            break
        assert len(step_batches) == num_ranks
        steps += 1

    assert steps == rows_per_split

    all_observations = [obs for ds in datasets for obs in ds.latency_observations]
    summary = streaming.summarize_latency_observations(all_observations, warmup=2)
    assert set(summary.by_rank) == set(range(num_ranks))
    assert summary.warmup_skipped == 2 * num_ranks
    assert summary.count == (steps - 2) * num_ranks

    slowest_rank, slowest_stats = max(
        summary.by_rank.items(),
        key=lambda item: item[1].consumer_wait_ms.p95_ms,
    )
    fastest_p95 = min(
        stats.consumer_wait_ms.p95_ms
        for r, stats in summary.by_rank.items()
        if r != straggler_rank
    )
    assert slowest_rank == straggler_rank
    assert slowest_stats.transform_ms.p50_ms >= 8.0
    assert slowest_stats.consumer_wait_ms.p95_ms > fastest_p95


def test_metrics_callback_failure_invalidates_checkpoint(tmp_path):
    """Callback errors (including StopIteration) invalidate undelivered checkpoints."""
    table = lancedb.connect(tmp_path).create_table(
        "items", pa.table({"id": list(range(8))})
    )

    def fail_runtime(_):
        raise RuntimeError("metrics sink unavailable")

    def fail_stop(_):
        raise StopIteration()

    # StreamingDataLoader path with RuntimeError.
    ds_loader = StreamingDataset(
        table, num_splits=1, shuffle=False, metrics_callback=fail_runtime
    )
    it_loader = iter(StreamingDataLoader(ds_loader, batch_size=2, num_workers=0))
    try:
        with pytest.raises(RuntimeError, match="metrics sink unavailable"):
            next(it_loader)
        with pytest.raises(RuntimeError, match="checkpointing is invalid"):
            ds_loader.state_dict()
    finally:
        it_loader._shutdown_workers()

    # StreamingDataLoader path with StopIteration must not masquerade as exhaustion.
    ds_stop = StreamingDataset(
        table, num_splits=1, shuffle=False, metrics_callback=fail_stop
    )
    it_stop = iter(StreamingDataLoader(ds_stop, batch_size=2, num_workers=0))
    try:
        with pytest.raises(RuntimeError, match="raised StopIteration"):
            next(it_stop)
        with pytest.raises(RuntimeError, match="checkpointing is invalid"):
            ds_stop.state_dict()
    finally:
        it_stop._shutdown_workers()

    # Direct dataset iteration path.
    ds_direct = StreamingDataset(
        table, num_splits=1, shuffle=False, metrics_callback=fail_runtime
    )
    it_direct = iter(ds_direct)
    try:
        with pytest.raises(RuntimeError, match="metrics sink unavailable"):
            next(it_direct)
        with pytest.raises(RuntimeError, match="checkpointing is invalid"):
            ds_direct.state_dict()
    finally:
        it_direct.close()


def test_latency_summary_warmup_after_history_rollover(tmp_path):
    """Warmup filters by emission step so post-warmup retained entries stay included."""
    table = lancedb.connect(tmp_path).create_table(
        "items", pa.table({"id": list(range(12))})
    )
    ds = StreamingDataset(table, num_splits=1, shuffle=False, metrics_history_size=4)
    assert len(list(ds)) == 12
    assert [o.step for o in ds.latency_observations] == [8, 9, 10, 11]

    summary = ds.latency_summary(warmup=4)
    assert summary.count == 4
    assert summary.warmup_skipped == 0
    assert summary.overall.consumer_wait_ms.count == 4


def test_checkpoint_provenance_cross_branch_external_plan(tmp_path):
    """Cross-branch plans resolve schema and generation on the plan's branch."""
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    main_tbl = db.create_table("items", pa.table({"id": list(range(8))}))
    exp_tbl = main_tbl.branches.create("exp")
    exp_tbl.add_columns({"doubled": "id * 2"})
    # Advance main to v2 with a different schema so both branches have v2.
    main_tbl.add_columns({"tripled": "id * 3"})
    assert main_tbl.version == 2
    assert exp_tbl.version == 2

    permutation_builder(exp_tbl).split_sequential(fixed=2).persist(
        db, "plan_exp"
    ).execute()
    permutation_builder(main_tbl).split_sequential(fixed=2).persist(
        db, "plan_main"
    ).execute()

    # 1. Direct snapshot checkout works in both directions without mutating caller.
    snap_exp = streaming._checkout_private_snapshot(main_tbl, exp_tbl.version, "exp")
    assert snap_exp is not main_tbl
    assert snap_exp.current_branch() == "exp"
    assert snap_exp.version == 2
    assert snap_exp.schema.names == ["id", "doubled"]
    assert main_tbl.current_branch() is None
    assert main_tbl.version == 2
    assert main_tbl.schema.names == ["id", "tripled"]

    snap_main = streaming._checkout_private_snapshot(exp_tbl, main_tbl.version, None)
    assert snap_main is not exp_tbl
    assert snap_main.current_branch() is None
    assert snap_main.version == 2
    assert snap_main.schema.names == ["id", "tripled"]
    assert exp_tbl.current_branch() == "exp"
    assert exp_tbl.version == 2

    # 2. main_tbl + plan_exp matches exp_tbl + plan_exp (distinct v2 generation).
    ds_main_on_exp = StreamingDataset(
        main_tbl, permutation_table=db.open_table("plan_exp")
    )
    ds_exp_on_exp = StreamingDataset(
        exp_tbl, permutation_table=db.open_table("plan_exp")
    )
    state_main = ds_main_on_exp.state_dict()
    state_exp = ds_exp_on_exp.state_dict()

    assert state_main["table_branch"] == "exp"
    assert state_main["table_version"] == 2
    assert state_main["table_generation"] is not None
    assert state_main["table_generation"] == state_exp["table_generation"]
    assert (
        state_main["output_schema_fingerprint"]
        == state_exp["output_schema_fingerprint"]
    )
    ds_exp_on_exp.load_state_dict(state_main)
    ds_main_on_exp.load_state_dict(state_exp)

    # 3. Branch-only column works for state_dict() and lazy fingerprint fallback.
    ds_cols = StreamingDataset(
        main_tbl,
        permutation_table=db.open_table("plan_exp"),
        columns=["id", "doubled"],
    )
    cols_state = ds_cols.state_dict()
    ds_cols._output_schema_fingerprint = None
    assert (
        ds_cols._ensure_output_schema_fingerprint()
        == cols_state["output_schema_fingerprint"]
    )

    # 4. Reverse direction: exp_tbl + plan_main matches main_tbl + plan_main provenance.
    ds_exp_on_main = StreamingDataset(
        exp_tbl, permutation_table=db.open_table("plan_main")
    )
    ds_main_on_main = StreamingDataset(
        main_tbl, permutation_table=db.open_table("plan_main")
    )
    s_e2m = ds_exp_on_main.state_dict()
    s_m2m = ds_main_on_main.state_dict()
    assert s_e2m["table_branch"] is None
    assert s_e2m["table_generation"] == s_m2m["table_generation"]
    assert s_e2m["table_generation"] != state_exp["table_generation"]
    assert s_e2m["output_schema_fingerprint"] == s_m2m["output_schema_fingerprint"]
    ds_main_on_main.load_state_dict(s_e2m)


def test_checkpoint_provenance_enterprise_cross_branch_external_plan(tmp_path):
    """Enterprise handles pin plan branch and version to exchange checkpoints."""
    import http.server
    from urllib.parse import parse_qs, urlsplit

    from lancedb.permutation import permutation_builder
    from utils import _make_handler, start_server_thread

    class _BranchVersionServer(MockPermutationServer):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.branch_ts = {None: 1770000000000, "exp": 1770000123000}

        def __call__(self, request):
            parsed = urlsplit(request.path)
            branch = parse_qs(parsed.query).get("branch", [None])[0]
            if parsed.path == f"/v1/table/{self.name}/branches/list/":
                self._read_body(request)
                return self._json(
                    request,
                    {
                        "branches": {
                            "exp": {
                                "parentBranch": "main",
                                "parentVersion": 1,
                                "createAt": 1770000100,
                                "manifestSize": 100,
                            }
                        }
                    },
                )
            if parsed.path == f"/v1/table/{self.name}/version/list/":
                self._read_body(request)
                return self._json(
                    request,
                    {
                        "versions": [
                            {"version": 1, "timestamp_millis": self.branch_ts[branch]}
                        ]
                    },
                )
            request.path = parsed.path
            return super().__call__(request)

    server = _BranchVersionServer(name="items", num_rows=8)
    with http.server.ThreadingHTTPServer(
        ("127.0.0.1", 0), _make_handler(server)
    ) as srv:
        thread = start_server_thread(srv)
        try:
            conn = lancedb.connect(
                "db://dev",
                api_key="fake",
                host_override=f"http://127.0.0.1:{srv.server_address[1]}",
                client_config={"timeout_config": {"connect_timeout": 5}},
            )
            main_tbl = conn.open_table("items")
            exp_tbl = main_tbl.branches.checkout("exp")
            plan_db = lancedb.connect(tmp_path)
            exp_plan = (
                permutation_builder(exp_tbl)
                .split_sequential(fixed=2)
                .persist(plan_db, "exp_plan")
                .execute()
            )
            main_plan = (
                permutation_builder(main_tbl)
                .split_sequential(fixed=2)
                .persist(plan_db, "main_plan")
                .execute()
            )

            # Plan created on exp opened through both main and exp handles.
            ds_main_on_exp = StreamingDataset(main_tbl, permutation_table=exp_plan)
            ds_exp_on_exp = StreamingDataset(exp_tbl, permutation_table=exp_plan)
            ckpt_main_on_exp = ds_main_on_exp.state_dict()
            ckpt_exp_on_exp = ds_exp_on_exp.state_dict()

            assert ckpt_main_on_exp["table_branch"] == "exp"
            assert ckpt_main_on_exp["table_generation"] == "ts:1:1770000123000000"
            assert (
                ckpt_main_on_exp["table_generation"]
                == ckpt_exp_on_exp["table_generation"]
            )
            ds_main_on_exp.load_state_dict(ckpt_exp_on_exp)
            ds_exp_on_exp.load_state_dict(ckpt_main_on_exp)
            assert main_tbl.current_branch() is None
            assert exp_tbl.current_branch() == "exp"

            # Reverse direction: main plan opened through both exp and main handles.
            ds_exp_on_main = StreamingDataset(exp_tbl, permutation_table=main_plan)
            ds_main_on_main = StreamingDataset(main_tbl, permutation_table=main_plan)
            ckpt_exp_on_main = ds_exp_on_main.state_dict()
            ckpt_main_on_main = ds_main_on_main.state_dict()

            assert ckpt_exp_on_main["table_branch"] is None
            assert ckpt_exp_on_main["table_generation"] == "ts:1:1770000000000000"
            assert (
                ckpt_exp_on_main["table_generation"]
                == ckpt_main_on_main["table_generation"]
            )
            ds_exp_on_main.load_state_dict(ckpt_main_on_main)
            ds_main_on_main.load_state_dict(ckpt_exp_on_main)
            assert exp_tbl.current_branch() == "exp"
            assert main_tbl.current_branch() is None

            # Cross-branch checkout failure must surface instead of recording
            # the caller branch's generation.
            with patch.object(
                type(main_tbl.branches),
                "checkout",
                side_effect=IOError("transient remote branch failure"),
            ):
                with pytest.raises(IOError, match="transient remote branch failure"):
                    StreamingDataset(main_tbl, permutation_table=exp_plan)
        finally:
            srv.shutdown()
            thread.join()


def test_cross_branch_checkpoint_after_reopen_failure(tmp_path):
    """Cross-branch checkout errors surface instead of poisoning checkpoints."""
    from lancedb.permutation import permutation_builder

    db = lancedb.connect(tmp_path)
    main = db.create_table("items", pa.table({"id": list(range(8))}))
    exp = main.branches.create("exp")
    exp.add_columns({"doubled": "id * 2"})
    main.add_columns({"tripled": "id * 3"})
    permutation_builder(exp).split_sequential(fixed=2).persist(db, "exp_plan").execute()
    plan = db.open_table("exp_plan")

    with patch.object(
        type(main.branches),
        "checkout",
        side_effect=IOError("transient read failure"),
    ):
        with pytest.raises(IOError, match="transient read failure"):
            StreamingDataset(main, permutation_table=plan)

    # Lazy schema fingerprint computation must also surface cross-branch errors.
    ds = StreamingDataset(main, permutation_table=plan)
    ds._output_schema_fingerprint = None
    with patch.object(
        type(main.branches),
        "checkout",
        side_effect=IOError("transient lazy schema failure"),
    ):
        with pytest.raises(IOError, match="transient lazy schema failure"):
            ds.state_dict()


@pytest.mark.parametrize("block_size", [None, 5])
def test_use_scalar_index_reaches_filtered_reads(tmp_path, block_size):
    """use_scalar_index is passed to the read that evaluates the filter and
    leaves the selected rows unchanged."""
    from lancedb.index import BTree

    db = lancedb.connect(tmp_path)
    table = db.create_table("data", pa.table({"id": list(range(NUM_ROWS))}))
    table.create_index("id", config=BTree())

    def ids(**kwargs):
        ds = StreamingDataset(
            table,
            num_splits=NUM_SPLITS,
            shuffle_seed=SHUFFLE_SEED,
            block_size=block_size,
            filter="id < 60",
            **kwargs,
        )
        return sorted(item["id"] for item in ds)

    assert ids() == list(range(60))
    assert ids(use_scalar_index=False) == list(range(60))

    # Enterprise tables send the option with the read that evaluates the
    # filter.
    server = MockPermutationServer(num_rows=8)
    with mock_remote_table(server) as remote_table:
        ds = StreamingDataset(
            remote_table,
            num_splits=2,
            shuffle_seed=SHUFFLE_SEED,
            block_size=block_size,
            filter="id < 4",
            use_scalar_index=False,
        )
        list(ds)
    filtered = [
        body for body in server.query_bodies if "id < 4" in (body.get("filter") or "")
    ]
    assert filtered
    assert all(body["use_scalar_index"] is False for body in filtered)


# ---------------------------------------------------------------------------
# Rank safety: which splits a rank reads in a real torch.distributed job
# ---------------------------------------------------------------------------


def _rank_main(rank, world_size, directory, read, kwargs):
    """Entry point of one spawned rank: join a gloo group and save what it read."""
    env = {
        "RANK": rank,
        "LOCAL_RANK": rank,
        "WORLD_SIZE": world_size,
        "LOCAL_WORLD_SIZE": world_size,
    }
    os.environ.update({name: str(value) for name, value in env.items()})
    torch.set_num_threads(1)

    def init():
        torch.distributed.init_process_group(
            "gloo",
            init_method=(directory / "init").as_uri(),
            rank=rank,
            world_size=world_size,
        )

    table = lancedb.connect(directory).open_table("data")
    result = read(table, init, **kwargs)
    (directory / f"rank-{rank}.json").write_text(json.dumps(result))
    torch.distributed.barrier()
    torch.distributed.destroy_process_group()


def _run_ranks(directory, read, *, world_size=2, **kwargs):
    """Call ``read(table, init, **kwargs)`` on every rank and return the results."""
    torch.multiprocessing.spawn(
        _rank_main, args=(world_size, directory, read, kwargs), nprocs=world_size
    )
    return [
        json.loads((directory / f"rank-{rank}.json").read_text())
        for rank in range(world_size)
    ]


def _assert_disjoint_cover(per_rank):
    """Every row was read once, and every rank read the same number of rows."""
    assert sorted(sid for ids in per_rank for sid in ids) == list(range(NUM_ROWS))
    assert len({len(ids) for ids in per_rank}) == 1


def _ids(rows):
    return [int(sid) for row in rows for sid in torch.as_tensor(row["id"]).reshape(-1)]


def _read_omitted(table, init, *, num_splits=None, init_first=True, num_workers=None):
    if init_first:
        init()
    dataset = StreamingDataset(table, num_splits=num_splits)
    if not init_first:
        init()
    if num_workers is None:
        return _ids(dataset)
    return _ids(
        torch.utils.data.DataLoader(
            dataset,
            batch_size=2,
            num_workers=num_workers,
            multiprocessing_context="spawn",
        )
    )


@pytest.mark.parametrize("num_splits", [None, NUM_SPLITS])
def test_rank_safety_omitted_rank_follows_process_group(
    lance_table, tmp_path, num_splits
):
    _assert_disjoint_cover(_run_ranks(tmp_path, _read_omitted, num_splits=num_splits))


@pytest.mark.parametrize("init_first", [True, False])
def test_rank_safety_spawned_workers_keep_parent_rank(
    lance_table, tmp_path, init_first
):
    """Spawned DataLoader workers have no process group of their own."""
    per_rank = _run_ranks(
        tmp_path,
        _read_omitted,
        num_splits=NUM_SPLITS,
        init_first=init_first,
        num_workers=2,
    )
    _assert_disjoint_cover(per_rank)


def _read_omitted_streaming_loader(table, init):
    dataset = StreamingDataset(table, num_splits=NUM_SPLITS)
    init()
    loader = StreamingDataLoader(dataset, batch_size=2, num_workers=2)
    ids = _ids(loader)
    consumed = dataset.state_dict()["samples_consumed_per_split"]
    return {"ids": ids, "consumed": consumed}


def test_rank_safety_streaming_loader_checkpoints_inferred_rank(lance_table, tmp_path):
    results = _run_ranks(tmp_path, _read_omitted_streaming_loader)
    _assert_disjoint_cover([result["ids"] for result in results])
    half = NUM_SPLITS // 2
    done = [STEPS_PER_EPOCH] * half
    assert results[0]["consumed"][:half] == done
    assert results[1]["consumed"][half:] == done


def _read_late_group_without_num_splits(table, init):
    dataset = StreamingDataset(table)
    init()
    with pytest.raises(ValueError, match="initialized after this StreamingDataset"):
        next(iter(dataset))
    return True


def test_rank_safety_late_group_needs_num_splits(lance_table, tmp_path):
    assert all(_run_ranks(tmp_path, _read_late_group_without_num_splits))


def _read_explicit_single(table, init):
    init()
    return _ids(StreamingDataset(table, num_splits=NUM_SPLITS, rank=0, world_size=1))


def test_rank_safety_explicit_single_rank_reads_everything(lance_table, tmp_path):
    for ids in _run_ranks(tmp_path, _read_explicit_single):
        assert sorted(ids) == list(range(NUM_ROWS))


def _read_subgroup(table, init):
    """Four ranks, two per data-parallel group, as in tensor parallelism."""
    init()
    groups = [torch.distributed.new_group(ranks) for ranks in ([0, 2], [1, 3])]
    group = groups[torch.distributed.get_rank() % 2]
    return _ids(
        StreamingDataset(
            table,
            num_splits=NUM_SPLITS,
            rank=torch.distributed.get_rank(group),
            world_size=torch.distributed.get_world_size(group),
        )
    )


def test_rank_safety_explicit_subgroup_rank_is_kept(lance_table, tmp_path):
    per_rank = _run_ranks(tmp_path, _read_subgroup, world_size=4)
    assert per_rank[0] == per_rank[1]
    assert per_rank[2] == per_rank[3]
    _assert_disjoint_cover([per_rank[0], per_rank[2]])


def test_rank_safety_uninitialized_group_reads_everything(lance_table):
    dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS)
    assert sorted(_ids(dataset)) == list(range(NUM_ROWS))
    # Trainers must be told the number of steps, such as with max_steps.
    with pytest.raises(TypeError):
        len(dataset)


def _pass_only_one(table, init):
    init()
    for kwargs in ({"rank": 0}, {"world_size": 1}, {"world_size": 2}):
        with pytest.raises(ValueError, match="must be passed together"):
            StreamingDataset(table, num_splits=NUM_SPLITS, **kwargs)
    return True


def test_rank_safety_rejects_incomplete_or_invalid_rank(lance_table, tmp_path):
    assert all(_run_ranks(tmp_path, _pass_only_one))
    for kwargs in ({"rank": 1}, {"world_size": 2}):
        with pytest.raises(ValueError, match="must be passed together"):
            StreamingDataset(lance_table, num_splits=NUM_SPLITS, **kwargs)
    for kwargs in ({"rank": 0}, {"world_size": 1}):
        dataset = StreamingDataset(lance_table, num_splits=NUM_SPLITS, **kwargs)
        assert sorted(_ids(dataset)) == list(range(NUM_ROWS))
    for rank in (-1, 2):
        with pytest.raises(ValueError, match=r"rank \(-?\d\) must be at least 0"):
            StreamingDataset(lance_table, rank=rank, world_size=2)


def _pass_only_one_before_init(table, init):
    datasets = [
        StreamingDataset(table, num_splits=NUM_SPLITS, **kwargs)
        for kwargs in ({"rank": 0}, {"world_size": 1})
    ]
    unpickled = StreamingDataset.__new__(StreamingDataset)
    unpickled.__setstate__(datasets[0].__getstate__())
    init()
    for dataset in (*datasets, unpickled):
        loader = StreamingDataLoader(dataset, batch_size=2)
        # Pickling is how the dataset reaches a spawned DataLoader worker.
        for read in (lambda: next(iter(dataset)), lambda: next(iter(loader))):
            with pytest.raises(ValueError, match="must be passed together"):
                read()
        with pytest.raises(ValueError, match="must be passed together"):
            dataset.__getstate__()
    return True


def test_rank_safety_late_group_rejects_incomplete_rank(lance_table, tmp_path):
    assert all(_run_ranks(tmp_path, _pass_only_one_before_init))


def _omit_rank_with_random_seed(table, init):
    kwargs = {"num_splits": NUM_SPLITS, "shuffle_seed": None}
    early = StreamingDataset(table, **kwargs)
    unpickled = StreamingDataset.__new__(StreamingDataset)
    unpickled.__setstate__(early.__getstate__())
    init()
    with pytest.raises(ValueError, match="same integer shuffle_seed"):
        StreamingDataset(table, **kwargs)
    for dataset in (early, unpickled):
        with pytest.raises(ValueError, match="same integer shuffle_seed"):
            next(iter(dataset))
    return _ids(StreamingDataset(table, shuffle=False, **kwargs))


def test_rank_safety_omitted_rank_rejects_random_seed(lance_table, tmp_path):
    """Without shuffling the seed is unused, so the last read must still work."""
    _assert_disjoint_cover(_run_ranks(tmp_path, _omit_rank_with_random_seed))


def test_rank_safety_explicit_rank_warns_about_random_seed(lance_table):
    kwargs = {"num_splits": NUM_SPLITS, "shuffle_seed": None}
    with pytest.warns(UserWarning, match="same integer shuffle_seed"):
        StreamingDataset(lance_table, rank=0, world_size=2, **kwargs)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        StreamingDataset(lance_table, rank=0, world_size=1, **kwargs)
        StreamingDataset(lance_table, rank=0, world_size=2, shuffle=False, **kwargs)
        StreamingDataset(
            lance_table,
            rank=0,
            world_size=2,
            split_strategy=lambda b: b.split_sequential(fixed=NUM_SPLITS),
            **kwargs,
        )


def _read_through_table_ref(table, init):
    from lancedb.integrations import TableRef

    dataset = StreamingDataset(table, num_splits=NUM_SPLITS)
    init()
    opened = TableRef.from_source(dataset)._open_streaming(
        db=lancedb.connect(table._conn.uri), permutation_db=None
    )
    return {"ref": _ids(opened), "dataset": _ids(dataset)}


def test_rank_safety_table_ref_records_late_rank(lance_table, tmp_path):
    results = _run_ranks(tmp_path, _read_through_table_ref)
    _assert_disjoint_cover([result["ref"] for result in results])
    assert all(result["ref"] == result["dataset"] for result in results)


def _read_accelerate(table, init, *, dispatch_batches):
    from accelerate import Accelerator
    from accelerate.utils import DataLoaderConfiguration

    init()
    early = StreamingDataset(table, num_splits=NUM_SPLITS)
    accelerator = Accelerator(
        cpu=True,
        dataloader_config=DataLoaderConfiguration(dispatch_batches=dispatch_batches),
    )
    with pytest.raises(ValueError, match="pass rank=0, world_size=1"):
        StreamingDataset(table, num_splits=NUM_SPLITS)
    with pytest.raises(ValueError, match="pass rank=0, world_size=1"):
        next(iter(early))
    dataset = StreamingDataset(table, num_splits=NUM_SPLITS, rank=0, world_size=1)
    loader = torch.utils.data.DataLoader(dataset, batch_size=5)
    return _ids(accelerator.prepare(loader))


@pytest.mark.parametrize("dispatch_batches", [True, False])
def test_rank_safety_accelerate_prepare_shards_once(
    lance_table, tmp_path, dispatch_batches
):
    pytest.importorskip("accelerate")
    _assert_disjoint_cover(
        _run_ranks(tmp_path, _read_accelerate, dispatch_batches=dispatch_batches)
    )


# ---------------------------------------------------------------------------
# split_ranks: an explicit map from splits to ranks
# ---------------------------------------------------------------------------

SIX_RANK_MAP = [0, 0, 1, 1, 2, 3, 4, 5]


def _run_global_steps(table, world_size, state=None, steps=None, split_ranks=None):
    """Run every rank for ``steps`` global steps of 8 splits, or to the epoch end.

    Returns the rows of each global step in rank order, and the merged checkpoint.
    """
    owners = split_ranks or [split * world_size // 8 for split in range(8)]
    datasets = [
        StreamingDataset(
            table,
            num_splits=8,
            shuffle_seed=SHUFFLE_SEED,
            rank=rank,
            world_size=world_size,
            split_ranks=split_ranks,
        )
        for rank in range(world_size)
    ]
    if state is not None:
        for dataset in datasets:
            dataset.load_state_dict(state)
    loaders = [
        iter(StreamingDataLoader(dataset, batch_size=owners.count(rank)))
        for rank, dataset in enumerate(datasets)
    ]
    seen = []
    while steps is None or len(seen) < steps:
        batches = [next(loader, None) for loader in loaders]
        if None in batches:
            assert batches == [None] * world_size, "ranks took different step counts"
            break
        seen.append(_ids(batches))
    merged = StreamingDataset.merge_state_dicts([ds.state_dict() for ds in datasets])
    return seen, merged


def test_split_ranks_restart_8_4_6_keeps_global_order(lance_table):
    """A job with 8 splits restarts on 4 ranks, then on 6."""
    reference, _ = _run_global_steps(lance_table, 1)
    assert len(reference) == NUM_ROWS // 8

    on_8, state = _run_global_steps(lance_table, 8, steps=3)
    on_4, state = _run_global_steps(lance_table, 4, state, steps=4)
    with pytest.raises(ValueError, match="supports world sizes 1, 2, 4, 8"):
        _run_global_steps(lance_table, 6, state)
    on_6, state = _run_global_steps(lance_table, 6, state, split_ranks=SIX_RANK_MAP)

    assert on_8 + on_4 + on_6 == reference
    assert state["samples_consumed_per_split"] == [len(reference)] * 8


@pytest.mark.parametrize(
    "split_ranks, message",
    [
        ([0, 1, 2], "one rank per split"),
        ([0, 0, 1, 1], "at least one split"),
        ([0, 1, 2, 3], "name no other rank"),
        ([0, 1, 2, -1], "name no other rank"),
    ],
)
def test_split_ranks_rejects_invalid_maps(lance_table, split_ranks, message):
    with pytest.raises(ValueError, match=message):
        StreamingDataset(
            lance_table, num_splits=4, rank=0, world_size=3, split_ranks=split_ranks
        )


def test_split_ranks_requires_num_splits(lance_table):
    with pytest.raises(ValueError, match="requires num_splits or a permutation_table"):
        StreamingDataset(lance_table, rank=0, world_size=2, split_ranks=[0, 1])


def test_split_ranks_not_suggested_for_more_ranks_than_splits(lance_table):
    with pytest.raises(ValueError, match="sizes 1, 2, 4. .*larger num_splits") as error:
        StreamingDataset(lance_table, num_splits=4, rank=0, world_size=6)
    assert "split_ranks" not in str(error.value)


def _read_late_group_with_unsupported_size(table, init):
    cases = [
        ({"num_splits": 3}, "sizes 1, 3. .*split_ranks"),
        ({"num_splits": 1}, "sizes 1. .*larger num_splits"),
        ({"num_splits": 2, "split_ranks": [0, 0]}, "at least one split"),
    ]
    datasets = [StreamingDataset(table, **kwargs) for kwargs, _ in cases]
    init()
    for dataset, (_, message) in zip(datasets, cases):
        for _ in range(2):
            with pytest.raises(
                ValueError, match=f"{message}.*initialized after this StreamingDataset"
            ):
                next(iter(dataset))
    return True


def test_split_ranks_late_group_with_unsupported_size_keeps_failing(
    lance_table, tmp_path
):
    """A retry must not read the splits assigned before the group existed."""
    assert all(_run_ranks(tmp_path, _read_late_group_with_unsupported_size))


def _read_split_ranks_omitted_rank(table, init):
    kwargs = {"num_splits": 3, "split_ranks": [0, 1, 0]}
    with pytest.raises(ValueError, match="torch.distributed is not initialized"):
        StreamingDataset(table, **kwargs)
    init()
    return _ids(StreamingDataset(table, **kwargs))


def test_split_ranks_omitted_rank_needs_process_group(lance_table, tmp_path):
    per_rank = _run_ranks(tmp_path, _read_split_ranks_omitted_rank)
    split_size = NUM_ROWS // 3
    assert [len(ids) for ids in per_rank] == [2 * split_size, split_size]
    assert not set(per_rank[0]) & set(per_rank[1])


def test_split_ranks_non_contiguous_with_spawned_workers(lance_table):
    """Spawned workers keep the map."""
    split_ranks = [0, 1, 1, 0]
    owners = {}
    for rank in range(2):
        dataset = StreamingDataset(
            lance_table,
            num_splits=4,
            rank=rank,
            world_size=2,
            split_ranks=split_ranks,
        )
        owners[rank] = _ids(StreamingDataLoader(dataset, batch_size=5, num_workers=2))
        assert dataset.consumed_rows == len(owners[rank])
        consumed = dataset.state_dict()["samples_consumed_per_split"]
        assert [split for split in range(4) if consumed[split] == NUM_ROWS // 4] == [
            split for split in range(4) if split_ranks[split] == rank
        ]
    _assert_disjoint_cover(list(owners.values()))


def test_split_ranks_survives_table_ref(lance_table):
    from lancedb.integrations import TableRef

    options = {"num_splits": 8, "shuffle_seed": SHUFFLE_SEED}
    dataset = StreamingDataset(
        lance_table, rank=1, world_size=6, split_ranks=SIX_RANK_MAP, **options
    )
    ref = TableRef.from_dict(TableRef.from_source(dataset).to_dict())
    opened = ref._open_streaming(
        db=lancedb.connect(lance_table._conn.uri), permutation_db=None
    )
    assert _ids(opened) == _ids(dataset)
    # Refs without a map keep the digest they had before split_ranks existed.
    plain = TableRef.from_source(StreamingDataset(lance_table, **options))
    assert "split_ranks" not in plain.spec["streaming"]
