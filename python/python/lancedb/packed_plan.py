# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Read a packed training plan: fixed batches of row ids for each slot and step.

A packed plan assigns every row a training step and a slot ahead of time.  A slot
is one data-parallel copy of the model, so the batches of one step across all
slots make up one optimizer step.  The plan is a table with one row for each slot
and step, holding the ids of that batch's rows in training order.  Any rank count
that divides the number of slots reads the same batches, because a rank reads the
slots it owns rather than a share of the rows.
"""

import json
import operator
from dataclasses import dataclass
from typing import Any, Iterator, Optional, Sequence, Union

import pyarrow as pa
import pyarrow.compute as pc
from torch.utils.data import IterableDataset, get_worker_info

from .permutation import (
    _ensure_tables_open,
    _is_persisted_plan,
    _plan_from_pickle_state,
    _plan_to_pickle_state,
    _single_batch,
    _table_from_pickle_state,
    _table_to_pickle_state,
)
from .streaming import (
    _check_rank_pair,
    _checkout_private_snapshot,
    _compute_table_identity,
    _infer_rank,
    _resolve_output_schema,
)
from .table import LanceTable, Table

__all__ = ["PackedBatch", "PackedPlanDataset", "PACKED_PLAN_FORMATS"]

#: Values of the ``plan_format`` metadata key that this reader understands.
#: ``packed/1`` has no splits; ``packed/2`` adds a ``split_id`` column.
PACKED_PLAN_FORMATS = ("packed/1", "packed/2")

#: Steps that are read from the plan table in one query.
DEFAULT_STEPS_PER_READ = 1024

_CHECKPOINT_FORMAT = "lancedb.packed_plan/1"


@dataclass(frozen=True)
class PackedBatch:
    """The rows of one slot at one step of a packed plan.

    Attributes
    ----------
    step: int
        The step, counted from 0.
    slot: int
        The slot the batch belongs to.
    rows: pyarrow.RecordBatch
        The batch's rows in plan order.  A slot that the last step cannot fill
        has no rows.
    last_in_step: bool
        Whether this is the rank's last batch of the step.  Step the optimizer
        after it.
    """

    step: int
    slot: int
    rows: pa.RecordBatch
    last_in_step: bool


@dataclass(frozen=True)
class _Layout:
    num_slots: int
    num_steps: int
    split_id: Optional[int]
    base_version: Optional[int]
    base_branch: Optional[str]


def _metadata(schema: pa.Schema) -> dict[str, str]:
    return {
        key.decode("utf-8", "replace"): value.decode("utf-8", "replace")
        for key, value in (schema.metadata or {}).items()
    }


def _int_metadata(metadata: dict[str, str], key: str, minimum: int) -> int:
    raw = metadata.get(key)
    if raw is None:
        raise ValueError(f"packed plan metadata has no '{key}' key")
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"packed plan has invalid '{key}' metadata: {raw!r}") from None
    if value < minimum:
        raise ValueError(f"packed plan has invalid '{key}' metadata: {raw!r}")
    return value


def _json_list(metadata: dict[str, str], key: str, item_type: type) -> list:
    raw = metadata.get(key)
    if raw is None:
        raise ValueError(f"packed plan metadata has no '{key}' key")
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        raise ValueError(f"packed plan has invalid '{key}' metadata: {raw!r}") from None
    if not isinstance(value, list) or not all(
        isinstance(item, item_type) and not isinstance(item, bool) for item in value
    ):
        raise ValueError(
            f"packed plan '{key}' metadata must be a JSON list of "
            f"{item_type.__name__} values, got {raw!r}"
        )
    return value


def _read_layout(schema: pa.Schema, split: Union[str, int, None]) -> _Layout:
    """Check a plan table's columns and metadata, and choose its split."""
    for name in ("slot", "step"):
        if name not in schema.names:
            raise ValueError(f"packed plan must contain a '{name}' column")
        if not pa.types.is_integer(schema.field(name).type):
            raise ValueError(
                f"packed plan '{name}' column must have an integer type, "
                f"got {schema.field(name).type}"
            )
    if "row_id" not in schema.names:
        raise ValueError("packed plan must contain a 'row_id' column")
    row_id_type = schema.field("row_id").type
    if not (
        (pa.types.is_list(row_id_type) or pa.types.is_large_list(row_id_type))
        and pa.types.is_uint64(row_id_type.value_type)
    ):
        raise ValueError(
            f"packed plan 'row_id' column must be a list of uint64, got {row_id_type}"
        )

    metadata = _metadata(schema)
    has_splits = "split_id" in schema.names
    plan_format = metadata.get("plan_format")
    if plan_format is not None:
        if plan_format not in PACKED_PLAN_FORMATS:
            raise ValueError(
                f"packed plan has format {plan_format!r}; this reader reads "
                f"{' and '.join(map(repr, PACKED_PLAN_FORMATS))}"
            )
        if (plan_format == "packed/2") != has_splits:
            raise ValueError(
                f"a {plan_format!r} plan must "
                f"{'have' if plan_format == 'packed/2' else 'not have'} "
                "a 'split_id' column"
            )
    sample = metadata.get("sample", "row")
    if sample != "row":
        raise ValueError(
            f"packed plan samples are {sample!r}; only 'row' (one row id per "
            "list item) is supported"
        )

    num_slots = _int_metadata(metadata, "num_slots", minimum=1)
    split_id: Optional[int] = None
    if has_splits:
        if not pa.types.is_integer(schema.field("split_id").type):
            raise ValueError(
                "packed plan 'split_id' column must have an integer type, "
                f"got {schema.field('split_id').type}"
            )
        split_steps = _json_list(metadata, "split_steps", int)
        names = (
            _json_list(metadata, "split_names", str)
            if "split_names" in metadata
            else None
        )
        if names is not None and len(names) != len(split_steps):
            raise ValueError(
                f"packed plan defines {len(names)} split names for "
                f"{len(split_steps)} splits"
            )
        if split is None:
            raise ValueError(
                f"the plan has {len(split_steps)} splits"
                + (f" {names}" if names else "")
                + "; choose one with split="
            )
        if isinstance(split, str):
            if names is None or split not in names:
                raise ValueError(
                    f"the plan has no split named {split!r}; its splits are "
                    f"{names if names else list(range(len(split_steps)))}"
                )
            split_id = names.index(split)
        else:
            if isinstance(split, bool):
                raise TypeError("split must be a split name or number, not a bool")
            split_id = operator.index(split)
            if not 0 <= split_id < len(split_steps):
                raise ValueError(
                    f"the plan has no split {split_id}; it has {len(split_steps)}"
                )
        num_steps = split_steps[split_id]
        if num_steps < 1:
            raise ValueError(f"split {split_id} of the packed plan has no steps")
    else:
        if split is not None:
            raise ValueError("the plan has no splits; omit split=")
        num_steps = _int_metadata(metadata, "num_steps", minimum=1)

    base_version = (
        _int_metadata(metadata, "base_version", minimum=0)
        if "base_version" in metadata
        else None
    )
    base_branch = metadata.get("base_branch") or None
    return _Layout(num_slots, num_steps, split_id, base_version, base_branch)


class _PlanReader:
    """Reads the row ids of one worker's batches, a block of steps at a time.

    The rank's batches are numbered in reading order from the plan's first step,
    ``step * len(slots) + index`` for the slot at ``index``, and a worker reads
    the batches whose number leaves ``residue`` when divided by ``num_workers``.
    One query reads a block of steps for all of the worker's batches, and no two
    workers read the same plan row.
    """

    def __init__(
        self,
        plan: Table,
        layout: _Layout,
        slots: Sequence[int],
        steps_per_read: int,
        num_workers: int,
        residue: int,
    ) -> None:
        self._plan = plan
        self._num_steps = layout.num_steps
        self._steps_per_read = steps_per_read
        self._slots = slots
        self._num_workers = num_workers
        self._residue = residue
        where = [] if layout.split_id is None else [f"split_id = {layout.split_id}"]
        where.append(f"slot >= {slots[0]} AND slot <= {slots[-1]}")
        if num_workers > 1:
            where.append(
                f"(CAST(step AS BIGINT) * {len(slots)} + slot - {slots[0]}) "
                f"% {num_workers} = {residue}"
            )
        self._where = " AND ".join(where)
        self._start = self._end = 0
        self._block: dict[tuple[int, int], list[int]] = {}

    def owns(self, step: int, index: int) -> bool:
        """Whether the batch of the slot at ``index`` at ``step`` is this worker's."""
        return (step * len(self._slots) + index) % self._num_workers == self._residue

    def row_ids(self, step: int, slot: int) -> list[int]:
        if not self._start <= step < self._end:
            self._load(step)
        return self._block[(slot, step)]

    def _load(self, start: int) -> None:
        end = min(start + self._steps_per_read, self._num_steps)
        query = (
            self._plan.search()
            .where(f"{self._where} AND step >= {start} AND step < {end}")
            .select(["slot", "step", "row_id"])
            # A pinned version is all the plan's snapshot can see.
            .use_rte(False)
            .limit(None)
        )
        keys: list[tuple[int, int]] = []
        ids: list[list[int]] = []
        for batch in query.to_batches():
            column = batch.column("row_id")
            if column.null_count or pc.list_flatten(column).null_count:
                raise ValueError(
                    f"packed plan has a null row id in slots {self._slots[0]} to "
                    f"{self._slots[-1]} between steps {start} and {end - 1}"
                )
            keys.extend(
                zip(batch.column("slot").to_pylist(), batch.column("step").to_pylist())
            )
            ids.extend(column.to_pylist())
        expected = sorted(
            (slot, step)
            for step in range(start, end)
            for index, slot in enumerate(self._slots)
            if self.owns(step, index)
        )
        # A query returns the rows in no particular order.
        if sorted(keys) != expected:
            missing = sorted(set(expected) - set(keys))
            raise ValueError(
                "packed plan must have exactly one row for each slot and step; "
                f"in slots {self._slots[0]} to {self._slots[-1]} and steps "
                f"{start} to {end - 1}, found {len(keys)} rows for {len(expected)} "
                f"batches, missing (slot, step) {_summarize(missing)}"
            )
        self._start, self._end = start, end
        self._block = dict(zip(keys, ids))


def _summarize(values: Sequence[Any], limit: int = 8) -> str:
    shown = ", ".join(map(str, values[:limit]))
    return f"[{shown}{', ...' if len(values) > limit else ''}]"


def _pin_base(table: Table, version: Optional[int], branch: Optional[str]) -> Table:
    """A private handle on the base table at the plan's version, or its current one."""
    if version is None:
        return table._pin_current_snapshot()
    return _checkout_private_snapshot(table, version, branch, strict=True)


class PackedPlanDataset(IterableDataset):
    """Reads the batches of a packed plan that belong to one rank, in step order.

    A packed plan fixes every batch ahead of time.  It is a table with one row
    for each slot and step:

    | Column | Type | Meaning |
    |---|---|---|
    | ``slot`` | integer | the slot, from 0 to ``num_slots - 1`` |
    | ``step`` | integer | the step, from 0 to ``num_steps - 1`` |
    | ``row_id`` | list of uint64 | the batch's row ids, in training order |
    | ``split_id`` | integer | optional: the split, when the plan has several |

    The rows may be stored in any order.  The table's schema metadata gives the
    plan's size: ``num_slots``, and ``num_steps`` for a plan without splits or
    ``split_steps`` (a JSON list with the steps of each split) for a plan with a
    ``split_id`` column.  ``split_names`` (a JSON list) lets you choose a split by
    name.  ``base_version``, and ``base_branch`` when it is not main, record the
    version of ``table`` the row ids refer to; every read uses that version.  If
    ``plan_format`` is present it must be ``packed/1``, for a plan without splits, or
    ``packed/2``, for a plan with them.

    Rank ``r`` of ``world_size`` W owns the slots from ``r * S / W`` to
    ``(r + 1) * S / W - 1``, where S is ``num_slots``, so W must divide S.  It
    reads its slots' batches step by step: at each step, one batch for each of
    its slots, in slot order.  Each batch is a
    [PackedBatch][lancedb.packed_plan.PackedBatch].  The batches are the same for
    every world size; only how many of them a rank gets at each step changes.

    The dataset reads the plan a block of ``steps_per_read`` steps at a time, in
    one query for all of its slots, and fetches each batch's rows by row id, so
    neither the plan nor the rows are ever loaded whole.  For a large plan,
    create scalar indexes on its ``step`` and ``slot`` columns, so that each
    query reads only the rows it needs rather than scanning the whole plan.
    Both tables can be Embedded or Enterprise tables.  The plan is pinned to its
    current version when the dataset is created, so later writes to it are not
    seen; to read an earlier version, pass a handle checked out to it.  Pickling
    the dataset, as a DataLoader does for its workers, copies only how to reopen
    the two tables, never their rows, except for a table in memory, which cannot
    be reopened and is copied at its pinned version.

    With DataLoader workers, use ``batch_size=None``, because each item is already
    a batch.  The workers take turns: worker ``i`` reads every ``num_workers``-th
    batch, starting with the ``i``-th, which keeps the batches in order.  Each
    worker reads from the plan only the rows of its own batches, so no plan row is
    read twice, whatever the number of workers.

    Parameters
    ----------
    table:
        The table the plan's row ids refer to.
    plan_table:
        The packed plan.
    rank, world_size:
        This process's data-parallel rank and the number of ranks.  GPUs that
        share one batch, as in tensor or pipeline parallelism, pass the same
        rank.  When both are omitted they come from the default
        ``torch.distributed`` process group, or are 0 and 1 without one.
    split:
        The split to read, by name or number.  Required for a plan with a
        ``split_id`` column, and not allowed without one.
    columns:
        The columns of ``table`` to read.  All columns by default.
    steps_per_read:
        How many steps to read from the plan table in one query.

    Examples
    --------
    Read a plan with four slots on two ranks, resuming from a checkpoint::

        dataset = PackedPlanDataset(
            table, plan, rank=rank, world_size=2, columns=["image", "label"]
        )
        dataset.load_state_dict(checkpoint["data"])
        for batch in dataset:
            loss = model(batch.rows)
            if batch.last_in_step:
                optimizer.step()
                checkpoint["data"] = dataset.state_dict()
    """

    def __init__(
        self,
        table: Table,
        plan_table: Table,
        *,
        rank: Optional[int] = None,
        world_size: Optional[int] = None,
        split: Union[str, int, None] = None,
        columns: Optional[Sequence[str]] = None,
        steps_per_read: int = DEFAULT_STEPS_PER_READ,
    ):
        super().__init__()
        for name, value in (("table", table), ("plan_table", plan_table)):
            if not isinstance(value, Table):
                raise TypeError(
                    f"{name} must be a LanceDB Table, got {type(value).__name__}"
                )
        _check_rank_pair(rank, world_size)
        if rank is None and world_size is None:
            rank, world_size = _infer_rank() or (0, 1)
        else:
            rank = 0 if rank is None else operator.index(rank)
            world_size = 1 if world_size is None else operator.index(world_size)
        if world_size < 1 or not 0 <= rank < world_size:
            raise ValueError(
                f"rank ({rank}) must be at least 0 and less than "
                f"world_size ({world_size})"
            )
        if isinstance(steps_per_read, bool) or operator.index(steps_per_read) < 1:
            raise ValueError("steps_per_read must be a positive integer")
        if columns is not None and isinstance(columns, str):
            raise TypeError("columns must be a sequence of column names")

        plan_version: Optional[int] = None
        plan_branch: Optional[str] = None
        if _is_persisted_plan(plan_table):
            # Pin before reading metadata, so the layout, every read and every
            # worker's copy all come from one snapshot of the plan.
            plan_table = plan_table._pin_current_snapshot()
            plan_version = plan_table.version
            plan_branch = plan_table.current_branch()
        elif isinstance(plan_table, LanceTable):
            # A plan in memory cannot be reopened by reference, but it is still
            # read from one snapshot: writes through the caller's handle after
            # this point must not change the batches.
            plan_table = plan_table._pin_current_snapshot()
        layout = _read_layout(plan_table.schema, split)
        if layout.num_slots % world_size:
            raise ValueError(
                f"world_size ({world_size}) must divide the plan's "
                f"{layout.num_slots} slots"
            )
        base = _pin_base(table, layout.base_version, layout.base_branch)
        share = layout.num_slots // world_size

        self._plan_table = plan_table
        self._plan_version = plan_version
        self._plan_branch = plan_branch
        self._layout = layout
        self._base = base
        self._base_pin = (base.version, base.current_branch())
        # Which tables the checkpoint belongs to: their backend and name, and the
        # generation of the pinned version, so a checkpoint cannot resume against
        # another table, a same-named one elsewhere, or a recreated one.
        self._tables_identity = {
            name: dict(
                zip(("table", "generation"), _compute_table_identity(t, t.version))
            )
            for name, t in (("base", base), ("plan", plan_table))
        }
        self._rank = rank
        self._world_size = world_size
        self._slots = tuple(range(rank * share, (rank + 1) * share))
        self._columns = None if columns is None else list(columns)
        self._steps_per_read = operator.index(steps_per_read)
        self._empty_schema: Optional[pa.Schema] = None
        # The next batch to read: its step, and its slot, or None at the start
        # of a step.
        self._next_step = 0
        self._next_slot: Optional[int] = None

    @property
    def num_slots(self) -> int:
        """Slots of every step of the plan."""
        return self._layout.num_slots

    @property
    def num_steps(self) -> int:
        """Steps of the plan, or of the chosen split."""
        return self._layout.num_steps

    @property
    def slots(self) -> tuple[int, ...]:
        """The slots this rank reads."""
        return self._slots

    def __iter__(self) -> Iterator[PackedBatch]:
        """Yield this rank's batches from the current position to the end.

        Without DataLoader workers the position advances as batches are
        yielded, so iterating again continues where the last iteration stopped.
        """
        _ensure_tables_open(self._base, self._plan_table)
        worker = get_worker_info()
        num_workers, worker_id = (
            (1, 0) if worker is None else (worker.num_workers, worker.id)
        )
        start_step = self._next_step
        first = 0 if self._next_slot is None else self._slots.index(self._next_slot)
        # The first batch to read goes to worker 0, the next to worker 1, and so on.
        start = start_step * len(self._slots) + first
        reader = _PlanReader(
            self._plan_table,
            self._layout,
            self._slots,
            self._steps_per_read,
            num_workers,
            (start + worker_id) % num_workers,
        )
        for step in range(start_step, self._layout.num_steps):
            for index in range(first if step == start_step else 0, len(self._slots)):
                if not reader.owns(step, index):
                    continue
                slot = self._slots[index]
                rows = self._fetch(slot, step, reader.row_ids(step, slot))
                batch = PackedBatch(step, slot, rows, index == len(self._slots) - 1)
                if worker is None:
                    self._next_step, self._next_slot = self._position_after(batch)
                yield batch

    def _fetch(self, slot: int, step: int, ids: list[int]) -> pa.RecordBatch:
        if not ids:
            return self._empty_rows()
        # Read the pinned version of the base, not rows still in a write log.
        query = self._base.take_row_ids(ids, with_row_id=True).use_rte(False)
        if self._columns is not None:
            query = query.select(self._columns)
        batches = list(query.to_batches())
        rows = pa.Table.from_batches(batches) if batches else None
        found = [] if rows is None else rows.column("_rowid").to_pylist()
        # A take leaves out missing rows. Never skip them: the ranks would no
        # longer train on the plan's batches.
        if found != ids:
            missing = sorted(set(ids) - set(found))
            raise ValueError(
                f"slot {slot}, step {step}: read {len(found)} of {len(ids)} rows of "
                f"{self._base.name} at version {self._base_pin[0]}; missing row ids "
                f"{_summarize(missing)}"
            )
        return _single_batch(rows.drop_columns(["_rowid"]))

    def _empty_rows(self) -> pa.RecordBatch:
        if self._empty_schema is None:
            # Resolves nested paths such as "nested.z" the way a take does.
            self._empty_schema = _resolve_output_schema(
                self._base, self._columns, base_only=True
            )
        return pa.RecordBatch.from_pylist([], schema=self._empty_schema)

    def _position_after(self, batch: PackedBatch) -> tuple[int, Optional[int]]:
        if batch.slot not in self._slots:
            raise ValueError(
                f"batch of slot {batch.slot} is not one of this rank's slots "
                f"{list(self._slots)}"
            )
        if batch.last_in_step:
            return batch.step + 1, None
        return batch.step, self._slots[self._slots.index(batch.slot) + 1]

    def _identity(self) -> dict[str, Any]:
        return {
            "plan": self._plan_table.name,
            "plan_version": self._plan_version,
            "plan_branch": self._plan_branch,
            "split": self._layout.split_id,
            "num_slots": self._layout.num_slots,
            "num_steps": self._layout.num_steps,
            "base_version": self._base_pin[0],
            "base_branch": self._base_pin[1],
            "tables": self._tables_identity,
        }

    def state_dict(self, after: Optional[PackedBatch] = None) -> dict[str, Any]:
        """The position to resume from: after ``after``, or after the last batch
        this process yielded.

        With DataLoader workers the batches are read in the workers, so this
        process's position does not move; pass the last batch the training loop
        finished as ``after``.  A position saved after a batch with
        ``last_in_step`` can be loaded at any world size; one saved in the middle
        of a step only with the same world size and rank.
        """
        step, slot = (
            (self._next_step, self._next_slot)
            if after is None
            else self._position_after(after)
        )
        return {
            "format": _CHECKPOINT_FORMAT,
            **self._identity(),
            "world_size": self._world_size,
            "rank": self._rank,
            "next_step": step,
            "next_slot": slot,
        }

    def load_state_dict(self, state: dict[str, Any]) -> None:
        """Continue from a position that ``state_dict`` saved.

        Call it before iterating, or before the DataLoader starts its workers.
        The position must have been saved with the same plan and base tables, at
        the same versions, and the same split: a checkpoint of another table, of a
        same-named table in another database, or of a table dropped and created
        again raises ``ValueError``.
        """
        if state.get("format") != _CHECKPOINT_FORMAT:
            raise ValueError(
                f"not a packed plan checkpoint: format is {state.get('format')!r}"
            )
        ours = self._identity()
        saved = {key: state.get(key) for key in ours}
        if saved != ours:
            differing = ", ".join(key for key in ours if saved[key] != ours[key])
            raise ValueError(
                f"the checkpoint is of plan {saved}, not {ours}; it differs in "
                f"{differing}"
            )
        step, slot = state["next_step"], state["next_slot"]
        if not 0 <= step <= self._layout.num_steps:
            raise ValueError(
                f"next_step={step} is not in a plan of {self._layout.num_steps} steps"
            )
        if slot is not None:
            if (
                state.get("world_size") != self._world_size
                or state.get("rank") != self._rank
                or slot not in self._slots
                or step == self._layout.num_steps
            ):
                raise ValueError(
                    f"the checkpoint was saved in the middle of step {step}, before "
                    f"slot {slot}, by rank {state.get('rank')} of "
                    f"{state.get('world_size')}; load it with the same rank and "
                    "world_size, or save after a batch with last_in_step to change "
                    "world_size"
                )
        self._next_step, self._next_slot = step, slot

    def __getstate__(self) -> dict[str, Any]:
        state = self.__dict__.copy()
        # Reopen state only: neither table's rows are copied.
        state["_base"] = _table_to_pickle_state(
            self._base, preserve_memory_row_ids=True
        )
        state["_plan_table"] = _plan_to_pickle_state(
            self._plan_table, self._plan_version, self._plan_branch
        )
        return state

    def __setstate__(self, state: dict[str, Any]) -> None:
        state = dict(state)
        base_state = state.pop("_base")
        plan_table, _, _ = _plan_from_pickle_state(state.pop("_plan_table"))
        self.__dict__.update(state)
        base = _table_from_pickle_state(base_state)
        if base_state["kind"] != "memory":
            # A table in memory is rebuilt from the pinned rows themselves.
            base = _checkout_private_snapshot(base, *self._base_pin, strict=True)
        self._base = base
        self._plan_table = plan_table
