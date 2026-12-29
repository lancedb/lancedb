# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""StreamingDataLoader with workers that keep running between epochs."""

import itertools
import os
from types import SimpleNamespace

import lancedb
import pyarrow as pa
import pytest
from lancedb.permutation import permutation_builder
from utils import TableServer, mock_remote_table

torch = pytest.importorskip("torch")

from lancedb.streaming import StreamingDataLoader, StreamingDataset  # noqa: E402

NUM_ROWS = 96
NUM_WORKERS = 2
BATCH_SIZE = 4
OPTIONS = {"num_splits": 4, "shuffle_seed": 7, "columns": ["id"]}
PACKED = {
    "columns": ["tokens"],
    "pack_sequences": 8,
    "eos_id": 1,
    "pad_id": 0,
    "blocks_per_epoch": 32,
}


def _data(start=0, stop=NUM_ROWS):
    ids = range(start, stop)
    return pa.table({"id": ids, "tokens": [[i + 2] * (i % 5 + 1) for i in ids]})


@pytest.fixture
def table(tmp_path):
    return lancedb.connect(tmp_path).create_table("t", _data())


def _loader(dataset, **kwargs):
    kwargs = {"num_workers": NUM_WORKERS, "persistent_workers": True, **kwargs}
    return StreamingDataLoader(dataset, batch_size=BATCH_SIZE, **kwargs)


def _values(batch):
    return batch["input_ids" if "input_ids" in batch else "id"].tolist()


def _read(loader):
    return [_values(batch) for batch in loader]


def _pids(loader):
    return [worker.pid for worker in loader._iterator._workers]


def _new_workers(table, **options):
    """The batches of a new dataset read by new workers, simulated in this process."""
    by_worker = []
    for worker_id in range(NUM_WORKERS):
        info = SimpleNamespace(id=worker_id, num_workers=NUM_WORKERS)
        dataset = StreamingDataset(table, worker_info_override=info, **options)
        by_worker.append(_read(torch.utils.data.DataLoader(dataset, BATCH_SIZE)))
    turns = itertools.zip_longest(*by_worker)
    return [batch for turn in turns for batch in turn if batch is not None]


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"shuffle": False},
        {"reshuffle_splits_per_epoch": False},
        {"filter": "id % 2 = 0"},
        {"rank": 1, "world_size": 2},
        {"block_size": 8},
        {"block_size": 4, "filter": "id % 2 = 0", "reshuffle_blocks_per_epoch": False},
        PACKED,
        {**PACKED, "blocks_per_epoch": "auto", "block_size": 8},
    ],
    ids=lambda options: "-".join(options) or "default",
)
def test_epochs_match_new_workers(table, options):
    options = {**OPTIONS, **options}
    loader = _loader(StreamingDataset(table, **options))
    pids = set()
    for epoch in range(3):
        loader.set_epoch(epoch)
        assert _read(loader) == _new_workers(table, epoch=epoch, **options)
        pids.update(_pids(loader))
    assert len(pids) == NUM_WORKERS


def test_epochs_match_restarted_workers(table):
    persistent = _loader(StreamingDataset(table, **OPTIONS))
    orders = []
    for epoch in range(3):
        persistent.set_epoch(epoch)
        orders.append(_read(persistent))
        dataset = StreamingDataset(table, epoch=epoch, **OPTIONS)
        assert orders[-1] == _read(_loader(dataset, persistent_workers=False))
    assert orders[0] != orders[1] != orders[2]


@pytest.mark.parametrize("options", [{}, {"block_size": 8}, PACKED])
def test_checkpoints_resume_exactly(table, options):
    options = {**OPTIONS, **options}
    dataset = StreamingDataset(table, **options)
    loader = _loader(dataset)
    _read(loader)

    # Save at the start of the epoch, whenever both workers returned a batch, and
    # at the end.
    loader.set_epoch(1)
    states = [dataset.state_dict()]
    batches = []
    for step, batch in enumerate(loader, start=1):
        batches.append(_values(batch))
        if step % NUM_WORKERS == 0:
            states.append(dataset.state_dict())
    assert len(states) == len(batches) // NUM_WORKERS + 1
    loader.set_epoch(2)
    next_epoch = _read(loader)

    resumed = StreamingDataset(table, epoch=1, **options)
    resumed_loader = _loader(resumed)
    for index in (1, 0, len(states) - 1, len(states) - 2):
        resumed.load_state_dict(states[index])
        # A training loop sets the epoch that it resumes too.
        resumed_loader.set_epoch(1)
        assert _read(resumed_loader) == batches[index * NUM_WORKERS :]
    resumed_loader.set_epoch(2)
    assert _read(resumed_loader) == next_epoch


def test_finished_epoch_yields_nothing_again(table):
    loader = _loader(StreamingDataset(table, **OPTIONS))
    assert len(_read(loader)) == NUM_ROWS // BATCH_SIZE
    pids = _pids(loader)
    assert _read(loader) == []
    loader.set_epoch(0)
    assert _read(loader) == []
    loader.set_epoch(1)
    assert _read(loader) == _new_workers(table, epoch=1, **OPTIONS)
    assert _pids(loader) == pids


def test_leaving_an_epoch_early(table):
    loader = _loader(StreamingDataset(table, **OPTIONS))
    expected = _new_workers(table, **OPTIONS)

    first = [_values(batch) for batch in itertools.islice(loader, NUM_WORKERS)]
    pids = _pids(loader)
    # Batches that the workers had already prefetched are read again, not lost.
    second = [_values(batch) for batch in itertools.islice(loader, NUM_WORKERS)]
    assert first + second == expected[: 2 * NUM_WORKERS]

    loader.set_epoch(1)
    assert _read(loader) == _new_workers(table, epoch=1, **OPTIONS)
    assert _pids(loader) == pids


def test_set_epoch_requires_a_finished_iterator(table):
    in_process = {"num_workers": 0, "persistent_workers": False}
    loader = _loader(StreamingDataset(table, **OPTIONS), **in_process)
    iterator = iter(loader)
    next(iterator)
    loader.set_epoch(0)
    with pytest.raises(RuntimeError, match="while an iterator is running"):
        loader.set_epoch(1)
    iterator._shutdown_workers()

    loader.set_epoch(1)
    dataset = StreamingDataset(table, epoch=1, **OPTIONS)
    assert _read(loader) == _read(_loader(dataset, **in_process))


class _FailWhile:
    """A collate function that fails while a file exists."""

    def __init__(self, path):
        self.path = path

    def __call__(self, samples):
        if os.path.exists(self.path):
            raise ValueError("bad batch")
        return torch.utils.data.default_collate(samples)


def test_workers_are_replaced_after_an_error(table, tmp_path):
    marker = tmp_path / "fail"
    dataset = StreamingDataset(table, **OPTIONS)
    loader = _loader(dataset, collate_fn=_FailWhile(str(marker)))
    _read(loader)
    pids = _pids(loader)

    loader.set_epoch(1)
    marker.touch()
    iterator = iter(loader)
    with pytest.raises(ValueError, match="bad batch"):
        next(iterator)
    iterator._shutdown_workers()
    with pytest.raises(RuntimeError, match="checkpointing is invalid"):
        dataset.state_dict()
    marker.unlink()

    loader.set_epoch(2)
    assert _read(loader) == _new_workers(table, epoch=2, **OPTIONS)
    assert not set(pids) & set(_pids(loader))


@pytest.mark.parametrize("options", [{}, {"block_size": 4}])
def test_remote_table(tmp_path, options):
    options = {**OPTIONS, **options}
    table = lancedb.connect(tmp_path).create_table("t", pa.table({"id": range(32)}))
    with mock_remote_table(TableServer(table)) as remote:
        dataset = StreamingDataset(remote, **options)
        loader = _loader(dataset)
        pids = set()
        for epoch in range(3):
            loader.set_epoch(epoch)
            expected = _new_workers(remote, epoch=epoch, **options)
            iterator = iter(loader)
            batches = [_values(next(iterator)) for _ in range(NUM_WORKERS)]
            state = dataset.state_dict()
            assert batches + _read(iterator) == expected
            assert _read(loader) == []
            pids.update(_pids(loader))
        assert len(pids) == NUM_WORKERS

        resumed = StreamingDataset(remote, epoch=2, **options)
        resumed.load_state_dict(state)
        assert _read(_loader(resumed)) == expected[NUM_WORKERS:]


def test_in_memory_table():
    table = lancedb.connect("memory://").create_table("t", _data())
    table.delete("id < 16")
    loader = _loader(StreamingDataset(table, **OPTIONS))
    for epoch in range(3):
        loader.set_epoch(epoch)
        assert _read(loader) == _new_workers(table, epoch=epoch, **OPTIONS)


class _CountingFactory:
    """A connection factory that records each call in a file."""

    def __init__(self, uri, log):
        self.uri = uri
        self.log = log

    def __call__(self, name):
        with open(self.log, "a") as f:
            f.write(f"{os.getpid()}\n")
        return lancedb.connect(self.uri).open_table(name)


@pytest.mark.parametrize("options", [{}, {"block_size": 8}])
def test_workers_open_the_table_once(table, tmp_path, options):
    log = tmp_path / "opened"
    factory = _CountingFactory(str(tmp_path), str(log))
    dataset = StreamingDataset(table, connection_factory=factory, **OPTIONS, **options)
    loader = _loader(dataset)

    def opened_by_workers():
        pids = {str(pid) for pid in _pids(loader)}
        return [pid for pid in log.read_text().split() if pid in pids]

    _read(loader)
    opened = opened_by_workers()
    assert len(set(opened)) == NUM_WORKERS
    for epoch in (1, 2):
        loader.set_epoch(epoch)
        assert len(_read(loader)) == NUM_ROWS // BATCH_SIZE
    assert opened_by_workers() == opened


def test_epochs_keep_the_table_version(table):
    loader = _loader(StreamingDataset(table, **OPTIONS))
    expected = [_new_workers(table, epoch=epoch, **OPTIONS) for epoch in range(3)]
    for epoch in range(3):
        table.add(_data(1000, 1008))
        loader.set_epoch(epoch)
        assert _read(loader) == expected[epoch]


def test_epoch_after_resuming_across_compaction(tmp_path):
    table = lancedb.connect(tmp_path).create_table("t", _data(0, 48))
    table.add(_data(48, 96))
    old = StreamingDataset(table, **OPTIONS)
    old_loader = _loader(old, persistent_workers=False)
    iterator = iter(old_loader)
    for _ in range(NUM_WORKERS):
        next(iterator)
    state = old.state_dict()
    remaining = _read(iterator)
    table.optimize()

    dataset = StreamingDataset(table, **OPTIONS)
    loader = _loader(dataset)
    _read(loader)
    dataset.load_state_dict(state)
    assert _read(loader) == remaining
    loader.set_epoch(1)
    assert dataset.state_dict()["table_version"] == table.version
    assert _read(loader) == _new_workers(table, epoch=1, **OPTIONS)


@pytest.mark.parametrize("kind", ["permutation_table", "split_strategy"])
def test_custom_plans_have_one_order(table, kind):
    def split(builder):
        return builder.split_random(fixed=4, seed=3)

    if kind == "permutation_table":
        options = {kind: split(permutation_builder(table)).execute()}
    else:
        options = {kind: split, "num_splits": 4}
    options["columns"] = ["id"]
    dataset = StreamingDataset(table, **options)
    loader = _loader(dataset)
    expected = _new_workers(table, **options)
    states = []
    for epoch in range(3):
        loader.set_epoch(epoch)
        iterator = iter(loader)
        batches = [_values(next(iterator)) for _ in range(NUM_WORKERS)]
        states.append(dataset.state_dict())
        assert batches + _read(iterator) == expected

    resumed = StreamingDataset(table, **options)
    resumed_loader = _loader(resumed)
    resumed_loader.set_epoch(states[1]["epoch"])
    resumed.load_state_dict(states[1])
    for epoch, remaining in ((1, expected[NUM_WORKERS:]), (2, expected)):
        resumed_loader.set_epoch(epoch)
        assert _read(resumed_loader) == remaining
