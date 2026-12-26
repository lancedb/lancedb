# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Training reads must not return rows of a table that replaced the planned one.

Version numbers start over when a table is dropped and created again, so the
version in a permutation or dataset names other rows afterwards.
"""

import pickle

import lancedb
import pyarrow as pa
import pytest
from lancedb.exceptions import SnapshotVerificationError
from lancedb.permutation import Permutation, permutation_builder

from utils import TableServer, mock_remote_table

torch = pytest.importorskip("torch")

from lancedb.streaming import StreamingDataset  # noqa: E402

ROWS = 32
# Ids in the replacement table start here, so its rows can be told apart.
REPLACEMENT = 1000
CREATED_AGAIN = "created again"


def _rows(first=0):
    return pa.table({"id": pa.array(range(first, first + ROWS), pa.int64())})


class _Embedded:
    def __init__(self, path):
        self._db = lancedb.connect(path)
        self._db.create_table("t", _rows())

    def open(self):
        return self._db.open_table("t")

    def recreate(self):
        self._db.drop_table("t")
        self._db.create_table("t", _rows(REPLACEMENT))


class _Remote:
    def __init__(self, path, server, table):
        self.server = server
        self._table = table
        self.replacement = lancedb.connect(path / "again").create_table(
            "t", _rows(REPLACEMENT)
        )

    def open(self):
        # A client that has not seen the table yet, like one in a new worker.
        return pickle.loads(pickle.dumps(self._table))

    def recreate(self):
        self.server.table = self.replacement


@pytest.fixture
def remote(tmp_path):
    table = lancedb.connect(tmp_path / "first").create_table("t", _rows())
    server = TableServer(table)
    with mock_remote_table(server) as client:
        yield _Remote(tmp_path, server, client)


@pytest.fixture(params=["embedded", "remote"])
def source(request, tmp_path):
    if request.param == "embedded":
        return _Embedded(tmp_path)
    return request.getfixturevalue("remote")


def _row_plan(table):
    return permutation_builder(table).execute()


def _window_plan(table):
    return permutation_builder(table).windows(4).execute()


def _read(table, plan):
    permutation = Permutation.from_tables(table, plan).with_format("arrow")
    ids = []
    for batch in permutation.iter(4, skip_last_batch=False):
        for entry in batch.column("id").to_pylist():
            ids += entry if isinstance(entry, list) else [entry]
    return ids


# How a StreamingDataset reads its table.
MODES = {
    "rows": {},
    "blocks": {"block_size": 4},
    "filtered_blocks": {"block_size": 4, "filter": "id >= 0"},
}


def _dataset(table, mode):
    return StreamingDataset(table, num_splits=2, shuffle_seed=1, **MODES[mode])


def _worker_ids(dataset):
    loader = torch.utils.data.DataLoader(
        dataset, batch_size=4, num_workers=2, multiprocessing_context="spawn"
    )
    return [i for batch in loader for i in batch["id"].tolist()]


@pytest.mark.parametrize("make_plan", [_row_plan, _window_plan])
def test_plan_for_a_recreated_table_is_rejected(source, make_plan):
    plan = make_plan(source.open())
    assert _read(source.open(), plan) == list(range(ROWS))
    assert b"base_snapshot" in plan.schema.metadata

    source.recreate()
    with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
        _read(source.open(), plan)


@pytest.mark.parametrize("make_plan", [_row_plan, _window_plan])
def test_plan_from_an_earlier_release_still_reads(source, make_plan):
    data = make_plan(source.open()).to_arrow()
    metadata = {
        key: value
        for key, value in data.schema.metadata.items()
        if key not in (b"base_snapshot", b"base_commit")
    }
    assert b"base_version" in metadata
    old = lancedb.connect("memory://").create_table(
        "old", data.replace_schema_metadata(metadata)
    )
    assert _read(source.open(), old) == list(range(ROWS))
    # It has nothing to compare, so this is not noticed.
    source.recreate()
    assert _read(source.open(), old) == list(range(REPLACEMENT, REPLACEMENT + ROWS))


@pytest.mark.parametrize("mode", MODES)
def test_dataset_reads_in_worker_processes(source, mode):
    assert sorted(_worker_ids(_dataset(source.open(), mode))) == list(range(ROWS))


@pytest.mark.parametrize("mode", MODES)
def test_new_worker_process_rejects_a_recreated_table(source, mode):
    dataset = _dataset(source.open(), mode)
    source.recreate()
    if mode == "filtered_blocks":
        # These read the table while the worker starts, so the worker prints the
        # error and does not start.
        error = pytest.raises(RuntimeError, match="exited unexpectedly")
    else:
        error = pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN)
    with error:
        _worker_ids(dataset)


@pytest.mark.parametrize("mode", MODES)
def test_replacement_during_an_epoch_is_rejected(remote, mode):
    before = len(remote.server.query_bodies)
    assert sorted(row["id"] for row in _dataset(remote.open(), mode)) == list(
        range(ROWS)
    )
    queries = len(remote.server.query_bodies) - before
    original = remote.server.table
    for after in range(1, queries):
        remote.server.table = original
        remote.server.replace_after(after, remote.replacement)
        with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
            for row in _dataset(remote.open(), mode):
                assert row["id"] < REPLACEMENT


@pytest.mark.parametrize("mode", MODES)
def test_response_without_a_snapshot_is_rejected(remote, mode):
    dataset = _dataset(remote.open(), mode)
    remote.server.reports_snapshot = False
    with pytest.raises(SnapshotVerificationError, match="did not say"):
        list(dataset)


@pytest.mark.parametrize("mode", MODES)
def test_server_that_never_reports_a_snapshot(remote, mode):
    remote.server.reports_snapshot = False
    dataset = _dataset(remote.open(), mode)
    assert sorted(row["id"] for row in dataset) == list(range(ROWS))


def test_dataset_pickled_by_an_earlier_release(source):
    dataset = _dataset(source.open(), "blocks")
    del dataset._pinned_snapshot
    assert sorted(_worker_ids(dataset)) == list(range(ROWS))


def test_lance_dataset_of_a_recreated_table_is_not_used(tmp_path):
    """Filtered blocks open the table a second time, by version number."""
    pytest.importorskip("lance")
    source = _Embedded(tmp_path)
    dataset = _dataset(source.open(), "filtered_blocks")
    pinned = dataset._open_pinned_table()
    assert dataset._pinned_lance_dataset(pinned) is not None
    del dataset._pinned_lance_ds_cache

    source.recreate()
    assert dataset._pinned_lance_dataset(pinned) is None
