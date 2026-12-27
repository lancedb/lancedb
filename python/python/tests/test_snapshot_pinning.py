# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Training reads must not return rows of a table that replaced the planned one.

Version numbers start over when a table is dropped and created again, so the
version in a permutation or dataset names other rows afterwards.
"""

import pickle

import lancedb
import numpy as np
import pyarrow as pa
import pytest
from lancedb.exceptions import SnapshotVerificationError
from lancedb.permutation import Permutation, Permutations, permutation_builder

from utils import TableServer, mock_remote_table

torch = pytest.importorskip("torch")

from lancedb.streaming import StreamingDataLoader, StreamingDataset  # noqa: E402

ROWS = 32
# Ids in the replacement table start here, so its rows can be told apart.
REPLACEMENT = 1000
CREATED_AGAIN = "created again, or is now stored at a different location"
OTHER_ACCESS = "same kind of access"


def _rows(first=0):
    return pa.table({"id": pa.array(range(first, first + ROWS), pa.int64())})


class _Embedded:
    def __init__(self, path):
        self._db = self._connect(path)
        self._db.create_table("t", _rows())

    def _connect(self, path):
        return lancedb.connect(path)

    def open(self):
        return self._db.open_table("t")

    def recreate(self):
        self._db.drop_table("t")
        self._db.create_table("t", _rows(REPLACEMENT))


class _Namespace(_Embedded):
    """A namespace opens the table and also runs its queries."""

    def _connect(self, path):
        return lancedb.connect_namespace(
            "dir",
            {"root": str(path)},
            namespace_client_pushdown_operations=["QueryTable"],
        )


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


def _row_plan(table, strict=False):
    return permutation_builder(table).strict_snapshot(strict).execute()


def _window_plan(table, strict=False):
    return permutation_builder(table).windows(4).strict_snapshot(strict).execute()


def _read(table, plan, strict=False):
    return _ids(Permutation.from_tables(table, plan, strict_snapshot=strict))


def _ids(permutation):
    permutation = permutation.with_format("arrow")
    ids = []
    for batch in permutation.iter(4, skip_last_batch=False):
        for entry in batch.column("id").to_pylist():
            ids += entry if isinstance(entry, list) else [entry]
    return ids


def test_shared_window_rows_of_a_recreated_table_are_rejected(source):
    """A batch that holds the rows of overlapping windows once."""
    plan = permutation_builder(source.open()).windows(4, stride=1).execute()

    def read():
        windows = Permutation.from_tables(source.open(), plan).with_shared_rows()
        batch = windows.with_format("arrow").take_offsets([0, 1])
        return batch.rows.column("id").to_pylist()

    assert read() == list(range(5))
    source.recreate()
    with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
        read()


@pytest.fixture(params=["embedded plan", "remote plan"])
def across(request, tmp_path):
    """Handles to plan with and to read with. Both reach the same storage, one of
    them through a server that identifies the snapshot in another way."""
    embedded = lancedb.connect(tmp_path).create_table("t", _rows())
    with mock_remote_table(TableServer(embedded)) as client:
        handles = (embedded, client)
        yield handles if request.param == "embedded plan" else handles[::-1]


@pytest.mark.parametrize("make_plan", [_row_plan, _window_plan])
def test_plan_read_through_the_other_kind_of_access(across, make_plan, tmp_path):
    planned, base = across
    plan = make_plan(planned, strict=True)
    assert _read(planned, plan, strict=True) == list(range(ROWS))
    assert _read(base, plan) == list(range(ROWS))
    lancedb.connect(tmp_path).open_table("t").add(_rows(REPLACEMENT))
    assert _read(base, plan) == list(range(ROWS))
    with pytest.raises(SnapshotVerificationError, match=OTHER_ACCESS):
        _read(base, plan, strict=True)


@pytest.mark.parametrize("make_plan", [_row_plan, _window_plan])
def test_dataset_with_a_plan_from_the_other_kind_of_access(across, make_plan):
    planned, base = across
    plan = make_plan(planned)
    default, strict = (
        StreamingDataset(base, permutation_table=plan, strict_snapshot=strict)
        for strict in (False, True)
    )
    assert sorted(_worker_ids(default, num_workers=1)) == list(range(ROWS))
    with pytest.raises(SnapshotVerificationError, match=OTHER_ACCESS):
        _worker_ids(strict, num_workers=1)


class _OpenTable:
    """A connection factory that can be pickled and told what to open."""

    def __init__(self, table):
        self.table = table

    def __call__(self, name):
        return self.table


@pytest.mark.parametrize("mode", ["blocks", "filtered_blocks"])
def test_blocks_reopened_through_the_other_kind_of_access(across, mode):
    planned, base = across
    default, strict = (
        _dataset(
            planned,
            mode,
            connection_factory=_OpenTable(planned),
            strict_snapshot=strict,
        )
        for strict in (False, True)
    )
    for dataset in (default, strict):
        dataset._connection_factory.table = base
    assert sorted(_worker_ids(default)) == list(range(ROWS))
    with pytest.raises(SnapshotVerificationError, match=OTHER_ACCESS):
        list(strict)


# How a StreamingDataset reads its table.
MODES = {
    "rows": {},
    "blocks": {"block_size": 4},
    "filtered_blocks": {"block_size": 4, "filter": "id >= 0"},
}


def _dataset(table, mode, **kwargs):
    return StreamingDataset(
        table, num_splits=2, shuffle_seed=1, **MODES[mode], **kwargs
    )


def _worker_ids(dataset, num_workers=2):
    loader = torch.utils.data.DataLoader(
        dataset,
        batch_size=4,
        num_workers=num_workers,
        multiprocessing_context="spawn",
    )
    return [i for batch in loader for i in np.ravel(batch["id"]).tolist()]


def _offset_plan(table):
    """Windows whose columns each have their own offsets."""
    return (
        permutation_builder(table).windows(offsets={"id": [0, 1]}, stride=2).execute()
    )


@pytest.mark.parametrize("make_plan", [_row_plan, _window_plan, _offset_plan])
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
def test_next_epoch_of_a_recreated_table_is_rejected(source, mode):
    """The rows are planned again for each epoch, and must be the same ones."""
    dataset = _dataset(source.open(), mode)
    loader = StreamingDataLoader(dataset, batch_size=4)

    def read(epoch):
        loader.set_epoch(epoch)
        return sorted(i for batch in loader for i in batch["id"].tolist())

    assert read(0) == read(1) == list(range(ROWS))
    source.recreate()
    with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
        read(2)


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
def test_response_without_a_snapshot(remote, mode):
    """As when some servers, or a proxy, do not send the snapshot header."""
    dataset = _dataset(remote.open(), mode)
    strict = _dataset(remote.open(), mode, strict_snapshot=True)
    confirmed = _dataset(remote.open(), mode, strict_snapshot=True)
    assert sorted(row["id"] for row in confirmed) == list(range(ROWS))

    remote.server.reports_snapshot = False
    assert sorted(row["id"] for row in dataset) == list(range(ROWS))
    with pytest.raises(SnapshotVerificationError, match="did not say"):
        list(strict)


def test_strict_mode_reaches_worker_processes(remote):
    datasets = [
        _dataset(remote.open(), "blocks", strict_snapshot=strict)
        for strict in (False, True)
    ]
    remote.server.reports_snapshot = False
    assert sorted(_worker_ids(datasets[0])) == list(range(ROWS))
    with pytest.raises(SnapshotVerificationError, match="did not say"):
        _worker_ids(datasets[1])


@pytest.mark.parametrize("make_plan", [_row_plan, _window_plan])
def test_strict_permutation(remote, make_plan):
    plan = make_plan(remote.open(), strict=True)
    assert _read(remote.open(), plan, strict=True) == list(range(ROWS))
    default = Permutation.from_tables(remote.open(), plan)
    strict = Permutation.from_tables(remote.open(), plan, strict_snapshot=True)
    split = Permutations(remote.open(), plan, strict_snapshot=True)
    default, strict, split = pickle.loads(pickle.dumps((default, strict, split)))

    remote.server.reports_snapshot = False
    assert _ids(default) == list(range(ROWS))
    with pytest.raises(SnapshotVerificationError, match="did not say"):
        _ids(strict)
    with pytest.raises(SnapshotVerificationError, match="did not say"):
        split[0]
    with pytest.raises(SnapshotVerificationError, match="none was identified"):
        make_plan(remote.open(), strict=True)
    unidentified = make_plan(remote.open())
    assert _read(remote.open(), unidentified) == list(range(ROWS))
    with pytest.raises(SnapshotVerificationError, match="none was identified"):
        _read(remote.open(), unidentified, strict=True)


@pytest.mark.parametrize("mode", MODES)
def test_strict_dataset_needs_a_snapshot(remote, mode):
    remote.server.reports_snapshot = False
    in_memory = lancedb.connect("memory://").create_table("t", _rows())
    for table in (remote.open(), in_memory):
        with pytest.raises(SnapshotVerificationError, match="none was identified"):
            _dataset(table, mode, strict_snapshot=True)


@pytest.fixture(params=["embedded", "namespace", "remote"])
def identity_source(request, tmp_path):
    if request.param == "namespace":
        return _Namespace(tmp_path)
    if request.param == "embedded":
        return _Embedded(tmp_path)
    return request.getfixturevalue("remote")


IDENTITY_READS = {
    "take_range": lambda p: p.take_range(0, 4),
    "take_offsets": lambda p: p.take_offsets([0, 1, 2, 3]),
    "iter": lambda p: next(p.iter(32, skip_last_batch=False)),
}


def _identity(source, checkout=False):
    table = source.open()
    if checkout:
        table.checkout(table.version)
    return Permutation.identity(table).with_format("arrow")


@pytest.mark.parametrize("read", IDENTITY_READS.values(), ids=IDENTITY_READS)
@pytest.mark.parametrize("checkout", [False, True])
@pytest.mark.parametrize("bounds", [False, True])
def test_identity_of_a_recreated_table_is_rejected_after_pickling(
    identity_source, read, checkout, bounds
):
    """As in a DataLoader worker that starts after the table was replaced."""
    source = identity_source
    permutation = _identity(source, checkout)
    if bounds:
        permutation = permutation.with_skip(2).with_take(8)
    payload = pickle.dumps(permutation)
    # iter promises no order on a remote table, so only compare which table it read.
    assert max(read(pickle.loads(payload)).column("id").to_pylist()) < ROWS

    source.recreate()
    with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
        read(pickle.loads(payload))


def test_identity_of_a_recreated_table_is_rejected_in_workers(identity_source):
    loader = torch.utils.data.DataLoader(
        Permutation.identity(identity_source.open()),
        batch_size=4,
        num_workers=2,
        multiprocessing_context="spawn",
    )

    def read():
        return [i for batch in loader for i in batch["id"].tolist()]

    assert sorted(read()) == list(range(ROWS))
    identity_source.recreate()
    with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
        read()


@pytest.mark.parametrize("read", IDENTITY_READS.values(), ids=IDENTITY_READS)
@pytest.mark.parametrize("checkout", [False, True])
def test_replacement_between_identity_reads_is_rejected(
    identity_source, read, checkout
):
    permutation = _identity(identity_source, checkout)
    assert max(read(permutation).column("id").to_pylist()) < ROWS
    identity_source.recreate()
    # The files that an open embedded table reads were deleted with the old table.
    error = SnapshotVerificationError
    if not isinstance(identity_source, _Remote):
        error = (SnapshotVerificationError, RuntimeError)
    with pytest.raises(error):
        read(permutation)


def test_identity_keeps_its_rows_after_the_table_grows(identity_source):
    table = identity_source.open()
    permutation = Permutation.identity(table).with_format("arrow")
    if isinstance(identity_source, _Remote):
        table = identity_source.server.table
    table.add(_rows(ROWS))
    for reader in (permutation, pickle.loads(pickle.dumps(permutation))):
        assert len(reader) == ROWS
        assert sorted(_ids(reader)) == list(range(ROWS))


def test_replacement_during_a_range_read_is_rejected(tmp_path):
    """A long range takes several requests."""
    old, new = (
        lancedb.connect(tmp_path / name).create_table(
            "t", pa.table({"id": pa.array(range(first, first + 5000), pa.int64())})
        )
        for name, first in (("old", 0), ("new", 10_000))
    )
    server = TableServer(old)
    with mock_remote_table(server) as table:
        permutation = Permutation.identity(table).with_format("arrow")
        assert permutation.take_range(0, 5000).num_rows == 5000
        server.replace_after(1, new)
        with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
            permutation.take_range(0, 5000)


def test_identity_is_verified_after_the_table_handle_moves(remote):
    table = remote.open()
    table.checkout(table.version)
    permutation = Permutation.identity(table)
    table.checkout_latest()
    remote.recreate()
    for reader in (permutation, pickle.loads(pickle.dumps(permutation))):
        with pytest.raises(SnapshotVerificationError, match=CREATED_AGAIN):
            reader.take_range(0, 4)


def test_identity_pickled_after_the_table_handle_moved(tmp_path):
    table = _Embedded(tmp_path).open()
    table.checkout(table.version)
    permutation = Permutation.identity(table)
    table.checkout_latest()
    table.add(_rows(ROWS))
    assert _ids(pickle.loads(pickle.dumps(permutation))) == list(range(ROWS))


def test_identity_without_a_reported_snapshot(remote):
    remote.server.reports_snapshot = False
    permutation = _identity(remote)
    assert permutation.take_range(0, 4).column("id").to_pylist() == [0, 1, 2, 3]


def test_strict_reads_need_a_permutation_table(source):
    with pytest.raises(ValueError, match="requires a permutation table"):
        Permutation.from_tables(source.open(), strict_snapshot=True)


def test_permutations_pickled_by_an_earlier_release(source):
    plan = _row_plan(source.open())
    permutations = Permutations(source.open(), plan)
    del permutations.strict_snapshot
    assert _ids(pickle.loads(pickle.dumps(permutations))[0]) == list(range(ROWS))

    permutation = Permutation.from_tables(source.open(), plan)
    state = permutation.__getstate__()
    del state["strict_snapshot"]
    restored = Permutation.__new__(Permutation)
    restored.__setstate__(state)
    assert _ids(restored) == list(range(ROWS))


@pytest.mark.parametrize("mode", MODES)
def test_server_that_never_reports_a_snapshot(remote, mode):
    remote.server.reports_snapshot = False
    dataset = _dataset(remote.open(), mode)
    assert sorted(row["id"] for row in dataset) == list(range(ROWS))


def test_dataset_pickled_by_an_earlier_release(source):
    dataset = _dataset(source.open(), "blocks")
    del dataset._pinned_snapshot
    del dataset._strict_snapshot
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
