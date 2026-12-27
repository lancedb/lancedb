# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Reading samples from several tables in the caller's order."""

import contextlib
import pickle

import lancedb
import pyarrow as pa
import pytest
from lancedb.permutation import MultiSource, Permutation, permutation_builder

from utils import TableServer, mock_remote_table


def _tables(path):
    """Two tables with different columns."""
    db = lancedb.connect(path)
    kitchen = db.create_table(
        "kitchen", pa.table({"id": range(6), "grip": [i / 2 for i in range(6)]})
    )
    droid = db.create_table(
        "droid", pa.table({"id": range(100, 110), "torque": range(10)})
    )
    return kitchen, droid


@pytest.fixture(params=["embedded", "remote"])
def tables(request, tmp_path):
    """The tables and, if they are behind a server, the servers."""
    kitchen, droid = _tables(tmp_path)
    if request.param == "embedded":
        yield (kitchen, droid), None
        return
    servers = [TableServer(kitchen), TableServer(droid)]
    with contextlib.ExitStack() as stack:
        remote = [stack.enter_context(mock_remote_table(s)) for s in servers]
        yield remote, servers


def _reader(tables):
    kitchen, droid = tables
    return MultiSource(
        {"kitchen": Permutation.identity(kitchen), "droid": Permutation.identity(droid)}
    )


def test_multi_source_keeps_the_callers_order(tables):
    """Repeats and different columns, with every sample saying where it is from."""
    reader = _reader(tables[0])
    assert reader.lengths == {"kitchen": 6, "droid": 10}
    samples = reader.__getitems__(
        [("droid", 8), ("kitchen", 4), ("droid", 8), ("droid", 1), ("kitchen", 0)]
    )
    assert samples == [
        ("droid", 8, {"id": 108, "torque": 8}),
        ("kitchen", 4, {"id": 4, "grip": 2.0}),
        ("droid", 8, {"id": 108, "torque": 8}),
        ("droid", 1, {"id": 101, "torque": 1}),
        ("kitchen", 0, {"id": 0, "grip": 0.0}),
    ]
    # Repeats are separate objects, so changing one leaves the other alone.
    assert samples[0].data is not samples[2].data
    assert reader["kitchen", 5].data == {"id": 5, "grip": 2.5}
    assert reader.__getitems__([]) == []


def test_multi_source_reads_each_table_once(tables, monkeypatch):
    remote, servers = tables
    if servers is None:
        pytest.skip("requests are counted at the server")
    reader = _reader(remote)
    reader.__getitems__([("droid", 0), ("kitchen", 0)])
    for server in servers:
        server.query_bodies.clear()
    requests = [("droid", i) for i in range(10)] + [("kitchen", i) for i in range(6)]
    reader.__getitems__(requests[::-2] + requests[::3])
    assert [len(server.query_bodies) for server in servers] == [1, 1]
    # A table that is not asked for is not read.
    reader.__getitems__([("droid", 3), ("droid", 3)])
    assert [len(server.query_bodies) for server in servers] == [1, 2]


def test_multi_source_reads_once_per_offset_list(tmp_path):
    """Columns with the same offsets share a read, as do those without offsets."""
    db = lancedb.connect(tmp_path)
    names = ["state", "force", "action", "episode", "task"]
    arm = db.create_table("arm", pa.table({name: range(8) for name in names}))
    server = TableServer(arm)
    offsets = {"state": [-1, 0], "force": [-1, 0], "action": range(3)}
    with mock_remote_table(server) as remote:
        plan = permutation_builder(remote).windows(offsets=offsets).execute()
        windows = Permutation.from_tables(remote, plan)
        reader = MultiSource(
            {"all": windows, "listed": windows.select_columns(list(offsets))}
        )
        for source, reads in (("all", 3), ("listed", 2)):
            reader[source, 0]
            server.query_bodies.clear()
            samples = reader.__getitems__([(source, i) for i in (5, 0, 5, 2)])
            assert [sample.data["state"] for sample in samples] == [
                [4, 5],
                [0, 0],
                [4, 5],
                [1, 2],
            ]
            assert len(server.query_bodies) == reads


def test_multi_source_reads_permutations(tables):
    """Splits, windows and formats of each source apply."""
    (kitchen, droid), _ = tables
    shuffled = permutation_builder(droid).split_sequential(ratios=[0.5, 0.5])
    windows = permutation_builder(kitchen).windows(offsets={"grip": [-1, 0]})
    reader = MultiSource(
        {
            "droid": Permutation.from_tables(droid, shuffled.shuffle(seed=1).execute()),
            "kitchen": Permutation.from_tables(kitchen, windows.execute())
            .select_columns(["grip", "pad.time.grip"])
            .map(lambda row: {**row, "last": row["grip"][-1]}),
        }
    )
    assert reader.lengths == {"kitchen": 6, "droid": 5}
    requests = [("droid", i) for i in range(5)] + [("kitchen", 0)]
    *half, window = reader.__getitems__(requests)
    assert sorted(sample.data["id"] for sample in half) == list(range(100, 105))
    assert window.data == {
        "grip": [0.0, 0.0],
        "pad.time.grip": [True, False],
        "last": 0.0,
    }


def test_multi_source_rejects_missing_rows(tmp_path):
    kitchen, droid = _tables(tmp_path)
    plan = permutation_builder(droid).execute()
    with (
        mock_remote_table(TableServer(kitchen, missing=[2])) as holed,
        mock_remote_table(TableServer(droid, missing=[2])) as holed_droid,
    ):
        reader = MultiSource(
            {
                "rows": Permutation.identity(holed),
                "plan": Permutation.from_tables(holed_droid, plan),
            }
        )
        assert len(reader.__getitems__([("rows", 1), ("plan", 1)])) == 2
        for source in ("rows", "plan"):
            with pytest.raises(Exception, match="rows"):
                reader.__getitems__([("rows", 1), ("plan", 1), (source, 2)])


def test_multi_source_rejects_bad_requests(tables):
    reader = _reader(tables[0])
    with pytest.raises(KeyError, match="unknown source 'garage'"):
        reader.__getitems__([("kitchen", 0), ("garage", 0)])
    for index in (6, -1):
        with pytest.raises(IndexError, match=f"index {index} .* 'kitchen'"):
            reader.__getitems__([("kitchen", index)])
    with pytest.raises(TypeError):
        reader.__getitems__([("kitchen", 0.5)])


def test_multi_source_rejects_bad_sources(tmp_path):
    kitchen, _ = _tables(tmp_path)
    with pytest.raises(ValueError, match="at least one"):
        MultiSource({})
    with pytest.raises(TypeError, match="Permutation.identity"):
        MultiSource({"kitchen": kitchen})
    plan = permutation_builder(kitchen).windows(2).execute()
    shared = Permutation.from_tables(kitchen, plan).with_shared_rows()
    with pytest.raises(ValueError, match="shared rows"):
        MultiSource({"a": shared})
    whole = Permutation.identity(kitchen)
    for source in (whole.with_format("arrow"), whole.with_transform(lambda _: [1])):
        with pytest.raises(TypeError, match="one item per row"):
            MultiSource({"kitchen": source}).__getitems__(
                [("kitchen", 0), ("kitchen", 1)]
            )


def _as_list(samples):
    return samples


@pytest.mark.parametrize("num_workers", [0, 2])
def test_multi_source_dataloader(tmp_path, num_workers):
    """The sampler alone decides the order, with and without workers."""
    torch = pytest.importorskip("torch")
    kitchen, droid = _tables(tmp_path)
    reader = _reader((kitchen, droid))
    kitchen.delete("id = 0")
    droid.delete("id = 100")
    order = [("droid", 9), ("kitchen", 5), ("kitchen", 5), ("droid", 0), ("droid", 2)]
    loader = torch.utils.data.DataLoader(
        reader,
        sampler=order,
        batch_size=2,
        collate_fn=_as_list,
        num_workers=num_workers,
        multiprocessing_context="spawn" if num_workers else None,
    )
    batches = list(loader)
    assert [len(batch) for batch in batches] == [2, 2, 1]
    assert [(s.source, s.index) for batch in batches for s in batch] == order
    assert [s.data["id"] for batch in batches for s in batch] == [109, 5, 5, 100, 102]

    copy = pickle.loads(pickle.dumps(reader))
    assert copy.__getitems__(order) == reader.__getitems__(order)


def test_multi_source_default_collate(tmp_path):
    torch = pytest.importorskip("torch")
    kitchen, _ = _tables(tmp_path)
    source = Permutation.identity(kitchen).with_format("torch")
    reader = MultiSource({"a": source, "b": source.select_columns(["grip", "id"])})
    loader = torch.utils.data.DataLoader(
        reader, sampler=[("b", 3), ("a", 1)], batch_size=2
    )
    batch = next(iter(loader))
    assert list(batch.source) == ["b", "a"]
    assert batch.index.tolist() == [3, 1]
    assert batch.data["id"].tolist() == [3, 1]
