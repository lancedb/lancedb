# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import signal
import os
import subprocess
import sys
import threading
from datetime import timedelta

import numpy as np
import pyarrow as pa
import pytest

import lancedb
from lancedb import background_loop
from lancedb.index import BTree, FTS, IvfFlat
from lancedb.table import AsyncTable, LanceTable


def _direct_query_table(tmp_path):
    table = lancedb.connect(tmp_path).create_table(
        "direct",
        pa.table(
            {
                "id": pa.array([1, 2, 3, 4], pa.int64()),
                "text": ["alpha beta", "alpha gamma", "beta gamma", "delta epsilon"],
                "vector": pa.array(
                    [
                        [1.0, 0.0, 0.0, 0.0],
                        [0.0, 1.0, 0.0, 0.0],
                        [0.0, 0.0, 1.0, 0.0],
                        [0.0, 0.0, 0.0, 1.0],
                    ],
                    pa.list_(pa.float32(), 4),
                ),
            }
        ),
    )
    table.create_index("id", config=BTree())
    table.create_index("vector", config=IvfFlat(distance_type="l2", num_partitions=1))
    table.create_index("text", config=FTS(with_position=True))
    return table


def test_direct_sync_queries_do_not_use_background_loop(tmp_path, monkeypatch):
    table = _direct_query_table(tmp_path)
    expected_empty_schema = table.search().where("id < 0").output_schema()

    def fail(*_args, **_kwargs):
        raise AssertionError("LOOP.run must not be used by direct sync queries")

    def fail_output_schema(*_args, **_kwargs):
        raise AssertionError(
            "_output_schema must not be called on direct non-blob sync queries"
        )

    monkeypatch.setattr(background_loop.LOOP, "run", fail)
    monkeypatch.setattr(table, "_output_schema", fail_output_schema)

    point = table.search().where("id = 1").select(["id", "text"]).to_arrow()
    assert point.to_pylist() == [{"id": 1, "text": "alpha beta"}]
    for blob_mode in ("descriptions", "bytes"):
        mode_point = (
            table.search()
            .where("id = 1")
            .select(["id", "text"])
            .to_arrow(blob_mode=blob_mode)
        )
        assert mode_point.to_pylist() == [{"id": 1, "text": "alpha beta"}]

    with_row_id = (
        table.search().where("id = 1").select(["id"]).with_row_id(True).to_arrow()
    )
    assert with_row_id["_rowid"].to_pylist() == [0]

    # The vector column is inferred from the sync schema binding.
    vector = table.search([0.9, 0.1, 0.0, 0.0]).limit(2).to_arrow()
    assert vector["id"].to_pylist() == [1, 2]
    assert "_distance" in vector.column_names
    for blob_mode in ("descriptions", "bytes"):
        mode_vector = (
            table.search([0.9, 0.1, 0.0, 0.0]).limit(2).to_arrow(blob_mode=blob_mode)
        )
        assert mode_vector["id"].to_pylist() == [1, 2]

    fts = table.search("alpha", query_type="fts").select(["id"]).to_arrow()
    assert sorted(fts["id"].to_pylist()) == [1, 2]
    assert "_score" in fts.column_names
    for blob_mode in ("descriptions", "bytes"):
        mode_fts = (
            table.search("alpha", query_type="fts")
            .select(["id"])
            .to_arrow(blob_mode=blob_mode)
        )
        assert sorted(mode_fts["id"].to_pylist()) == [1, 2]

    phrase = table.search('"alpha beta"', query_type="fts").select(["id"]).to_arrow()
    assert phrase["id"].to_pylist() == [1]

    empty = table.search().where("id < 0").to_arrow()
    assert empty.num_rows == 0
    assert empty.schema == expected_empty_schema

    with pytest.raises(TimeoutError, match="Query timeout"):
        table.search([1.0, 0.0, 0.0, 0.0]).to_arrow(timeout=timedelta(0))


def test_direct_sync_to_pandas_skips_output_schema_and_background_loop(
    tmp_path, monkeypatch
):
    pytest.importorskip("pandas")
    table = _direct_query_table(tmp_path)
    expected_columns = table.schema.names

    def fail_loop(*_args, **_kwargs):
        raise AssertionError("LOOP.run must not be used by direct sync to_pandas")

    def fail_output_schema(*_args, **_kwargs):
        raise AssertionError("_output_schema must not be called on non-blob to_pandas")

    monkeypatch.setattr(background_loop.LOOP, "run", fail_loop)
    monkeypatch.setattr(table, "_output_schema", fail_output_schema)

    schema_calls = 0
    original_schema_sync = AsyncTable._schema_sync

    def counted_schema_sync(self):
        nonlocal schema_calls
        schema_calls += 1
        return original_schema_sync(self)

    monkeypatch.setattr(AsyncTable, "_schema_sync", counted_schema_sync)

    for blob_mode in ("lazy", "descriptions", "bytes"):
        schema_calls = 0
        df = (
            table.search()
            .where("id = 1")
            .select(["id", "text"])
            .to_pandas(blob_mode=blob_mode)
        )
        assert df.to_dict(orient="records") == [{"id": 1, "text": "alpha beta"}]
        assert schema_calls == 1

    schema_calls = 0
    vec_df = (
        table.search([0.9, 0.1, 0.0, 0.0], vector_column_name="vector")
        .limit(2)
        .to_pandas()
    )
    assert vec_df["id"].tolist() == [1, 2]
    assert "_distance" in vec_df.columns
    assert schema_calls == 1

    schema_calls = 0
    inferred_query = table.search([0.9, 0.1, 0.0, 0.0]).limit(2)
    assert schema_calls == 1
    schema_calls = 0
    inferred_df = inferred_query.to_pandas()
    assert inferred_df["id"].tolist() == [1, 2]
    assert schema_calls == 1

    schema_calls = 0
    inferred_e2e_df = table.search([0.9, 0.1, 0.0, 0.0]).limit(2).to_pandas()
    assert inferred_e2e_df["id"].tolist() == [1, 2]
    assert schema_calls == 2

    schema_calls = 0
    fts_df = table.search("alpha", query_type="fts").select(["id"]).to_pandas()
    assert sorted(fts_df["id"].tolist()) == [1, 2]
    assert "_score" in fts_df.columns
    assert schema_calls == 1

    empty_df = table.search().where("id < 0").to_pandas()
    assert len(empty_df) == 0
    assert list(empty_df.columns) == expected_columns

    with pytest.raises(TimeoutError, match="Query timeout"):
        table.search([1.0, 0.0, 0.0, 0.0]).to_pandas(timeout=timedelta(0))

    with pytest.raises(ValueError, match="blob_mode must be one of"):
        table.search().to_pandas(blob_mode="invalid")

    with pytest.raises(NotImplementedError, match="fragment selection"):
        table.search().fragment_ids([0]).to_pandas()


def _scan_tables(tmp_path):
    """Embedded tables whose plain scans must match the async path exactly."""
    vectors = pa.array([[float(i), 0.0] for i in range(12)], pa.list_(pa.float32(), 2))
    data = pa.table(
        {
            "id": list(range(12)),
            "s": [None if i % 4 == 0 else str(i) for i in range(12)],
            "vector": vectors,
        }
    ).replace_schema_metadata({"owner": "test"})
    db = lancedb.connect(tmp_path)
    fragments = db.create_table("fragments", data.slice(0, 4))
    fragments.add(data.slice(4, 4))
    fragments.add(data.slice(8, 4))
    fragments.delete("id IN (1, 2, 7)")
    blobs = db.create_table(
        "blobs", schema=pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    )
    blobs.add([{"id": i, "image": bytes([i]) * 3} for i in range(1, 6)])
    return {
        "empty": db.create_table("empty", schema=data.schema),
        "fragments": fragments,
        "memory": lancedb.connect("memory:///").create_table("mem", data),
        "blob_v2": blobs,
    }


def _outcome(read):
    try:
        tbl = read()
    except Exception as exc:
        return "error", type(exc), str(exc)
    return (
        "table",
        tbl.schema.to_string(show_field_metadata=True, show_schema_metadata=True),
        repr(tbl.to_pydict()),
    )


def _loop_run(coro):
    return background_loop.LOOP.run(coro)


_HEAD_SIZES = [0, 1, 5, 100, 2**32 - 1, np.int64(2), -1, None, 2.0, "3", True, 2**32]


def _count_loop_runs(monkeypatch):
    runs = []
    real_run = background_loop.LOOP.run

    def counting_run(coro):
        runs.append(coro)
        return real_run(coro)

    monkeypatch.setattr(background_loop.LOOP, "run", counting_run)
    return runs


def test_head_and_to_arrow_skip_background_loop(tmp_path, monkeypatch):
    for name, table in _scan_tables(tmp_path).items():
        expected_head = _outcome(lambda: _loop_run(table._table.head(3)))
        expected_all = _outcome(lambda: _loop_run(table._table.to_arrow()))
        runs = _count_loop_runs(monkeypatch)
        assert _outcome(lambda: table.head(3)) == expected_head, name
        assert _outcome(lambda: table.to_arrow()) == expected_all, name
        assert runs == [], name
        monkeypatch.undo()


@pytest.mark.parametrize("n", _HEAD_SIZES, ids=repr)
def test_head_matches_async_head(tmp_path, n):
    for name, table in _scan_tables(tmp_path).items():
        assert _outcome(lambda: table.head(n)) == _outcome(
            lambda: _loop_run(table._table.head(n))
        ), (name, n)


@pytest.mark.parametrize("blob_mode", ["lazy", "descriptions", "bytes"])
def test_to_arrow_matches_async_to_arrow(tmp_path, blob_mode):
    for name, table in _scan_tables(tmp_path).items():
        assert _outcome(lambda: table.to_arrow(blob_mode=blob_mode)) == _outcome(
            lambda: _loop_run(table._table.to_arrow(blob_mode=blob_mode))
        ), name


def test_closed_table_head_keeps_closed_error(tmp_path):
    table = _scan_tables(tmp_path)["fragments"]
    table._table.close()
    for call in (lambda: table.head(-1), lambda: table.to_arrow()):
        with pytest.raises(RuntimeError, match="Table fragments is closed"):
            call()
    # The async head keeps the closed-table error first as well, instead
    # of raising the limit validation error.
    with pytest.raises(RuntimeError, match="Table fragments is closed"):
        _loop_run(table._table.head(-1))


def test_open_table_head_still_validates_limit(tmp_path):
    table = _scan_tables(tmp_path)["fragments"]
    with pytest.raises(ValueError, match="limit"):
        table.head(-1)
    with pytest.raises(ValueError, match="limit"):
        _loop_run(table._table.head(-1))


def test_head_keeps_background_loop_when_pushdown_routes_to_rust(tmp_path, monkeypatch):
    table = _scan_tables(tmp_path)["fragments"]
    expected = _outcome(lambda: _loop_run(table._table.head(3)))
    monkeypatch.setattr(table, "_route_pushdown_to_rust", True)
    runs = _count_loop_runs(monkeypatch)
    assert _outcome(lambda: table.head(3)) == expected
    assert len(runs) == 1


def test_sync_hybrid_to_pandas_fetches_schema_once(tmp_path, monkeypatch):
    pytest.importorskip("pandas")
    table = _direct_query_table(tmp_path)

    schema_calls = 0
    original_schema_sync = AsyncTable._schema_sync

    def counted_schema_sync(self):
        nonlocal schema_calls
        schema_calls += 1
        return original_schema_sync(self)

    monkeypatch.setattr(AsyncTable, "_schema_sync", counted_schema_sync)

    requested_rows = []
    original_take = LanceTable.take_row_ids

    def record_take(pinned, row_ids, **kwargs):
        assert pinned is not table
        requested_rows.append(len(row_ids))
        return original_take(pinned, row_ids, **kwargs)

    monkeypatch.setattr(LanceTable, "take_row_ids", record_take)

    query = (
        table.search(query_type="hybrid")
        .vector([0.9, 0.1, 0.0, 0.0])
        .text("alpha")
        .limit(2)
    )
    schema_calls = 0
    df = query.to_pandas()
    assert len(df) == 2
    assert schema_calls == 1

    schema_calls = 0
    df_explicit = (
        table.search(query_type="hybrid", vector_column_name="vector")
        .vector([0.9, 0.1, 0.0, 0.0])
        .text("alpha")
        .limit(2)
        .to_pandas()
    )
    assert len(df_explicit) == 2
    assert schema_calls == 1
    assert requested_rows == [2, 2]


@pytest.mark.skipif(sys.platform != "linux", reason="needs sched_setaffinity")
def test_direct_sync_query_from_single_worker_progress_callback(tmp_path):
    script = r"""
import os
import sys

try:
    cpus = sorted(os.sched_getaffinity(0))
    if not cpus:
        print("SKIP")
        sys.exit(0)
    os.sched_setaffinity(0, {cpus[0]})
except OSError:
    print("SKIP")
    sys.exit(0)

import lancedb

db = lancedb.connect("memory:///")
target = db.create_table(
    "target",
    [{"id": 1, "value": "one"}, {"id": 2, "value": "two"}],
)
source = db.create_table("source", [{"id": 1}])
seen = []

def progress(_update):
    if not seen:
        seen.append(
            target.search()
            .where("id = 1")
            .select(["value"])
            .to_arrow()
            .to_pylist()
        )

source.add([{"id": 2}], progress=progress)
assert seen == [[{"value": "one"}]], seen
print("OK")
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if "SKIP" in result.stdout:
        pytest.skip("sched_setaffinity did not leave a usable CPU")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "OK" in result.stdout


@pytest.mark.slow
def test_direct_sync_query_sigint_aborts_and_reuses_runtime(tmp_path):
    rows = 500_000
    table = lancedb.connect(tmp_path).create_table(
        "sigint",
        pa.table(
            {
                "id": pa.array(range(rows), pa.int64()),
                "text": pa.array([f"row-{row}" for row in range(rows)]),
            }
        ),
    )
    # Warm the runtime and page cache so the timed call is long enough to observe.
    table.search().select(["id"]).to_arrow()

    timer = threading.Timer(0.001, os.kill, args=(os.getpid(), signal.SIGINT))
    timer.start()
    try:
        with pytest.raises(KeyboardInterrupt):
            table.search().select(["id", "text"]).to_arrow()
    finally:
        timer.cancel()
        timer.join()

    # The shared runtime and its generation counter remain usable.
    after = table.search().where("id = 1").select(["id", "text"]).to_arrow()
    assert after.to_pylist() == [{"id": 1, "text": "row-1"}]
