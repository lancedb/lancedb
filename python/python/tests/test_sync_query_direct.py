# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import signal
import os
import subprocess
import sys
import threading
from datetime import timedelta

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

    with pytest.raises(Exception, match="Query timeout"):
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

    with pytest.raises(Exception, match="Query timeout"):
        table.search([1.0, 0.0, 0.0, 0.0]).to_pandas(timeout=timedelta(0))

    with pytest.raises(ValueError, match="blob_mode must be one of"):
        table.search().to_pandas(blob_mode="invalid")

    with pytest.raises(NotImplementedError, match="fragment selection"):
        table.search().fragment_ids([0]).to_pandas()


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
