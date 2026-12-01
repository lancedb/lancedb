# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
from pathlib import Path

import pyarrow as pa
import pytest


def test_enterprise_matrix_records_declined_pairs_and_continues(monkeypatch, capsys):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "benchmarks"))
    import bench_server_hybrid as bench

    def measured(request, search, mode):
        if mode == "server" and search.predicate == "id < 0":
            raise bench.UnsupportedHybrid("native server declined the query")
        return pa.table({"_rowid": [42]}), {"mode": mode}

    monkeypatch.setattr(bench, "measured", measured)
    bench.compare(None, version=7, rounds=2, scores="relevance")
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(rows) == 32
    assert rows[15]["reranker"] == "rrf" and rows[15]["filter"] == "id < 0"
    assert rows[16]["reranker"] == "linear" and rows[16]["status"] == "matched"
    for row in rows:
        assert row["version"] == 7
        if row["filter"] == "id < 0":
            assert row["status"] == "not_negotiated"
            assert row["samples"] == []
            assert row["reason"] == "native server declined the query"
        else:
            order = ["client", "server"] if row["pair"] == 0 else ["server", "client"]
            assert [s["mode"] for s in row["samples"]] == order

    def broken(request, search, mode):
        raise ValueError("wrong snapshot")

    monkeypatch.setattr(bench, "measured", broken)
    with pytest.raises(ValueError, match="wrong snapshot"):
        bench.compare(None, version=7, rounds=1, scores="relevance")
