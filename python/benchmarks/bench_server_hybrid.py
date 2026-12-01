# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Tier-0 Hybrid experiment with a separate loopback Arrow IPC server.

From python/, on the benchmark VM:
uv run --extra tests python benchmarks/bench_server_hybrid.py --rounds 4

The server holds one immutable Lance snapshot. Both modes use the same scanner,
normalizer, rerankers, data and transport. "client" fetches both full legs;
"server" builds one request-scoped plan with a shared filter, two narrow legs
and one ordered take. Output reports Arrow IPC body bytes and client wall time
through decoded, reranked output. This benchmark models one QN process.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import numpy as np
import pyarrow as pa
from lancedb.query import LanceHybridQueryBuilder
from lancedb.rerankers import LinearCombinationReranker, RRFReranker


@dataclass(frozen=True)
class Search:
    q: list[float]
    text: str
    columns: list[str]
    limit: int = 20
    offset: int = 0
    predicate: str | None = None
    reranker: str = "rrf"
    normalize: str = "score"
    scores: str = "relevance"


def scan_leg(dataset, search, arm, columns, **scope):
    size = search.limit + search.offset
    if arm == "fts":
        query = {"full_text_query": {"query": search.text, "columns": ["text"]}}
        score = "_score"
    elif arm == "vector":
        query = {"nearest": {"column": "vector", "q": search.q, "k": size}}
        score = "_distance"
    else:
        raise ValueError(f"unknown leg {arm}")
    return dataset.scanner(
        columns=[*columns, score],
        with_row_id=True,
        prefilter=True,
        limit=size,
        **query,
        **scope,
    ).to_table()


def combine(search, vector, fts):
    reranker = {
        "rrf": RRFReranker,
        "linear": LinearCombinationReranker,
    }[search.reranker](return_score=search.scores)
    return LanceHybridQueryBuilder._combine_hybrid_results(
        fts,
        vector,
        search.normalize,
        search.text,
        reranker,
        search.limit,
        True,
        search.offset,
    )


def server_plan(dataset, search, mask_rows):
    from lance._dataset.scanner import serialize_row_addrs

    scope = {}
    strategy = "unfiltered"
    if search.predicate is not None:
        # Stop after one extra row. A broad filter stays on each index search,
        # avoiding an O(table rows) Python list and retaining native pushdown.
        rows = dataset.scanner(
            columns=[], with_row_id=True, filter=search.predicate, limit=mask_rows + 1
        ).to_table()
        if rows.num_rows <= mask_rows:
            # Pinned pylance defines this argument over logical _rowid, which
            # can differ from the physical address after compaction.
            scope["row_addr_allowlist"] = serialize_row_addrs(
                rows["_rowid"].to_pylist()
            )
            strategy = "shared_mask"
        else:
            scope["filter"] = search.predicate
            strategy = "native_filters"
    with ThreadPoolExecutor(max_workers=2) as pool:
        vector_job = pool.submit(scan_leg, dataset, search, "vector", [], **scope)
        fts = scan_leg(dataset, search, "fts", [], **scope)
        ranked = combine(search, vector_job.result(), fts)
    ids = ranked["_rowid"].combine_chunks()
    if ranked.num_rows:
        payload = dataset._take_rows(ids, columns=search.columns)
    else:
        payload = pa.Table.from_batches(
            [], schema=pa.schema([dataset.schema.field(col) for col in search.columns])
        )
    if payload.num_rows != ranked.num_rows:
        raise ValueError("pinned take did not return every ranked row")
    # The SDK keeps the columns in their first leg's schema order. Row ID and
    # scoring fields may precede each other, but user columns are always first.
    for name in ranked.column_names:
        payload = payload.append_column(ranked.field(name), ranked[name])
    return payload, strategy


def serve(path, version, mask_rows):
    import lance

    dataset = lance.dataset(path, version=version)

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                search = Search(**json.loads(body))
                if self.path == "/hybrid":
                    table, strategy = server_plan(dataset, search, mask_rows)
                else:
                    table = scan_leg(
                        dataset,
                        search,
                        self.path.removeprefix("/"),
                        search.columns,
                        filter=search.predicate,
                    )
                    strategy = "client"
                sink = pa.BufferOutputStream()
                with pa.ipc.new_stream(sink, table.schema) as writer:
                    writer.write_table(table)
                data = sink.getvalue()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("X-Filter-Strategy", strategy)
                self.end_headers()
                self.wfile.write(memoryview(data))
            except Exception as exc:
                self.send_error(500, explain=str(exc))
                raise

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        print(server.server_port, flush=True)
        server.serve_forever()


def fetch(port, search, arm):
    req = Request(
        f"http://127.0.0.1:{port}/{arm}", data=json.dumps(asdict(search)).encode()
    )
    with urlopen(req, timeout=60) as response:
        body = response.read()
        strategy = response.headers["X-Filter-Strategy"]
    return pa.ipc.open_stream(body).read_all(), len(body), strategy


class UnsupportedHybrid(Exception):
    """The experimental endpoint did not negotiate this query."""


def enterprise_fetch(url, version, search, arm):
    if search.normalize != "score" or search.scores != "relevance":
        raise UnsupportedHybrid("native Tier-0 protocol supports score/relevance only")
    has_fts = arm in ("fts", "hybrid")
    has_vector = arm in ("vector", "hybrid")
    body = {
        "version": version,
        "vector": search.q if has_vector else [],
        "vector_column": "vector",
        "full_text_query": (
            {"query": search.text, "columns": ["text"]} if has_fts else None
        ),
        "filter": search.predicate,
        "columns": search.columns,
        "k": search.limit if arm == "hybrid" else search.limit + search.offset,
        "offset": search.offset if arm == "hybrid" else 0,
        "with_row_id": True,
        "prefilter": True,
    }
    headers = {
        "content-type": "application/json",
        "accept": "application/vnd.apache.arrow.stream",
    }
    if key := os.environ.get("LANCEDB_API_KEY"):
        headers["x-api-key"] = key
    if db := os.environ.get("LANCEDB_DATABASE"):
        headers["x-lancedb-database"] = db
    if arm == "hybrid":
        headers["x-lancedb-unstable-hybrid"] = {
            "linear": "weighted-linear",
            "rrf": "rrf",
        }[search.reranker]
    req = Request(url, data=json.dumps(body).encode(), headers=headers)
    try:
        response = urlopen(req, timeout=60)
    except HTTPError as exc:
        if arm == "hybrid" and exc.code == 501:
            exc.close()
            raise UnsupportedHybrid("native server declined the query") from exc
        raise
    with response:
        if (
            arm == "hybrid"
            and response.headers.get("x-lancedb-unstable-hybrid") != "v1"
        ):
            raise UnsupportedHybrid("server omitted the experimental acknowledgement")
        if response.headers.get("x-lancedb-query-version") != str(version):
            raise ValueError("server did not confirm the requested immutable version")
        data = response.read()
    return pa.ipc.open_stream(data).read_all(), len(data), "enterprise"


def measured(request, search, mode):
    start = time.perf_counter()
    if mode == "server":
        result, size, strategy = request(search, "hybrid")
    else:
        with ThreadPoolExecutor(max_workers=2) as pool:
            vector_job = pool.submit(request, search, "vector")
            fts, fts_size, strategy = request(search, "fts")
            vector, vector_size, _ = vector_job.result()
        size = vector_size + fts_size
        result = combine(search, vector, fts)
    return result, {
        "mode": mode,
        "filter_strategy": strategy,
        "client_ms": round((time.perf_counter() - start) * 1000, 3),
        "ipc_bytes": size,
        "rows": result.num_rows,
    }


def fixture(path, rows, width):
    import lance

    rng = np.random.default_rng(2851)
    vectors = rng.uniform(-1, 1, (rows, 8)).astype("float32")
    # Mixed indexed/tail FTS sorts by score only. Give matching documents
    # distinct lengths so independent scans have a reproducible top-k.
    stride = max(8, rows // 256)
    data = pa.table(
        {
            "id": pa.array(range(rows)),
            "vector": pa.FixedSizeListArray.from_arrays(pa.array(vectors.ravel()), 8),
            "text": [
                "dog " + "blue " * (i // stride + 1) if i % stride == 0 else "fox"
                for i in range(rows)
            ],
            "payload": pa.array(
                [i.to_bytes(8, "little") + bytes(width) for i in range(rows)]
            ),
        }
    )
    cut = rows * 3 // 4
    ds = lance.write_dataset(data.slice(0, cut), path)
    ds.create_index("vector", index_type="IVF_FLAT", num_partitions=4, metric="l2")
    ds.create_scalar_index("text", index_type="INVERTED")
    lance.write_dataset(data.slice(cut), path, mode="append")
    ds = lance.dataset(path)
    ds.delete("id % 47 = 0")
    return ds.version


def measure_pair(request, search, modes):
    samples = []
    declined = None
    for mode in modes:
        try:
            samples.append(measured(request, search, mode))
        except UnsupportedHybrid as exc:
            if mode != "server":
                raise
            declined = str(exc)
    if declined is not None:
        return {"status": "not_negotiated", "reason": declined, "samples": []}

    (left, first), (right, second) = samples
    if not left.equals(right):
        raise AssertionError(
            f"Hybrid output mismatch: {search.reranker}, {search.predicate}, "
            f"{search.columns}, {left.schema}, {right.schema}, "
            f"{left['_rowid'].to_pylist()} vs {right['_rowid'].to_pylist()}"
        )
    return {"status": "matched", "samples": [first, second]}


def compare(request, version, rounds, scores):
    for algorithm in ("rrf", "linear"):
        for predicate in (None, "id % 13 = 0", "id >= 0", "id < 0"):
            for columns in (["id"], ["id", "payload"]):
                search = Search(
                    [0.1] * 8,
                    "dog",
                    columns,
                    predicate=predicate,
                    reranker=algorithm,
                    offset=3,
                    scores=scores,
                )
                for pair in range(rounds):
                    modes = ["client", "server"]
                    if pair % 2:
                        modes.reverse()
                    print(
                        json.dumps(
                            {
                                "version": version,
                                "reranker": algorithm,
                                "filter": predicate,
                                "projection": columns,
                                "pair": pair,
                                **measure_pair(request, search, modes),
                            }
                        ),
                        flush=True,
                    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", help="existing Lance dataset with fixture schema")
    parser.add_argument("--version", type=int)
    parser.add_argument(
        "--query-url", help="URL of the benchmark table's Enterprise /query endpoint"
    )

    parser.add_argument("--rows", type=int, default=2048)
    parser.add_argument("--width", type=int, default=8192)
    parser.add_argument("--mask-rows", type=int, default=1024)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--serve", action="store_true")
    args = parser.parse_args()
    if args.query_url:
        if args.version is None:
            parser.error("--query-url requires --version")
        compare(
            lambda search, arm: enterprise_fetch(
                args.query_url, args.version, search, arm
            ),
            args.version,
            args.rounds,
            "relevance",
        )
        return
    if args.serve:
        serve(args.dataset, args.version, args.mask_rows)
        return
    if args.mask_rows < 0 or args.rounds < 1:
        parser.error("mask-rows must be nonnegative and rounds must be positive")
    with tempfile.TemporaryDirectory() as temp:
        path = args.dataset or str(Path(temp) / "docs.lance")
        if args.dataset:
            import lance

            version = lance.dataset(path, version=args.version).version
        else:
            version = fixture(path, args.rows, args.width)
        with subprocess.Popen(
            [
                sys.executable,
                __file__,
                "--serve",
                "--dataset",
                path,
                "--version",
                str(version),
                "--mask-rows",
                str(args.mask_rows),
            ],
            stdout=subprocess.PIPE,
            text=True,
        ) as server:
            try:
                port = int(server.stdout.readline())
                compare(
                    lambda search, arm: fetch(port, search, arm),
                    version,
                    args.rounds,
                    "all",
                )
            finally:
                server.terminate()


if __name__ == "__main__":
    main()
