#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Compare ways to read one contiguous window of rows from a pinned table.

Three paths read rows ``[start, start + length)`` of a checked-out version:

* ``take``: ``table.take_offsets(range(...), preserve_order=True)``
* ``scan``: ``table.search().offset(start).limit(length).scan_in_order(True)``
* ``fragments``: PyLance fragment scans with offset and limit. This is a control
  that shows what the storage layer can do, not a recipe to copy.

``take`` and ``scan`` also set ``use_rte(False)``, so they read the base table.

Build the synthetic tables once, then measure:

    python bench_window_reads.py --uri /data/windows --create
    python bench_window_reads.py --uri /data/windows --output local.json

The same commands work for object storage. Pass anything that
``lancedb.connect`` accepts with ``--connect-kwargs``:

    python bench_window_reads.py --uri s3://bucket/windows \
        --connect-kwargs '{"storage_options": {"region": "eu-central-1"}}'

To measure a table of your own, name it with ``--table`` and ``--columns``. Name its
segment table with ``--segments`` (columns ``segment_id``, ``first_row``,
``length`` and ``split``), or pass ``--segments ''`` to skip those cases.

Every window is checked, outside the timed section, against the ``_rowoffset`` of
each row. Latency is measured on direct connections. Requests are counted in a
separate pass:

* ``s3://``: a loopback proxy counts requests and response bytes, then forwards
  them to S3, or to the configured endpoint, over that endpoint's scheme.
  Signatures don't cover the scheme, so the proxy needs no credentials. Set a
  region or an endpoint in the storage options (``region``, ``endpoint``) or the
  environment (``AWS_REGION``, ``AWS_ENDPOINT``).
* Local paths, on Linux: ``/proc/self/io`` counts read calls and bytes for the
  process. Read calls include a few small wake-ups of the async runtime.
* Other stores report no counts.
"""

import argparse
import http.client
import http.server
import json
import os
import platform
import random
import statistics
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import lancedb
import numpy as np
import pyarrow as pa

U32_MAX = 2**32 - 1
STATE_DIM = 32
ACTION_DIM = 8
PATHS = ("take", "scan", "fragments")
WINDOW_CASES = ("within", "across", "deleted", "session", "split")
# What an S3 client needs from a response, besides the body and its length.
RESPONSE_HEADERS = ("Content-Range", "Content-Type", "ETag", "Last-Modified")


# ---------------------------------------------------------------------------
# Synthetic tables


def frame_batches(rows_per_fragment, fragments):
    rng = np.random.default_rng(0)
    for index in range(fragments):
        first = index * rows_per_fragment
        yield pa.record_batch(
            {
                "row": pa.array(np.arange(first, first + rows_per_fragment)),
                "state": pa.FixedSizeListArray.from_arrays(
                    pa.array(rng.random(rows_per_fragment * STATE_DIM, np.float32)),
                    STATE_DIM,
                ),
                "action": pa.FixedSizeListArray.from_arrays(
                    pa.array(rng.random(rows_per_fragment * ACTION_DIM, np.float32)),
                    ACTION_DIM,
                ),
            }
        )


def segment_rows(num_rows):
    """Sessions of varying length that tile the table, about 1 in 4 for test."""
    rng = random.Random(1)
    first_row = 0
    rows = []
    while first_row < num_rows:
        length = min(rng.randrange(40_000, 80_000), num_rows - first_row)
        rows.append(
            {
                "segment_id": len(rows),
                "first_row": first_row,
                "length": length,
                "split": "test" if len(rows) % 4 == 3 else "train",
            }
        )
        first_row += length
    return rows


def create_tables(db, args):
    table = None
    for batch in frame_batches(args.rows_per_fragment, args.fragments):
        # One write per fragment keeps the layout predictable.
        if table is None:
            table = db.create_table(args.table, batch, mode="overwrite")
        else:
            table.add(batch)
    # Scattered deletions in the third quarter of the table.
    first = args.fragments // 2 * args.rows_per_fragment
    last = args.fragments * 3 // 4 * args.rows_per_fragment
    table.delete(f"row >= {first} AND row < {last} AND row % 10 = 3")
    # Offsets count live rows, so segments are computed after the deletions.
    db.create_table(args.segments, segment_rows(table.count_rows()), mode="overwrite")


def create_large_table(db, name):
    """A one-column table with more rows than a u32 offset can address."""
    rows = 1 << 26
    values = pa.array(np.arange(rows, dtype=np.uint64) % 251, pa.uint8())
    batch = pa.record_batch({"value": values})
    table = db.create_table(name, batch, mode="overwrite")
    while table.count_rows() <= U32_MAX + rows:
        table.add(batch)


# ---------------------------------------------------------------------------
# Read paths


def read_take(table, start, length, columns):
    offsets = list(range(start, start + length))
    rows = (
        table.take_offsets(offsets, preserve_order=True)
        .use_rte(False)
        .select(columns)
        .to_arrow()
    )
    if rows.num_rows != length:
        raise ValueError(f"expected {length} rows, got {rows.num_rows}")
    return rows


def read_scan(table, start, length, columns):
    rows = (
        table.search()
        .offset(start)
        .limit(length)
        .scan_in_order(True)
        .use_rte(False)
        .select(columns)
        .to_arrow()
    )
    if rows.num_rows != length:
        raise ValueError(f"expected {length} rows, got {rows.num_rows}")
    return rows


class FragmentReader:
    """Scan each fragment a window touches, using a precomputed row index."""

    def __init__(self, table):
        self.fragments = table.to_lance().get_fragments()
        self.ends = np.cumsum([f.count_rows() for f in self.fragments])

    def pieces(self, start, length):
        end = start + length
        index = int(np.searchsorted(self.ends, start, side="right"))
        while start < end and index < len(self.fragments):
            first = int(self.ends[index - 1]) if index else 0
            stop = min(end, int(self.ends[index]))
            yield self.fragments[index], start - first, stop - start
            start = stop
            index += 1

    def __call__(self, table, start, length, columns):
        return pa.concat_tables(
            fragment.to_table(columns=columns, offset=offset, limit=limit)
            for fragment, offset, limit in self.pieces(start, length)
        )


def make_reader(path, table):
    if path == "fragments":
        return FragmentReader(table)
    return {"take": read_take, "scan": read_scan}[path]


def api_calls(reader, start, length):
    if isinstance(reader, FragmentReader):
        return len(list(reader.pieces(start, length)))
    return 1


# ---------------------------------------------------------------------------
# Counting


def pop_s3_setting(options, *names):
    """Take a setting out of the storage options, or read it from the environment."""
    values = [options.pop(key, None) for key in names]
    values += [os.environ.get(key.upper()) for key in names]
    return next(filter(None, values), None)


class CountingProxy:
    """Forward proxy on loopback that counts reads and sends them to the S3 endpoint."""

    overhead = (0, 0)

    def __init__(self, kwargs):
        options = {
            key.lower(): value
            for key, value in (kwargs.get("storage_options") or {}).items()
        }
        region = pop_s3_setting(options, "aws_region", "region")
        region = region or pop_s3_setting(
            options, "aws_default_region", "default_region"
        )
        s3_endpoint = pop_s3_setting(options, "aws_endpoint_url_s3")
        endpoint = pop_s3_setting(
            options, "aws_endpoint", "aws_endpoint_url", "endpoint", "endpoint_url"
        )
        endpoint = s3_endpoint or endpoint
        if not region and not endpoint:
            raise SystemExit(
                "Counting S3 requests needs a region or an endpoint. Set one in the "
                "storage options, or set AWS_REGION or AWS_ENDPOINT."
            )
        if region:
            options["region"] = region
        endpoint = urlsplit(endpoint or f"https://s3.{region}.amazonaws.com")
        if endpoint.scheme not in ("http", "https") or not endpoint.hostname:
            raise SystemExit("The S3 endpoint must be an http:// or https:// URL.")
        self.connect = (
            http.client.HTTPSConnection
            if endpoint.scheme == "https"
            else http.client.HTTPConnection
        )
        self.lock = threading.Lock()
        self.requests = 0
        self.bytes = 0
        self.failures = 0
        proxy = self
        local = threading.local()

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def forward(self):
                url = urlsplit(self.path)
                target = url.path + (f"?{url.query}" if url.query else "")
                skip = {"proxy-connection", "connection"}
                headers = {
                    k: v for k, v in self.headers.items() if k.lower() not in skip
                }
                for attempt in range(2):
                    conn = getattr(local, "conn", None)
                    if conn is None:
                        # Always the configured endpoint, whatever the request names.
                        conn = proxy.connect(
                            endpoint.hostname, endpoint.port, timeout=60
                        )
                        local.conn = conn
                    try:
                        conn.request(self.command, target, headers=headers)
                        response = conn.getresponse()
                        body = response.read()
                        break
                    except (http.client.HTTPException, OSError):
                        # S3 closes idle connections; reconnect once.
                        conn.close()
                        local.conn = None
                        if attempt:
                            raise
                with proxy.lock:
                    proxy.requests += 1
                    proxy.bytes += len(body)
                    # Opening a table may probe for objects that don't exist.
                    proxy.failures += response.status >= 400 and response.status != 404
                self.send_response(response.status)
                names = RESPONSE_HEADERS
                if self.command == "HEAD":
                    names += ("Content-Length",)
                else:
                    # S3 may send a chunked body, such as a listing. It is complete
                    # here, so give its length instead.
                    self.send_header("Content-Length", str(len(body)))
                for name in names:
                    value = response.getheader(name)
                    if value is not None:
                        # A line break would let a value start another header.
                        value = value.replace("\r", "").replace("\n", "")
                        self.send_header(name, value)
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_HEAD = forward

        class Server(http.server.ThreadingHTTPServer):
            daemon_threads = True
            request_queue_size = 256

        self.server = Server(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        options.update(
            aws_endpoint_url_s3=f"http://{endpoint.netloc}{endpoint.path.rstrip('/')}",
            allow_http="true",
            proxy_url=f"http://127.0.0.1:{self.server.server_port}",
        )
        self.connect_kwargs = {**kwargs, "storage_options": options}

    def read(self):
        with self.lock:
            return self.requests, self.bytes


class ProcessReads:
    """Read calls and bytes of this process, from /proc/self/io."""

    def __init__(self):
        # Reading the counters is itself a read; measure it so it can be left out.
        before, after = self.read(), self.read()
        self.overhead = (after[0] - before[0], after[1] - before[1])

    def read(self):
        fields = dict(
            line.split(": ") for line in Path("/proc/self/io").read_text().splitlines()
        )
        return int(fields["syscr"]), int(fields["rchar"])


def make_counter(uri, kwargs):
    if uri.startswith("s3://"):
        return CountingProxy(kwargs)
    if "://" not in uri and Path("/proc/self/io").exists():
        return ProcessReads()
    return None


def counted(counter, function):
    before = counter.read()
    result = function()
    after = counter.read()
    calls, size = counter.overhead
    return result, after[0] - before[0] - calls, after[1] - before[1] - size


def evict_page_cache(uri):
    """Drop a local database's files from the page cache."""
    for path in Path(uri).rglob("*"):
        if path.is_file():
            fd = os.open(path, os.O_RDONLY)
            try:
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            finally:
                os.close(fd)


# ---------------------------------------------------------------------------
# Windows


def fragment_layout(table):
    """(live rows, deleted rows) per fragment, or None without file access."""
    try:
        fragments = table.to_lance().get_fragments()
    except (ImportError, NotImplementedError):
        return None
    return [(f.count_rows(), f.num_deletions) for f in fragments]


def window_starts(case, length, layout, segments, num_rows, count, rng):
    """``count`` random window starts that belong to a case."""
    centered = []
    ranges = []
    if case in ("session", "split"):
        for left, right in zip(segments, segments[1:]):
            boundary = right["first_row"]
            contiguous = left["first_row"] + left["length"] == boundary
            if contiguous and (left["split"] != right["split"]) == (case == "split"):
                centered.append(boundary)
    elif layout is None:
        # No fragment boundaries to aim at: any window will do.
        if case == "within":
            ranges.append((0, num_rows - length))
    else:
        first = 0
        for index, (rows, deleted) in enumerate(layout):
            end = first + rows
            if case == "across" and 0 < index:
                if not deleted and not layout[index - 1][1]:
                    centered.append(first)
            elif rows >= length and case == ("deleted" if deleted else "within"):
                ranges.append((first, end - length))
            first = end
    # A window crosses a boundary when it starts 1 to length - 1 rows before it.
    for boundary in centered:
        low = max(0, boundary - length + 1)
        high = min(boundary - 1, num_rows - length)
        if low <= high:
            ranges.append((low, high))
    if not ranges:
        return []
    return [rng.randint(*rng.choice(ranges)) for _ in range(count)]


def check_window(path, reader, table, start, length, columns):
    """Whether a path returned exactly the requested rows, in order."""
    offsets = reader(table, start, length, ["_rowoffset"])["_rowoffset"].to_numpy()
    if not np.array_equal(offsets, np.arange(start, start + length)):
        return False
    if path == "take":
        return True
    rows = reader(table, start, length, columns).combine_chunks()
    expected = read_take(table, start, length, columns).combine_chunks()
    return rows.equals(expected)


# ---------------------------------------------------------------------------
# Measurement


def open_pinned(args, kwargs, name, version):
    table = lancedb.connect(args.uri, **kwargs).open_table(name)
    table.checkout(version)
    return table


def percentile(values, q):
    return float(np.percentile(values, q))


def measure(args, kwargs, name, version, cases, columns):
    """Measure every path on ``cases``, a dict of (case, length) to starts."""
    counter = make_counter(args.uri, kwargs)
    count_kwargs = kwargs
    if isinstance(counter, CountingProxy):
        count_kwargs = counter.connect_kwargs

    results = []
    readers = {}
    for path in PATHS:
        table = open_pinned(args, kwargs, name, version)
        try:
            readers[path] = (make_reader(path, table), table)
        except (ImportError, NotImplementedError) as error:
            results.append({"path": path, "error": repr(error)})

    for (case, length), starts in cases.items():
        latencies = {path: [] for path in readers}
        status = {path: "exact" for path in readers}
        for path, (reader, table) in readers.items():
            try:
                # Also loads the metadata of the fragments the case reads.
                for start in starts:
                    if not check_window(path, reader, table, start, length, columns):
                        status[path] = "WRONG ROWS"
            except Exception as error:
                status[path] = f"raises {type(error).__name__}"
        for start in starts:
            order = [path for path in readers if status[path] == "exact"]
            # Take turns going first, so no path always reads a warm window.
            random.Random(start).shuffle(order)
            for path in order:
                reader, table = readers[path]
                if args.evict_page_cache:
                    evict_page_cache(args.uri)
                begin = time.perf_counter()
                reader(table, start, length, columns)
                latencies[path].append((time.perf_counter() - begin) * 1000)
        for path, (reader, _) in readers.items():
            result = {
                "path": path,
                "table": name,
                "case": case,
                "length": length,
                "windows": len(starts),
                "status": status[path],
            }
            results.append(result)
            if status[path] != "exact":
                continue
            result["api_calls"] = statistics.fmean(
                api_calls(reader, start, length) for start in starts
            )
            result["p50_ms"] = percentile(latencies[path], 50)
            result["p95_ms"] = percentile(latencies[path], 95)

    if counter is None:
        return results
    by_key = {(r["path"], r.get("case"), r.get("length")): r for r in results}
    for path in readers:
        table, *opened = counted(
            counter, lambda: open_pinned(args, count_kwargs, name, version)
        )
        reader, *prepared = counted(counter, lambda: make_reader(path, table))
        first = None
        for (case, length), starts in cases.items():
            result = by_key[path, case, length]
            if result["status"] != "exact":
                continue
            counts = []
            for start in starts:

                def read():
                    reader(table, start, length, columns)

                _, *cold = counted(counter, read)
                first = first or cold
                # The first read of a fragment also loads its metadata.
                counts.append(counted(counter, read)[1:])
            result["requests"] = statistics.fmean(c[0] for c in counts)
            result["bytes_read"] = statistics.fmean(c[1] for c in counts)
        results.append(
            {
                "path": path,
                "table": name,
                "cold_start": {
                    "open_and_checkout": opened,
                    "prepare_reader": prepared,
                    "first_window": first,
                },
            }
        )
    if isinstance(counter, CountingProxy) and counter.failures:
        raise RuntimeError(f"{counter.failures} S3 requests failed while counting")
    return results


def check_past_end(args, kwargs, name, version, num_rows, columns):
    """A window that runs past the last row must raise, not come back short."""
    results = []
    table = open_pinned(args, kwargs, name, version)
    for path in ("take", "scan"):
        try:
            make_reader(path, table)(table, num_rows - 100, 4096, columns)
            status = "SHORT READ ACCEPTED"
        except Exception as error:
            status = f"raises {type(error).__name__}"
        results.append({"path": path, "case": "past end", "status": status})
    return results


def print_results(results):
    print(
        "| Case | Rows | Path | Result | API calls | Requests | MB read "
        "| p50 ms | p95 ms |"
    )
    print("| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |")

    def cell(result, key, digits, scale=1.0):
        return f"{result[key] / scale:.{digits}f}" if key in result else ""

    for r in results:
        if "case" in r:
            print(
                f"| {r['case']} | {r.get('length', '')} | {r['path']} | {r['status']} "
                f"| {cell(r, 'api_calls', 1)} | {cell(r, 'requests', 1)} "
                f"| {cell(r, 'bytes_read', 2, 1e6)} "
                f"| {cell(r, 'p50_ms', 2)} | {cell(r, 'p95_ms', 2)} |"
            )
    for r in results:
        if "case" not in r:
            print(json.dumps(r))


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--uri", required=True)
    parser.add_argument("--connect-kwargs", type=json.loads, default={})
    parser.add_argument("--table", default="frames")
    parser.add_argument("--version", type=int, help="default: the latest version")
    parser.add_argument("--segments", default="segments")
    parser.add_argument("--columns", nargs="+", default=["row", "state", "action"])
    parser.add_argument("--create", action="store_true", help="build the tables")
    parser.add_argument("--fragments", type=int, default=16)
    parser.add_argument("--rows-per-fragment", type=int, default=262_144)
    parser.add_argument(
        "--large-table",
        help="also read past row 2**32 of this one-column table, which --create builds",
    )
    parser.add_argument("--lengths", type=int, nargs="+", default=[4096, 16384])
    parser.add_argument("--windows", type=int, default=50, help="windows per case")
    parser.add_argument(
        "--evict-page-cache",
        action="store_true",
        help="drop a local database from the page cache before each timed read",
    )
    parser.add_argument("--output", help="write the results as JSON")
    args = parser.parse_args()
    if args.evict_page_cache and not hasattr(os, "posix_fadvise"):
        parser.error("--evict-page-cache needs os.posix_fadvise, which is missing here")
    if args.evict_page_cache and "://" in args.uri:
        parser.error("--evict-page-cache needs --uri to be a plain local path")
    return args


def main():
    args = parse_args()
    db = lancedb.connect(args.uri, **args.connect_kwargs)
    if args.create:
        create_tables(db, args)
        if args.large_table:
            create_large_table(db, args.large_table)
        return

    table = db.open_table(args.table)
    version = args.version or table.version
    table.checkout(version)
    num_rows = table.count_rows()
    segments = []
    if args.segments:
        rows = db.open_table(args.segments).search().to_list()
        segments = sorted(rows, key=lambda row: row["first_row"])
    layout = fragment_layout(table)
    rng = random.Random(0)
    cases = {}
    for case in WINDOW_CASES:
        for length in args.lengths:
            starts = window_starts(
                case, length, layout, segments, num_rows, args.windows, rng
            )
            if starts:
                cases[case, length] = starts

    kwargs = args.connect_kwargs
    results = measure(args, kwargs, args.table, version, cases, args.columns)
    results += check_past_end(args, kwargs, args.table, version, num_rows, args.columns)
    if args.large_table:
        large = db.open_table(args.large_table)
        last = large.count_rows()
        cases = {
            ("start above 2**32", length): [
                rng.randint(U32_MAX + 1, last - length) for _ in range(args.windows)
            ]
            for length in args.lengths
        }
        results += measure(
            args, kwargs, args.large_table, large.version, cases, ["value"]
        )

    print_results(results)
    if args.output:
        report = {
            "lancedb": lancedb.__version__,
            "platform": platform.platform(),
            "uri_scheme": urlsplit(args.uri).scheme or "file",
            "table_version": version,
            "rows": num_rows,
            "fragments": len(layout) if layout else None,
            "columns": args.columns,
            "evict_page_cache": args.evict_page_cache,
            "results": results,
        }
        Path(args.output).write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
