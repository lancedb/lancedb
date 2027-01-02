#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Object-store requests made by StreamingDataset(blob_columns=...).

Compares the blob-fetch stage with a transform that fetches blobs row by row, on
two synthetic tables: small images read whole, and videos of which each row needs
one byte range. The tables are served to LanceDB by a read-only S3 server in this
process, which logs the size of every GET. Every method must return the same bytes.

Run with:
    cd python
    uv run --extra tests benchmarks/bench_streaming_blobs.py
"""

from __future__ import annotations

import argparse
import http.server
import json
import pathlib
import random
import tempfile
import threading
import time
from collections import Counter
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

import lancedb
import pyarrow as pa
from lancedb.streaming import StreamingDataset

KIB = 1024
BUCKETS = [4 * KIB, 64 * KIB, 256 * KIB, 1024 * KIB, 4096 * KIB]


class S3Server(http.server.ThreadingHTTPServer):
    """Serves the files under ``root`` as the bucket ``bench``."""

    daemon_threads = True
    request_queue_size = 256

    def __init__(self, root: pathlib.Path, latency: float):
        super().__init__(("127.0.0.1", 0), S3Handler)
        self.root = root
        self.latency = latency
        self.gets: list[int] = []


class S3Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: S3Server

    def log_message(self, *args):
        pass

    def _reply(self, status: int, body: bytes = b"", headers=None, length=None):
        self.send_response(status)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body) if length is None else length))
        self.end_headers()
        self.wfile.write(body)

    def _file(self):
        key = unquote(urlsplit(self.path).path).removeprefix("/bench/")
        path = self.server.root / key
        return path if path.is_file() else None

    @staticmethod
    def _headers(path):
        stat = path.stat()
        return {
            "ETag": f'"{stat.st_mtime_ns:x}-{stat.st_size:x}"',
            "Last-Modified": time.strftime(
                "%a, %d %b %Y %H:%M:%S GMT", time.gmtime(stat.st_mtime)
            ),
        }

    def do_HEAD(self):
        path = self._file()
        if path is None:
            return self._reply(404)
        self._reply(200, headers=self._headers(path), length=path.stat().st_size)

    def do_GET(self):
        query = parse_qs(urlsplit(self.path).query)
        if "list-type" in query:
            return self._list(query)
        path = self._file()
        if path is None:
            return self._reply(404)
        time.sleep(self.server.latency)
        size = path.stat().st_size
        headers = self._headers(path)
        start, stop, status = 0, size, 200
        if spec := self.headers.get("Range"):
            first, last = spec.removeprefix("bytes=").split("-")
            if first:
                start = int(first)
                stop = min(int(last) + 1, size) if last else size
            else:
                start = max(size - int(last), 0)
            headers["Content-Range"] = f"bytes {start}-{stop - 1}/{size}"
            status = 206
        with path.open("rb") as file:
            file.seek(start)
            body = file.read(stop - start)
        self.server.gets.append(len(body))
        self._reply(status, body, headers)

    def _list(self, query):
        prefix = query.get("prefix", [""])[0]
        delimiter = query.get("delimiter", [""])[0]
        contents, prefixes = [], set()
        for path in sorted(self.server.root.rglob("*")):
            key = path.relative_to(self.server.root).as_posix()
            if not path.is_file() or not key.startswith(prefix):
                continue
            head, found, _ = key[len(prefix) :].partition(delimiter or "\0")
            if found:
                prefixes.add(prefix + head + delimiter)
                continue
            stat = path.stat()
            modified = time.strftime(
                "%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(stat.st_mtime)
            )
            contents.append(
                f"<Contents><Key>{escape(key)}</Key><Size>{stat.st_size}</Size>"
                f"<LastModified>{modified}</LastModified></Contents>"
            )
        body = "".join(
            ["<ListBucketResult><IsTruncated>false</IsTruncated>"]
            + contents
            + [
                f"<CommonPrefixes><Prefix>{escape(p)}</Prefix></CommonPrefixes>"
                for p in sorted(prefixes)
            ]
            + ["</ListBucketResult>"]
        )
        self._reply(200, body.encode(), {"Content-Type": "application/xml"})


def make_images(db, num_rows: int) -> int:
    """Images of 20-60 KiB. Every byte is needed."""
    rng = random.Random(0)
    schema = pa.schema([pa.field("id", pa.int64()), lancedb.blob("image")])
    images = [rng.randbytes(rng.randint(20, 60) * KIB) for _ in range(num_rows)]
    table = db.create_table("images", schema=schema)
    table.add([{"id": i, "image": image} for i, image in enumerate(images)])
    return sum(map(len, images))


def make_videos(db, num_rows: int) -> int:
    """Videos of 1 MiB. Each row needs one clip of 32-96 KiB."""
    rng = random.Random(1)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("offset", pa.int64()),
            pa.field("length", pa.int64()),
            lancedb.blob("video"),
        ]
    )
    table = db.create_table("videos", schema=schema)
    needed = 0
    for first in range(0, num_rows, 64):
        rows = []
        for i in range(first, min(first + 64, num_rows)):
            length = rng.randint(32, 96) * KIB
            offset = rng.randrange(1024 * KIB - length)
            needed += length
            video = rng.randbytes(1024 * KIB)
            rows.append({"id": i, "offset": offset, "length": length, "video": video})
        table.add(rows)
    return needed


def image_methods(table):
    def per_row(batch):
        return [
            {"id": i, "image": table.fetch_blobs("image", [row_id])[0].as_py()}
            for i, row_id in zip(batch["id"].to_pylist(), batch["_rowid"].to_pylist())
        ]

    return {
        "blob_columns": dict(columns=["id"], blob_columns=["image"]),
        "per-row fetch": dict(columns=["id", "_rowid"], transform=per_row),
    }


def video_methods(table):
    def per_row(fetch):
        def transform(batch):
            return [{"id": row["id"], "video": fetch(row)} for row in batch.to_pylist()]

        return transform

    def fetch_range(row):
        request = (row["_rowid"], row["offset"], row["length"])
        return table.fetch_blob_ranges("video", [request])[0].as_py()

    def fetch_whole(row):
        blob = table.fetch_blobs("video", [row["_rowid"]])[0].as_py()
        return blob[row["offset"] :][: row["length"]]

    columns = ["id", "offset", "length"]
    return {
        "blob_columns": dict(
            columns=columns, blob_columns={"video": ("offset", "length")}
        ),
        "per-row range": dict(
            columns=[*columns, "_rowid"], transform=per_row(fetch_range)
        ),
        "per-row whole blob": dict(
            columns=[*columns, "_rowid"], transform=per_row(fetch_whole)
        ),
    }


def histogram(sizes: list[int]) -> dict[str, int]:
    labels = [f"<={edge // KIB} KiB" for edge in BUCKETS] + [
        f">{BUCKETS[-1] // KIB} KiB"
    ]
    counts = Counter(sum(size > edge for edge in BUCKETS) for size in sizes)
    return {label: counts[i] for i, label in enumerate(labels)}


def run(server, open_table, methods, column, needed, args) -> list[dict]:
    results = []
    expected = None
    for name in methods(None):
        table = open_table()
        options = methods(table)[name]
        ds = StreamingDataset(
            table,
            num_splits=args.num_splits,
            shuffle_seed=0,
            read_batch_size=args.read_batch_size,
            block_size=args.block_size,
            **options,
        )
        server.gets.clear()
        start = time.perf_counter()
        rows = {row["id"]: row[column] for row in ds}
        seconds = time.perf_counter() - start
        sizes = list(server.gets)
        expected = expected or rows
        assert rows == expected, f"{name} returned different bytes"
        assert sum(map(len, rows.values())) == needed
        results.append(
            {
                "method": name,
                "requests": len(sizes),
                "bytes_fetched": sum(sizes),
                "fetched_over_needed": round(sum(sizes) / needed, 3),
                "seconds": round(seconds, 2),
                "request_sizes": histogram(sizes),
            }
        )
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--num-splits", type=int, default=2)
    parser.add_argument("--read-batch-size", type=int, default=64)
    parser.add_argument("--block-size", type=int, default=None)
    parser.add_argument("--latency-ms", type=float, default=20.0)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        db = lancedb.connect(root / "db")
        needed = {
            "images": make_images(db, args.rows),
            "videos": make_videos(db, args.rows),
        }
        server = S3Server(root, args.latency_ms / 1000)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        options = {
            "aws_endpoint": f"http://127.0.0.1:{server.server_address[1]}",
            "aws_access_key_id": "bench",
            "aws_secret_access_key": "bench",
            "aws_region": "us-east-1",
            "allow_http": "true",
        }
        for name, column, methods in [
            ("images", "image", image_methods),
            ("videos", "video", video_methods),
        ]:
            # A new connection for each method, so none starts with a warm cache.
            def open_table(name=name):
                db = lancedb.connect("s3://bench/db", storage_options=options)
                return db.open_table(name)

            print(f"{name}: {args.rows} rows, {needed[name]:,} bytes needed")
            for result in run(server, open_table, methods, column, needed[name], args):
                print(json.dumps(result))
        server.shutdown()


if __name__ == "__main__":
    main()
