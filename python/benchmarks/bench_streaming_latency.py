#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Eight-rank data-ready latency benchmark consumer for StreamingDataset.

Runs ``world_size`` (default 8) ranks concurrently against a local Embedded
LanceDB table, collects steady-state :class:`BatchLatencyObservation` metrics
from every rank, and reports the slowest rank together with post-warmup
p50/p95/p99 distributions across all pipeline stages without imposing any
hard-coded training-step SLO.

Run with:
    cd python
    uv run --extra tests benchmarks/bench_streaming_latency.py
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import tempfile
import time
from typing import Any, Optional

import lancedb
import pyarrow as pa

from lancedb.streaming import (
    BatchLatencyObservation,
    LatencySummary,
    StreamingDataLoader,
    StreamingDataset,
    summarize_latency_observations,
)


def _make_table(db_path: str, num_rows: int, row_bytes: int):
    db = lancedb.connect(db_path)
    payload = b"x" * row_bytes
    data = pa.table(
        {
            "id": pa.array(range(num_rows), type=pa.int32()),
            "payload": pa.array([payload] * num_rows, type=pa.large_binary()),
        }
    )
    return db.create_table("bench_latency", data, mode="overwrite")


def _run_rank(
    db_path: str,
    *,
    rank: int,
    world_size: int,
    num_splits: int,
    batch_size: int,
    read_batch_size: int,
    num_workers: int,
    straggler_rank: Optional[int],
    straggler_delay_ms: float,
) -> tuple[int, tuple[BatchLatencyObservation, ...], dict[int, dict[str, int]]]:
    table = lancedb.connect(db_path).open_table("bench_latency")

    transform = None
    if straggler_rank is not None and rank == straggler_rank and straggler_delay_ms > 0:
        delay_s = straggler_delay_ms / 1000.0

        def _slow_transform(batch: pa.RecordBatch):
            time.sleep(delay_s)
            return batch.to_pylist()

        transform = _slow_transform

    dataset = StreamingDataset(
        table,
        num_splits=num_splits,
        shuffle_seed=42,
        rank=rank,
        world_size=world_size,
        read_batch_size=read_batch_size,
        transform=transform,
    )
    loader = StreamingDataLoader(
        dataset,
        batch_size=batch_size,
        num_workers=num_workers,
    )
    for _ in loader:
        pass
    return rank, dataset.latency_observations, dataset.worker_queue_depths


def run_benchmark(
    *,
    world_size: int = 8,
    num_splits: int = 16,
    rows_per_split: int = 128,
    batch_size: int = 8,
    read_batch_size: int = 16,
    num_workers: int = 0,
    warmup: int = 4,
    row_bytes: int = 1024,
    straggler_rank: Optional[int] = None,
    straggler_delay_ms: float = 0.0,
) -> dict[str, Any]:
    """Run all ranks concurrently and return the slowest-rank latency report."""
    if num_splits % world_size != 0:
        raise ValueError(
            f"num_splits ({num_splits}) must be divisible by world_size ({world_size})"
        )

    num_rows = num_splits * rows_per_split
    with tempfile.TemporaryDirectory(prefix="lancedb_latency_bench_") as db_path:
        _make_table(db_path, num_rows=num_rows, row_bytes=row_bytes)
        with ThreadPoolExecutor(max_workers=world_size) as pool:
            futures = [
                pool.submit(
                    _run_rank,
                    db_path,
                    rank=rank,
                    world_size=world_size,
                    num_splits=num_splits,
                    batch_size=batch_size,
                    read_batch_size=read_batch_size,
                    num_workers=num_workers,
                    straggler_rank=straggler_rank,
                    straggler_delay_ms=straggler_delay_ms,
                )
                for rank in range(world_size)
            ]
            rank_results = [fut.result() for fut in futures]

    all_observations: list[BatchLatencyObservation] = []
    worker_depths_by_rank: dict[int, dict[int, dict[str, int]]] = {}
    for rank, obs, worker_depths in rank_results:
        all_observations.extend(obs)
        worker_depths_by_rank[rank] = worker_depths

    summary: LatencySummary = summarize_latency_observations(
        all_observations, warmup=warmup
    )
    if not summary.by_rank:
        raise RuntimeError(
            "No post-warmup observations were collected; reduce --warmup or "
            "increase --rows-per-split"
        )

    slowest_rank, slowest_stats = max(
        summary.by_rank.items(),
        key=lambda item: item[1].consumer_wait_ms.p99_ms,
    )

    def _dist_dict(dist) -> dict[str, Any]:
        return {
            "count": dist.count,
            "mean_ms": round(dist.mean_ms, 3),
            "p50_ms": round(dist.p50_ms, 3),
            "p95_ms": round(dist.p95_ms, 3),
            "p99_ms": round(dist.p99_ms, 3),
            "max_ms": round(dist.max_ms, 3),
        }

    return {
        "world_size": world_size,
        "num_splits": num_splits,
        "batch_size": batch_size,
        "num_workers": num_workers,
        "warmup": warmup,
        "warmup_skipped": summary.warmup_skipped,
        "total_observations": summary.count,
        "slowest_rank": slowest_rank,
        "slowest_rank_distribution": {
            "consumer_wait_ms": _dist_dict(slowest_stats.consumer_wait_ms),
            "fetch_ms": _dist_dict(slowest_stats.fetch_ms),
            "transform_ms": _dist_dict(slowest_stats.transform_ms),
            "queue_wait_ms": _dist_dict(slowest_stats.queue_wait_ms),
            "max_raw_queue_depth": slowest_stats.max_raw_queue_depth,
            "max_prefetch_queue_depth": slowest_stats.max_prefetch_queue_depth,
        },
        "by_rank": {
            rank: {
                "consumer_wait_ms": _dist_dict(stats.consumer_wait_ms),
                "fetch_ms": _dist_dict(stats.fetch_ms),
                "transform_ms": _dist_dict(stats.transform_ms),
                "queue_wait_ms": _dist_dict(stats.queue_wait_ms),
                "worker_queue_depths": worker_depths_by_rank[rank],
            }
            for rank, stats in sorted(summary.by_rank.items())
        },
    }


def format_report(report: dict[str, Any]) -> str:
    """Format a human-readable slowest-rank and per-rank latency report."""
    lines = [
        f"StreamingDataset {report['world_size']}-rank data-ready latency benchmark "
        f"(num_splits={report['num_splits']}, batch_size={report['batch_size']}, "
        f"num_workers={report['num_workers']}, warmup={report['warmup']})",
        f"Post-warmup observations: {report['total_observations']} "
        f"(warmup skipped: {report['warmup_skipped']})",
        "",
    ]
    slowest_rank = report["slowest_rank"]
    slow = report["slowest_rank_distribution"]
    cw = slow["consumer_wait_ms"]
    lines.append(
        f"Slowest rank: rank {slowest_rank} | "
        f"consumer_wait p50={cw['p50_ms']:.3f}ms "
        f"p95={cw['p95_ms']:.3f}ms p99={cw['p99_ms']:.3f}ms max={cw['max_ms']:.3f}ms"
    )
    lines.append(
        f"  fetch p50={slow['fetch_ms']['p50_ms']:.3f}ms "
        f"p95={slow['fetch_ms']['p95_ms']:.3f}ms p99={slow['fetch_ms']['p99_ms']:.3f}ms"
    )
    lines.append(
        f"  transform p50={slow['transform_ms']['p50_ms']:.3f}ms "
        f"p95={slow['transform_ms']['p95_ms']:.3f}ms "
        f"p99={slow['transform_ms']['p99_ms']:.3f}ms"
    )
    lines.append(
        f"  queue_wait p50={slow['queue_wait_ms']['p50_ms']:.3f}ms "
        f"p95={slow['queue_wait_ms']['p95_ms']:.3f}ms "
        f"p99={slow['queue_wait_ms']['p99_ms']:.3f}ms"
    )
    lines.append("")
    lines.append(
        f"{'Rank':>4}  {'p50 (ms)':>10}  {'p95 (ms)':>10}  {'p99 (ms)':>10}  "
        f"{'max (ms)':>10}  {'tx p50 (ms)':>11}"
    )
    for rank, stats in report["by_rank"].items():
        rcw = stats["consumer_wait_ms"]
        rtx = stats["transform_ms"]
        lines.append(
            f"{rank:>4}  {rcw['p50_ms']:>10.3f}  {rcw['p95_ms']:>10.3f}  "
            f"{rcw['p99_ms']:>10.3f}  {rcw['max_ms']:>10.3f}  {rtx['p50_ms']:>11.3f}"
        )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Eight-rank StreamingDataset data-ready latency benchmark."
    )
    parser.add_argument("--world-size", type=int, default=8)
    parser.add_argument("--num-splits", type=int, default=16)
    parser.add_argument("--rows-per-split", type=int, default=128)
    parser.add_argument("--batch-size", type=int, default=8)
    parser.add_argument("--read-batch-size", type=int, default=16)
    parser.add_argument("--num-workers", type=int, default=0)
    parser.add_argument("--warmup", type=int, default=4)
    parser.add_argument("--row-bytes", type=int, default=1024)
    parser.add_argument("--straggler-rank", type=int, default=None)
    parser.add_argument("--straggler-delay-ms", type=float, default=0.0)
    parser.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args()

    report = run_benchmark(
        world_size=args.world_size,
        num_splits=args.num_splits,
        rows_per_split=args.rows_per_split,
        batch_size=args.batch_size,
        read_batch_size=args.read_batch_size,
        num_workers=args.num_workers,
        warmup=args.warmup,
        row_bytes=args.row_bytes,
        straggler_rank=args.straggler_rank,
        straggler_delay_ms=args.straggler_delay_ms,
    )
    if args.as_json:
        print(json.dumps(report, indent=2))
    else:
        print(format_report(report))


if __name__ == "__main__":
    main()
