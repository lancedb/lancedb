# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

# --8<-- [start:online_windows]
import argparse
import random
from pathlib import Path

import lancedb
import torch
from lancedb.permutation import Permutation
from torch.utils.data import DataLoader

WINDOW_SEED = 42


def window_requests(row_count, first_step, total_steps):
    for step in range(first_step, total_steps):
        rng = random.Random(WINDOW_SEED + step)
        length = rng.randint(4, 12)
        start = rng.randrange(row_count - length + 1)
        yield start, length


class Windows:
    def __init__(self, rows):
        self.rows = rows.with_format("arrow")

    def __getitem__(self, request):
        start, length = request
        return self.rows.take_offsets(list(range(start, start + length)))


def train(run_dir, total_steps, workers):
    run_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = run_dir / "checkpoint.pt"
    db = lancedb.connect(str(run_dir / "data"))
    torch.manual_seed(7)
    model = torch.nn.Linear(1, 1)
    optimizer = torch.optim.SGD(model.parameters(), lr=0.01, momentum=0.9)
    first_step = 0

    if checkpoint.exists():
        saved = torch.load(checkpoint, weights_only=True)
        table = db.open_table("readings")
        table.checkout(saved["version"])
        model.load_state_dict(saved["model"])
        optimizer.load_state_dict(saved["optimizer"])
        first_step = saved["next_step"]
    else:
        table = db.create_table(
            "readings", [{"reading": i} for i in range(64)], exist_ok=True
        )
        table.checkout(table.version)

    rows = Permutation.identity(table)
    loader = DataLoader(
        Windows(rows),
        sampler=window_requests(len(rows), first_step, total_steps),
        batch_size=None,
        num_workers=workers,
        multiprocessing_context="spawn" if workers else None,
        in_order=True,
    )
    for step, window in enumerate(loader, start=first_step):
        readings = window.column(0).to_pylist()
        x = torch.tensor(readings, dtype=torch.float32).view(-1, 1) / 64
        optimizer.zero_grad()
        (model(x) - x).square().mean().backward()
        optimizer.step()

        pending = checkpoint.with_suffix(".tmp")
        torch.save(
            {
                "version": table.version,
                "next_step": step + 1,
                "model": model.state_dict(),
                "optimizer": optimizer.state_dict(),
            },
            pending,
        )
        pending.replace(checkpoint)
        print(step, readings, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("total_steps", type=int)
    parser.add_argument("--workers", type=int, default=2)
    args = parser.parse_args()
    train(args.run_dir, args.total_steps, args.workers)
# --8<-- [end:online_windows]
