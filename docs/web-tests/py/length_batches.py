# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

# --8<-- [start:length_batches]
import random
from collections import defaultdict
from tempfile import TemporaryDirectory

import lancedb
import torch
from lancedb.permutation import Permutation
from torch.nn.utils.rnn import pad_sequence
from torch.utils.data import DataLoader

GLOBAL_BATCH_SIZE = 4
SAMPLER_SEED = 42
LENGTH_READ_SIZE = 1024


def global_batches(rows, epoch=0):
    # Only the length column is read during planning, by row offset.
    lengths = rows.select_columns(["num_frames"]).with_format("arrow")
    groups = defaultdict(list)
    row_count = len(rows)
    for start in range(0, row_count, LENGTH_READ_SIZE):
        offsets = range(start, min(start + LENGTH_READ_SIZE, row_count))
        chunk = lengths.take_offsets(list(offsets)).column(0).to_pylist()
        for offset, length in zip(offsets, chunk, strict=True):
            groups[length // 4].append(offset)

    rng = random.Random(SAMPLER_SEED + epoch)
    batches = []
    for group in sorted(groups):
        indices = groups[group]
        rng.shuffle(indices)
        for start in range(0, len(indices) - GLOBAL_BATCH_SIZE + 1, GLOBAL_BATCH_SIZE):
            batches.append(indices[start : start + GLOBAL_BATCH_SIZE])
    rng.shuffle(batches)
    return batches


def collate_clips(clips):
    waveforms = [torch.tensor(clip["waveform"], dtype=torch.float32) for clip in clips]
    return (
        [clip["clip_id"] for clip in clips],
        pad_sequence(waveforms, batch_first=True),
        torch.tensor([len(waveform) for waveform in waveforms]),
    )


def make_loader(table, rank, world_size, epoch=0, trained_batches=0, workers=2):
    if not 0 <= rank < world_size or GLOBAL_BATCH_SIZE % world_size:
        raise ValueError(
            "Provide a valid rank and a world size that divides the batch size"
        )

    rows = Permutation.identity(table)
    batches = global_batches(rows, epoch)
    if not 0 <= trained_batches <= len(batches):
        raise ValueError("The saved batch position is outside this epoch")

    per_rank = GLOBAL_BATCH_SIZE // world_size
    start = rank * per_rank
    return DataLoader(
        rows.select_columns(["clip_id", "waveform"]),
        batch_sampler=[
            batch[start : start + per_rank] for batch in batches[trained_batches:]
        ],
        collate_fn=collate_clips,
        num_workers=workers,
        multiprocessing_context="spawn" if workers else None,
        in_order=True,
    )


def create_clips(uri):
    clips = []
    for i in range(50):
        length = 8 + i % 12
        clips.append(
            {
                "clip_id": f"clip-{i}",
                "num_frames": length,
                "waveform": [float(i)] * length,
            }
        )
    return lancedb.connect(uri).create_table("clips", clips)


if __name__ == "__main__":
    with TemporaryDirectory() as uri:
        table = create_clips(uri)
        table.checkout(table.version)
        for epoch in range(2):
            for rank in range(2):
                loader = make_loader(table, rank=rank, world_size=2, epoch=epoch)
                for step, (clip_ids, waveforms, lengths) in enumerate(loader):
                    shape = tuple(waveforms.shape)
                    print(epoch, rank, step, clip_ids, shape, lengths.tolist())
# --8<-- [end:length_batches]
