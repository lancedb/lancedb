# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import argparse
import ast
import builtins
import json
import os
import selectors
import signal
import subprocess
import sys
import time
import unittest
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

import lancedb
import pytest
from lancedb.permutation import Permutation

torch = pytest.importorskip("torch")
import length_batches  # noqa: E402
import online_windows  # noqa: E402


def _run_windows(root, workers, pause_at):
    requests = online_windows.window_requests
    issued = 0

    def count_requests(*args):
        nonlocal issued
        for request in requests(*args):
            issued += 1
            yield request

    def log(step, readings, *, flush):
        builtins.print(step, readings, flush=flush)
        if step + 1 == pause_at:
            assert issued > pause_at, "The sampler must be ahead of the model"
            builtins.print("ready", issued, flush=True)
            time.sleep(180)

    online_windows.window_requests = count_requests
    online_windows.print = log
    online_windows.train(root, total_steps=12, workers=workers)


def _run_audio(root, workers, world_size, pause_at):
    # This small driver plays the role of the distributed training loop. Each
    # rank owns a loader, and all ranks finish one global batch before saving.
    root.mkdir(exist_ok=True)
    checkpoint = root / "audio-checkpoint.json"
    uri = str(root / "data")
    if checkpoint.exists():
        state = json.loads(checkpoint.read_text())
        table = lancedb.connect(uri).open_table("clips")
    else:
        table = length_batches.create_clips(uri)
        state = {"version": table.version, "epoch": 0, "trained_batches": 0}

    table.checkout(state["version"])
    for epoch in range(state["epoch"], 2):
        first_batch = state["trained_batches"]
        loaders = [
            length_batches.make_loader(
                table,
                rank,
                world_size,
                epoch=epoch,
                trained_batches=first_batch,
                workers=workers,
            )
            for rank in range(world_size)
        ]

        for step, shards in enumerate(zip(*loaders, strict=True), start=first_batch):
            global_ids = []
            for clip_ids, waveforms, lengths in shards:
                assert len(clip_ids) == 4 // world_size
                assert waveforms.shape == (len(clip_ids), int(lengths.max()))
                for clip_id, waveform, length in zip(
                    clip_ids, waveforms, lengths, strict=True
                ):
                    row_number = int(clip_id.removeprefix("clip-"))
                    assert length == 8 + row_number % 12
                    assert waveform[:length].tolist() == [float(row_number)] * length
                    assert waveform[length:].count_nonzero() == 0
                global_ids.extend(clip_ids)

            pending = checkpoint.with_suffix(".tmp")
            state["trained_batches"] = step + 1
            pending.write_text(json.dumps(state))
            pending.replace(checkpoint)
            print(step, global_ids, flush=True)
            if epoch == 1 and step + 1 == pause_at:
                print("ready", flush=True)
                time.sleep(180)
        state.update(epoch=epoch + 1, trained_batches=0)


@unittest.skipUnless(
    os.name == "posix", "These tests interrupt a process group with SIGKILL"
)
class TestCustomSamplers(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)

    def run_example(self, example, name, *, workers, world_size=1, kill_after=None):
        run_dir = self.directory / name
        command = [
            sys.executable,
            str(Path(__file__).resolve()),
            example,
            str(run_dir),
            "--workers",
            str(workers),
            "--world-size",
            str(world_size),
        ]
        if kill_after is None:
            output = subprocess.check_output(command, text=True, timeout=120)
            return self.parse(output)

        stderr_path = self.directory / f"{name}-stderr.log"
        with (
            stderr_path.open("w") as stderr,
            subprocess.Popen(
                [*command, "--pause-at", str(kill_after)],
                stdout=subprocess.PIPE,
                stderr=stderr,
                start_new_session=True,
            ) as child,
            selectors.DefaultSelector() as reads,
        ):
            reads.register(child.stdout, selectors.EVENT_READ)
            output = b""
            try:
                while b"\nready" not in output:
                    self.assertTrue(
                        reads.select(100), "Child did not reach the checkpoint"
                    )
                    chunk = os.read(child.stdout.fileno(), 4096)
                    self.assertTrue(chunk, stderr_path.read_text())
                    output += chunk
            finally:
                with suppress(ProcessLookupError):
                    os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=15)
            self.assertEqual(child.returncode, -signal.SIGKILL)
        logs, marker = output.decode().split("\nready", maxsplit=1)
        if example == "windows":
            print(
                f"window sampler issued {int(marker)} requests by trained step {kill_after}"
            )
        return self.parse(logs)

    @staticmethod
    def parse(output):
        return [ast.literal_eval(line.split(" ", 1)[1]) for line in output.splitlines()]

    def test_windows_kill_and_resume(self):
        baseline = self.run_example("windows", "windows-complete", workers=0)
        prefix = self.run_example("windows", "windows-resume", workers=2, kill_after=5)
        interrupted = self.directory / "windows-resume"
        saved = torch.load(interrupted / "checkpoint.pt", weights_only=True)
        self.assertEqual(saved["next_step"], 5)

        # Advance the table so accidentally reading its latest version is observable.
        table = lancedb.connect(str(interrupted / "data")).open_table("readings")
        table.add([{"reading": i} for i in range(64, 128)])
        self.assertGreater(table.version, saved["version"])

        suffix = self.run_example("windows", "windows-resume", workers=1)
        self.assertEqual(len(prefix), 5)
        self.assertEqual(len(suffix), 7)
        self.assertEqual(prefix + suffix, baseline)
        self.assertGreater(len({len(window) for window in baseline}), 1)
        for window in baseline:
            self.assertTrue(4 <= len(window) <= 12)
            self.assertTrue(0 <= window[0] <= window[-1] < 64)
            self.assertEqual(window, list(range(window[0], window[-1] + 1)))

        actual = torch.load(interrupted / "checkpoint.pt", weights_only=True)
        expected = torch.load(
            self.directory / "windows-complete" / "checkpoint.pt", weights_only=True
        )
        self.assertEqual(actual["version"], saved["version"])
        self.assertEqual(actual["next_step"], 12)
        for key, value in expected["model"].items():
            self.assertTrue(torch.equal(value, actual["model"][key]), key)
        for key, value in expected["optimizer"]["state"].items():
            self.assertTrue(
                torch.equal(
                    value["momentum_buffer"],
                    actual["optimizer"]["state"][key]["momentum_buffer"],
                ),
                key,
            )

    def test_length_batches_kill_and_resume(self):
        baseline = self.run_example("audio", "audio-complete", workers=0, world_size=1)
        two_ranks = self.run_example("audio", "audio-two-rank", workers=1, world_size=2)
        self.assertEqual(two_ranks, baseline)

        prefix = self.run_example(
            "audio", "audio-resume", workers=1, world_size=2, kill_after=5
        )
        interrupted = self.directory / "audio-resume"
        saved = json.loads((interrupted / "audio-checkpoint.json").read_text())
        self.assertEqual(saved["epoch"], 1)
        self.assertEqual(saved["trained_batches"], 5)

        table = lancedb.connect(str(interrupted / "data")).open_table("clips")
        table.add(
            [
                {"clip_id": f"new-{i}", "num_frames": 8, "waveform": [0.0] * 8}
                for i in range(4)
            ]
        )
        self.assertGreater(table.version, saved["version"])

        suffix = self.run_example("audio", "audio-resume", workers=0, world_size=1)
        self.assertEqual(len(prefix), 17)
        self.assertEqual(len(suffix), 7)
        self.assertEqual(prefix + suffix, baseline)

        # Fixture supplies 18 clips in the first group and 16 in each other
        # group, so dropping two rows leaves 12 complete batches of four per epoch.
        self.assertEqual(len(baseline), 24)
        epochs = [baseline[:12], baseline[12:]]
        self.assertNotEqual(epochs[0], epochs[1])
        trained = [{clip for batch in epoch for clip in batch} for epoch in epochs]
        self.assertEqual([len(clips) for clips in trained], [48, 48])
        self.assertNotEqual(trained[0], trained[1])
        for batch in baseline:
            self.assertEqual(len(batch), 4)
            lengths = [8 + int(clip.removeprefix("clip-")) % 12 for clip in batch]
            self.assertLessEqual(max(lengths) - min(lengths), 3)

    def test_length_batches_ignore_scan_order(self):
        table = length_batches.create_clips(str(self.directory / "scan-order"))
        table.checkout(table.version)
        scan = Permutation.iter

        def reversed_scan(rows, *args, **kwargs):
            for batch in reversed(list(scan(rows, *args, **kwargs))):
                yield batch.take(list(reversed(range(batch.num_rows))))

        with (
            mock.patch.object(Permutation, "iter", reversed_scan),
            mock.patch.object(length_batches, "LENGTH_READ_SIZE", 16),
        ):
            rows = Permutation.identity(table).with_format("arrow")
            scanned = [
                clip
                for batch in rows.iter(batch_size=16)
                for clip in batch.column("clip_id").to_pylist()
            ]
            self.assertEqual(scanned, [f"clip-{i}" for i in reversed(range(50))])
            batches = list(
                length_batches.make_loader(table, rank=0, world_size=1, workers=0)
            )

        self.assertEqual(len(batches), 12)
        self.assertEqual(len({clip for clips, _, _ in batches for clip in clips}), 48)
        for _, _, lengths in batches:
            self.assertEqual(len({length // 4 for length in lengths.tolist()}), 1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("example", choices=["windows", "audio"])
    parser.add_argument("root", type=Path)
    parser.add_argument("--workers", type=int, default=0)
    parser.add_argument("--world-size", type=int, default=1)
    parser.add_argument("--pause-at", type=int, default=-1)
    args = parser.parse_args()
    if args.example == "windows":
        _run_windows(args.root, args.workers, args.pause_at)
    else:
        _run_audio(args.root, args.workers, args.world_size, args.pause_at)
