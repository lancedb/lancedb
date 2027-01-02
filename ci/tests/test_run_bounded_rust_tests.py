# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "run_bounded_rust_tests.py"
SPEC = importlib.util.spec_from_file_location("run_bounded_rust_tests", SCRIPT)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class FakePopen:
    def __init__(self, lines, returncode=0):
        self.stdout = io.StringIO("".join(lines))
        self._returncode = returncode

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def wait(self):
        return self._returncode


class RunBoundedRustTestsTest(unittest.TestCase):
    def test_discover_test_batches_includes_cdylib_bins_and_chunks_integration_tests(
        self,
    ):
        metadata = {
            "workspace_default_members": ["pkg-lib", "pkg-cli", "pkg-cdylib", "pkg-doc"],
            "workspace_members": [
                "pkg-lib",
                "pkg-cli",
                "pkg-cdylib",
                "pkg-doc",
                "pkg-non-default",
            ],
            "packages": [
                {
                    "id": "pkg-lib",
                    "targets": [
                        {"name": "lancedb", "kind": ["lib"], "test": True},
                        {"name": "z_test", "kind": ["test"], "test": True},
                        {"name": "a_test", "kind": ["test"], "test": True},
                        {"name": "disabled_test", "kind": ["test"], "test": False},
                        {"name": "simple", "kind": ["example"], "test": True},
                    ],
                },
                {
                    "id": "pkg-cli",
                    "targets": [
                        {"name": "lancedb_cli", "kind": ["lib"], "test": True},
                        {"name": "lancedb", "kind": ["bin"], "test": True},
                        {"name": "command_surface", "kind": ["test"], "test": True},
                    ],
                },
                {
                    "id": "pkg-cdylib",
                    "targets": [
                        {"name": "_lancedb", "kind": ["cdylib"], "test": True},
                    ],
                },
                {
                    "id": "pkg-doc",
                    "targets": [
                        {"name": "multimodal", "kind": ["example"], "test": False},
                    ],
                },
                {
                    "id": "pkg-non-default",
                    "targets": [
                        {"name": "ignored_test", "kind": ["test"], "test": True},
                    ],
                },
            ],
        }

        batches = RUNNER.discover_test_batches(metadata, batch_size=2)
        self.assertEqual(
            batches,
            [
                ["--lib"],
                ["--bins"],
                ["--test", "a_test", "--test", "command_surface"],
                ["--test", "z_test"],
            ],
        )

    def test_discover_test_batches_recognizes_cdylib_only_workspace(self):
        metadata = {
            "workspace_default_members": ["pkg-py"],
            "packages": [
                {
                    "id": "pkg-py",
                    "targets": [
                        {"name": "_lancedb", "kind": ["cdylib"], "test": True},
                    ],
                }
            ],
        }
        self.assertEqual(
            RUNNER.discover_test_batches(metadata, batch_size=2),
            [["--lib"]],
        )

    def test_discover_test_batches_rejects_empty_or_invalid_batch_size(self):
        with self.assertRaises(ValueError):
            RUNNER.discover_test_batches({"packages": []}, batch_size=2)
        with self.assertRaises(ValueError):
            RUNNER.discover_test_batches({"packages": []}, batch_size=0)

    def test_run_batch_defers_cleanup_until_after_test_run_and_preserves_ordinary_binary(
        self,
    ):
        with tempfile.TemporaryDirectory() as temp:
            target_dir = Path(temp) / "target"
            deps_dir = target_dir / "ci" / "deps"
            deps_dir.mkdir(parents=True)

            ordinary_bin = target_dir / "ci" / "lancedb"
            ordinary_bin.write_bytes(b"cli-binary")
            rlib_file = deps_dir / "liblancedb.rlib"
            rlib_file.write_bytes(b"rlib")
            test_exe = deps_dir / "command_surface-123456"
            test_exe.write_bytes(b"test-binary")
            dsym_dir = Path(f"{test_exe}.dSYM")
            dsym_dir.mkdir()
            (dsym_dir / "info").write_text("dwarf")

            messages = [
                {
                    "reason": "compiler-artifact",
                    "target": {"name": "lancedb", "kind": ["bin"]},
                    "profile": {"test": False},
                    "executable": str(ordinary_bin),
                },
                {
                    "reason": "compiler-artifact",
                    "target": {"name": "lancedb", "kind": ["lib"]},
                    "profile": {"test": False},
                    "executable": None,
                },
                {
                    "reason": "compiler-artifact",
                    "target": {"name": "command_surface", "kind": ["test"]},
                    "profile": {"test": True},
                    "executable": str(test_exe),
                },
                {"reason": "build-finished", "success": True},
            ]
            lines = [json.dumps(m) + "\n" for m in messages]

            seen_during_run = {}

            def fake_run(cmd, check=False):
                seen_during_run["cmd"] = cmd
                seen_during_run["test_exe_exists"] = test_exe.exists()
                seen_during_run["ordinary_bin_exists"] = ordinary_bin.exists()
                return mock.Mock(returncode=0)

            with (
                mock.patch.object(
                    RUNNER.subprocess, "Popen", return_value=FakePopen(lines, 0)
                ) as mock_popen,
                mock.patch.object(RUNNER.subprocess, "run", side_effect=fake_run),
            ):
                rc = RUNNER.run_batch(
                    profile="ci",
                    features="aws,remote",
                    target_args=["--test", "command_surface"],
                    target_dir=target_dir,
                    locked=True,
                )

            self.assertEqual(rc, 0)
            self.assertEqual(
                mock_popen.call_args[0][0],
                [
                    "cargo",
                    "test",
                    "--profile",
                    "ci",
                    "--features",
                    "aws,remote",
                    "--locked",
                    "--no-run",
                    "--message-format=json,json-diagnostic-rendered-ansi",
                    "--test",
                    "command_surface",
                ],
            )
            self.assertEqual(
                seen_during_run["cmd"],
                [
                    "cargo",
                    "test",
                    "--profile",
                    "ci",
                    "--features",
                    "aws,remote",
                    "--locked",
                    "--test",
                    "command_surface",
                ],
            )
            # Cleanup must not happen before cargo test finishes.
            self.assertTrue(seen_during_run["test_exe_exists"])
            self.assertTrue(seen_during_run["ordinary_bin_exists"])
            # After run_batch exits, only test artifacts are removed.
            self.assertFalse(test_exe.exists())
            self.assertFalse(dsym_dir.exists())
            self.assertTrue(ordinary_bin.exists())
            self.assertTrue(rlib_file.exists())

    def test_run_batch_cleans_up_on_test_failure_and_propagates_exit_code(self):
        with tempfile.TemporaryDirectory() as temp:
            target_dir = Path(temp) / "target"
            deps_dir = target_dir / "ci" / "deps"
            deps_dir.mkdir(parents=True)
            test_exe = deps_dir / "failing_test-abc"
            test_exe.write_bytes(b"test-binary")

            lines = [
                json.dumps(
                    {
                        "reason": "compiler-artifact",
                        "target": {"name": "failing_test", "kind": ["test"]},
                        "profile": {"test": True},
                        "executable": str(test_exe),
                    }
                )
                + "\n"
            ]

            with (
                mock.patch.object(
                    RUNNER.subprocess, "Popen", return_value=FakePopen(lines, 0)
                ),
                mock.patch.object(
                    RUNNER.subprocess, "run", return_value=mock.Mock(returncode=101)
                ),
            ):
                rc = RUNNER.run_batch(
                    profile="ci",
                    features="aws",
                    target_args=["--test", "failing_test"],
                    target_dir=target_dir,
                )

            self.assertEqual(rc, 101)
            self.assertFalse(test_exe.exists())

    def test_run_batch_propagates_build_failure_and_skips_execution(self):
        with tempfile.TemporaryDirectory() as temp:
            target_dir = Path(temp) / "target"
            deps_dir = target_dir / "ci" / "deps"
            deps_dir.mkdir(parents=True)
            partial_exe = deps_dir / "already_linked-abc"
            partial_exe.write_bytes(b"partial")

            lines = [
                json.dumps(
                    {
                        "reason": "compiler-artifact",
                        "target": {"name": "already_linked", "kind": ["test"]},
                        "profile": {"test": True},
                        "executable": str(partial_exe),
                    }
                )
                + "\n",
                json.dumps(
                    {
                        "reason": "compiler-message",
                        "message": {"rendered": "error: link failed\n"},
                    }
                )
                + "\n",
            ]

            stderr_buf = io.StringIO()
            with (
                mock.patch.object(
                    RUNNER.subprocess, "Popen", return_value=FakePopen(lines, 101)
                ),
                mock.patch.object(RUNNER.subprocess, "run") as mock_run,
                mock.patch.object(RUNNER.sys, "stderr", stderr_buf),
            ):
                rc = RUNNER.run_batch(
                    profile="ci",
                    features="aws",
                    target_args=["--test", "broken"],
                    target_dir=target_dir,
                )

            self.assertEqual(rc, 101)
            mock_run.assert_not_called()
            self.assertIn("error: link failed", stderr_buf.getvalue())
            self.assertFalse(partial_exe.exists())

    def test_run_batch_refuses_deleting_outside_target_dir(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            target_dir = root / "target"
            target_dir.mkdir()
            outside = root / "outside-bin"
            outside.write_bytes(b"keep")

            lines = [
                json.dumps(
                    {
                        "reason": "compiler-artifact",
                        "target": {"name": "foreign", "kind": ["test"]},
                        "profile": {"test": True},
                        "executable": str(outside),
                    }
                )
                + "\n"
            ]

            with (
                mock.patch.object(
                    RUNNER.subprocess, "Popen", return_value=FakePopen(lines, 0)
                ),
                mock.patch.object(
                    RUNNER.subprocess, "run", return_value=mock.Mock(returncode=0)
                ),
            ):
                rc = RUNNER.run_batch(
                    profile="ci",
                    features="",
                    target_args=["--test", "foreign"],
                    target_dir=target_dir,
                )

            self.assertEqual(rc, 1)
            self.assertEqual(outside.read_bytes(), b"keep")


if __name__ == "__main__":
    unittest.main()
