# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""Run workspace Rust unit and integration tests under a bounded disk budget.

Linking all workspace test binaries in one `cargo test --lib --tests` invocation
retains every Mach-O test executable simultaneously in `target/<profile>/deps/`,
which can exhaust disk space on hosted macOS 15 runners. This runner executes
workspace-scoped `--lib`, `--bins`, and small batches of `--test <name>` targets
with identical unified features (avoiding dependency recompilation) and discards
each batch's completed test executables once Cargo exits.
"""

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

CI_DIR = Path(__file__).resolve().parent
if str(CI_DIR) not in sys.path:
    sys.path.insert(0, str(CI_DIR))

from build_no_lock import discard_test_executable  # noqa: E402

LIB_TARGET_KINDS = frozenset(
    {"lib", "rlib", "cdylib", "dylib", "staticlib", "proc-macro"}
)


def discover_test_batches(metadata: dict, batch_size: int) -> list[list[str]]:
    if batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size}")

    member_ids = set(
        metadata.get("workspace_default_members")
        or metadata.get("workspace_members")
        or []
    )
    has_lib = False
    has_bins = False
    integration_tests: set[str] = set()

    for package in metadata.get("packages", []):
        if member_ids and package.get("id") not in member_ids:
            continue
        for target in package.get("targets", []):
            if target.get("test", True) is False:
                continue
            kinds = set(target.get("kind", []))
            if kinds & LIB_TARGET_KINDS:
                has_lib = True
            if "bin" in kinds:
                has_bins = True
            if "test" in kinds:
                integration_tests.add(target["name"])

    batches: list[list[str]] = []
    if has_lib:
        batches.append(["--lib"])
    if has_bins:
        batches.append(["--bins"])
    sorted_tests = sorted(integration_tests)
    for start in range(0, len(sorted_tests), batch_size):
        chunk = sorted_tests[start : start + batch_size]
        batches.append([arg for name in chunk for arg in ("--test", name)])

    if not batches:
        raise ValueError("No Cargo test targets discovered in workspace default members")
    return batches


def cleanup_artifacts(artifact_messages: list[dict], target_dir: Path) -> bool:
    cleanup_failed = False
    resolved_target = target_dir.resolve()
    for message in artifact_messages:
        executable = message.get("executable")
        try:
            removed = discard_test_executable(message, target_dir)
        except (OSError, ValueError) as error:
            print(
                f"Cannot discard completed test executable: {error}",
                file=sys.stderr,
                flush=True,
            )
            cleanup_failed = True
            continue
        if removed and executable is not None:
            dsym = Path(f"{executable}.dSYM")
            try:
                if dsym.exists() and dsym.resolve().is_relative_to(resolved_target):
                    shutil.rmtree(dsym)
            except OSError as error:
                print(
                    f"Cannot discard test dSYM bundle {dsym}: {error}",
                    file=sys.stderr,
                    flush=True,
                )
                cleanup_failed = True
    return cleanup_failed


def run_batch(
    profile: str,
    features: str,
    target_args: list[str],
    target_dir: Path,
    locked: bool = True,
) -> int:
    base = ["cargo", "test", "--profile", profile]
    if features:
        base.extend(["--features", features])
    if locked:
        base.append("--locked")

    build_cmd = [
        *base,
        "--no-run",
        "--message-format=json,json-diagnostic-rendered-ansi",
        *target_args,
    ]
    run_cmd = [*base, *target_args]

    artifact_messages: list[dict] = []
    build_rc = 0
    run_rc = 0
    cleanup_failed = False

    print(
        json.dumps(
            {
                "bounded_test_batch": target_args,
                "filesystem_free_bytes": shutil.disk_usage(
                    target_dir if target_dir.exists() else Path(".")
                ).free,
            }
        ),
        flush=True,
    )

    try:
        with subprocess.Popen(build_cmd, stdout=subprocess.PIPE, text=True) as process:
            assert process.stdout is not None
            for line in process.stdout:
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    print(line, end="", flush=True)
                    continue
                if not isinstance(message, dict):
                    print(line, end="", flush=True)
                    continue
                reason = message.get("reason")
                if reason == "compiler-message":
                    diagnostic = message["message"]
                    sys.stderr.write(
                        diagnostic.get("rendered") or json.dumps(diagnostic) + "\n"
                    )
                    sys.stderr.flush()
                elif reason == "compiler-artifact":
                    artifact_messages.append(message)
                elif reason not in {"build-script-executed", "build-finished"}:
                    print(line, end="", flush=True)
            build_rc = process.wait()

        if build_rc == 0:
            run_rc = subprocess.run(run_cmd, check=False).returncode
    finally:
        # Defer cleanup until Cargo has exited so active test processes and
        # Cargo bookkeeping never observe missing executables mid-run.
        cleanup_failed = cleanup_artifacts(artifact_messages, target_dir)

    if build_rc != 0:
        return build_rc
    if run_rc != 0:
        return run_rc
    return int(cleanup_failed)


def report_disk_usage(label: str) -> None:
    usage = shutil.disk_usage(".")
    print(
        json.dumps(
            {
                "disk_report": label,
                "total_bytes": usage.total,
                "used_bytes": usage.used,
                "free_bytes": usage.free,
            }
        ),
        flush=True,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Cargo workspace tests in bounded disk-budget batches."
    )
    parser.add_argument("--profile", default="ci")
    parser.add_argument("--features", default="")
    parser.add_argument("--batch-size", type=int, default=2)
    parser.add_argument(
        "--no-locked",
        dest="locked",
        action="store_false",
        default=True,
        help="Omit --locked when invoking cargo test.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report_disk_usage("before")

    metadata_proc = subprocess.run(
        ["cargo", "metadata", "--format-version=1", "--no-deps"],
        stdout=subprocess.PIPE,
        text=True,
        check=False,
    )
    if metadata_proc.returncode != 0:
        return metadata_proc.returncode

    metadata = json.loads(metadata_proc.stdout)
    target_dir = Path(metadata["target_directory"])
    batches = discover_test_batches(metadata, args.batch_size)
    print(
        json.dumps(
            {
                "discovered_batches": len(batches),
                "batch_size": args.batch_size,
            }
        ),
        flush=True,
    )

    try:
        for target_args in batches:
            rc = run_batch(
                profile=args.profile,
                features=args.features,
                target_args=target_args,
                target_dir=target_dir,
                locked=args.locked,
            )
            if rc != 0:
                return rc
    finally:
        report_disk_usage("after")
    return 0


if __name__ == "__main__":
    sys.exit(main())
