# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

"""
Decide which version a release run publishes.

Each release branch declares the version it is working towards in
`.bumpversion.toml`. That declared version, not the newest tag in the
repository, decides what gets released:

* A stable release publishes exactly the declared version.
* A beta publishes the declared version plus the next unused `-beta.N`, counting
  only the betas of that same version.

Tags from other release lines are used only to reject mistakes and to work out
whether this release is the newest stable one.
"""

import argparse
import json
import re
import sys
import tomllib
from dataclasses import asdict, dataclass
from pathlib import Path

VERSION = re.compile(
    r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-beta\.(0|[1-9]\d*))?"
)
RELEASE_BRANCH = re.compile(r"release/v(0|[1-9]\d*)\.(0|[1-9]\d*)")

Base = tuple[int, int, int]


class ReleaseError(ValueError):
    """The requested release is not allowed; the message says how to fix it."""


@dataclass(frozen=True)
class Release:
    version: str
    tag: str
    prerelease: bool
    # The newest stable version below this one. Breaking changes are measured from it.
    previous_stable: str
    # Where this release's notes start: the previous beta or stable release.
    notes_from: str
    # Only the newest stable release may become "latest" anywhere.
    latest: bool
    npm_tag: str


def parse(version: str) -> tuple[Base, int | None] | None:
    match = VERSION.fullmatch(version)
    if match is None:
        return None
    major, minor, patch, beta = match.groups()
    return (int(major), int(minor), int(patch)), None if beta is None else int(beta)


def dotted(base: Base) -> str:
    return ".".join(map(str, base))


def plan(
    channel: str,
    branch: str,
    declared: str,
    released: list[str],
    branches: list[str],
) -> Release:
    """
    Parameters
    ----------
    channel
        "stable" or "beta".
    branch
        The branch being released: "main" or "release/vX.Y".
    declared
        `current_version` on that branch.
    released
        Every version already used, without the leading "v".
    branches
        Every branch in the repository.
    """
    parsed = parse(declared)
    if parsed is None:
        raise ReleaseError(f"Unsupported declared version: {declared}")
    base, declared_beta = parsed

    used = [version for version in map(parse, released) if version is not None]
    stable = sorted(version for version, beta in used if beta is None)

    line = RELEASE_BRANCH.fullmatch(branch)
    if line is not None:
        expected = (int(line[1]), int(line[2]))
        if base[:2] != expected:
            raise ReleaseError(
                f"{branch} declares {dotted(base)}, which belongs to another release "
                f"line. Declare a {expected[0]}.{expected[1]}.x version."
            )
    elif branch == "main":
        if stable and base <= stable[-1]:
            raise ReleaseError(
                f"main declares {dotted(base)}, but {dotted(stable[-1])} is already "
                "released. Declare a newer version on main."
            )
        lines = [
            (int(match[1]), int(match[2]))
            for match in map(RELEASE_BRANCH.fullmatch, branches)
            if match is not None
        ]
        if lines and base[:2] <= max(lines):
            major, minor = max(lines)
            raise ReleaseError(
                f"main declares {dotted(base)}, but release/v{major}.{minor} already "
                f"exists. Declare {major}.{minor + 1}.0 or newer on main."
            )
    else:
        raise ReleaseError(f"Releases run from main or release/vX.Y, not {branch}.")

    if base in stable:
        raise ReleaseError(
            f"{dotted(base)} is already released. Declare the next version on {branch}."
        )
    older = [version for version in stable if version < base]
    if not older:
        raise ReleaseError(f"No stable release found before {dotted(base)}.")
    previous_stable = dotted(older[-1])
    betas = sorted(
        beta for version, beta in used if version == base and beta is not None
    )

    if channel == "beta":
        number = betas[-1] + 1 if betas else 0
        version = f"{dotted(base)}-beta.{number}"
        notes_from = f"{dotted(base)}-beta.{betas[-1]}" if betas else previous_stable
        latest, npm_tag = False, "preview"
    elif channel == "stable":
        if declared_beta is not None:
            raise ReleaseError(
                f"{branch} declares {declared}. A stable release publishes the branch "
                f"as it is, so open a PR that declares {dotted(base)} first."
            )
        version = dotted(base)
        notes_from = previous_stable
        latest = base > stable[-1]
        # npm rejects tags that look like version ranges, so "0.42" is not allowed.
        npm_tag = "latest" if latest else f"release-{base[0]}.{base[1]}"
    else:
        raise ReleaseError(f"Unknown release channel: {channel}")

    return Release(
        version=version,
        tag=f"v{version}",
        prerelease=channel == "beta",
        previous_stable=previous_stable,
        notes_from=notes_from,
        latest=latest,
        npm_tag=npm_tag,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("channel", choices=["beta", "stable"])
    parser.add_argument("--branch", required=True)
    parser.add_argument("--config", type=Path, default=Path(".bumpversion.toml"))
    parser.add_argument(
        "--tags", type=Path, required=True, help="file with one git tag per line"
    )
    parser.add_argument(
        "--branches", type=Path, required=True, help="file with one branch per line"
    )
    parser.add_argument(
        "--npm-versions",
        type=Path,
        help="JSON list of published npm versions, so a half-finished beta's number "
        "is not used again",
    )
    parser.add_argument(
        "--github-output", type=Path, help="append the results to this file"
    )
    args = parser.parse_args()

    config = tomllib.loads(args.config.read_text())["tool"]["bumpversion"]
    released = [
        tag.removeprefix("v")
        for tag in args.tags.read_text().split()
        if tag.startswith("v")
    ]
    if args.npm_versions:
        # A stable version on npm without a tag is a release to finish by rerunning
        # its failed jobs, so it must not be planned a second time either.
        released += json.loads(args.npm_versions.read_text())
    try:
        release = plan(
            args.channel,
            args.branch,
            config["current_version"],
            released,
            args.branches.read_text().split(),
        )
    except ReleaseError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1

    lines = [
        f"{name.replace('_', '-')}={str(value).lower() if isinstance(value, bool) else value}"
        for name, value in asdict(release).items()
    ]
    print("\n".join(lines))
    if args.github_output:
        with args.github_output.open("a") as output:
            output.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
