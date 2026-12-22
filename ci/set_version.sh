#!/usr/bin/env bash
# Write one version into every SDK manifest and lockfile, without committing.
# Usage: bash ci/set_version.sh 0.44.0
set -euo pipefail

version=${1:?pass the version, such as 0.44.0}
current=$(python -c 'import tomllib; print(tomllib.load(open(".bumpversion.toml", "rb"))["tool"]["bumpversion"]["current_version"])')

if [[ "$version" == "$current" ]]; then
    # Nothing to change, but still fail if any manifest disagrees.
    bump-my-version bump --new-version 999.999.999 --dry-run --no-commit --no-tag >/dev/null
else
    bump-my-version bump --new-version "$version" --no-commit --no-tag
fi
# Updates Cargo.lock without building.
cargo metadata --quiet --format-version 1 >/dev/null
