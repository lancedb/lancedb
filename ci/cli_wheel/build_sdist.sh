#!/usr/bin/env bash
set -euo pipefail

commit=${1:?pass the resolved release commit}
tag=${2:?pass the published release tag}
out=${3:?pass the distribution output directory}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Keep root-level build hooks and Python modules from the release out of the
# build context. The Rust workspace is input data for the sdist.
git archive --format=tar --output="$work/source.tar" "$commit" -- \
    .bumpversion.toml Cargo.toml Cargo.lock rust-toolchain.toml \
    LICENSE RUST_THIRD_PARTY_LICENSES.html README.md rust nodejs python docs/web-tests
stage="$work/source"
python -m tarfile --filter data -e "$work/source.tar" "$stage"
python - "$stage" "$tag" <<'PY' > "$stage/CLI_VERSION"
import sys
from pathlib import Path

from ci.package_cli import release_version

print(release_version(Path(sys.argv[1]), f"refs/tags/{sys.argv[2]}"))
PY
cp ci/cli_wheel/sdist/{pyproject.toml,MANIFEST.in,CLI_README.md} "$stage/"
python -I -m build --sdist --outdir "$out" "$stage"
