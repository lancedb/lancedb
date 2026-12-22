# Release process

We release four `lancedb` SDK packages (Python, Rust, Java, and Node.js) and
standalone `lancedb` command-line binaries.

All SDKs and the CLI share a single version number, defined by `current_version` in
`.bumpversion.toml`. One run of the **Release** workflow releases all of them, so a
breaking change in any SDK bumps the minor version for every SDK.

> [!NOTE]
> Python used to be versioned separately, under `python-vX.Y.Z` tags. It ran
> three minor versions ahead of the other SDKs, which made the two numbers hard
> to reason about. Both tracks were merged at `v0.37.0`: the Python line went
> `0.36` → `0.37` as usual, while Rust, Java, and Node.js jumped `0.33` → `0.37`
> to catch up. Tags before `v0.37.0` follow the old split scheme.

## Preview releases

LanceDB has full releases about every 2 weeks, but in between we make frequent
preview releases. These are released as `0.x.y.betaN` versions. They receive the
same level of testing as normal releases and let you get access to the latest
features. However, we do not guarantee that preview releases will be available
more than 6 months after they are released. We may delete the preview releases
from the packaging index after a while. Once your application is stable, we
recommend switching to full releases, which will never be removed from package
indexes.

## Prepare a stable release

### Select the release baseline

Choose the SDK product commit for the planned release and record its SHA. Include
all fixes required for that release, including security fixes. Create and push a
release branch such as `release/v0.41` from that commit before opening the Lance RC
upgrade PR. For a patch to an existing stable line, reuse its release branch and
backport the required fixes.

Keep the selected product baseline while main continues development. If main
already tracks a newer Lance development version, retain that dependency on main
and prepare the stable Lance dependency on the SDK release branch. Any additional
fixes should arrive through reviewed PRs into the release branch and be validated.

### Validate the Lance RC

1. Open a **draft PR targeting the SDK release branch** to consume the exact Lance
   RC. Check both the PR base and dependency references when using automation.
   Update the Rust declarations and lockfile, Python dependency declarations and
   lockfile, and Java Maven version consistently.
2. Wait for the RC artifacts needed by each SDK to be available, then run the
   relevant Rust, Python, Node.js, Java, and packaging checks. Resolve compatibility
   failures and rerun CI after changes to the PR or its release-branch base.
3. Complete code and compatibility review on the RC pin PR. If draft status
   skips Gatekeeper or another applicable review, mark the PR ready for review or
   explicitly run the review. Read the recommendation and inline findings even
   when GitHub records them as comments. Passing CI or a skipped review does not
   clear an unresolved blocking finding.
4. Before the Lance vote is closed and Lance stable is published, the pin PR
   must be **ready to merge**: all relevant CI and reviews are complete, with no
   unresolved blocking findings at its current head and release-branch base.
   Refresh reviews and comments immediately before reporting readiness.
5. Report the exact Lance tag and peeled SHA,
   SDK release-branch base and PR head SHAs (and tested merge commit, when
   applicable), full CI results and review outcomes to the release manager.
   Label local source checks separately from checks consuming the published RC
   artifacts.

Keep the RC validation PR unmerged until Lance is approved, while completing all
substantive compatibility and review work before Lance stable publication. Once
the official stable Lance artifacts are available, only the mechanical
RC-to-stable dependency update and validation of those packages should remain.
Update the PR, rerun the relevant checks and refresh reviews. In particular,
verify that the Rust package resolves
published dependencies: Cargo only reads [`[patch]` settings at the workspace root](https://doc.rust-lang.org/cargo/reference/overriding-dependencies.html#the-patch-section),
so package consumers do not inherit a dependency's workspace override. Merge the
validated stable update into the SDK release branch.

### Publish the validated candidate

Run **Release** from the verified SDK release-branch head. Do not switch to a
later main snapshot after validation. Start with a dry run, check the version in
its summary, and use the same branch and channel for the real run.

A stable release publishes the branch exactly as it is, so its tag points to the
validated commit. Verify the exact registry artifacts, plus the three CLI archives
and their `SHA256SUMS` on the GitHub release, before reporting the stable release
as complete. Download the CLI archives, verify their checksums, and confirm their
reported versions on the corresponding platforms.

## Making releases

One workflow, [`release.yml`](.github/workflows/release.yml), publishes everything:

```text
  A person clicks "Run workflow" on main or release/vX.Y
        │
        ▼
  Choose the version ──► Build every package (read-only)
                                   │
                    stable: a second person approves
                    beta:   continues without a pause
                                   │
                                   ▼
             Publish to PyPI / Fury, npm, crates.io, Maven
                                   │
                                   ▼
             Create the tag, then the GitHub release
```

The tag is created last and records what was published. Creating a tag does not
start anything.

To start a release, open
[the workflow](https://github.com/lancedb/lancedb/actions/workflows/release.yml),
click "Run workflow", and choose a branch and a channel. `dry_run` is on by default:
it builds everything and publishes nothing.

```bash
gh workflow run release.yml --repo lancedb/lancedb \
  --ref release/v0.41 -f channel=stable -f dry_run=true
```

For a stable release, a second person checks the version, the commit and the
build results, then approves the `release` environment. One approval covers every
registry.

### How the version is chosen

Each branch declares the version it is working towards in `.bumpversion.toml`:

* **Stable** publishes exactly the declared version. If the branch declares
  `0.43.0`, the release is `0.43.0`.
* **Beta** publishes the declared version plus the next unused beta number, such as
  `0.43.0-beta.17`. Only betas of `0.43.0` are counted. The tag points to a commit
  that sets this version. That commit is not pushed to the branch.

Newer tags on other branches never change the result. The workflow stops if the
version is already released, if a release branch declares a version from another
line, or if main has not moved past the newest release branch.

To declare a version, open a PR with the result of:

```bash
pip install --require-hashes -r ci/release-requirements.txt
bash ci/set_version.sh 0.44.0
```

Do this at two points:

* **When cutting `release/v0.43` from main**, declare `0.43.0` on the release branch
  and `0.44.0` on main. Main's betas become `0.44.0-beta.N`.
* **After publishing `0.43.0`**, declare `0.43.1` on `release/v0.43`.

> [!IMPORTANT]
> If there was a breaking change since the previous stable release, the minor
> version must be higher. The workflow checks this and stops if it is not. To fix
> it, declare the next minor version.

### Patch releases

Backport the fix by PR into the release branch, check that the branch declares the
patch version, and run **Release** from that branch. Main can keep releasing betas.

A patch to an older line, such as `0.42.2` after `0.43.0`, is published to npm under
`release-0.42` instead of `latest`. It does not become the latest GitHub release or
update the Homebrew formula.

### Retrying a failed release

Use **Re-run failed jobs** on the same run. It publishes the packages that were
already built and approved. The PyPI, npm and crates.io jobs skip anything already
uploaded. Before rerunning the Fury or Maven jobs, check whether the version is
already there.

Do not start a new run to finish a failed one: it would build different files. If
a beta cannot be finished, start a new run. It skips a number that already
reached npm.

### Publishing settings

An admin sets these up once:

| Environment | Used for | Approval | Allowed branches |
|---|---|---|---|
| `release` | Stable packages | Someone other than the person who started the run | `main`, `release/v*` |
| `release-beta` | Beta packages | None | `main`, `release/v*` |
| `homebrew-tap` | Formula PR | None | `main`, `release/v*` |

* PyPI, npm and crates.io accept uploads only from `release.yml` in the matching
  environment.
* The Maven Central and signing secrets are stored in `release`, and the Fury token
  in `release-beta`, not in the repository.

The workflow checks the first two environments before it builds, and stops if they
are missing or do not match the table.

### CLI release packages

The **Release** workflow calls **CLI release packages** before publishing
anything. Both stable and beta releases produce these archives:

* `lancedb-v<VERSION>-x86_64-unknown-linux-gnu.tar.gz`
* `lancedb-v<VERSION>-aarch64-unknown-linux-gnu.tar.gz`
* `lancedb-v<VERSION>-aarch64-apple-darwin.tar.gz`

Each archive contains a matching top-level directory with the `lancedb`
executable, `LICENSE`, and `RUST_THIRD_PARTY_LICENSES.html`. Linux builds target
glibc 2.28; x86_64 retains the repository's Haswell/AVX2 CPU requirements. macOS
builds target Apple Silicon on macOS 14 or newer.

Packaging runs on relevant PRs without publishing. To dry-run packaging on a
candidate branch before merging or tagging, run:

```bash
gh workflow run cli-release.yml --repo lancedb/lancedb --ref <candidate-branch>
```

Inspect the `cli-release` workflow artifact: it must contain all three archives
and a matching `SHA256SUMS`. The workflow checks runtime library compatibility
and runs the extracted executables; Linux also runs on a clean AlmaLinux 8
system. The CLI and SDK manifests must agree on the version before any build starts.

A CLI packaging failure stops the whole release before anything is published.
Verify beta releases are marked as prereleases and do not take the latest release
designation.

### Cargo CLI package

On stable releases, **Release** publishes the Rust SDK (`lancedb`) and then
tests the CLI crate (`lancedb-cli`) against that exact SDK version on
crates.io. The test unpacks the `.crate` outside the workspace, runs
`cargo install --locked` in a temporary install directory, and checks
`lancedb --version` and `lancedb profile list`. Publishing the CLI crate is a
separate release step.

### Python CLI wheels

After a stable GitHub release is created, **Release** starts **CLI Python wheels**
on `main` for that tag. It verifies the archives
against `SHA256SUMS`, bundles the native executable and its notices, and saves the three wheels as
the `lancedb-tools-wheels` Actions artifact. Python package versions follow
PEP 440 (for example, CLI `v0.42.0-beta.30` becomes `0.42.0b30`).

The same run builds a source distribution from the tagged Rust workspace and
saves it as `lancedb-tools-sdist`. Installers can compile the CLI locally when
no wheel matches. Source builds need rustup, a C/C++ compiler, CMake, and
`protoc`. The Intel macOS job installs by package name from the four release
files and checks that the installer chose the source archive and built a
working x86-64 executable.

The workflow tests `uvx` and `pipx` against the artifact on each supported
platform. To try a downloaded wheel on a matching machine, substitute its
local path for `"$wheel"`:

```sh
uvx --from "$wheel" lancedb --version
pipx install "$wheel"
lancedb profile list
```

To recover a missed run, first check the **CLI Python wheels** run
history for the tag. If the release archives are published and the tag has no
wheel run, dispatch it from `main`:

```sh
gh workflow run cli-wheels.yml --repo lancedb/lancedb --ref main -f tag=v0.42.0 -f publish=true
```

After the three wheel tests and the Intel macOS source install pass, a member of the `release` team checks
the tag and install results and approves the `pypi-cli` deployment in the workflow run.
The upload job publishes the tested wheels and source archive and verifies their SHA-256 digests
against PyPI. If an upload stops partway, rerun the failed job in the same run
to finish uploading the original wheels and source archive. To verify the public install:

```sh
uvx --from lancedb-tools==0.42.0 lancedb --version
```

Before the first upload, a repository admin creates the `pypi-cli` Actions
environment with a required reviewer and permits deployments only from the
`main` branch. A PyPI maintainer registers a pending GitHub Trusted Publisher
for the `lancedb-tools` project with owner `lancedb`, repository `lancedb`,
workflow `cli-wheels.yml`, and environment `pypi-cli`.

### Homebrew tap updates

After a stable GitHub release publishes, the `homebrew` job reads its
`SHA256SUMS` and opens a PR against `lancedb/homebrew-tap`. Review the
version and three checksums, wait for the tap's install tests, then merge the
PR manually. Rerunning the failed job reuses the release-specific branch.

Before enabling the job, land the initial `Formula/lancedb.rb` on the tap's
`main` branch and configure the release credentials:

1. Register a private GitHub App under the LanceDB organization. Grant repository
   permissions **Contents** and **Pull requests** (both read and write). Leave
   webhooks disabled. Install the App on the selected repository
   `lancedb/homebrew-tap`.
2. In `lancedb/lancedb`, create a GitHub Actions environment named
   `homebrew-tap`. Under deployment branches and tags, select the branches `main`
   and `release/v*`. Add the App's **Client ID** as the environment variable
   `HOMEBREW_TAP_APP_CLIENT_ID` and its generated PEM private key as the
   environment secret `HOMEBREW_TAP_APP_PRIVATE_KEY`.

The release job exchanges the key for a short-lived tap installation token.
If opening the tap PR fails, fix the configuration and rerun the failed job
against the already published release.

## Breaking changes

We try to avoid breaking changes, but sometimes they are necessary. When there
are breaking changes, we will increment the minor version. (This is valid
semantic versioning because we are still in `0.x` versions.)

When a PR makes a breaking change, the PR author should mark the PR using the
conventional commit markers: either exclamation mark after the type
(such as `feat!: change signature of func`) or have `BREAKING CHANGE` in the
body of the PR. A CI job will add a `breaking-change` label to the PR, which is
what will ultimately be used to CI to determine if the minor version should be
incremented.

> [!IMPORTANT]
> Reviewers should check that PRs with breaking changes receive the `breaking-change`
> label. If a PR is missing the label, please add it, even if after it was merged.
> This label is used in the release process.

Some things that are considered breaking changes:

* Upgrading `lance` to a new minor version. Minor version bumps in Lance are
  considered breaking changes during `0.x` releases. This can change behavior
  in LanceDB.
* Upgrading a dependency pin that is in the Rust API. In particular, upgrading
  `DataFusion` and `Arrow` are breaking changes. Changing dependencies that are
  not exposed in our public API are not considered breaking changes.
* Changing the signature of a public function or method.
* Removing a public function or method.

We do make exceptions for APIs that are marked as experimental. These are APIs
that are under active development and not in major use. These changes should not
receive the `breaking-change` label.
