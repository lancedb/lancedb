# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from release_version import ReleaseError, plan

RELEASED = [
    "0.41.0",
    "0.42.0-beta.38",
    "0.42.0",
    "0.42.1",
    "0.43.0-beta.9",
    "0.43.0-beta.16",
]
BRANCHES = ["main", "release/v0.41", "release/v0.42", "release/ci-v0.42.0-beta.0"]


def release(channel, branch, declared, released=RELEASED, branches=BRANCHES):
    return plan(channel, branch, declared, released, branches)


class ReleaseVersionTest(unittest.TestCase):
    def test_main_beta_uses_the_next_number(self):
        result = release("beta", "main", "0.43.0")
        self.assertEqual(result.tag, "v0.43.0-beta.17")
        self.assertEqual(result.notes_from, "0.43.0-beta.16")
        self.assertEqual(result.previous_stable, "0.42.1")
        self.assertEqual((result.latest, result.npm_tag), (False, "preview"))

    def test_beta_accepts_a_declared_beta(self):
        # What the version files contain today.
        self.assertEqual(
            release("beta", "main", "0.43.0-beta.16").version, "0.43.0-beta.17"
        )

    def test_first_beta_of_a_version(self):
        result = release("beta", "main", "0.44.0")
        self.assertEqual(result.version, "0.44.0-beta.0")
        self.assertEqual(result.notes_from, "0.42.1")

    def test_main_stable(self):
        result = release("stable", "main", "0.43.0")
        self.assertEqual(result.version, "0.43.0")
        self.assertEqual(result.notes_from, "0.42.1")
        self.assertEqual((result.latest, result.npm_tag), (True, "latest"))

    def test_stable_requires_the_exact_declared_version(self):
        with self.assertRaisesRegex(ReleaseError, "declares 0.43.0 first"):
            release("stable", "main", "0.43.0-beta.16")

    def test_patch_ignores_newer_betas_on_main(self):
        result = release("stable", "release/v0.42", "0.42.2")
        self.assertEqual(result.version, "0.42.2")
        self.assertEqual(result.previous_stable, "0.42.1")
        self.assertTrue(result.latest)

    def test_patch_beta_ignores_newer_betas_on_main(self):
        self.assertEqual(
            release("beta", "release/v0.42", "0.42.2").version, "0.42.2-beta.0"
        )

    def test_patch_to_an_older_line_is_not_latest(self):
        result = release("stable", "release/v0.42", "0.42.2", RELEASED + ["0.43.0"])
        self.assertEqual(result.previous_stable, "0.42.1")
        self.assertEqual((result.latest, result.npm_tag), (False, "release-0.42"))

    def test_versions_are_compared_as_numbers(self):
        released = ["0.9.0", "0.10.0", "0.10.1-beta.9", "0.10.1-beta.10"]
        result = release("beta", "main", "0.10.1", released, ["main"])
        self.assertEqual(result.version, "0.10.1-beta.11")
        self.assertEqual(result.previous_stable, "0.10.0")

    def test_released_version_is_rejected(self):
        for channel in ("beta", "stable"):
            with (
                self.subTest(channel=channel),
                self.assertRaisesRegex(ReleaseError, "already released"),
            ):
                release(channel, "release/v0.42", "0.42.1")

    def test_release_branch_cannot_take_another_lines_version(self):
        with self.assertRaisesRegex(ReleaseError, "another release line"):
            release("stable", "release/v0.42", "0.43.0")

    def test_main_must_be_newer_than_every_stable_release(self):
        with self.assertRaisesRegex(ReleaseError, "already released"):
            release("beta", "main", "0.42.2", RELEASED + ["0.43.0"])

    def test_main_must_move_on_when_a_release_branch_is_cut(self):
        branches = BRANCHES + ["release/v0.43"]
        with self.assertRaisesRegex(ReleaseError, "Declare 0.44.0"):
            release("beta", "main", "0.43.0", branches=branches)
        self.assertEqual(
            release("beta", "main", "0.44.0", branches=branches).version,
            "0.44.0-beta.0",
        )

    def test_other_branches_are_rejected(self):
        for branch in ("my-fix", "release/v0.42-custom", "release/ci-v0.42.0-beta.0"):
            with (
                self.subTest(branch=branch),
                self.assertRaisesRegex(ReleaseError, "main or release/vX.Y"),
            ):
                release("beta", branch, "0.43.0")

    def test_old_tag_formats_are_ignored(self):
        released = RELEASED + ["0.1", "0.42.1-final.1", "0.99.0-rc.1"]
        self.assertEqual(
            release("beta", "main", "0.43.0", released).version, "0.43.0-beta.17"
        )


if __name__ == "__main__":
    unittest.main()
