# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The LanceDB Authors

import json
import os
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github/workflows"
BUILD_JOBS = {"python", "nodejs", "java", "rust", "cli"}
BRANCH_POLICY = {"custom_branch_policies": True}
APPROVAL = {
    "type": "required_reviewers",
    "prevent_self_review": True,
    "reviewers": [{"type": "Team"}],
}


def load(name):
    workflow = yaml.safe_load((WORKFLOWS / name).read_text())
    # YAML 1.1 reads the bare key `on` as true.
    workflow["on"] = workflow.pop(True)
    return workflow


RELEASE = load("release.yml")
JOBS = RELEASE["jobs"]


def reporter_needs():
    return JOBS["report-failure"]["needs"]


class ReleaseWorkflowTest(unittest.TestCase):
    def test_only_a_person_can_start_a_release(self):
        self.assertEqual(set(RELEASE["on"]), {"workflow_dispatch"})
        self.assertIs(
            RELEASE["on"]["workflow_dispatch"]["inputs"]["dry_run"]["default"], True
        )

    def test_no_workflow_runs_on_a_tag(self):
        for path in WORKFLOWS.glob("*.yml"):
            triggers = load(path.name)["on"]
            if not isinstance(triggers, dict):
                self.assertNotIn("push", triggers, path.name)
            elif "push" in triggers:
                # A push trigger without a branch filter also runs on tags.
                self.assertIn("branches", triggers["push"] or {}, path.name)
                self.assertNotIn("tags", triggers["push"], path.name)

    def test_builds_are_read_only(self):
        for name in BUILD_JOBS:
            self.assertEqual(JOBS[name]["permissions"], {"contents": "read"}, name)
            self.assertNotIn("secrets", JOBS[name], name)
            called = load(Path(JOBS[name]["uses"]).name)
            for job_name, job in called["jobs"].items():
                permissions = job.get("permissions", called.get("permissions"))
                self.assertIn(
                    permissions, ({}, {"contents": "read"}), f"{name}/{job_name}"
                )

    def test_publishing_waits_for_every_build_and_uses_an_environment(self):
        publishing = [name for name in JOBS if name.startswith("publish-")]
        self.assertEqual(len(publishing), 5)
        for name in publishing:
            with self.subTest(job=name):
                job = JOBS[name]
                self.assertEqual(set(job["needs"]), BUILD_JOBS | {"plan"})
                self.assertIn("!inputs.dry_run", job["if"])
                self.assertIn("needs.plan.result == 'success'", job["if"])
                stable_only = "inputs.channel == 'stable'" in job["if"]
                beta_only = "inputs.channel == 'beta'" in job["if"]
                expected = (
                    "release"
                    if stable_only
                    else "release-beta"
                    if beta_only
                    else "${{ inputs.channel == 'stable' && 'release' || 'release-beta' }}"
                )
                self.assertEqual(job["environment"], expected)

    def test_credentials_are_only_in_jobs_with_an_environment(self):
        for name, job in JOBS.items():
            uses_credentials = "id-token" in job.get(
                "permissions", {}
            ) or "secrets." in json.dumps(job)
            if uses_credentials:
                self.assertIn("environment", job, name)

    def test_the_tag_is_created_after_publishing(self):
        writers = {
            name
            for name, job in JOBS.items()
            if job.get("permissions", {}).get("contents") == "write"
        }
        self.assertEqual(writers, {"tag", "github-release"})
        publishing = {name for name in JOBS if name.startswith("publish-")}
        self.assertEqual(set(JOBS["tag"]["needs"]), publishing | {"plan"})
        self.assertIn("tag", JOBS["release-notes"]["needs"])
        self.assertIn("release-notes", JOBS["github-release"]["needs"])

    def test_build_concurrency_does_not_use_the_callers_name(self):
        for name in BUILD_JOBS:
            called = load(Path(JOBS[name]["uses"]).name)
            group = called.get("concurrency", {}).get("group", "")
            self.assertNotIn("github.workflow", group, name)

    def test_every_job_is_reported(self):
        self.assertEqual(set(reporter_needs()), set(JOBS) - {"report-failure"})

    @unittest.skipUnless(
        os.name == "posix" and shutil.which("bash") and shutil.which("jq"),
        "failure reporter requires bash and jq",
    )
    def test_isolated_failures_are_reported(self):
        action = (ROOT / ".github/actions/create-failure-issue/action.yml").read_text()
        script = textwrap.dedent(action.split("      run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as directory:
            gh = Path(directory) / "gh"
            gh.write_text(
                '#!/bin/sh\ncase "$1 $2" in\n'
                '  "issue list") echo "[]" ;;\n'
                '  "issue create") printf "%s\\n" "$@" ;;\n'
                "  *) exit 1 ;;\nesac\n"
            )
            gh.chmod(0o755)
            for failed_job in [*reporter_needs(), None]:
                with self.subTest(failed_job=failed_job):
                    results = {
                        job: {"result": "failure" if job == failed_job else "success"}
                        for job in reporter_needs()
                    }
                    result = subprocess.run(
                        ["bash", "-e", "-c", script],
                        env={
                            **os.environ,
                            "PATH": directory + os.pathsep + os.environ["PATH"],
                            "GH_TOKEN": "",
                            "JOB_RESULTS": json.dumps(results),
                            "WORKFLOW_NAME": "Release",
                            "RUN_URL": "https://example.invalid/run",
                        },
                        capture_output=True,
                        text=True,
                        check=True,
                    )
                    if failed_job:
                        self.assertIn(f"Release Failed ({failed_job})", result.stdout)
                        self.assertIn("Issue created successfully", result.stdout)
                    else:
                        self.assertIn("No job failures detected", result.stdout)
                        self.assertNotIn("Issue created successfully", result.stdout)

    @unittest.skipUnless(
        os.name == "posix" and shutil.which("bash") and shutil.which("jq"),
        "environment check requires bash and jq",
    )
    def test_environment_check(self):
        def accepted(environment, branches, approval="true"):
            with tempfile.TemporaryDirectory() as directory:
                gh = Path(directory) / "gh"
                gh.write_text(
                    "#!/bin/sh\n"
                    'case "$2" in\n'
                    '  */deployment-branch-policies) echo "$BRANCHES" ;;\n'
                    '  *) [ -n "$ENVIRONMENT" ] && echo "$ENVIRONMENT" ;;\n'
                    "esac\n"
                )
                gh.chmod(0o755)
                policies = [{"type": kind, "name": name} for kind, name in branches]
                script = ROOT / "ci/check_release_environment.sh"
                result = subprocess.run(
                    ["bash", script, "release", approval],
                    env={
                        **os.environ,
                        "PATH": directory + os.pathsep + os.environ["PATH"],
                        "ENVIRONMENT": json.dumps(environment) if environment else "",
                        "BRANCHES": json.dumps({"branch_policies": policies}),
                    },
                    capture_output=True,
                    check=False,
                )
                return result.returncode == 0

        branches = [("branch", "main"), ("branch", "release/v*")]
        good = {
            "protection_rules": [APPROVAL],
            "deployment_branch_policy": BRANCH_POLICY,
        }
        unreviewed = {**good, "protection_rules": []}
        self.assertTrue(accepted(good, branches))
        self.assertTrue(accepted(unreviewed, branches, approval="false"))

        self.assertFalse(accepted(None, branches))
        self.assertFalse(accepted(unreviewed, branches))
        self_review = {**APPROVAL, "prevent_self_review": False}
        self.assertFalse(
            accepted({**good, "protection_rules": [self_review]}, branches)
        )
        no_reviewers = {**APPROVAL, "reviewers": []}
        self.assertFalse(
            accepted({**good, "protection_rules": [no_reviewers]}, branches)
        )
        self.assertFalse(accepted({**good, "deployment_branch_policy": None}, branches))
        self.assertFalse(accepted(good, []))
        self.assertFalse(accepted(good, [*branches, ("branch", "*")]))
        self.assertFalse(accepted(good, [("tag", "main")]))


if __name__ == "__main__":
    unittest.main()
