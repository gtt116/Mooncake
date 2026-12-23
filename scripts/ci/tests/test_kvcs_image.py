"""Exercise KVCS image selection against a local Git remote."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml


WORKFLOW = Path(__file__).resolve().parents[3] / ".github/workflows/kvcs-image.yml"


class KVCSImageTest(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.load(WORKFLOW.read_text(), Loader=yaml.BaseLoader)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        remote = self.root / "Mooncake.git"
        remote.mkdir()

        def git(*args):
            return subprocess.check_output(
                ["git", *args], cwd=remote, text=True
            ).strip()

        git("init", "-q", "-b", "kvcs/v0.3.14")
        git("config", "user.name", "test")
        git("config", "user.email", "test@example.com")
        git("commit", "-qm", "release", "--allow-empty")
        self.release_sha = git("rev-parse", "HEAD")
        git("checkout", "-qb", "gtt/test")
        git("commit", "-qm", "feature", "--allow-empty")
        self.feature_sha = git("rev-parse", "HEAD")
        git("tag", "tag-only")

    def resolve(
        self,
        branch,
        sdk,
        *,
        event="workflow_dispatch",
        run_number=42,
        attempt=1,
        valid=True,
    ):
        output = self.root / "output"
        output.unlink(missing_ok=True)
        step = self.workflow["jobs"]["resolve"]["steps"][0]
        result = subprocess.run(
            ["bash", "-eo", "pipefail", "-c", step["run"]],
            cwd=self.root,
            env={
                **os.environ,
                "GITHUB_EVENT_NAME": event,
                "GITHUB_REF_NAME": branch,
                "GITHUB_SHA": self.feature_sha,
                "GITHUB_SERVER_URL": self.root.as_uri(),
                "GITHUB_REPOSITORY": "Mooncake",
                "GITHUB_OUTPUT": str(output),
                "GITHUB_RUN_NUMBER": str(run_number),
                "GITHUB_RUN_ATTEMPT": str(attempt),
                "MOONCAKE_BRANCH": branch if event == "workflow_dispatch" else "",
                "KVCS_VERSION": sdk,
            },
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode == 0, valid, result.stderr)
        if valid:
            return dict(line.split("=", 1) for line in output.read_text().splitlines())
        self.assertFalse(output.exists())

    def test_default_and_custom_builds(self):
        inputs = self.workflow["on"]["workflow_dispatch"]["inputs"]
        default = self.resolve(
            inputs["mooncake-branch"]["default"], inputs["kvcs-sdk-version"]["default"]
        )
        self.assertEqual(default["sha"], self.release_sha)
        self.assertEqual(default["tag"], "v0.3.14-kvcs0.6.0-build42")
        custom = self.resolve("gtt/test", "1.0.4")
        self.assertEqual(custom["sha"], self.feature_sha)
        self.assertEqual(custom["tag"], "gtt-test-kvcs1.0.4-build42")
        self.assertEqual(
            self.workflow["env"]["KVCS_VERSION"],
            "${{ inputs.kvcs-sdk-version || '0.6.0' }}",
        )
        checkout = self.workflow["jobs"]["build"]["steps"][0]
        self.assertEqual(checkout["with"]["ref"], "${{ needs.resolve.outputs.sha }}")

    def test_tag_changes_only_on_a_new_run_for_the_same_inputs(self):
        first = self.resolve("gtt/test", "1.0.4")
        retry = self.resolve("gtt/test", "1.0.4", attempt=2)
        following = self.resolve("gtt/test", "1.0.4", run_number=43)
        self.assertEqual(retry["tag"], first["tag"])
        self.assertEqual(following["tag"], "gtt-test-kvcs1.0.4-build43")

    def test_push_uses_event_commit_even_if_branch_moved(self):
        self.assertEqual(self.workflow["on"]["push"]["branches"], ["kvcs/*"])
        pushed = self.resolve("kvcs/v0.3.14", "0.6.0", event="push")
        self.assertEqual(pushed["sha"], self.feature_sha)
        self.assertEqual(pushed["tag"], f"v0.3.14-{self.feature_sha[:12]}")

    def test_pull_request_checks_merge_commit_without_publishing(self):
        self.assertEqual(self.workflow["on"]["pull_request"]["branches"], ["kvcs/*"])
        pr = self.resolve("7/merge", "0.6.0", event="pull_request")
        self.assertEqual(pr, {"sha": self.feature_sha})
        jobs = self.workflow["jobs"]
        self.assertIn(
            "github.event.pull_request.head.repo.full_name == github.repository",
            jobs["resolve"]["if"],
        )
        steps = jobs["build"]["steps"]
        login = next(
            step
            for step in steps
            if step.get("uses", "").startswith("docker/login-action@")
        )
        push = next(
            step for step in steps if step.get("run", "").startswith("docker push ")
        )
        for item in (login, push, jobs["publish"]):
            self.assertEqual(item["if"], "needs.resolve.outputs.tag != ''")

    def test_reject_missing_branch_tag_glob_and_invalid_sdk(self):
        for branch in ("missing", "tag-only", "kvcs/*"):
            with self.subTest(branch=branch):
                self.resolve(branch, "0.6.0", valid=False)
        self.resolve("gtt/test", "0.6.0\ntag=other", valid=False)
