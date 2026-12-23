"""Exercise manual image selection against a local Git remote."""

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

    def resolve(self, branch, sdk, *, valid=True):
        output = self.root / "output"
        step = self.workflow["jobs"]["resolve"]["steps"][0]
        result = subprocess.run(
            ["bash", "-eo", "pipefail", "-c", step["run"]],
            cwd=self.root,
            env={
                **os.environ,
                "GITHUB_SERVER_URL": self.root.as_uri(),
                "GITHUB_REPOSITORY": "Mooncake",
                "GITHUB_OUTPUT": str(output),
                "MOONCAKE_BRANCH": branch,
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
        self.assertEqual(default["tag"], f"v0.3.14-{self.release_sha[:12]}-kvcs0.6.0")
        custom = self.resolve("gtt/test", "1.0.4")
        self.assertEqual(custom["sha"], self.feature_sha)
        self.assertEqual(custom["tag"], f"gtt-test-{self.feature_sha[:12]}-kvcs1.0.4")
        self.assertEqual(
            self.workflow["env"]["KVCS_VERSION"], "${{ inputs.kvcs-sdk-version }}"
        )
        checkout = self.workflow["jobs"]["build"]["steps"][0]
        self.assertEqual(checkout["with"]["ref"], "${{ needs.resolve.outputs.sha }}")

    def test_reject_missing_branch_tag_glob_and_invalid_sdk(self):
        for branch in ("missing", "tag-only", "kvcs/*"):
            with self.subTest(branch=branch):
                self.resolve(branch, "0.6.0", valid=False)
        self.resolve("gtt/test", "0.6.0\ntag=other", valid=False)
