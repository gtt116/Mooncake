"""Exercise manual KVCS release selection with local Actions artifacts."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yaml


WORKFLOW = Path(__file__).resolve().parents[3] / ".github/workflows/kvcs-wheels.yml"
SHA = "ab" * 20


class KVCSWheelsTest(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.load(WORKFLOW.read_text(), Loader=yaml.BaseLoader)
        self.jobs = self.workflow["jobs"]
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.wheels = self.root / "wheels"
        self.wheels.mkdir()
        for abi in ("cp312", "cp314"):
            for arch in ("x86_64", "aarch64"):
                name = (
                    f"mooncake_transfer_engine_cuda13-0.3.14-{abi}-{abi}"
                    f"-manylinux_2_35_{arch}.whl"
                )
                (self.wheels / name).write_bytes(b"wheel")
        self.run_data = {
            "path": ".github/workflows/kvcs-wheels.yml",
            "head_repository": {"full_name": "gtt116/Mooncake"},
            "head_branch": "kvcs/v0.3.14",
            "head_sha": SHA,
            "event": "push",
            "conclusion": "success",
        }

    def step(self, job, *, kvcs_version=None):
        step = next(s for s in self.jobs[job]["steps"] if "run" in s)
        default_sdk = self.workflow["on"]["workflow_dispatch"]["inputs"][
            "kvcs-sdk-version"
        ]["default"]
        return subprocess.run(
            ["bash", "-eo", "pipefail", "-c", step["run"]],
            cwd=self.root / step.get("working-directory", "."),
            env={
                **os.environ,
                "GH_REPO": "gtt116/Mooncake",
                "GITHUB_SERVER_URL": "https://github.com",
                "RUN_ID": "123",
                "GITHUB_RUN_ID": "123",
                "GITHUB_STEP_SUMMARY": str(self.root / "summary"),
                "KVCS_VERSION": default_sdk if kvcs_version is None else kvcs_version,
                "RUN_DATA": json.dumps(self.run_data),
                "PATH": f"{self.root}:{os.environ['PATH']}",
            },
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_manual_only(self):
        self.assertEqual(self.workflow["on"]["push"]["branches"], ["kvcs/*"])
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        inputs = self.workflow["on"]["workflow_dispatch"]["inputs"]
        self.assertEqual(inputs["kvcs-sdk-version"]["default"], "0.6.0")
        self.assertEqual(inputs["run-id"]["default"], "")
        self.assertEqual(
            self.workflow["env"]["KVCS_VERSION"],
            "${{ inputs.kvcs-sdk-version || '0.6.0' }}",
        )
        self.assertEqual(
            self.jobs["publish"]["if"],
            "github.repository == 'gtt116/Mooncake' && "
            "github.event_name == 'workflow_dispatch' && inputs.run-id != ''",
        )
        self.assertIn(
            "github.event.pull_request.head.repo.full_name", self.jobs["build"]["if"]
        )
        self.assertIn(
            "github.event_name == 'workflow_dispatch' && inputs.run-id == ''",
            self.jobs["build"]["if"],
        )
        build_and_upload = (
            "github.event_name == 'push' || "
            "(github.event_name == 'workflow_dispatch' && inputs.run-id == '')"
        )
        self.assertEqual(self.jobs["bundle"]["if"], build_and_upload)
        self.assertEqual(self.jobs["build"]["steps"][-1]["if"], build_and_upload)

    def test_reject_incomplete_or_mixed_bundle(self):
        wheel = next(self.wheels.glob("*.whl"))
        wheel.unlink()
        self.assertNotEqual(self.step("bundle").returncode, 0)
        wheel.with_name(wheel.name.replace("0.3.14", "0.3.15")).write_bytes(b"other")
        self.assertNotEqual(self.step("bundle").returncode, 0)

    def test_promote_only_verified_build_artifacts(self):
        gh = self.root / "gh"
        gh.write_text(
            """#!/bin/bash
case "$1 $2" in
    'api repos/gtt116/Mooncake/actions/runs/123') echo "$RUN_DATA" ;;
    'run download') test "$3" = 123 && test "$5" = "kvcs-wheels-$KVCS_VERSION" ;;
    'release create') printf '%s\\n' "$@" > ../published ;;
    *) exit 1 ;;
esac
"""
        )
        gh.chmod(0o755)
        result = self.step("bundle")
        self.assertEqual(result.returncode, 0, result.stderr)
        published = self.root / "published"
        for field, bad in (
            ("event", "pull_request"),
            ("conclusion", "failure"),
            ("path", ".github/workflows/kvcs-image.yml"),
            ("head_branch", "main"),
            ("head_repository", {"full_name": "other/Mooncake"}),
        ):
            with self.subTest(field=field):
                old = self.run_data[field]
                self.run_data[field] = bad
                self.assertNotEqual(self.step("publish").returncode, 0)
                self.assertFalse(published.exists())
                self.run_data[field] = old

        for bad_sdk in ("1.0.6-rc1", "1.0.6\nother", "latest"):
            with self.subTest(bad_sdk=bad_sdk):
                self.assertNotEqual(
                    self.step("build", kvcs_version=bad_sdk).returncode, 0
                )
                self.assertNotEqual(
                    self.step("publish", kvcs_version=bad_sdk).returncode, 0
                )
                self.assertFalse(published.exists())

        result = self.step("publish")
        self.assertEqual(result.returncode, 0, result.stderr)
        args = published.read_text().splitlines()
        self.assertEqual(args[2], f"0.3.14-{SHA[:12]}-kvcs0.6.0-cu13")
        self.assertEqual(args[args.index("--target") + 1], SHA)
        self.assertIn("--prerelease", args)
        self.assertIn("--latest=false", args)
        self.assertEqual(set(args[-5:]), {p.name for p in self.wheels.iterdir()})

        published.unlink()
        self.run_data["event"] = "workflow_dispatch"
        result = self.step("publish", kvcs_version="1.0.6")
        self.assertEqual(result.returncode, 0, result.stderr)
        args = published.read_text().splitlines()
        self.assertEqual(args[2], f"0.3.14-{SHA[:12]}-kvcs1.0.6-cu13")
        self.assertIn("KVCS 1.0.6", args[args.index("--title") + 1])

        published.unlink()
        next(self.wheels.glob("*.whl")).write_bytes(b"broken")
        self.assertNotEqual(self.step("publish").returncode, 0)
        self.assertFalse(published.exists())
