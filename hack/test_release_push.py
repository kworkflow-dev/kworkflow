import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

RELEASE = (Path(__file__).parent.parent / ".github/workflows/release.yaml").read_text()
STEP = RELEASE.split("- name: Check the push holds no release below its last commit\n", 1)[1]
SCRIPT = textwrap.dedent(STEP.split("        run: |\n", 1)[1].split("\n      - ", 1)[0])


class ReleasePushTest(unittest.TestCase):
    """The pending job's first step, in a scratch repository of four commits."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name)
        self.git("init", "-qb", "main")
        for n in range(4):
            self.git("commit", "-q", "--allow-empty", "-m", str(n))
        self.commits = self.git("rev-list", "--reverse", "HEAD").split()

    def git(self, *args):
        return subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", *args],
            cwd=self.repo, check=True, capture_output=True, text=True).stdout

    def passes(self, before, release):
        stub = self.repo / "hack/release-version.sh"
        stub.parent.mkdir(exist_ok=True)
        stub.write_text(f'#!/bin/sh\n[ "$2" != {release} ] || echo version=1.0.0\n')
        stub.chmod(0o755)
        return subprocess.run(["bash", "-e", "-c", SCRIPT], cwd=self.repo, capture_output=True, env={
            **os.environ, "BEFORE": before, "GITHUB_SHA": self.commits[3], "GITHUB_REPOSITORY": "o/r"}).returncode == 0

    def test_only_a_release_below_the_last_commit_of_the_push_fails(self):
        first, second, third, last = self.commits
        self.assertTrue(self.passes(first, release=last))
        self.assertTrue(self.passes(second, release=second))
        self.assertFalse(self.passes(first, release=second))
        self.assertFalse(self.passes(first, release=third))

    def test_a_before_missing_from_the_history_fails(self):
        self.assertFalse(self.passes("1" * 40, release="none"))

    def test_a_push_that_creates_main_checks_every_commit(self):
        self.assertTrue(self.passes("0" * 40, release="none"))
        self.assertFalse(self.passes("0" * 40, release=self.commits[0]))


if __name__ == "__main__":
    unittest.main()
