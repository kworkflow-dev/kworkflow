import os
import re
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

from ci_passed import problems

CI = (Path(__file__).parent.parent / ".github/workflows/ci.yaml").read_text()
JOBS = dict(re.findall(r"(?ms)^  ([\w-]+):\n(.*?)(?=^  [\w-]+:\n|\Z)", CI.split("\njobs:\n", 1)[1]))
CHECKED = [j for j in JOBS if j not in ("ci-passed", "nightly-issue")]

FULL = {"checks": "true", "e2e": "full", "chart": "true", "short": "false", "quickstart": "true"}
TESTED = {"checks": "false", "e2e": "none", "chart": "false", "short": "false", "quickstart": "false"}


def needs(outputs, results=None, default="success"):
    n = {j: {"result": default, "outputs": {}} for j in CHECKED}
    n["scope"] = {"result": "success", "outputs": outputs}
    for job, result in (results or {}).items():
        n[job]["result"] = result
    return n


class ProblemsTest(unittest.TestCase):
    def test_a_full_run_that_passed(self):
        self.assertEqual(problems(needs(FULL)), [])

    def test_any_job_that_did_not_succeed_fails(self):
        for job in CHECKED:
            for result in ("failure", "cancelled", "skipped"):
                self.assertEqual(problems(needs(FULL, {job: result})), [f"{job}: {result}, want success"])

    def test_jobs_scope_did_not_ask_for_may_skip(self):
        docs_only = {**FULL, "e2e": "none", "chart": "false", "quickstart": "false"}
        skipped = {j: "skipped" for j in ("e2e-temporal", "chart-install", "quickstart")}
        self.assertEqual(problems(needs(docs_only, skipped)), [])
        self.assertEqual(problems(needs({**docs_only, "e2e": "smoke"}, skipped)), ["e2e-temporal: skipped, want success"])

    def test_a_commit_the_queue_tested(self):
        self.assertEqual(problems(needs(TESTED, {"scope": "success"}, default="skipped")), [])


class WorkflowTest(unittest.TestCase):
    def test_ci_passed_needs_every_job(self):
        listed = re.search(r"needs: \[(.*)\]", JOBS["ci-passed"]).group(1).split(", ")
        self.assertCountEqual(listed, CHECKED)
        self.assertIn("    if: always()\n", JOBS["ci-passed"])


class ScopeTest(unittest.TestCase):
    """The scope job's script, in a scratch repository whose HEAD is a merge, with a stub gh."""

    def scope(self, event, changed, queue="", head_ref="", fork=False):
        script = textwrap.dedent(JOBS["scope"].split("        run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as tmp:
            repo, stub = Path(tmp, "repo"), Path(tmp, "bin", "gh")
            repo.mkdir()
            stub.parent.mkdir()
            stub.write_text(f'#!/bin/sh\n[ "{queue}" != error ] || exit 1\n'
                            f'case $2 in */jobs*) echo "{queue}" ;; *) [ -z "{queue}" ] || echo 1 ;; esac\n')
            stub.chmod(0o755)
            git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]

            def run(*args):
                subprocess.run([*git, *args], cwd=repo, check=True, capture_output=True)

            run("init", "-qb", "main")
            run("commit", "-q", "--allow-empty", "-m", "base")
            run("checkout", "-qb", "change")
            path = repo / changed
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("x")
            run("add", "-A")
            run("commit", "-qm", "change")
            run("checkout", "-q", "main")
            run("merge", "-q", "--no-ff", "-m", "merge", "change")
            output, self.summary = Path(tmp, "output"), Path(tmp, "summary")
            subprocess.run(["bash", "-e", "-c", script], cwd=repo, check=True, capture_output=True, env={
                **os.environ, "PATH": f"{stub.parent}:{os.environ['PATH']}", "EVENT": event, "HEAD_REF": head_ref,
                "FORK": str(fork).lower(), "GITHUB_STEP_SUMMARY": str(self.summary),
                "GITHUB_OUTPUT": str(output), "GITHUB_REPOSITORY": "o/r", "GITHUB_SHA": "sha"})
            self.summary = self.summary.read_text() if self.summary.exists() else ""
            return dict(line.split("=") for line in output.read_text().splitlines())

    def test_the_queue_the_schedule_and_a_manual_run_are_full(self):
        for event in ("merge_group", "schedule", "workflow_dispatch"):
            self.assertEqual(self.scope(event, "docs/a.md", queue="success"), FULL, event)

    def test_a_push_the_queue_passed_runs_nothing_again(self):
        self.assertEqual(self.scope("push", "internal/a.go", queue="success"), TESTED)

    def test_any_other_push_is_full(self):
        for queue in ("", "failure", "cancelled", "skipped", "error"):
            self.assertEqual(self.scope("push", "internal/a.go", queue=queue), FULL, queue)

    def test_a_release_push_is_full_even_after_the_queue(self):
        self.assertEqual(self.scope("push", ".release-please-manifest.json", queue="success"), FULL)

    def test_a_pull_request_is_scoped(self):
        self.assertEqual(self.scope("pull_request", "docs/a.md"),
                         {**FULL, "e2e": "none", "chart": "false", "short": "true", "quickstart": "false"})
        self.assertEqual(self.scope("pull_request", "docs/a.md", head_ref="release-please--branches--main"), FULL)

    def test_a_fork_pull_request_leaves_chart_install_to_the_queue(self):
        for head_ref in ("change", "release-please--branches--main"):
            own = self.scope("pull_request", "internal/a.go", head_ref=head_ref)
            self.assertEqual((own["chart"], own["quickstart"], self.summary), ("true", "true", ""))
            fork = self.scope("pull_request", "internal/a.go", head_ref=head_ref, fork=True)
            self.assertEqual(fork, {**own, "chart": "false"})
            self.assertIn("The merge queue runs it", self.summary)
        self.scope("pull_request", "docs/a.md", fork=True)
        self.assertEqual(self.summary, "")


if __name__ == "__main__":
    unittest.main()
