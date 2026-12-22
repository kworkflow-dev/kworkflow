import io
import json
import os
import unittest
import urllib.error
from unittest import mock

import release_gate
from release_gate import ci_run, verdict

SHA = "abc123"


def run(id, event="push", branch="main", sha=SHA, status="in_progress"):
    return {"id": id, "event": event, "head_branch": branch, "head_sha": sha, "status": status}


def job(status="completed", conclusion="success", name="quickstart"):
    return {"name": name, "status": status, "conclusion": conclusion}


class CIRunTest(unittest.TestCase):
    def test_only_a_push_run_on_main_for_the_sha_counts(self):
        for runs in ([], [run(1, event="pull_request")], [run(1, branch="other")], [run(1, sha="def456")]):
            with self.subTest(runs=runs):
                self.assertIsNone(ci_run(runs, SHA))

    def test_a_newer_pull_request_run_doesnt_replace_the_push_run(self):
        self.assertEqual(ci_run([run(1), run(2, event="pull_request")], SHA)["id"], 1)


class VerdictTest(unittest.TestCase):
    def test_waits_while_the_run_has_no_finished_job(self):
        for jobs in ([], [job(status="queued", conclusion=None)], [job(name="chart")]):
            with self.subTest(jobs=jobs):
                self.assertIsNone(verdict(run(1), jobs))

    def test_a_finished_run_without_the_job_is_missing(self):
        for jobs in ([], [job(name="chart")]):
            with self.subTest(jobs=jobs):
                self.assertEqual(verdict(run(1, status="completed"), jobs), "missing")

    def test_returns_the_conclusion(self):
        for conclusion in ("success", "failure", "skipped", "cancelled", "timed_out", "neutral"):
            with self.subTest(conclusion=conclusion):
                self.assertEqual(verdict(run(1), [job(conclusion=conclusion)]), conclusion)


def body(value):
    return io.BytesIO(json.dumps(value).encode())


def http_error(code):
    return urllib.error.HTTPError("https://api.github.test", code, "error", {}, None)


@mock.patch.dict(os.environ, {"GITHUB_TOKEN": "token"})
class MainTest(unittest.TestCase):
    """main against a stubbed API, where each sleep moves a fake clock one poll forward."""

    def gate(self, *responses, timeout=60):
        clock = [0]
        calls = []

        def urlopen(request, timeout):
            calls.append(request.full_url)
            response = responses[min(len(calls), len(responses)) - 1]
            if isinstance(response, Exception):
                raise response
            return body(response)

        def sleep(seconds):
            clock[0] += seconds

        with mock.patch("urllib.request.urlopen", urlopen), mock.patch("time.sleep", sleep), \
                mock.patch("time.monotonic", lambda: clock[0]):
            try:
                release_gate.main(["owner/repo", SHA, "--timeout", str(timeout)])
                return None, calls
            except SystemExit as exit:
                return str(exit.code), calls

    def test_passes_when_the_push_runs_quickstart_passed(self):
        error, calls = self.gate({"workflow_runs": [run(7)]}, {"jobs": [job()]})
        self.assertIsNone(error)
        self.assertIn("/actions/workflows/ci.yaml/runs?head_sha=abc123&event=push&branch=main", calls[0])
        self.assertIn("/actions/runs/7/jobs", calls[1])

    def test_fails_when_it_failed(self):
        error, _ = self.gate({"workflow_runs": [run(7)]}, {"jobs": [job(conclusion="failure")]})
        self.assertIn("didn't pass (failure)", error)

    def test_fails_at_once_when_the_finished_run_has_no_quickstart_job(self):
        error, calls = self.gate({"workflow_runs": [run(7, status="completed")]}, {"jobs": [job(name="chart")]})
        self.assertIn("didn't pass (missing)", error)
        self.assertEqual(len(calls), 2)

    def test_times_out_while_there_is_no_run(self):
        error, calls = self.gate({"workflow_runs": []})
        self.assertIn("didn't finish in 60 s", error)
        self.assertEqual(len(calls), 4)

    def test_retries_a_server_error(self):
        error, _ = self.gate(http_error(502), urllib.error.URLError("reset"), {"workflow_runs": [run(7)]}, {"jobs": [job()]})
        self.assertIsNone(error)

    def test_times_out_on_a_server_error_that_persists(self):
        error, _ = self.gate(http_error(503))
        self.assertIn("didn't finish in 60 s", error)

    def test_fails_at_once_on_a_client_error(self):
        error, calls = self.gate(http_error(404))
        self.assertIn("Can't read", error)
        self.assertIn("404", error)
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main()
