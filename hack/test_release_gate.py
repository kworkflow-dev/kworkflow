import unittest

from release_gate import verdict


def run(id, status="completed", conclusion="success", name="quickstart", app="github-actions"):
    return {"id": id, "name": name, "status": status, "conclusion": conclusion, "app": {"slug": app}}


class VerdictTest(unittest.TestCase):
    def test_waits_while_there_is_no_run_or_it_runs(self):
        for runs in ([], [run(1, status="queued", conclusion=None)], [run(1, name="chart")], [run(1, app="other")]):
            with self.subTest(runs=runs):
                self.assertIsNone(verdict(runs))

    def test_passes_only_on_success(self):
        self.assertTrue(verdict([run(1)]))
        for conclusion in ("failure", "skipped", "cancelled", "timed_out", "neutral"):
            with self.subTest(conclusion=conclusion):
                self.assertFalse(verdict([run(1, conclusion=conclusion)]))

    def test_the_latest_run_decides(self):
        self.assertTrue(verdict([run(1, conclusion="failure"), run(2)]))
        self.assertFalse(verdict([run(2, conclusion="failure"), run(1)]))
        self.assertIsNone(verdict([run(1), run(2, status="in_progress", conclusion=None)]))


if __name__ == "__main__":
    unittest.main()
