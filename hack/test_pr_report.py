import unittest

from pr_report import outcome, pushed_after, render, would_first

T0, T1, T2 = "2026-12-07T10:00:00Z", "2026-12-07T11:00:00Z", "2026-12-07T12:00:00Z"


def labeled(name, at, event="labeled"):
    return {"event": event, "label": {"name": name}, "created_at": at}


class ReportTest(unittest.TestCase):
    def test_would_first(self):
        events = [labeled("depth/light", T0), labeled("would-merge", T2), labeled("would-merge", T1, "unlabeled"),
                  labeled("would-merge", T1)]
        self.assertEqual(would_first(events), T1)
        self.assertIsNone(would_first([labeled("depth/light", T0)]))

    def test_pushed_after(self):
        force = lambda at: {"event": "head_ref_force_pushed", "created_at": at}
        # Each commit's list is when the classifier recorded its keys, not its commit date.
        self.assertTrue(pushed_after([], [[T0], [T2]], T1))
        self.assertFalse(pushed_after([], [[T0], [T0, T2]], T1), "a commit first seen before, recorded again after")
        self.assertFalse(pushed_after([], [[T0], []], T1), "a commit with no key, such as one pushed while a draft")
        self.assertTrue(pushed_after([force(T2)], [[T0]], T1))
        self.assertFalse(pushed_after([force(T0)], [[T0]], T1))

    def test_outcomes(self):
        cases = {
            "agreed": (True, True, T1, False, "auto"),
            "changed after would-merge": (True, True, T1, True, "auto"),
            "closed with would-merge": (False, True, T1, False, "auto"),
            "held (after-review)": (True, False, None, False, "after-review"),
            "held (human)": (True, False, None, False, "human"),
            "closed": (False, False, None, False, "human"),
            "not classified": (True, False, None, False, "-"),
        }
        for want, args in cases.items():
            with self.subTest(want):
                self.assertEqual(outcome(*args), want)
        # would-merge set, then a push removed it, then the pull request merged.
        self.assertEqual(outcome(True, False, T1, True, "after-review"), "changed after would-merge")

    def test_render_lists_only_what_needs_a_look(self):
        rows = [
            {"number": n, "title": f"pr {n}", "week": "2026-W50", "depth": "none", "merge": m, "outcome": o,
             "merged_by": "alice", "reasons": ["Every PR"]}
            for n, m, o in [(1, "auto", "agreed"), (2, "human", "held (human)"), (3, "auto", "held (auto)"),
                            (4, "auto", "changed after would-merge")]
        ]
        report = render(rows, 7)
        self.assertIn("## Pull requests to look at: 2", report)
        self.assertIn("- #3 held (auto)", report)
        self.assertIn("- #4 changed after would-merge", report)
        self.assertNotIn("- #1 ", report)
        self.assertIn("| Every PR | 4 |", report)


if __name__ == "__main__":
    unittest.main()
