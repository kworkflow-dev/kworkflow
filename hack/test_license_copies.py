import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class LicenseCopiesTest(unittest.TestCase):
    def test_the_chart_and_every_skill_ship_the_repository_license(self):
        copies = [ROOT / "charts/kworkflow/LICENSE"] + [p.parent / "LICENSE" for p in ROOT.glob("skills/*/SKILL.md")]
        for copy in copies:
            with self.subTest(copy=str(copy.relative_to(ROOT))):
                self.assertEqual(copy.read_bytes(), (ROOT / "LICENSE").read_bytes(), "Copy LICENSE over it.")


if __name__ == "__main__":
    unittest.main()
