import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class DocScriptsTest(unittest.TestCase):
    def test_shebang_on_first_line(self):
        scripts = subprocess.run(["git", "ls-files", "docs/*.sh"], cwd=ROOT, capture_output=True, text=True,
                                 check=True).stdout.split()
        self.assertTrue(scripts)
        for script in scripts:
            with self.subTest(script=script), open(ROOT / script, "rb") as f:
                self.assertTrue(f.readline().startswith(b"#!"), "the first line must be a shebang")


if __name__ == "__main__":
    unittest.main()
