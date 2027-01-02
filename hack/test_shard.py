import subprocess
import unittest
from pathlib import Path

import shard

ROOT = Path(__file__).resolve().parent.parent


def shards(kind, count):
    return [subprocess.run(["hack/shard.py", kind, str(i), str(count)], cwd=ROOT, capture_output=True, text=True,
                                 check=True).stdout.strip() for i in range(1, count + 1)]


class ShardTest(unittest.TestCase):
    """The shards of a job run every package and every engine test once, for any shard count."""

    def test_every_package_is_in_one_shard(self):
        module = shard.run("go", "list", "-m")[0]
        want = sorted("./" + p.removeprefix(module + "/") for p in shard.run("go", "list", "./...")
                      if p != module + "/" + shard.ENGINE)
        for count in (1, 2, 3, 5):
            got = sorted(p for s in shards("packages", count) for p in s.split())
            self.assertEqual(got, want, count)

    def test_every_engine_test_is_in_one_shard(self):
        want = sorted(t for t in shard.run("go", "test", "-list", ".", "./" + shard.ENGINE) if t.startswith("Test"))
        self.assertGreater(len(want), 50)
        for count in (1, 3):
            got = sorted(t for s in shards("engine", count) for t in s[2:-2].split("|") if t.startswith("Test"))
            self.assertEqual(got, want, count)

    def test_the_heavy_packages_are_apart(self):
        heavy = ("./internal/chat/thread", "./internal/slackbridge", "./cmd/kworkflow")
        where = [i for h in heavy for i, s in enumerate(shards("packages", 3)) if h in s.split()]
        self.assertEqual(sorted(where), [0, 1, 2])

    def test_a_bad_call_fails(self):
        for args in (["packages", "0", "3"], ["packages", "4", "3"], ["other", "1", "3"], ["packages"]):
            r = subprocess.run(["hack/shard.py", *args], cwd=ROOT, capture_output=True)
            self.assertNotEqual(r.returncode, 0, args)


if __name__ == "__main__":
    unittest.main()
