#!/usr/bin/env python3
"""Prints one shard of a test job, so a matrix of jobs runs every test once.

  hack/shard.py packages SHARD COUNT   the packages to test, without internal/engine
  hack/shard.py engine SHARD COUNT     a -run pattern for the tests of internal/engine

SHARD counts from 1. test_shard.py checks that the shards add up to all the tests.
"""

import re
import subprocess
import sys

ENGINE = "internal/engine"

# Seconds a package took in CI on 2027-01-01, where 20 or more. A package not listed weighs 5.
# internal/chat/thread weighs more than it took, so that it gets few others.
WEIGHTS = {
    "internal/chat/thread": 700,
    "internal/slackbridge": 530,
    "cmd/kworkflow": 360,
    "internal/people": 285,
    "internal/scim": 285,
}


def run(*cmd):
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.split()


def packages(shard, count):
    module = run("go", "list", "-m")[0]
    names = sorted(p.removeprefix(module + "/") for p in run("go", "list", "./..."))
    names = [p for p in names if p != ENGINE]
    bins = [[] for _ in range(count)]
    load = [0] * count
    # Heaviest first, each into the lightest bin. Ties go to the lowest bin, so the result is stable.
    for p in sorted(names, key=lambda p: (-WEIGHTS.get(p, 5), p)):
        i = load.index(min(load))
        bins[i].append(p)
        load[i] += WEIGHTS.get(p, 5)
    return " ".join("./" + p for p in sorted(bins[shard - 1]))


def engine(shard, count):
    tests = [t for t in run("go", "test", "-race", "-list", ".", "./" + ENGINE) if re.match(r"(Test|Example|Fuzz)\w*$", t)]
    # Every count-th test in source order, so that the non-parallel size tests spread out.
    return "^(" + "|".join(tests[shard - 1 :: count]) + ")$"


if __name__ == "__main__":
    try:
        kind, shard, count = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
        assert kind in ("packages", "engine") and 1 <= shard <= count
    except (IndexError, ValueError, AssertionError):
        sys.exit(__doc__)
    print({"packages": packages, "engine": engine}[kind](shard, count))
