#!/usr/bin/env python3
"""Waits for CI's quickstart check on a commit, and fails unless it passed.

  GITHUB_TOKEN=... python3 hack/release_gate.py OWNER/REPO SHA [--timeout SECONDS]

The release job runs it before it publishes. test_release_gate.py tests the verdict.
"""

import argparse
import json
import os
import sys
import time
import urllib.request

CHECK = "quickstart"


def verdict(check_runs):
    runs = [r for r in check_runs if r["name"] == CHECK and r["app"]["slug"] == "github-actions"]
    if not runs:
        return None
    latest = max(runs, key=lambda r: r["id"])
    if latest["status"] != "completed":
        return None
    return latest["conclusion"] == "success"


def check_runs(repo, sha):
    url = f"{os.environ.get('GITHUB_API_URL', 'https://api.github.com')}/repos/{repo}/commits/{sha}/check-runs?check_name={CHECK}&per_page=100"
    request = urllib.request.Request(url, headers={
        "Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}",
        "Accept": "application/vnd.github+json",
    })
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)["check_runs"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("repo")
    parser.add_argument("sha")
    parser.add_argument("--timeout", type=int, default=3600)
    args = parser.parse_args()
    deadline = time.monotonic() + args.timeout
    while (passed := verdict(check_runs(args.repo, args.sha))) is None:
        if time.monotonic() > deadline:
            sys.exit(f"CI's {CHECK} check on {args.sha} didn't finish in {args.timeout} s")
        time.sleep(30)
    if not passed:
        sys.exit(f"CI's {CHECK} check on {args.sha} didn't pass, so this release must not ship")
    print(f"CI's {CHECK} check on {args.sha} passed")


if __name__ == "__main__":
    main()
