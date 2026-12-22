#!/usr/bin/env python3
"""Waits for the quickstart job of CI's push run on main for a commit, and fails unless it passed.

  GITHUB_TOKEN=... python3 hack/release_gate.py OWNER/REPO SHA [--timeout SECONDS]

The release job runs it before it publishes. test_release_gate.py tests it.
"""

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

WORKFLOW = "ci.yaml"
JOB = "quickstart"
POLL = 30


def ci_run(runs, sha):
    """The push run on main for sha. A pull request's run tests its merge ref, not sha."""
    runs = [r for r in runs if r["event"] == "push" and r["head_branch"] == "main" and r["head_sha"] == sha]
    return max(runs, key=lambda r: r["id"]) if runs else None


def verdict(run, jobs):
    """The job's conclusion, "missing" when the run finished without it, or None while it runs."""
    jobs = [j for j in jobs if j["name"] == JOB]
    if not jobs:
        return "missing" if run["status"] == "completed" else None
    if jobs[0]["status"] != "completed":
        return None
    return jobs[0]["conclusion"]


def get(path):
    request = urllib.request.Request(f"{os.environ.get('GITHUB_API_URL', 'https://api.github.com')}{path}", headers={
        "Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}",
        "Accept": "application/vnd.github+json",
    })
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def poll(repo, sha):
    runs = get(f"/repos/{repo}/actions/workflows/{WORKFLOW}/runs?head_sha={sha}&event=push&branch=main")["workflow_runs"]
    run = ci_run(runs, sha)
    if run is None:
        return None
    return verdict(run, get(f"/repos/{repo}/actions/runs/{run['id']}/jobs?filter=latest&per_page=100")["jobs"])


def transient(error):
    if isinstance(error, urllib.error.HTTPError):
        return error.code >= 500
    return isinstance(error, (urllib.error.URLError, TimeoutError, ConnectionError))


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("repo")
    parser.add_argument("sha")
    parser.add_argument("--timeout", type=int, default=3600)
    args = parser.parse_args(argv)
    what = f"CI's {JOB} job in the push run on main for {args.sha}"
    deadline = time.monotonic() + args.timeout
    while True:
        try:
            conclusion = poll(args.repo, args.sha)
        except Exception as error:
            if not transient(error):
                sys.exit(f"Can't read {what}: {error}")
            print(f"Retrying after {error}", file=sys.stderr)
            conclusion = None
        if conclusion is not None:
            break
        if time.monotonic() > deadline:
            sys.exit(f"{what} didn't finish in {args.timeout} s")
        time.sleep(POLL)
    if conclusion != "success":
        sys.exit(f"{what} didn't pass ({conclusion}), so this release must not ship")
    print(f"{what} passed")


if __name__ == "__main__":
    main()
