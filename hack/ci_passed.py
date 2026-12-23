#!/usr/bin/env python3
"""Fails unless every job of ci.yaml did what its scope job asked for.

  NEEDS='${{ toJSON(needs) }}' python3 hack/ci_passed.py

A job that scope asked for must succeed, and any other must be skipped. test_ci_passed.py tests it.
"""

import json
import os
import sys

# The scope output that asks for a job, and the value that doesn't. Other jobs run on checks.
ASKED_BY = {
    "e2e-temporal": ("e2e", "none"),
    "chart-install": ("chart", "false"),
    "quickstart": ("quickstart", "false"),
}


def problems(needs):
    scope = needs["scope"]
    if scope["result"] != "success":
        return [f"scope: {scope['result']}, want success"]
    found = []
    for name, job in needs.items():
        if name == "scope":
            continue
        output, off = ASKED_BY.get(name, ("checks", "false"))
        want = "skipped" if scope["outputs"][output] == off else "success"
        if job["result"] != want:
            found.append(f"{name}: {job['result']}, want {want}")
    return found


if __name__ == "__main__":
    if found := problems(json.loads(os.environ["NEEDS"])):
        sys.exit("\n".join(found))
