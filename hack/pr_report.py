"""Report how pull_request classes and would-merge compare with what people did.

For each pull request closed in the last DAYS days, it reads the labels the classifier
left, when would-merge was first set, whether anything was pushed after that, and how the
pull request ended. Each one gets an outcome (test_outcomes):
- agreed: merged with would-merge, and nothing pushed after it was first set.
- changed after would-merge: a push came after would-merge was first set. A merger acting
  on the label then would have merged an earlier version, even if the label was set again
  later. A rebase counts too, because the events don't tell them apart. A push's time is
  when the classifier recorded its pr-classify/diff status, or a force-push event, not the
  commit's date, which can be older (test_pushed_after).
- closed with would-merge: closed unmerged while it had would-merge.
- held: merged without would-merge, by merge class.
- closed: closed unmerged without would-merge.
- not classified: closed before the classifier labeled it.

It also counts how often each rule matches today, with today's rules.

    python3 hack/pr_report.py --days 7          # Print the report. Env: GITHUB_TOKEN, GITHUB_REPOSITORY.
    python3 hack/pr_report.py --days 7 --post   # Also write it to the issue titled TITLE.
"""

import argparse
import collections
import datetime
import os

from pr_classify import WOULD_MERGE, api, classify, load_rules, paged, pr_files, recorded_keys

TITLE = "PR classification report"
LOOK_LIMIT = 200


def would_first(events):
    """Return when would-merge was first added, or None."""
    times = [e["created_at"] for e in events if e["event"] == "labeled" and e["label"]["name"] == WOULD_MERGE]
    return min(times, default=None)


def pushed_after(events, recorded, at):
    """Return whether a force push, or a commit the classifier first saw, came after the time at.

    recorded holds, for each commit, the times its diff keys were recorded.
    """
    return (any(e["event"] == "head_ref_force_pushed" and e["created_at"] > at for e in events)
            or any(times and min(times) > at for times in recorded))


def outcome(merged, would_end, first, changed, merge):
    if merge == "-":
        return "not classified"
    if first and changed and (merged or would_end):
        return "changed after would-merge"
    if would_end:
        return "agreed" if merged else "closed with would-merge"
    return f"held ({merge})" if merged else "closed"


def value(names, prefix):
    """Return the value of the prefix/value label among names, or -."""
    return next((n.removeprefix(prefix) for n in names if n.startswith(prefix)), "-")


def row(config, pr):
    events = paged(f"/issues/{pr['number']}/events")
    names = {label["name"] for label in pr["labels"]}
    first = would_first(events)
    changed = False
    if first:
        recorded = [[when for _, when in recorded_keys(c["sha"])] for c in paged(f"/pulls/{pr['number']}/commits")]
        changed = pushed_after(events, recorded, first)
    merged = pr["merged_at"] is not None
    full = api(f"/pulls/{pr['number']}")
    _, _, reasons = classify(config, full, pr_files(config, full))
    return {
        "number": pr["number"],
        "title": pr["title"],
        "week": datetime.date.fromisoformat(pr["closed_at"][:10]).strftime("%G-W%V"),
        "depth": value(names, "depth/"),
        "merge": value(names, "merge/"),
        "outcome": outcome(merged, WOULD_MERGE in names, first, changed, value(names, "merge/")),
        "merged_by": (full.get("merged_by") or {}).get("login", "-"),
        "reasons": reasons,
    }


def render(rows, days):
    out = [f"# {TITLE}", "", f"Pull requests closed in the last {days} days: {len(rows)}.", ""]
    out += ["| Week | Depth | Merge | Pull requests |", "| --- | --- | --- | --- |"]
    for (week, depth, merge), n in sorted(collections.Counter((r["week"], r["depth"], r["merge"]) for r in rows).items()):
        out.append(f"| {week} | {depth} | {merge} | {n} |")
    out += ["", "| Outcome | Pull requests |", "| --- | --- |"]
    for name, n in sorted(collections.Counter(r["outcome"] for r in rows).items()):
        out.append(f"| {name} | {n} |")
    # Agreed and held with merge class human are expected. The rest need a person to look.
    look = [r for r in rows if r["outcome"] not in ("agreed", "closed", "held (human)", "not classified")]
    out += ["", f"## Pull requests to look at: {len(look)}", ""]
    # An issue body holds at most 65536 characters.
    out += [f"- #{r['number']} {r['outcome']}: {r['depth']}/{r['merge']}, merged by {r['merged_by']}. {r['title']}"
            for r in look[:LOOK_LIMIT]]
    if len(look) > LOOK_LIMIT:
        out.append(f"- and {len(look) - LOOK_LIMIT} more.")
    out += ["", "## Rule matches, with today's rules", "", "| Rule | Pull requests |", "| --- | --- |"]
    for reason, n in collections.Counter(x for r in rows for x in r["reasons"]).most_common():
        out.append(f"| {reason} | {n} |")
    return "\n".join(out) + "\n"


def closed_since(days):
    since = (datetime.datetime.now(datetime.UTC) - datetime.timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    found = []
    for pr in paged("/pulls?state=closed&sort=updated&direction=desc", limit=1000):
        if pr["updated_at"] < since:
            break
        if pr["closed_at"] >= since:
            found.append(pr)
    return found


def post(body):
    for issue in paged("/issues?state=all&creator=github-actions%5Bbot%5D", limit=500):
        if issue["title"] == TITLE and "pull_request" not in issue:
            api(f"/issues/{issue['number']}", "PATCH", {"body": body, "state": "open"})
            return
    api("/issues", "POST", {"title": TITLE, "body": body})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rules", default=".github/pr-classes.toml")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--post", action="store_true")
    args = parser.parse_args()
    with open(args.rules) as f:
        config = load_rules(f.read())
    report = render([row(config, pr) for pr in closed_since(args.days)], args.days)
    print(report, end="")
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(report)
    if args.post:
        post(report)


if __name__ == "__main__":
    main()
