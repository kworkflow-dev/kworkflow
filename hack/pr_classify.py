"""Classify a pull request: how deep a review it needs, and whether it may merge on its own.

The rules file (.github/pr-classes.toml) lists the review depths and merge classes, lowest
first, then rules. Each rule names a depth and a merge class. A PR gets the highest depth
and the highest merge class of every rule it matches, so a rule can only raise a PR
(test_a_rule_only_raises). A PR that matches no rule gets the highest of both
(test_no_match_is_the_highest), and so does one with more than max_files files or a
file with changed lines but no patch in the API (GitHub leaves out a large file's patch),
or a file list that doesn't match the PR's file count
(test_unreadable_changes_are_the_highest).

A rule matches when every condition it sets holds:
- paths and not_paths: some changed file's path matches a paths glob and no not_paths glob.
  A renamed file is checked by its old path and by its new path, and either can match
  (test_a_rename_matches_by_either_path).
- signals: that same file has an added or removed line that matches one of the named
  regexes.
- changes: that same file's change is one of these. A file whose changed lines each differ
  from the line they replace only in x.y.z versions, or in hex digests after "sha256:" or
  "@", is digest, patch, minor or major, by the largest bump. Any other change is edit
  (test_version_changes).
- min_lines and max_lines: the PR's added plus deleted lines.
- authors: the PR author's login.

It also sets would-merge when the PR could merge without a person, though nothing merges
on the label yet. A merger must still require green checks on the head commit, which this
doesn't read, and this script's pr-classify/diff status on it, because the label lags a
push until this runs on the new head. would-merge needs a PR into the default branch, not
a draft, whose merge class is auto or after-review (test_would_merge_by_merge_class). For
after-review, the latest review by REVIEWER_LOGIN must approve with the score line "Risk:
low | Confidence: c", with c at least MIN_CONFIDENCE, on a commit whose every diff key
recorded by then equals the PR's. So a rebase keeps the approval, and a base-branch
change that alters the commit's diff drops it until a push brings a new review
(test_a_rebase_keeps_the_approval). Any other latest review by REVIEWER_LOGIN blocks auto
too, because the reviewer may raise a PR but never lower it
(test_a_review_that_doesnt_approve_blocks). With REVIEWER_LOGIN unset, only auto can be
set.

Only the GitHub API is read. Nothing checks out or runs the PR's code.

    python3 hack/pr_classify.py               # Label PR_NUMBER. Env: GITHUB_TOKEN, GITHUB_REPOSITORY,
                                              # REVIEWER_LOGIN, REFIRE=true to re-add the depth
                                              # label, and BEFORE_SHA to re-add it only if the
                                              # diff changed.
    python3 hack/pr_classify.py --replay 50   # Print the last 50 merged PRs' classes. Labels nothing.
"""

import argparse
import hashlib
import json
import os
import re
import tomllib
import urllib.error
import urllib.parse
import urllib.request

BUMPS = ["digest", "patch", "minor", "major", "edit"]
# The commit status that records diff_key on each head commit, and the account that posts
# it with GITHUB_TOKEN. A status anyone else posts could claim any key.
STATUS = "pr-classify/diff"
STATUS_CREATOR = "github-actions[bot]"
WOULD_MERGE = "would-merge"
MIN_CONFIDENCE = 0.85
# The first line of every review the reviewer posts.
SCORE = re.compile(r"Risk: (low|medium|high) \| Confidence: (0(?:\.\d+)?|1(?:\.0+)?)")
WORD = re.compile(r"([A-Za-z0-9._+-]+)")
# Exactly three numbers without leading zeros, so an IP address, a file mode or a timeout
# like 1.5 is not a version.
NUMBER = r"(0|[1-9][0-9]{0,8})"
VERSION = re.compile(rf"(v?){NUMBER}\.{NUMBER}\.{NUMBER}(?:-([0-9A-Za-z.]+))?")
DIGEST = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")


def glob_regex(glob):
    """Translate a glob: ** spans directories, * and ? stay within one."""
    out, i = "", 0
    while i < len(glob):
        if glob.startswith("**/", i):
            out, i = out + "(?:.*/)?", i + 3
        elif glob.startswith("**", i):
            out, i = out + ".*", i + 2
        elif glob[i] == "*":
            out, i = out + "[^/]*", i + 1
        elif glob[i] == "?":
            out, i = out + "[^/]", i + 1
        else:
            out, i = out + re.escape(glob[i]), i + 1
    return re.compile(out)


def load_rules(text):
    config = tomllib.loads(text)
    depths, merges = config["depths"], config["merges"]
    signals = {s["name"]: re.compile(s["pattern"]) for s in config.get("signal", [])}
    rules = []
    for rule in config["rule"]:
        if (rule["depth"] not in depths or rule["merge"] not in merges
                or not set(rule.get("signals", [])) <= signals.keys()
                or not set(rule.get("changes", [])) <= set(BUMPS)):
            raise ValueError(f"rule {rule['reason']!r} names an unknown depth, merge class, signal or change")
        rules.append({
            **rule,
            "paths": [glob_regex(g) for g in rule.get("paths", ["**"])],
            "not_paths": [glob_regex(g) for g in rule.get("not_paths", [])],
        })
    return {"depths": depths, "merges": merges, "signals": signals, "rules": rules,
            "max_files": config.get("max_files", 2900)}


def bump(old, new):
    """Return how a line changed: a bump if only version or digest words differ, else edit."""
    a, b = WORD.split(old), WORD.split(new)
    if len(a) != len(b) or a[0::2] != b[0::2]:
        return "edit"
    steps = []
    # Words are at odd indexes, each after the text between words.
    for i in range(1, len(a), 2):
        x, y = a[i], b[i]
        if x == y:
            continue
        digest_marker = a[i - 1] == "@" or (a[i - 1] == ":" and i > 1 and a[i - 2] == "sha256")
        if digest_marker and DIGEST.fullmatch(x) and DIGEST.fullmatch(y):
            steps.append("digest")
            continue
        vx, vy = VERSION.fullmatch(x), VERSION.fullmatch(y)
        if not (vx and vy):
            return "edit"
        steps.append(version_step(vx, vy))
    return max(steps, key=BUMPS.index, default="edit")


def version_step(old, new):
    a, b = [int(n) for n in old.groups()[1:4]], [int(n) for n in new.groups()[1:4]]
    # Adding or dropping the v isn't a bump, and neither is the same version again.
    if old[1] != new[1] or a == b and old[5] == new[5]:
        return "edit"
    # A downgrade or a prerelease change could be anything.
    if b < a or old[5] != new[5]:
        return "major"
    # Before 1.0, a minor bump may break things.
    if a[0] != b[0] or (a[1] != b[1] and a[0] == 0):
        return "major"
    return "minor" if a[1] != b[1] else "patch"


def file_change(patch):
    """Return the largest change in a file's patch: a bump if every changed line is one."""
    steps, removed, added = [], [], []
    for line in patch.splitlines() + [""]:
        if line.startswith("\\"):
            continue
        if line.startswith("+"):
            added.append(line[1:])
            continue
        if line.startswith("-") and not added:
            removed.append(line[1:])
            continue
        if removed or added:
            steps += [bump(o, n) for o, n in zip(removed, added)] if len(removed) == len(added) else ["edit"]
        removed, added = ([line[1:]] if line.startswith("-") else []), []
    return max(steps, key=BUMPS.index, default="edit")


def facts(files, signals):
    """Return each changed file's paths, signals and change, or None if one can't be read."""
    out = []
    for f in files:
        paths = [f["filename"]] + ([f["previous_filename"]] if f.get("previous_filename") else [])
        # A rename or a mode change has no changed lines, but it still changes what deploys.
        if f["changes"] == 0:
            out.append({"paths": paths, "signals": set(), "change": "edit"})
            continue
        if "patch" not in f:
            return None
        changed = [line[1:] for line in f["patch"].splitlines() if line[:1] in "+-"]
        found = {name for name, rx in signals.items() if any(rx.search(line) for line in changed)}
        out.append({"paths": paths, "signals": found, "change": file_change(f["patch"])})
    return out


def path_matches(rule, path):
    return any(rx.fullmatch(path) for rx in rule["paths"]) and not any(rx.fullmatch(path) for rx in rule["not_paths"])


def matches(rule, pr, files):
    lines = pr["additions"] + pr["deletions"]
    if lines < rule.get("min_lines", 0) or lines > rule.get("max_lines", lines):
        return False
    if "authors" in rule and pr["user"]["login"] not in rule["authors"]:
        return False
    for f in files:
        if not any(path_matches(rule, p) for p in f["paths"]):
            continue
        if "signals" in rule and not f["signals"] & set(rule["signals"]):
            continue
        if "changes" in rule and f["change"] not in rule["changes"]:
            continue
        return True
    return False


def classify(config, pr, files):
    """Return (depth, merge, reasons)."""
    top = (config["depths"][-1], config["merges"][-1])
    if pr["changed_files"] > config["max_files"]:
        return (*top, [f"more than {config['max_files']} files changed"])
    if len(files) != pr["changed_files"]:
        return (*top, ["the file list doesn't match the PR's file count"])
    found = facts(files, config["signals"])
    if found is None:
        return (*top, ["a changed file has no patch to read"])
    hits = [r for r in config["rules"] if matches(r, pr, found)]
    if not hits:
        return (*top, ["no rule matched"])
    depth = max((r["depth"] for r in hits), key=config["depths"].index)
    merge = max((r["merge"] for r in hits), key=config["merges"].index)
    return depth, merge, [r["reason"] for r in hits]


def record_key(pr, may_refire):
    """Return whether a run may record the PR's diff key.

    A push compares its diff with the previous head's key, and skips the labeled event
    when they match. So only a run that may send that event records the key, and only
    off draft, because a draft's labeled events start no review
    (test_only_a_run_that_may_refire_records_a_key).
    """
    return may_refire and not pr.get("draft")


def would_merge(merge, pr, reviews, reviewer, key, key_of):
    """Return whether the PR could merge without a person.

    key_of(sha, at) is the diff key an approval of a commit submitted at the time at covers.
    """
    if (pr.get("draft") or pr["base"]["ref"] != pr["base"]["repo"]["default_branch"]
            or merge not in ("auto", "after-review")):
        return False
    # The reviewer's replies in threads are reviews with an empty body.
    # A deleted account's review has no user. Logins ignore case.
    mine = [r for r in reviews
            if reviewer and (r["user"] or {}).get("login", "").lower() == reviewer.lower() and r["body"].strip()]
    if not mine:
        return merge == "auto"
    latest = max(mine, key=lambda r: r["id"])
    score = SCORE.fullmatch(latest["body"].strip().splitlines()[0].strip())
    return (
        latest["state"] == "APPROVED"
        and score is not None
        and score[1] == "low"
        and float(score[2]) >= MIN_CONFIDENCE
        and key_of(latest["commit_id"], latest["submitted_at"]) == key
    )


def labels(config, pr, depth, merge, would=False, refire=False):
    """Return the labels to remove and the labels to add, removals first.

    With refire, the depth label is removed and added again even when it is already
    there, so GitHub sends a labeled event for the current head commit
    (test_refire_readds_the_depth_label).
    """
    managed = {f"depth/{d}" for d in config["depths"]} | {f"merge/{m}" for m in config["merges"]} | {WOULD_MERGE}
    have = {label["name"] for label in pr["labels"]} & managed
    want = {f"depth/{depth}", f"merge/{merge}"} | ({WOULD_MERGE} if would else set())
    remove, add = have - want, want - have
    if refire and f"depth/{depth}" in have:
        remove.add(f"depth/{depth}")
        add.add(f"depth/{depth}")
    return remove, add


def diff_key(config, pr, files):
    """Return a hash of what the PR changes, or the head commit when the files can't be read.

    The hash covers each file's paths and status, and its patch without the hunk
    positions, so a rebase that changes nothing else keeps the key
    (test_a_rebase_keeps_the_diff_key). A file with no patch, such as a binary file,
    counts by its content's blob SHA (test_a_new_version_changes_the_diff_key).
    """
    if pr["changed_files"] > config["max_files"]:
        return pr["head"]["sha"][:32]
    h = hashlib.sha256()
    for f in sorted(files, key=lambda f: f["filename"]):
        body = [line for line in f["patch"].splitlines() if not line.startswith("@@")] if "patch" in f else f.get("sha")
        h.update(json.dumps([f["filename"], f.get("previous_filename"), f["status"], body]).encode())
    return h.hexdigest()[:32]


def recorded_keys(sha):
    """Return the diff keys this script recorded on a commit, newest first, each with its time."""
    return [(status["description"].removeprefix("diff "), status["created_at"])
            for status in paged(f"/commits/{sha}/statuses")
            if status["context"] == STATUS and (status["creator"] or {}).get("login") == STATUS_CREATOR]


def previous_key(sha):
    """Return the newest diff key recorded on a commit, or None."""
    keys = recorded_keys(sha)
    return keys[0][0] if keys else None


def approved_key(sha, at):
    """Return the diff key an approval of a commit submitted at the time at covers, or None.

    A base-branch change gives the same commit a new diff, and a reviewer may have read the
    old one before the new key was recorded. So an approval covers a key only if every key
    recorded on the commit by then is that one (test_an_approval_covers_only_an_unchanged_key).
    """
    keys = {key for key, when in recorded_keys(sha) if when <= at}
    return keys.pop() if len(keys) == 1 else None


def api(path, method="GET", body=None):
    req = urllib.request.Request(
        f"https://api.github.com/repos/{os.environ['GITHUB_REPOSITORY']}{path}",
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={
            "Authorization": f"Bearer {os.environ['GITHUB_TOKEN']}",
            "Accept": "application/vnd.github+json",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def paged(path, limit=None):
    items, page = [], 1
    sep = "&" if "?" in path else "?"
    while True:
        batch = api(f"{path}{sep}per_page=100&page={page}")
        items += batch
        if len(batch) < 100 or (limit and len(items) >= limit):
            return items
        page += 1


def remove_label(number, name):
    try:
        api(f"/issues/{number}/labels/{urllib.parse.quote(name, safe='')}", "DELETE")
    except urllib.error.HTTPError as err:
        if err.code != 404:
            raise


def pr_files(config, pr):
    return paged(f"/pulls/{pr['number']}/files") if pr["changed_files"] <= config["max_files"] else []


def replay(config, count):
    merged = []
    for pr in paged("/pulls?state=closed&sort=updated&direction=desc", count * 3):
        if pr["merged_at"]:
            merged.append(pr)
        if len(merged) == count:
            break
    for summary in merged:
        pr = api(f"/pulls/{summary['number']}")
        depth, merge, reasons = classify(config, pr, pr_files(config, pr))
        print(f"#{pr['number']}\t{depth}\t{merge}\t{pr['title'][:60]}\t{'; '.join(reasons)}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rules", default=".github/pr-classes.toml")
    parser.add_argument("--replay", type=int, metavar="N")
    args = parser.parse_args()
    with open(args.rules) as f:
        config = load_rules(f.read())
    if args.replay:
        replay(config, args.replay)
        return
    number = os.environ["PR_NUMBER"]
    pr = api(f"/pulls/{number}")
    files = pr_files(config, pr)
    depth, merge, reasons = classify(config, pr, files)
    key = diff_key(config, pr, files)
    # A push refires only if it changed the diff. A rebase or a force-push of the same
    # change doesn't.
    refire = os.environ.get("REFIRE") == "true"
    if refire and os.environ.get("BEFORE_SHA"):
        refire = previous_key(os.environ["BEFORE_SHA"]) != key
    reviews = paged(f"/pulls/{number}/reviews")
    would = would_merge(merge, pr, reviews, os.environ.get("REVIEWER_LOGIN", ""), key, approved_key)
    # If a push landed after the PR was read, the files and reviews may be either head's.
    # The newer head's run labels it, and recording this key on the old head would make the
    # newer head look unchanged.
    if api(f"/pulls/{number}")["head"]["sha"] != pr["head"]["sha"]:
        print(f"#{number}: the head moved, so the newer head's run labels it")
        return
    remove, add = labels(config, pr, depth, merge, would, refire)
    for name in sorted(remove):
        remove_label(number, name)
    if add:
        api(f"/issues/{number}/labels", "POST", {"labels": sorted(add)})
    # A push may have landed between the check and the write. Removing the label may undo
    # the newer head's run, but a missing label is the safe error.
    if WOULD_MERGE in add and api(f"/pulls/{number}")["head"]["sha"] != pr["head"]["sha"]:
        remove_label(number, WOULD_MERGE)
        return
    if record_key(pr, os.environ.get("REFIRE") == "true"):
        api(f"/statuses/{pr['head']['sha']}", "POST", {"state": "success", "context": STATUS, "description": f"diff {key}"})
    report = f"#{number}: depth {depth}, merge {merge}, would merge: {'yes' if would else 'no'}\n" + "".join(f"- {r}\n" for r in reasons)
    print(report, end="")
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(report)


if __name__ == "__main__":
    main()
