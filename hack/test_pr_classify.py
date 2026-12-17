import os
import unittest

import pr_classify
from pr_classify import bump, classify, diff_key, glob_regex, labels, load_rules, approved_key, previous_key, record_key, would_merge

RULES = """
depths = ["none", "light", "standard", "deep"]
merges = ["auto", "after-review", "human"]
max_files = 5

[[signal]]
name = "rbac"
pattern = '^\\s*kind:\\s*(Cluster)?Role(Binding)?\\s*$'

[[rule]]
reason = "anything"
depth = "light"
merge = "after-review"

[[rule]]
reason = "app"
paths = ["apps/**"]
not_paths = ["**/*.md"]
changes = ["minor", "major", "edit"]
depth = "standard"
merge = "human"

[[rule]]
reason = "app patch"
paths = ["apps/**"]
changes = ["digest", "patch"]
depth = "none"
merge = "auto"

[[rule]]
reason = "infra"
paths = ["infra/**"]
depth = "deep"
merge = "human"

[[rule]]
reason = "rbac in an app"
paths = ["apps/**"]
signals = ["rbac"]
depth = "deep"
merge = "human"

[[rule]]
reason = "big"
min_lines = 100
depth = "standard"
merge = "after-review"
"""

CONFIG = load_rules(RULES)


def pr(files, lines=None, author="alice", labels=()):
    return {
        "changed_files": len(files),
        "additions": lines if lines is not None else sum(f["changes"] for f in files),
        "deletions": 0,
        "user": {"login": author},
        "labels": [{"name": n} for n in labels],
    }


def file(name, patch="@@ -1 +1 @@\n-a\n+b", previous=None, **extra):
    f = {"filename": name, "patch": patch, "changes": patch.count("\n+") + patch.count("\n-")}
    if previous:
        f["previous_filename"] = previous
    f.update(extra)
    return f


def run(*files, **kw):
    return classify(CONFIG, pr(list(files), **kw), list(files))


BUMP = "@@ -3,3 +3,3 @@\n   image:\n-    tag: 1.2.3\n+    tag: 1.2.4\n   pullPolicy: Always"


class GlobTest(unittest.TestCase):
    def test_globs(self):
        cases = {
            "**": ["a", "a/b/c.go"],
            "**/*.md": ["README.md", "docs/a/b.md"],
            "**/.claude/**": [".claude/x", "a/.claude/settings.json"],
            "apps/**": ["apps/x/y.yaml"],
            "cmd/*": ["cmd/main.go"],
            "Dockerfile": ["Dockerfile"],
        }
        misses = {
            "**/*.md": ["README.mdx", "a/md"],
            "apps/**": ["xapps/y", "infra/apps/y"],
            "cmd/*": ["cmd/a/main.go"],
            "Dockerfile": ["images/Dockerfile"],
            "a?c": ["a/c"],
        }
        for glob, paths in cases.items():
            for path in paths:
                self.assertTrue(glob_regex(glob).fullmatch(path), (glob, path))
        for glob, paths in misses.items():
            for path in paths:
                self.assertFalse(glob_regex(glob).fullmatch(path), (glob, path))

    def test_the_repository_rules_load(self):
        root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
        with open(os.path.join(root, ".github", "pr-classes.toml")) as f:
            load_rules(f.read())


class VersionTest(unittest.TestCase):
    def test_version_changes(self):
        cases = [
            ("tag: 1.2.3", "tag: 1.2.4", "patch"),
            ("tag: v1.2.3", "tag: v1.3.0", "minor"),
            ("tag: 1.2.3", "tag: 2.0.0", "major"),
            ("version: 0.3.1", "version: 0.4.0", "major"),
            ("version: 0.3.1", "version: 0.3.2", "patch"),
            ("tag: 1.2.3", "tag: 1.2.2", "major"),
            ("tag: 1.2.3-rc1", "tag: 1.2.3", "major"),
            ("tag: 1.2", "tag: 1.2.1", "edit"),
            ("tag: 1.2.3", "tag: v1.2.3", "edit"),
            ("tag: v1.2.3", "tag: 1.2.4", "edit"),
            ("tag: 1.2.3-rc1", "tag: 1.2.3-rc2", "major"),
            ("image: nginx:1.27.0", "image: nginx:1.27.1", "patch"),
            ("tag: 1.2.3@sha256:" + "a" * 64, "tag: 1.2.3@sha256:" + "b" * 64, "digest"),
            ("tag: 1.2.3@sha256:" + "a" * 64, "tag: 1.3.0@sha256:" + "b" * 64, "minor"),
            ("uses: actions/x@" + "a" * 40 + " # v1.0.0", "uses: actions/x@" + "b" * 40 + " # v1.0.1", "patch"),
            ("tag: 1.2.3", "tag: 1.2.3", "edit"),
            ("tag: 1.2.3", "tag: latest", "edit"),
            ("replicas: 1", "replicas: 2", "edit"),
            ("timeout: 1.10", "timeout: 1.20", "edit"),
            ("--min-tls-version=1.2", "--min-tls-version=1.3", "edit"),
            ("defaultMode: 0400", "defaultMode: 400", "edit"),
            ("tag: 01.2.3", "tag: 1.2.3", "edit"),
            ("v: " + "9" * 5000, "v: " + "9" * 4999 + "8", "edit"),
            ("key: " + "a" * 64, "key: " + "b" * 64, "edit"),
            ("- fingerprint: " + "a" * 40, "- fingerprint: " + "b" * 40, "edit"),
            ("enabled: false", "enabled: true", "edit"),
            ("host: 10.0.0.1", "host: 10.0.0.2", "edit"),
            ("image: nginx:1.27.0", "image: evil:1.27.0", "edit"),
            ("tag: 1.2.3", "tag: 1.2.3 # pinned", "edit"),
        ]
        for old, new, want in cases:
            with self.subTest(old=old, new=new):
                self.assertEqual(bump(old, new), want)



class ClassifyTest(unittest.TestCase):
    def test_a_patch_bump_takes_the_patch_rule(self):
        depth, merge, reasons = run(file("apps/x/hr.yaml", BUMP))
        self.assertEqual((depth, merge), ("light", "after-review"))
        self.assertEqual(reasons, ["anything", "app patch"])

    def test_a_rule_only_raises(self):
        # The patch rule says none and auto, but the catch-all already said light.
        self.assertEqual(run(file("apps/x/hr.yaml", BUMP))[:2], ("light", "after-review"))
        self.assertEqual(run(file("apps/x/hr.yaml", BUMP), file("apps/y/hr.yaml"))[:2], ("standard", "human"))

    def test_an_added_line_is_an_edit(self):
        patch = "@@ -1,2 +1,3 @@\n tag: 1.2.3\n+debug: true\n x: y"
        self.assertEqual(run(file("apps/x/hr.yaml", patch))[:2], ("standard", "human"))

    def test_a_bump_next_to_an_edit_is_an_edit(self):
        patch = BUMP + "\n@@ -10 +10 @@\n-a: 1\n+a: b"
        self.assertEqual(run(file("apps/x/hr.yaml", patch))[:2], ("standard", "human"))

    def test_not_paths_skip_a_file(self):
        self.assertEqual(run(file("apps/x/README.md"))[:2], ("light", "after-review"))

    def test_a_rename_matches_by_either_path(self):
        moved = file("docs/hr.yaml", "", previous="infra/hr.yaml", changes=0)
        self.assertEqual(run(moved)[:2], ("deep", "human"))
        # not_paths excludes a path, not the file: an app manifest renamed to Markdown, or
        # back, is still an app change.
        for old, new in [("apps/x/hr.yaml", "apps/x/hr.md"), ("apps/x/hr.md", "apps/x/hr.yaml")]:
            with self.subTest(old=old, new=new):
                self.assertEqual(run(file(new, "", previous=old, changes=0))[:2], ("standard", "human"))

    def test_a_pure_rename_is_an_edit(self):
        moved = file("apps/y/hr.yaml", "", previous="apps/x/hr.yaml", changes=0)
        self.assertEqual(run(moved)[:2], ("standard", "human"))

    def test_signals_read_changed_lines_only(self):
        added = "@@ -1,2 +1,3 @@\n apiVersion: rbac.authorization.k8s.io/v1\n+kind: ClusterRole\n x: y"
        self.assertEqual(run(file("apps/x/rbac.yaml", added))[:2], ("deep", "human"))
        context = "@@ -1,3 +1,3 @@\n kind: ClusterRole\n-a: x\n+a: y"
        self.assertEqual(run(file("apps/x/rbac.yaml", context))[:2], ("standard", "human"))

    def test_lines(self):
        self.assertEqual(run(file("docs/a.md"), lines=100)[:2], ("standard", "after-review"))
        self.assertEqual(run(file("docs/a.md"), lines=99)[:2], ("light", "after-review"))

    def test_unreadable_changes_are_the_highest(self):
        too_large = {"filename": "docs/a.md", "changes": 30000}
        self.assertEqual(run(too_large), ("deep", "human", ["a changed file has no patch to read"]))
        many = [file(f"docs/{i}.md") for i in range(6)]
        self.assertEqual(run(*many), ("deep", "human", ["more than 5 files changed"]))
        files = [file("docs/a.md")]
        short = classify(CONFIG, {**pr(files), "changed_files": 2}, files)
        self.assertEqual(short, ("deep", "human", ["the file list doesn't match the PR's file count"]))

    def test_no_match_is_the_highest(self):
        config = load_rules(RULES.replace('reason = "anything"', 'reason = "anything"\npaths = ["docs/**"]'))
        self.assertEqual(classify(config, pr([file("x.go")]), [file("x.go")]),
                         ("deep", "human", ["no rule matched"]))

    def test_authors(self):
        config = load_rules(RULES + '[[rule]]\nreason = "bot"\nauthors = ["bot"]\ndepth = "deep"\nmerge = "human"\n')
        files = [file("docs/a.md")]
        self.assertEqual(classify(config, pr(files, author="bot"), files)[:2], ("deep", "human"))
        self.assertEqual(classify(config, pr(files), files)[:2], ("light", "after-review"))

    def test_unknown_names_fail_to_load(self):
        for bad in ['depth = "huge"\nmerge = "auto"', 'depth = "none"\nmerge = "never"',
                    'depth = "none"\nmerge = "auto"\nsignals = ["nope"]',
                    'depth = "none"\nmerge = "auto"\nchanges = ["tiny"]']:
            with self.subTest(bad), self.assertRaises(ValueError):
                load_rules(RULES + f'[[rule]]\nreason = "x"\n{bad}\n')


class DiffKeyTest(unittest.TestCase):
    def key(self, *files, changed_files=None):
        p = {**pr(list(files)), "head": {"sha": "f" * 40}}
        if changed_files is not None:
            p["changed_files"] = changed_files
        return diff_key(CONFIG, p, [{"status": "modified", **f} for f in files])

    def test_a_rebase_keeps_the_diff_key(self):
        before = file("apps/x/hr.yaml", "@@ -3,2 +3,2 @@\n image:\n-  tag: 1.2.3\n+  tag: 1.2.4")
        moved = file("apps/x/hr.yaml", "@@ -9,2 +9,2 @@\n image:\n-  tag: 1.2.3\n+  tag: 1.2.4")
        self.assertEqual(self.key(before), self.key(moved))

    def test_a_new_version_changes_the_diff_key(self):
        base = self.key(file("apps/x/hr.yaml", "@@ -3 +3 @@\n-tag: 1.2.3\n+tag: 1.2.4"))
        cases = {
            "new version": [file("apps/x/hr.yaml", "@@ -3 +3 @@\n-tag: 1.2.3\n+tag: 1.3.0")],
            "added file": [file("apps/x/hr.yaml", "@@ -3 +3 @@\n-tag: 1.2.3\n+tag: 1.2.4"), file("docs/a.md")],
            "same lines elsewhere": [file("apps/x/hr.yaml", "@@ -3,2 +3,2 @@\n other:\n-tag: 1.2.3\n+tag: 1.2.4")],
        }
        for name, files in cases.items():
            with self.subTest(name):
                self.assertNotEqual(self.key(*files), base)
        png = {"filename": "docs/a.png", "changes": 0}
        self.assertNotEqual(self.key({**png, "sha": "1"}), self.key({**png, "sha": "2"}))

    def test_too_many_files_keys_on_the_head_commit(self):
        self.assertEqual(self.key(changed_files=CONFIG["max_files"] + 1), "f" * 32)


class LabelsTest(unittest.TestCase):
    def test_swaps_stale_labels_and_keeps_others(self):
        p = pr([], labels=["depth/deep", "merge/auto", "bug"])
        self.assertEqual(labels(CONFIG, p, "light", "auto"), ({"depth/deep"}, {"depth/light"}))

    def test_converges(self):
        p = pr([], labels=["depth/light", "merge/auto"])
        self.assertEqual(labels(CONFIG, p, "light", "auto"), (set(), set()))

    def test_refire_readds_the_depth_label(self):
        p = pr([], labels=["depth/light", "merge/auto"])
        self.assertEqual(labels(CONFIG, p, "light", "auto", refire=True), ({"depth/light"}, {"depth/light"}))
        p = pr([], labels=["depth/deep", "merge/auto"])
        self.assertEqual(labels(CONFIG, p, "light", "auto", refire=True), ({"depth/deep"}, {"depth/light"}))

    def test_would_merge_label(self):
        p = pr([], labels=["depth/none", "merge/auto"])
        self.assertEqual(labels(CONFIG, p, "none", "auto", would=True), (set(), {"would-merge"}))
        p = pr([], labels=["depth/none", "merge/auto", "would-merge"])
        self.assertEqual(labels(CONFIG, p, "none", "auto"), ({"would-merge"}, set()))


HEAD = "a" * 40
REVIEWER = "reviewer[bot]"
KEY = "k" * 32


def review(id, state="APPROVED", body="Risk: low | Confidence: 0.92\nLooks right.", commit=HEAD, login=REVIEWER):
    return {"id": id, "state": state, "body": body, "commit_id": commit, "user": {"login": login},
            "submitted_at": "2026-12-07T12:00:00Z"}


def would(merge, reviews, reviewer=REVIEWER, base="main", keys=None, draft=False):
    p = {"head": {"sha": HEAD}, "draft": draft, "base": {"ref": base, "repo": {"default_branch": "main"}}}
    keys = {HEAD: KEY} if keys is None else keys
    return would_merge(merge, p, reviews, reviewer, KEY, lambda sha, at: keys.get(sha))


class WouldMergeTest(unittest.TestCase):
    def test_would_merge_by_merge_class(self):
        self.assertTrue(would("auto", []))
        self.assertTrue(would("auto", [], reviewer=""))
        self.assertTrue(would("after-review", [review(1)]))
        self.assertFalse(would("after-review", []))
        self.assertFalse(would("after-review", [review(1)], reviewer=""))
        self.assertFalse(would("human", [review(1)]))
        self.assertFalse(would("auto", [], base="feature"))
        self.assertFalse(would("after-review", [review(1)], base="feature"))
        self.assertFalse(would("auto", [], draft=True))
        self.assertFalse(would("after-review", [review(1)], draft=True))

    def test_only_a_run_that_may_refire_records_a_key(self):
        self.assertTrue(record_key({"draft": False}, True))
        self.assertFalse(record_key({"draft": True}, True))
        self.assertFalse(record_key({"draft": False}, False))

    def test_ignores_thread_replies_and_other_reviewers(self):
        reviews = [review(1), review(2, state="COMMENTED", body=""),
                   review(3, state="CHANGES_REQUESTED", body="no", login="alice"),
                   {**review(4, state="CHANGES_REQUESTED", body="no"), "user": None}]
        self.assertTrue(would("after-review", reviews))

    def test_logins_ignore_case(self):
        blocking = review(1, state="CHANGES_REQUESTED", body="Risk: high | Confidence: 0.9\nx")
        self.assertFalse(would("auto", [blocking], reviewer=REVIEWER.upper()))
        self.assertTrue(would("after-review", [review(1)], reviewer=REVIEWER.upper()))

    def test_a_review_that_doesnt_approve_blocks(self):
        cases = {
            "approval of an older commit with another diff": [review(1, commit="b" * 40)],
            "a later comment review": [review(1), review(2, state="COMMENTED", body="Risk: low | Confidence: 0.9\nx")],
            "a dismissed approval": [review(1, state="DISMISSED")],
            "changes requested": [review(1, state="CHANGES_REQUESTED", body="Risk: high | Confidence: 0.9\nx")],
            "low confidence": [review(1, body="Risk: low | Confidence: 0.84\nx")],
            "the model's own risk is medium": [review(1, body="Risk: medium | Confidence: 0.99\nx")],
            "no score line": [review(1, body="Looks right.")],
            "the score line is not first": [review(1, body="Looks right.\nRisk: low | Confidence: 0.99")],
            "confidence above 1": [review(1, body="Risk: low | Confidence: 1.5\nx")],
        }
        for merge in ["after-review", "auto"]:
            for name, reviews in cases.items():
                with self.subTest(merge=merge, case=name):
                    self.assertFalse(would(merge, reviews, keys={HEAD: KEY, "b" * 40: "other"}))

    def test_a_rebase_keeps_the_approval(self):
        self.assertTrue(would("after-review", [review(1, commit="b" * 40)], keys={"b" * 40: KEY}))
        self.assertFalse(would("after-review", [review(1, commit="b" * 40)], keys={}))
        # A base-branch change alters the head's diff, so its recorded key no longer matches.
        self.assertFalse(would("after-review", [review(1)], keys={HEAD: "before the base changed"}))
        self.assertFalse(would("after-review", [review(1)], keys={}))


def status(key, creator="github-actions[bot]", context="pr-classify/diff", at="2026-12-07T11:00:00Z"):
    return {"context": context, "description": f"diff {key}", "created_at": at,
            "creator": {"login": creator} if creator else None}


class RecordedKeysTest(unittest.TestCase):
    def stub(self, statuses):
        api, pr_classify.api = pr_classify.api, lambda path: statuses
        self.addCleanup(setattr, pr_classify, "api", api)

    def test_reads_only_this_scripts_status(self):
        self.stub([status("forged", creator="alice"), status("other", creator=None),
                   status("ci", context="ci"), status("real")])
        self.assertEqual(previous_key("b" * 40), "real")

    def test_an_approval_covers_only_an_unchanged_key(self):
        reviewed = "2026-12-07T12:00:00Z"
        cases = {
            "one key": ([status("a")], "a"),
            "the same key twice": ([status("a", at="2026-12-07T11:30:00Z"), status("a")], "a"),
            "a key recorded after the review": ([status("b", at="2026-12-07T13:00:00Z"), status("a")], "a"),
            "a new key while the reviewer read the old diff": ([status("b", at="2026-12-07T11:59:00Z"), status("a")], None),
            "a new key in the review's second": ([status("b", at=reviewed), status("a")], None),
            "no key yet": ([status("a", at="2026-12-07T13:00:00Z")], None),
        }
        for name, (statuses, want) in cases.items():
            with self.subTest(name):
                self.stub(statuses)
                self.assertEqual(approved_key("b" * 40, reviewed), want)

if __name__ == "__main__":
    unittest.main()
