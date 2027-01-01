import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO_WIDE = ["gofmt", "go vet -tags e2e", "go vet -tags load", "go fix -diff -tags e2e", "golangci-lint", "deadcode",
             "controller-gen crd", "crd-ref-docs", "helm-docs", "flag table", "generated files are committed",
             "go test ./internal/expr without -race", "helm unittest", "hack script tests", "lychee"]


def go_test_packages(steps):
    lines = [s for s in steps if s.startswith("go test ") and not s.endswith("without -race")]
    return [arg for line in lines for arg in line.split() if arg.startswith("./")]


def engine_steps(steps):
    return [s for s in steps if s.startswith("go test ") and "./internal/engine" in s.split()]


class PlanTest(unittest.TestCase):
    """hack/check.sh --plan FILE... in this repository: the steps a change to FILE... runs."""

    def plan(self, *files):
        out = subprocess.run(["hack/check.sh", "--plan", *files], cwd=ROOT, capture_output=True, text=True,
                             check=True).stdout
        return out.splitlines()

    def test_every_change_runs_the_repository_wide_checks(self):
        for files in (["README.md"], ["hack/check.sh"], ["internal/ids/ids.go"]):
            steps = self.plan(*files)
            for step in REPO_WIDE:
                self.assertIn(step, steps, files)

    def test_a_package_change_tests_its_importers(self):
        pkgs = go_test_packages(self.plan("internal/ids/ids.go"))
        for pkg in ("./internal/ids", "./internal/gateway", "./cmd/kworkflow"):
            self.assertIn(pkg, pkgs)
        self.assertNotIn("./...", pkgs)

    def test_short_unless_the_change_touches_the_engine(self):
        self.assertIn("go test -race -short ", "\n".join(self.plan("internal/ids/ids.go")))
        self.assertNotIn("-short", "\n".join(self.plan("internal/engine/x.go")))

    def test_testdata_belongs_to_its_package(self):
        self.assertIn("./internal/gateway", go_test_packages(self.plan("internal/gateway/testdata/github-webhooks.json")))

    def test_repository_scanning_tests_always_run(self):
        pkgs = go_test_packages(self.plan(".github/workflows/ci.yaml"))
        self.assertEqual(pkgs, ["./internal/compiler", "./internal/expr", "./internal/metrics", "./test/docnames"])

    def test_a_module_change_tests_everything(self):
        for f in ("go.mod", "go.sum"):
            pkgs = go_test_packages(self.plan(f))
            self.assertIn("./internal/engine", pkgs, f)
            self.assertIn("./internal/ids", pkgs, f)

    def test_a_file_tests_the_packages_that_read_it(self):
        for f, readers in {
            "charts/kworkflow/templates/people.yaml": ["cmd/kworkflow", "internal/people", "internal/scim"],
            "deploy/crds/kworkflow.dev_people.yaml": ["api/v1alpha1", "internal/controller", "internal/people"],
            "examples/ops-triage/workflow.yaml": ["cmd/kworkflow", "internal/gateway"],
            "skills/kworkflow/SKILL.md": ["internal/authoring"],
            "test/crds/x.yaml": ["cmd/kworkflow", "internal/inbox"],
            "docs/slack-app-manifest.yaml": ["internal/slackbridge"],
            "internal/compiler/testdata/review-loop.yaml": ["api/v1alpha1"],
        }.items():
            pkgs = go_test_packages(self.plan(f))
            for pkg in readers:
                self.assertIn("./" + pkg, pkgs, f)
            self.assertNotIn("./internal/ids", pkgs, f)

    def test_the_engine_tests_run_in_a_step_of_their_own(self):
        for files in (("internal/engine/x.go",), ("internal/engine/testdata/x.json",), ("go.mod",)):
            steps = self.plan(*files)
            [engine] = engine_steps(steps)
            self.assertIn("-race", engine.split())
            self.assertTrue(engine.endswith("-parallel 16 -count=1 -timeout 20m ./internal/engine"), engine)
            first = [s for s in steps if s.startswith("go test ") and s is not engine][0]
            self.assertNotIn("./internal/engine", first.split())
            self.assertIn("./internal/compiler", first.split())

    def test_only_a_change_to_the_engine_runs_its_tests(self):
        for f in ("cmd/kw/main.go", "internal/ids/ids.go", "charts/kworkflow/templates/quickstart.yaml",
                  ".github/workflows/ci.yaml"):
            steps = self.plan(f)
            self.assertNotIn("./internal/engine", " ".join(steps), f)
            self.assertNotIn("dispatches without -race", steps, f)

    def test_the_plan_says_that_it_skips_the_engine(self):
        said = "SKIPPED: the tests of internal/engine, because the change is outside it. CI runs them"
        self.assertIn(said, self.plan("internal/ids/ids.go"))
        for f in ("internal/engine/x.go", "cmd/kw/main.go"):
            self.assertNotIn(said, self.plan(f), f)

    def test_every_package_is_tested_once(self):
        listed = subprocess.run(["go", "list", "./..."], cwd=ROOT, capture_output=True, text=True, check=True).stdout
        module = subprocess.run(["go", "list", "-m"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()
        want = sorted("./" + p.removeprefix(module + "/") for p in listed.split())
        self.assertEqual(sorted(go_test_packages(self.plan("go.mod"))), want)

    def test_end_to_end_tests_are_left_to_ci(self):
        pkgs = go_test_packages(self.plan("test/e2e/helpers_test.go", "test/load/main.go",
                                           "charts/kworkflow/templates/credentials-policy.yaml"))
        self.assertFalse([p for p in pkgs if p.startswith(("./test/e2e", "./test/load"))], pkgs)

    def test_actionlint_runs_on_changed_workflows_that_exist(self):
        steps = self.plan(".github/workflows/ci.yaml", ".github/workflows/deleted.yaml")
        self.assertIn("actionlint .github/workflows/ci.yaml", steps)
        self.assertNotIn("actionlint", " ".join(self.plan("README.md")))


class GoListFailureTest(unittest.TestCase):
    """A go list that fails must stop the script, not shorten the package list."""

    def plan_with_stub(self, failing, *files):
        stub = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, stub)
        m = "github.com/kworkflow-dev/kworkflow"
        script = f"""#!/bin/sh
case "$*" in
"list -m") echo {m} ;;
"list -e -f"*) echo {m}/internal/ids; echo {m}/internal/engine ;;
"list -e -test"*) [ "$FAIL" = deps ] && {{ echo "{m}/internal/ids"; exit 1; }}; echo "{m}/internal/ids {m}/internal/ids" ;;
"list ./...") echo {m}/internal/ids; echo {m}/internal/engine; [ "$FAIL" = all ] && exit 1; exit 0 ;;
esac
"""
        (stub / "go").write_text(script)
        (stub / "go").chmod(0o755)
        env = {**os.environ, "PATH": f"{stub}:{os.environ['PATH']}", "FAIL": failing}
        return subprocess.run(["/bin/bash", "hack/check.sh", "--plan", *files], cwd=ROOT, capture_output=True,
                              text=True, env=env)

    def test_the_stub_passes_when_go_list_works(self):
        self.assertEqual(self.plan_with_stub("", "go.mod").returncode, 0)
        self.assertEqual(self.plan_with_stub("", "internal/ids/ids.go").returncode, 0)

    def test_a_failing_go_list_for_every_package_fails_the_script(self):
        self.assertNotEqual(self.plan_with_stub("all", "go.mod").returncode, 0)

    def test_a_failing_go_list_for_dependencies_fails_the_script(self):
        self.assertNotEqual(self.plan_with_stub("deps", "internal/ids/ids.go").returncode, 0)


class ChangeDetectionTest(unittest.TestCase):
    """hack/check.sh --plan in a scratch repository, where git supplies the changed files."""

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        self.write("go.mod", "module example.com/x\n\ngo 1.22\n")
        self.write("lib/lib.go", "package lib\n\nfunc F() {}\n")
        self.write("lib/extra.go", "package lib\n\nfunc G() {}\n")
        self.write("user/user.go", 'package user\n\nimport "example.com/x/lib"\n\nfunc H() { lib.F() }\n')
        self.write("other/other.go", "package other\n")
        (self.dir / "hack").mkdir()
        shutil.copy(ROOT / "hack/check.sh", self.dir / "hack/check.sh")
        self.git("init", "-q")
        self.commit("base")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")

    def write(self, path, text):
        (self.dir / path).parent.mkdir(parents=True, exist_ok=True)
        (self.dir / path).write_text(text)

    def git(self, *args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false",
                        *args], cwd=self.dir, check=True, capture_output=True)

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)

    def run_plan(self):
        return subprocess.run(["hack/check.sh", "--plan"], cwd=self.dir, capture_output=True, text=True)

    def plan(self):
        out = self.run_plan()
        self.assertEqual(out.returncode, 0, out.stderr)
        return out.stdout.splitlines()

    def test_a_rename_tests_the_package_it_left(self):
        self.git("mv", "lib/extra.go", "other/extra.go")
        self.commit("move")
        pkgs = go_test_packages(self.plan())
        for pkg in ("./lib", "./other", "./user"):
            self.assertIn(pkg, pkgs)

    def test_a_path_in_a_go_file_selects_its_package(self):
        self.write("joined/j_test.go", 'package joined\n\nvar f = filepath.Join("..", "docs", "a.md")\n')
        self.write("globbed/g_test.go", 'package globbed\n\nvar f = "../docs/*.md"\n')
        self.write("listed/l_test.go", 'package listed\n\nvar f = []string{"-f", "../docs/a.md", "../docs/b.md", "-v"}\n')
        self.write("naïve/n_test.go", 'package n\n\nvar f = "../docs/a.md"\n')
        self.write("elsewhere/e_test.go", 'package elsewhere\n\nvar f, root = "../charts/a.md", "../"\n')
        self.commit("readers")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.write("docs/a.md", "a\n")
        self.commit("docs")
        pkgs = go_test_packages(self.plan())
        for pkg in ("./joined", "./globbed", "./listed", "./naïve"):
            self.assertIn(pkg, pkgs)
        self.assertNotIn("./elsewhere", pkgs)

    def test_a_failing_git_grep_fails_the_script(self):
        self.write("lib/lib.go", "package lib\n")
        self.commit("change")
        stub = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, stub)
        (stub / "git").write_text(f'#!/bin/sh\ncase "$*" in *grep*) exit 2 ;; esac\nexec {shutil.which("git")} "$@"\n')
        (stub / "git").chmod(0o755)
        out = subprocess.run(["hack/check.sh", "--plan"], cwd=self.dir, capture_output=True, text=True,
                             env={**os.environ, "PATH": f"{stub}:{os.environ['PATH']}"})
        self.assertNotEqual(out.returncode, 0)

    def test_paths_with_spaces_and_non_ascii_letters(self):
        self.write(".github/workflows/naïve flow.yaml", "on: push\n")
        self.commit("workflow")
        self.assertIn("actionlint .github/workflows/naïve flow.yaml", self.plan())

    def test_a_dirty_tree_is_refused(self):
        self.write("lib/lib.go", "package lib\n")
        out = self.run_plan()
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("Commit these changes first", out.stderr)

    def test_a_missing_merge_base_is_refused(self):
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        out = self.run_plan()
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("git fetch origin main", out.stderr)


if __name__ == "__main__":
    unittest.main()
