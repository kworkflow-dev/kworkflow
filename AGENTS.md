# kworkflow development guide

This file holds the repository rules for agents. It follows kagent's
[AGENTS.md](https://github.com/kagent-dev/kagent/blob/main/AGENTS.md). Read the code in
scope before you change it. [README.md](README.md) says what the project does, and
[docs/design.md](docs/design.md) and [docs/runtime.md](docs/runtime.md) say how it works.
[docs/cel-functions.md](docs/cel-functions.md) says how expressions are bounded and how to
add a CEL function.
Read [docs/decisions.md](docs/decisions.md) before you propose a new dependency, a new store
or another way to do what a decision there covers, and add a decision when you make one.

## Sources of truth

- The API types are in `api/v1alpha1`. Generated code is never the source of truth. Change
  the types, then regenerate `zz_generated.deepcopy.go` and `deploy/crds` with the commands
  under [Check before you commit](#check-before-you-commit).
- Three references come from their sources, and CI fails when a committed copy is stale.
  `charts/kworkflow/README.md` comes from the comments in `values.yaml`,
  `docs/api-reference.md` from `api/v1alpha1`, and the flag table in `docs/operations.md`
  from the flags in `cmd/kworkflow`. Edit the source, then regenerate.
- `skills/` holds the repository's skills. Claude Code finds each one through a relative
  symlink in `.claude/skills/`, one per skill.
- `skills/kworkflow` teaches agents to write Workflows, so it is part of the API.
  Update it in the same pull request as any change to what users write or how it behaves:
  a CRD field, a compiler rule or error, an expression variable or function, a default, a
  limit, or the shape of an event. `internal/compiler/skill_test.go` fails when an example
  stops compiling or `references/schema.md` misses a CRD field. No test checks the prose,
  so reread the skill's rules against your change.
- The README, `docs/` and `examples/` are part of the API in the same way. A pull request
  that changes what users write or how it behaves, such as a CRD field, an endpoint, an
  authoring tool or run behavior, brings each of these up to date in the same pull request:
  - `README.md`: the resource table when a resource gains something users write, and the
    docs table when you add a doc or a doc covers something new.
  - The doc under `docs/` that describes the behavior, such as `runtime.md` for how runs
    behave, `auth.md` for who may do what, and `agent-authored-workflows.md` for the
    authoring tools.
  - `skills/kworkflow`, as the rule above says.
  - `examples/`: a new feature users write gets an example, new or in an existing scenario,
    and the scenario's README and the table in `examples/README.md` say what it shows.
    `hack/validate-examples.sh`, which CI runs, checks every example against the CRDs.
    `TestExamplesCompile` in `internal/compiler/golden_test.go` compiles each Workflow and
    WorkflowTrigger, and `TestExamplesCompileToKnownDigests` pins each example Workflow's
    digest in `exampleDigests`, so a new or changed example Workflow updates that map.

  The "Docs required" check fails a code change that touches no doc, but it can't tell
  whether the right doc changed. No test checks the prose, so reread each of these against
  your change.
- The recorded Temporal histories in `internal/engine/testdata` and
  `internal/authoring/testdata` come from real runs. Don't edit them by hand. A change to the
  commands a workflow issues, such as a new activity, timer or child workflow, or the same ones
  in another order, needs no `workflow.GetVersion` before 1.0. Re-record the histories with
  `hack/record-histories.sh`, which also takes your computer's name out of them, and add a
  `BREAKING CHANGE:` footer that says open runs must finish or be cancelled before the upgrade.
- Conventions are in kagent's [STYLE.md](https://github.com/kagent-dev/kagent/blob/main/STYLE.md),
  adjusted by the next section.

## Style

kagent's STYLE.md applies, with this repository's paths in place of kagent's. These
sections apply as written:

- General Principles.
- Go: Package layout, Typed data over generic maps, Error handling, Interfaces, Methods vs
  functions, Constructors and dependency injection, Context propagation, Naming, Pointer vs
  value semantics, CRD API design, Controllers and reconcilers, Concurrency, and Testing.

These sections don't apply here:

- Configuration. There is no config proto and no `core/pkg/env` registry. The binary reads
  flags and environment variables in `cmd/kworkflow`.
- Translators. This repository has none. The nearest code is `internal/compiler`, which
  turns a `Workflow` into the IR in `internal/ir`.
- Database. Temporal holds the run state. There is no PostgreSQL store.
- The Testing rule on testcontainers. Tests that need Temporal use a dev server at
  `TEMPORAL_ADDRESS`, and tests that need an API server use envtest.
- Logging, in one point. Loggers are passed as arguments, not carried in the context.

[CONTRIBUTING.md](CONTRIBUTING.md#style) lists the older code that breaks other rules. New
code follows the rules.

### Comments

A comment is a claim that nothing checks. Several bugs here sat under comments that promised
the opposite, and reviewers trusted the comment. For example, the approval gate's comment said
a stale decision never sets a newer spec live, and it could. So:

- Don't trust a comment. Check the behavior in the code or in a test.
- Don't write a comment that repeats what the code says. Prefer none.
- A comment that promises behavior, such as "never", "always" or "can't", names in its text
  the test that proves it. Without one, delete it. A reviewer checks that the named test
  exists and tests that promise.
- Field comments in `api/v1alpha1` stay, because controller-gen turns them into the CRD
  descriptions that `kubectl explain` shows.
- Directives stay: `//go:build`, `+kubebuilder` markers and `//nolint`.
- Keep a comment a linter requires.

When you change code, apply these rules to the comments you touch. Don't remove comments in
code you aren't changing.

## Change workflow

1. Trace the existing behavior and every caller before you edit.
2. Change the narrowest source of truth that fixes the behavior for every caller. When the
   change doesn't fit the current design, refactor the design to fit it. Don't add a special
   case, a second path or a wrapper beside the old one. Before 1.0 the refactor may break an
   API, a CRD field or open runs. Prefer that to a compatibility path, and say what breaks in
   a `BREAKING CHANGE:` footer.
3. Look for the simpler version: code to delete, a helper to reuse, a branch or an option that
   nothing needs. Leave each function and test file you change simpler than you found it. When
   you find a confusing name, a dead branch or a wrong comment there, fix it in the same pull
   request, in a commit of its own. A cleanup of other code goes in its own pull request.
4. Add unit tests for new logic, and an end-to-end test in `test/e2e` for new CRD fields,
   endpoints, and run lifecycle behavior.
5. Regenerate what the change affects, and update the README, docs, `kworkflow` skill and
   examples, as [Sources of truth](#sources-of-truth) says.
6. Run the checks below.

Keep each pull request to one change. A large refactor goes in a pull request of its own,
before the change that needs it. In a dirty tree, leave unrelated changes as they are.
Don't hand-edit generated files.

## Check before you commit

These are the commands CI runs, from the repository root. [`hack/check.sh`](#run-the-checks-with-hackchecksh)
runs most of them with one command.

Format, vet, and modernizers:

```shell
gofmt -l .
go vet ./... && go vet -tags e2e ./test/e2e && go vet -tags load ./test/load
go fix -diff ./... && go fix -diff -tags e2e ./test/e2e && go fix -diff -tags load ./test/load
```

`gofmt -l .` must print nothing. Lint with kagent's rules and kube-api-linter. The first
command builds `bin/golangci-lint-custom`:

```shell
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 custom
./bin/golangci-lint-custom run --build-tags e2e,load ./...
```

Check for unreachable code. The command must print nothing. It exits 0 even when it finds
some, so read its output:

```shell
go run golang.org/x/tools/cmd/deadcode@v0.54.0 -test -tags e2e,load ./...
```

Regenerate the deepcopy code and the CRDs. If `git diff` then shows a change, commit it:

```shell
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0 object paths=./api/...
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0 crd paths=./api/... output:crd:artifacts:config=deploy/crds
```

Regenerate the chart's values reference, the CRD reference and the flag table, and commit
any change. helm-docs reads only a comment whose first line starts with `# --`. Under a parent
key with such a comment, it leaves out each key without one, so give every key a user sets
its own comment. Run:

```shell
go run github.com/norwoodj/helm-docs/cmd/helm-docs@v1.16.1 --chart-search-root charts --sort-values-order file
go run github.com/elastic/crd-ref-docs@v0.3.0 --source-path api/v1alpha1 --config hack/crd-ref-docs.yaml --renderer markdown --output-path docs/api-reference.md
go test ./cmd/kworkflow -run 'TestFlag|TestEnvironmentVariablesDocumented' -update
```

Test. Some tests need the envtest API server, a Temporal dev server, and `helm` on `PATH`.
Without them, those tests skip. To run them all, start the Temporal CLI's dev server
(`temporal server start-dev --namespace kworkflow`) and run:

```shell
export KUBEBUILDER_ASSETS="$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.3 use 1.37.0 -p path)"
TEMPORAL_ADDRESS=localhost:7233 go test ./... -race -count=1 -timeout 20m -coverpkg=./... -coverprofile=coverage.out
go test ./internal/expr -count=1 -coverpkg=./... -coverprofile=expr.out && tail -n +2 expr.out >> coverage.out
TEMPORAL_ADDRESS=localhost:7233 go test ./internal/engine -run TestEventDispatchStartsEveryRunOnTheDevServer -count=1 -timeout 10m
hack/coverage.sh coverage.out
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
python3 -B -m unittest discover -s hack
```

`internal/expr` skips its size and cost-limit tests under `-race`, so the `./internal/expr`
command runs them without it and adds its coverage to `coverage.out`. The engine's dispatch test
skips under `-race`, so the `./internal/engine` command runs it without. `-short` skips the
slowest engine tests on the dev server. CI passes it on a pull request that doesn't change `internal/engine/`, `go.mod` or `go.sum`
and doesn't run all the end-to-end tests, as [CONTRIBUTING.md](CONTRIBUTING.md#how-much-of-the-end-to-end-suite-runs)
describes.

`hack/coverage.sh` prints coverage per package and fails when the total drops below the
floor CI sets in `COVERAGE_FLOOR`. Add tests rather than lowering the floor. CI runs
`internal/engine` in a job of its own, `test-engine`. Each of `test`, `test-engine` and `e2e-temporal` runs
as a matrix of shards, and the `coverage` job merges the profile of every shard. The `go test ./...` command above, without `-short`, gives the same coverage in one run.

A test that runs a worker on the product's task queue, or on another queue with a fixed
name, uses its package's own Temporal namespace, such as `kworkflow-test-cmd`.
`testutil.Temporal` registers a namespace the dev server lacks, so you don't need to create
it.

**Load flakes.** A test that fails under load and passes when rerun is a bug. Don't rerun
it until it passes and move on. Record the failure in
[#39](https://github.com/kworkflow-dev/kworkflow/issues/39) with the CI run or command and
the failing line. Classify it: a missing retry on a transient error, shared work or shared
fate between callers, a test timing assumption, test isolation, or an upstream bug.
Reproduce it with `stress` or `-count` at low `GOMAXPROCS` when that's cheap, and say when
you couldn't. Fix the cause: wait on a signal, not a sleep, take timeouts from
`testutil.Scale`, and give the test its own task queue or namespace. Never widen a bound
that is a product promise. Shrink the test's work instead, or fix the product.

Check that `go.mod` is tidy, run the chart's unit tests, and render every Mermaid diagram.
The Helm tests need the helm-unittest plugin (see [CONTRIBUTING.md](CONTRIBUTING.md) for
macOS), and the diagram check needs Chrome:

```shell
go mod tidy && git diff --exit-code go.mod go.sum
helm unittest charts/kworkflow
hack/check-mermaid.sh
```

Check the links and anchors in every Markdown file with lychee v0.24.2. It reads
`lychee.toml`:

```shell
lychee --offline '**/*.md'
```

A pull request that changes user-facing code, as `code` in `.github/docs-paths.yml` lists
it, must change a file under `docs` in the same list, or the "Docs required" check fails.
Add the `no-docs-needed` label only when no doc or skill describes what changed, and say
why in the pull request body. [CONTRIBUTING.md](CONTRIBUTING.md#docs-checks) describes
both checks.

The end-to-end tests in `test/e2e` need more setup. See [test/e2e/README.md](test/e2e/README.md).

### Run the checks with hack/check.sh

`hack/check.sh` checks the commits you would push: every commit since the merge base with
`origin/main`. It refuses to run while the working tree has uncommitted or untracked
changes, and fails when it can't find the merge base. Every run does these:

- gofmt, then go vet and `go fix -diff` with the default, `e2e` and `load` tags.
- The custom golangci-lint on every package with the `e2e` and `load` tags. It rebuilds
  `bin/golangci-lint-custom` when the binary is missing or older than `.custom-gcl.yml`.
- deadcode.
- `go mod tidy`, controller-gen, helm-docs, crd-ref-docs and the flag table. The step after
  them fails if any of them changed a file.
- `go test -race` on these packages. A change to `go.mod` or `go.sum` tests every package.
  - The packages the change touches, and every package that imports one of them.
  - The packages whose Go files name a changed file in a `"../"` path, such as a test that
    renders the chart. Write such a path in one string, or as `filepath.Join("..", "a")` on
    one line, or the script doesn't find it. A variable ends the path that the script
    sees, so put as much of it as you can before the variable.
  - `test/docnames`, `internal/compiler`, `internal/metrics` and `internal/expr`, whose tests
    read files across the repository.

  Like CI, it passes `-short` unless the change touches `internal/engine/`, `go.mod`, `go.sum`,
  a Go file under `test/`, `.github/workflows/ci.yaml` or `.github/actions/`.
- `go test -race -parallel 16` on `internal/engine`, only when the change touches
  `internal/engine/`, `go.mod` or `go.sum`. These tests take 11 to 17 minutes. When
  another change affects the engine, the script skips them and says so. CI runs them on every
  pull request and in the merge queue.
- `internal/expr` again without `-race`.
- `helm unittest`, the hack script tests, and lychee on every Markdown file.

It runs actionlint on the workflows the change adds or edits. It starts a Temporal dev
server unless `TEMPORAL_ADDRESS` is set, and stops it on exit. When lychee, actionlint or
temporal is missing it fails, unless you pass `--allow-missing`, which skips those checks
and lists them. For its tests it sets `KUBECONFIG=/nonexistent`, unsets
`USE_EXISTING_CLUSTER`, `KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT`, and puts
`kubectl` and `kagent` commands that fail first on `PATH`.

It leaves these to CI: the `test/e2e` and `test/load` tests, the coverage floor,
govulncheck, the Mermaid diagrams, `hack/validate-examples.sh`, and the chart job's lint,
alert rules, dashboards and manifest validation. `hack/check.sh --plan` prints the steps and runs nothing.

## Agent expectations

These rules bind agents. A person who opens a pull request may apply them by hand and tick
the checklist.

- Run `/pstack:deslop` on every non-prose file you change: Go, scripts, Helm templates,
  workflows and example YAML. Generated files are exempt. Name them in the checklist.
- Run `/pstack:unslop` on all prose before you commit or publish it. That includes docs, the
  skill, READMEs, Go doc comments, which become CRD descriptions, other comments, pull
  request titles and bodies, commit messages, and issue bodies and comments.
- Invoke each skill. Reading its rules and editing by hand doesn't count as a run. If a
  skill isn't installed in your session, stop and ask the user before you continue.
- Run both again on anything you change after the first push.
- Get an adversarial review of every change from at least two different models before you ask
  to merge. Only a change that touches nothing but prose needs none. `/pstack:interrogate`
  starts such reviewers. Reviewers you start yourself count too. They start fresh, don't see
  each other's findings, and try to break the change. The agent that wrote the change doesn't
  count as a reviewer. A finding counts when a run proves it. Ask the reviewers also what the
  change could delete or simplify, and keep those suggestions apart from the bugs.
- Fix each proven bug with a test that fails without the fix. After a fix that changes more than
  the review proposed, have one model review the new part. In the pull request, name the models,
  what they found and what you did about it.
- Run `hack/check.sh` before every push, and don't push while it fails.
- Copy the checklist from `.github/pull_request_template.md` into the pull request body.
  `gh pr create --body` skips the template. Fill in what each skill changed, and keep the
  checklist true for the head commit you ask to merge. CI fails a pull request whose body
  has no ticked checklist.
- Never add a `Signed-off-by` trailer. A sign-off certifies the DCO in a person's name. See
  [CONTRIBUTING.md](CONTRIBUTING.md#sign-off).
- Use Conventional Commit titles, as [CONTRIBUTING.md](CONTRIBUTING.md#commit-titles)
  describes.
