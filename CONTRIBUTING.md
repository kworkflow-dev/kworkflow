# Contributing

## Style

New code follows kagent's [style guide](https://github.com/kagent-dev/kagent/blob/main/STYLE.md).
Where it names kagent's paths, read them as this repository's. Our API types are in
`api/v1alpha1`, and the rest of the code is in `internal/` and `cmd/`.

Older code breaks some of its rules, and the linter doesn't catch these:

- Optional API fields are values, not pointers.
- Loggers are passed as arguments, not carried in the context.
- Error messages don't use the `failed to <verb> <noun>: %w` form.

## CEL functions

A workflow expression may call only the functions on the allowlist in
`internal/expr/allowlist.go`, each charged for its work so that the cost limit bounds it.
[docs/cel-functions.md](docs/cel-functions.md) explains the mechanism and the steps to add
a function: measure, charge, test, list, document, review.

## Commit titles

Commit titles use [Conventional Commits](https://www.conventionalcommits.org/), such as
`fix(gateway): ...` or `docs: ...`. Pull requests merge with a merge commit, so
release-please reads each commit's title to write the changelog and choose the next
version. Pull request titles use the same form.

## Chart and diagram checks

The chart's unit tests in `charts/kagent-workflows/tests` use
[helm-unittest](https://github.com/helm-unittest/helm-unittest). Install the version CI
uses, then run them:

```shell
helm plugin install https://github.com/helm-unittest/helm-unittest.git --version v1.2.1 --verify=false
helm unittest charts/kagent-workflows
```

On macOS, the plugin's install hook fails at its checksum step, because it passes
`--status` to the BSD `sha256sum`. Download `helm-unittest-macos-arm64-1.2.1.tgz` from the
release and extract `untt-macos-arm64` into `$(helm env HELM_PLUGINS)/helm-unittest.git`.

`hack/check-mermaid.sh` renders every Mermaid block in the Markdown files. It fails if any
block doesn't parse. It needs Node.js. To use an installed Chrome instead of the
one Puppeteer downloads, set `CHROME` to its path.

## Docs checks

A pull request that changes user-facing code must also change the docs. The "Docs
required" check fails a pull request that changes a file under `code` in
[.github/docs-paths.yml](.github/docs-paths.yml) and no file under `docs`. Code is
`api/`, `cmd/`, `internal/` and the chart, minus tests. It covers every package, because
metric names, condition reasons, error types and environment variables are string literals
spread across many files. Docs are `docs/`, `skills/`, `examples/`, every README, and
`AGENTS.md`. When a change needs no docs, such as a refactor, add the `no-docs-needed`
label. Adding or removing the label runs the check again.

The "Links" check runs [lychee](https://github.com/lycheeverse/lychee) on every Markdown
file. It fails on a link to a missing file or heading inside the repository. It doesn't
read links inside code blocks, so Mermaid diagrams don't affect it. A weekly run checks
external links, so a site that is down never fails a pull request. Run the pull request
check locally from the repository root with lychee v0.24.2, which reads
[lychee.toml](lychee.toml):

```shell
lychee --offline '**/*.md'
```

`hack/check.sh` runs it along with most of CI's other checks.
[AGENTS.md](AGENTS.md#run-the-checks-with-hackchecksh) lists them.

Both checks are advisory. This repository is private, and its GitHub plan has no branch
protection, so a red check doesn't block the merge button. Whoever merges, a person or an
agent, must not merge a pull request while either check is red.

## Generated references

Three references come from their sources, and CI fails when a committed copy is stale:

- `charts/kagent-workflows/README.md`, from the comments in `values.yaml`, by
  [helm-docs](https://github.com/norwoodj/helm-docs). helm-docs reads only a comment whose
  first line starts with `# --`. A key without one gets an empty description only when no
  parent key has one. Under a commented parent, helm-docs leaves the key out, and its default
  shows only in the parent's JSON. Give each key a user sets its own `# --` comment.
- `docs/api-reference.md`, from `api/v1alpha1`, by
  [crd-ref-docs](https://github.com/elastic/crd-ref-docs) with `hack/crd-ref-docs.yaml`.
- The flag table in `docs/operations.md`, from the flags in `cmd/kagent-workflows`, by
  `TestFlagTable`. Each flag's environment variable is in `flagEnv` in `main.go`.

Regenerate all three from the repository root:

```shell
go run github.com/norwoodj/helm-docs/cmd/helm-docs@v1.15.1 --chart-search-root charts --sort-values-order file
go run github.com/elastic/crd-ref-docs@v0.3.0 --source-path api/v1alpha1 --config hack/crd-ref-docs.yaml --renderer markdown --output-path docs/api-reference.md
go test ./cmd/kagent-workflows -run 'TestFlag|TestEnvironmentVariablesDocumented' -update
```

`skills/kagent-workflows/references/schema.md` is not generated. It tells agents what each
field does at run time, which the Go doc comments don't, and `internal/compiler/skill_test.go`
fails when it misses a CRD field.

## Skill images

kagent agents load a skill from an OCI image pinned by digest. The
[Skill images](.github/workflows/skills.yaml) workflow publishes each directory under
`skills/` that has a `SKILL.md` as `ghcr.io/jayaras/skills/<skill>`, tagged
`sha-<commit>`. The `skills/` prefix keeps the skill's package apart from the
`ghcr.io/jayaras/kagent-workflows` server image.

The workflow runs on pushes to `main` that change `skills/`, and on manual dispatch. A
dispatch can name a ref to publish, but the workflow publishes only commits on `main`. Tags don't
start the workflow. Release-please's commits don't change `skills/`, so no image is tagged
with a release commit. The skills' digests stay the same across a release, so pin the
digest from the latest run on `main`. A pull request that changes a skill builds the images
and shows their digests, but pushes nothing.

The check for `main` catches mistakes, such as a dispatch that names a fork's pull
request. It doesn't stop someone with write access. A push to another branch, a pull request
from a branch of this repository, or a dispatch on another branch runs that branch's copy
of the workflow, and anyone with write access can edit it to push images. The repository
trusts everyone with write access. Its plan has no branch protection to stop them.

Each run's summary lists every image and its digest. [Use the published skill in an
agent](docs/operations.md#give-an-agent-a-skill) shows how an agent pins one.

`hack/build_skill_images.py` builds each image as one uncompressed layer that holds the
skill's files at the image root. It reads the files from git's index, so an untracked file
never reaches an image. It fails on a symlink anywhere under `skills/`, because a link
could publish a file from outside the skill. The script fixes file modes, owners and
timestamps, so the digest depends only on the skill's paths and contents and on the
repository in its source label. With Python 3.9 or newer, the same content always gives
the same digest. The script refuses to run on
older Python, whose `tarfile` writes different headers, and CI pins Python 3.13.
`hack/test_build_skill_images.py` checks this, and CI runs it on every pull request. To get
the digests that CI will publish, stage your changes and run the builder from the
repository root. Each image's source label names the repository, so set the one CI runs
in:

```shell
GITHUB_REPOSITORY=jayaras/kagent-workflows python3 hack/build_skill_images.py /tmp/skill-images
```

### Make a new package public

The repository is private, so a package that the workflow creates is private too. The
cluster pulls skill images without credentials. After the first publish of a new skill, an
owner opens `skills/<skill>` under **Packages** on the repository's page, goes to
**Package settings**, and changes the visibility to **Public**. Do this once per package.
The API can't change a package's visibility. Until then, the cluster can't pull the image.

## Lint

The linter is golangci-lint with kagent's rules, built together with
[kube-api-linter](https://github.com/kubernetes-sigs/kube-api-linter), which checks the API
types against the Kubernetes API conventions. `.custom-gcl.yml` pins both versions.
Build it once into `bin/`, then run it the way CI does:

```shell
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 custom
./bin/golangci-lint-custom run --build-tags e2e,load ./...
```

Add `--fix` to apply the fixes that the linters can make, such as the import order.

## Project CI

The workflows in [.github/workflows](.github/workflows) run on GitHub-hosted runners and
need no repository variables. A fork has to turn on GitHub Actions, which GitHub turns
off in a new fork, and then the scheduled workflows, `ci.yaml`, `image-scan.yaml` and
`links.yaml`.
Release-please also needs **Allow GitHub Actions to create and approve pull requests**
under **Settings > Actions > General**. Five repository variables, under **Settings >
Secrets and variables > Actions > Variables**, switch parts of CI to a project's own
infrastructure:

| Variable | Unset | Set | This repository |
| --- | --- | --- | --- |
| `RUNNER` | Every job that `RUNNER_LIGHT` doesn't move runs on `ubuntu-latest`, and `setup-go` caches Go builds in GitHub's cache. | Every job that `RUNNER_LIGHT` doesn't move runs on the runner with this label, and `setup-go` caches nothing. Point the runner's `GOCACHE` and `GOMODCACHE` at storage that outlives a job, or every job builds from scratch. | `k3s`, a self-hosted runner pod with no Docker daemon, whose `GOCACHE` and `GOMODCACHE` are on its node's local disk |
| `RUNNER_LIGHT` | The jobs listed under Set use `RUNNER`. | `scope`, `chart`, `helm-unit-tests`, `docs` and `scorer-image` in `ci.yaml` run on the runner with this label, as does every job in `docs-required.yaml`, `links.yaml`, `pr-checklist.yaml`, `pr-report.yaml`, `reviewer-review.yaml`, `risk-labels.yaml` and `skills.yaml`. | `k3s-light`, a small runner pod |
| `BUILDKIT_HOST` | Images build with `docker/setup-buildx-action`. | Images build on the BuildKit at this address. | The runner cluster's BuildKit |
| `CLUSTER` | `chart-install` runs the chart and the end-to-end tests in a kind cluster, as it does for any value other than `vcluster`. | With `vcluster`, it runs them in a vcluster in the host cluster's `kw-ci` namespace. Jobs take turns through a Lease there. | `vcluster` |
| `REVIEWER_LOGIN` | Only a pull request whose merge class is `auto` gets `would-merge`. | `risk-labels.yaml` also sets `would-merge` on an `after-review` pull request when this account approves its diff with low risk. | `jayaras-kagent-reviewer[bot]` |

A runner with no Docker daemon needs `BUILDKIT_HOST` and `CLUSTER=vcluster` as well,
because kind and `docker/setup-buildx-action` both need Docker.

### How much of the end-to-end suite runs

`ci.yaml` runs the Go checks in three jobs at the same time. `static` runs the format, tidy,
vet, govulncheck, modernizer, lint, deadcode and generated-file checks, and the hack script
tests. `test` runs the unit tests and checks coverage. `e2e-temporal` runs the end-to-end tests that need only
Temporal. `test` and `e2e-temporal` each start their own Temporal dev server.

The `scope` job in `ci.yaml` reads the files a pull request changes and picks what runs:

| Pull request changes | End-to-end tests in `e2e-temporal` | `chart-install` |
| --- | --- | --- |
| Only `docs/`, `skills/`, `hack/`, `.github/`, or `*.md` outside `charts/` | None | Skipped |
| Anything else | The smoke set and the proxy test | Only if it changes `api/`, `cmd/`, `internal/`, `charts/`, `deploy/`, `test/crds/`, `examples/agent-authoring/`, `go.mod`, `go.sum`, the `Dockerfile` or `.dockerignore` |
| `.github/workflows/ci.yaml`, `.github/actions/` or a Go file under `test/` | All | Runs |

A push to `main`, the release-please pull request, a manual run and the nightly run at 06:00
UTC run everything. So does a pull request whose changed files `scope` can't list. When
any job in the nightly run fails, it opens an issue titled `Nightly e2e failed <date>`, or comments on
the one still open. The next nightly run that passes closes it. To run everything on a
branch, start CI by hand: `gh workflow run ci.yaml --ref <branch>`. CI on the release-please
pull request waits, as `action_required`, until a maintainer approves the run.

On a pull request, `test` runs `go test -short`, which skips the engine tests that take
tens of seconds each on the dev server. `test` runs those engine tests when the pull request
changes `internal/engine/`, `go.mod` or `go.sum`, or runs all the end-to-end tests. `internal/expr` skips its size and
cost-limit tests under `-race`, so `test` runs that package a second time without it. The
nightly run also runs the lane tests against a second dev server that suggests
continue-as-new after 24 history events.

### Pull request labels and merging

`risk-labels.yaml` runs [hack/pr_classify.py](hack/pr_classify.py), which labels each pull
request from the rules in [.github/pr-classes.toml](.github/pr-classes.toml): a `depth/*`
label for how much review it needs, a `merge/*` label for who may merge it, and
`would-merge` when it could merge without a person. It runs when a pull request changes and
after each review from the reviewer bot, which `reviewer-review.yaml` relays. Both
workflows run on `RUNNER_LIGHT`, or on `RUNNER` when it is unset.

A newer run cancels an older run in the same concurrency group, queued or running. These
runs share a group:

| Workflow | Runs that share a group |
| --- | --- |
| `risk-labels.yaml` | Runs for an open, push, reopen or ready-for-review on the same pull request. So a push drops the runs for the commits it replaced. |
| `risk-labels.yaml` | Runs for a move to draft, a base-branch change, or a label change on the same pull request. |
| `risk-labels.yaml` | Runs after a relay run that succeeded, for the same head repository and branch. |
| `reviewer-review.yaml` | Runs for the reviewer bot's reviews on the same pull request. |
| `reviewer-review.yaml` | Runs for other people's reviews on the same pull request. |

A `risk-labels.yaml` run after a relay run that didn't succeed has a group of its own. A
person's review skips the relay's job, so its run doesn't succeed, and the classifier run
it starts can't cancel the run for the bot's review.

Nothing merges on `would-merge` yet.
It is a shadow label, compared with what people merge before anything acts on it. Each
Monday `pr-report.yaml` runs [hack/pr_report.py](hack/pr_report.py), which writes that
comparison for the past week to the issue titled "PR classification report": the classes
of each closed pull request, whether `would-merge` agreed with how it ended, and how often
each rule matched.

This repository has no branch protection, because rulesets need GitHub Pro on a private
repository. So GitHub enforces nothing on `main`, and any token with Contents write can
push to it. A merger that acts on `would-merge` is then the only gate. It must do all of
these:

- Recompute the classes and `would-merge` itself, rather than read the labels.
- Require the `pr-classify/diff` status on the pull request's head commit, and check that
  `github-actions[bot]` posted it. Anyone with write access can post a status with that
  name.
- Require every CI check to pass on that commit: `static`, `test`, `e2e-temporal`, `chart`,
  `chart-install`, `helm-unit-tests`, `docs`, `generated-docs`, `links`, `checklist`,
  `docs changed with code` and `review depth`.
- Merge with `--match-head-commit` set to that commit, so a later push fails the merge.
- Merge as its own GitHub App, and keep its code in paths that the rules put in
  `merge/human`.
- Merge only pull requests in merge class `auto`.

The rules here put no pull request lower than `after-review`, so until they or the
protection change, such a merger merges nothing in this repository.

With branch protection, a ruleset on `main` requires a pull request, blocks force pushes
and deletion, and requires the checks above. GitHub then enforces them even if the merger
has a bug, and the merger may also merge `after-review` pull requests, where the
reviewer's approval is what lets them through. To turn it on, add the ruleset with those
required checks, keep the merger's own checks, and widen it to `after-review` in a
separate change.

## Sign-off

This repository doesn't require a DCO sign-off yet. kagent requires one (`git commit -s`)
on every commit, so a move to kagent-dev would need them. See kagent's
[CONTRIBUTING.md](https://github.com/kagent-dev/kagent/blob/main/CONTRIBUTING.md#dco).

`.githooks/prepare-commit-msg` is kagent's hook. It adds a `Signed-off-by` trailer with
your `user.name` and `user.email` to each commit that doesn't have one. Nothing turns it on
for you. To turn it on, run this in your clone:

```shell
git config core.hooksPath .githooks
```

The hook signs off only in the main checkout. In a linked worktree, such as the ones agents
commit in, it does nothing. A sign-off certifies the DCO in your name, so only you add one.
Agents never add a `Signed-off-by` trailer.
