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

The chart's unit tests in `charts/kworkflow/tests` use
[helm-unittest](https://github.com/helm-unittest/helm-unittest). Install the version CI
uses, then run them:

```shell
helm plugin install https://github.com/helm-unittest/helm-unittest.git --version v1.2.1 --verify=false
helm unittest charts/kworkflow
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

Both checks are advisory. `main` has no branch protection, so a red check doesn't block the
merge button. Whoever merges, a person or an agent, must not merge a pull request while
either check is red.

## Generated references

Three references come from their sources, and CI fails when a committed copy is stale:

- `charts/kworkflow/README.md`, from the comments in `values.yaml`, by
  [helm-docs](https://github.com/norwoodj/helm-docs). helm-docs reads only a comment whose
  first line starts with `# --`. A key without one gets an empty description only when no
  parent key has one. Under a commented parent, helm-docs leaves the key out, and its default
  shows only in the parent's JSON. Give each key a user sets its own `# --` comment.
- `docs/api-reference.md`, from `api/v1alpha1`, by
  [crd-ref-docs](https://github.com/elastic/crd-ref-docs) with `hack/crd-ref-docs.yaml`.
- The flag table in `docs/operations.md`, from the flags in `cmd/kworkflow`, by
  `TestFlagTable`. Each flag's environment variable is in `flagEnv` in `main.go`.

Regenerate all three from the repository root:

```shell
go run github.com/norwoodj/helm-docs/cmd/helm-docs@v1.16.1 --chart-search-root charts --sort-values-order file
go run github.com/elastic/crd-ref-docs@v0.3.0 --source-path api/v1alpha1 --config hack/crd-ref-docs.yaml --renderer markdown --output-path docs/api-reference.md
go test ./cmd/kworkflow -run 'TestFlag|TestEnvironmentVariablesDocumented' -update
```

`skills/kworkflow/references/schema.md` is not generated. It tells agents what each
field does at run time, which the Go doc comments don't, and `internal/compiler/skill_test.go`
fails when it misses a CRD field.

## Skill images

kagent agents load a skill from an OCI image pinned by digest. The
[Skill images](.github/workflows/skills.yaml) workflow publishes each directory under
`skills/` that has a `SKILL.md` as `ghcr.io/kworkflow-dev/skills/<skill>`, tagged
`sha-<commit>`. The `skills/` prefix keeps the skill's package apart from the
`ghcr.io/kworkflow-dev/kworkflow` server image.

Each skill holds a copy of the repository's `LICENSE`, and each image carries the label
`org.opencontainers.image.licenses: Apache-2.0`. The builder reads git's index. It refuses a
skill whose staged `LICENSE` is missing or differs from the repository's, and it refuses a
repository `LICENSE` that doesn't start with the Apache License 2.0 header.
`hack/test_license_copies.py` fails when a skill's or the chart's copy drifts. To add a skill
under another license, change the builder first.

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
GITHUB_REPOSITORY=kworkflow-dev/kworkflow python3 hack/build_skill_images.py /tmp/skill-images
```

### Make a new package public

A package that a workflow creates in the organization starts private, even though this
repository is public. Clusters pull the images and the chart without credentials. So after
the first publish of each package, an owner opens it under **Packages** on the
organization's page, goes to **Package settings**, and changes the visibility to
**Public**. Do this once for each of `kworkflow`, `charts/kworkflow` and every
`skills/<skill>`. The API can't change a package's
visibility. Until then, a cluster can't pull the package.

## Lint

The linter is golangci-lint with kagent's rules, built together with
[kube-api-linter](https://github.com/kubernetes-sigs/kube-api-linter), which checks the API
types against the Kubernetes API conventions. `.custom-gcl.yml` pins both versions.
Build it once into `bin/`, then run it the way CI does:

```shell
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 custom
./bin/golangci-lint-custom run --build-tags e2e,load ./...
```

Add `--fix` to apply the fixes that the linters can make, such as the import order.

## Project CI

The workflows in [.github/workflows](.github/workflows) run on GitHub-hosted runners. A
fork has to turn on GitHub Actions, which GitHub turns off in a new fork, and then the
scheduled workflows, `ci.yaml`, `image-scan.yaml` and `links.yaml`.
Release-please also needs **Allow GitHub Actions to create and approve pull requests**
under **Settings > Actions > General**. CI needs no repository variables.
The release workflow reads one optional variable, which [Releases](#releases) describes.

### How much of the end-to-end suite runs

`ci.yaml` runs the Go checks in jobs that start at the same time, except `coverage`, which waits
for `test` and `test-engine`. `static` runs the format, tidy, vet, govulncheck, modernizer,
lint, deadcode and generated-file checks, and the hack script tests. `test` runs the unit
tests of every package but `internal/engine`. `test-engine` runs those of `internal/engine`,
which take longer than the other packages together, so it has its own runner and its own 20
minutes. `coverage` merges the coverage of every shard of the two and checks the floor.
`e2e-temporal` runs the end-to-end tests that need only Temporal. `test` and `test-engine` are
matrices of 3 shards, and `e2e-temporal` of 2, each on its own runner with its own Temporal dev server.
`hack/shard.py` gives a `test` shard its packages and a `test-engine` shard its tests, from
`go list` and `go test -list`, so a new package or test lands in a shard by itself. Its weights
for the slowest packages are timings from CI. Update them when a shard runs far longer than the
others. `e2e-temporal` splits the `-run` lists by hand, and `test/docnames` checks that they name
every test.

The `scope` job in `ci.yaml` reads the files a pull request changes and picks what runs:

| Pull request changes | End-to-end tests in `e2e-temporal` | `chart-install` | `quickstart` |
| --- | --- | --- | --- |
| Only `docs/`, `skills/`, `hack/`, `.github/`, or `*.md` outside `charts/` | None | Skipped | Only if it changes `README.md`, `hack/readme_shell.py` or `hack/quickstart-mockllm.json` |
| Anything else | The smoke set and the proxy test | Only if it changes `api/`, `cmd/`, `internal/`, `charts/`, `deploy/`, `test/crds/`, `examples/agent-authoring/`, `go.mod`, `go.sum`, the `Dockerfile` or `.dockerignore` | When `chart-install` runs, or it changes `README.md` |
| `.github/workflows/ci.yaml`, `.github/actions/` or a Go file under `test/` | All | Runs | Runs |

The merge queue, a push to `main`, the release-please pull request, a manual run and the
nightly run at 06:00 UTC run everything. So does a pull request whose changed files `scope`
can't list. The exception is a push to `main` of a commit that already passed CI in
[the merge queue](#merge-queue). It runs only `scope` and `ci-passed`, unless it is a release
commit.

On a pull request from a fork, `scope` skips `chart-install` and says so in the run's summary.
That job pushes an image to ghcr.io, and a fork's token is read-only. The queue runs the job with
a token that can push. While the queue is off, the push to `main` runs it.

The `ci-passed` job fails unless each job that `scope` asked for succeeded and every other job
was skipped. `hack/ci_passed.py` checks this. When you add a job to `ci.yaml`, add it to the
`needs` of `ci-passed`. `hack/test_ci_passed.py` fails until you do.

When any job in the nightly run fails, it opens an issue titled `Nightly e2e failed <date>`, or
comments on the one still open. The next nightly run that passes closes it. To run everything on a
branch, start CI by hand: `gh workflow run ci.yaml --ref <branch>`. Without the
release app that [Releases](#releases) describes, CI on the release-please pull request waits,
as `action_required`, until a maintainer approves the run.

On a pull request, `test` and `test-engine` run `go test -short`, which skips the engine tests
that take tens of seconds each on the dev server. `test-engine` runs those tests when the pull
request changes `internal/engine/`, `go.mod` or `go.sum`, or runs all the end-to-end tests.
`internal/expr` skips its size and cost-limit tests under `-race`, so `test` runs that package
a second time without it. The nightly run also runs the lane tests against a second dev server
that suggests continue-as-new after 24 history events. `test-engine` passes `-parallel 16`, because
many of its parallel tests wait for the dev server. The size tests in `internal/engine/size_test.go`
are not parallel, so they run first and alone. Beside the others they took CPU from each other, and a
1.4 MB render ran past the 2 s that its evaluation gets.

### Build caches

The action in `.github/actions/go-cache` keeps the Go modules and build cache of the CI jobs in
the GitHub Actions cache. Jobs that compile with the same flags share an entry:

| Entry | Jobs | Holds |
| --- | --- | --- |
| `static` | `static` | What vet, the modernizers, the linter and the other tools compile |
| `test` | `test` | The tests, built with `-race` and coverage |
| `test-engine` | `test-engine` | The engine's tests, built with `-race` and coverage |
| `e2e` | `e2e-temporal` and `chart-install` | The end-to-end tests, built with `-race` |
| `docs` | `generated-docs` | The documentation generators |
| `image` | `chart-install` and `quickstart` | The binary, built with the Dockerfile's flags, and its modules |

The shards of a job restore the same entry, and shard 1 alone saves it. On `main` shard 1 of `test`
also compiles the other shards' tests, so that the entry holds what they need.

Each key ends in a hash of `go.mod` and `go.sum`. The first full run on `main` after either
file changes finds no entry, so it compiles everything and saves new entries. With the merge
queue on, that is the nightly run or a release commit's, or one you start with
`gh workflow run ci.yaml --ref main`. Pull requests and the merge queue only restore entries.
Until `main` has an entry for their `go.mod`, they start from the newest entry of another.

A set of entries takes about 4.7 GB. GitHub deletes the entries used least recently when a
repository passes 10 GB. A run started by hand on a branch that changes `go.mod` saves a set of
its own, which only that branch can use. Two such sets can push out the entries of `main`, so
delete them when you're done: `gh cache list --ref refs/heads/<branch>`, then
`gh cache delete <id>`.

The Dockerfile mounts the build context `gocache` as its Go build cache. The action in
`.github/actions/image-cache` fills that directory, and `chart-install` and `quickstart` pass
it to their builds. `release.yaml` passes none, so it compiles the published image from an
empty cache.

### Merge queue

The workflows support a GitHub
[merge queue](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue)
for `main`. Until a ruleset turns it on, each push to `main` runs all of CI.

The queue merges a pull request into the newest `main`, together with the pull requests ahead of
it, on a temporary branch. All of CI runs on that commit. When it passes, `main` moves to the
same commit, so CI doesn't repeat on the push. If the push has a commit that the queue didn't
pass, such as one an admin merged past the queue, all of CI runs on it.

An admin turns the queue on with a branch ruleset for `main`:

| Setting | Value | Why |
| --- | --- | --- |
| Required checks, all from GitHub Actions | `ci-passed`, `links`, `docs changed with code`, `checklist` | These four report on every pull request and in the queue. Don't require `build` from `skills.yaml`. It runs only when a skill changes, so other pull requests would wait for it forever. |
| Merge method | Merge commit | `hack/release-version.sh` looks for the merge commit of the release pull request. |
| Build concurrency | 2 | One full run has 11 jobs. We have seen at most 20 jobs run at once. |
| Minimum and maximum group size | 1 | Each pull request lands in a push of its own. A release needs this. |
| Require all queue entries to pass required checks | On | A failed pull request can't land behind one that passed. |
| Status check timeout | 90 minutes | A full run takes up to 23 minutes, and jobs have waited 19 minutes for a runner. |
| Bypass | Repository admins, for pull requests only | An admin can still merge when the queue or Actions is broken. |

**Releases.** The Release image run builds only the last commit of a push. If the release pull
request landed below another in one push, nothing would publish it. The group size of 1
prevents that. If someone raises it and a release does land that way, the `pending` job fails
and names the commit. Then revert the release and remove its label, as
[Releases](#releases) says for a broken release commit. Queue the release pull request alone,
once the Release image run of the last merge has finished. A pull request that lands ahead of it
can change the changelog. release-please then pushes to the release branch, and the queue has
tested an old version of it.

The release pull request can enter the queue only when its own checks pass. Without the
release app, its runs wait for approval after each push that release-please makes to it.
Approve them on the pull request page, or set up the app as [Releases](#releases) says.

**Breaking changes.** The queue writes the merge commit's message itself, from the repository's
default: `Merge pull request #N from <branch>`, then the title. You can't edit it. release-please
also reads the commits of the branch, so put the footer in one of those. If they are already
pushed, add an empty commit before you queue the pull request:

```shell
git commit --allow-empty -m "fix(gateway)!: refuse long tokens" -m "BREAKING CHANGE: the gateway takes tokens of at most 8 KiB."
```

Don't use release-please's override block in the pull request body. release-please puts the block in
place of the message of the merge commit and of every commit on the branch, so the changelog
lists its entry once for each of them.

**Untrusted code.** A run in the queue has the secrets and the write permissions that the
workflows ask for, even when the pull request comes from a fork. It also uses the pull request's
copy of the workflows. A pull request's own run from a fork has a read-only token and no other
secrets. So queueing a pull request trusts its code as much as merging it does. Review it first,
the changes under `.github/` and `hack/` above all.

### The quickstart gate

The `quickstart` job runs the README's [Quickstart](README.md#quickstart) in a new kind
cluster, through the composite action in `.github/actions/quickstart`.
`hack/readme_shell.py` reads the ```` ```sh ```` blocks under `## Quickstart` from the
README, so a change to them changes what the job runs. It fails on any other code block in
the section, fenced or indented, except ```` ```yaml ````, so a step can't drop out unseen.
`hack/test_readme_shell.py` pins the number of shell blocks at five.

The job changes four things in the README's commands, each with a `--replace` that fails
when the README no longer has the text it changes:

- It gives kagent the key `mock`.
- It points kagent's model at [mockllm](https://github.com/kagent-dev/mockllm), which answers
  with the replies in `hack/quickstart-mockllm.json` only to a request that sends
  `Authorization: Bearer mock`. `platform-agent` hands the question off to its `kubernetes`
  subagent, which calls kagent-tools' `k8s_get_resources`, and the mock replies only to a
  tool result that lists `kube-system`. So kagent-tools and its RBAC run as they do for a
  user.
- It installs the chart from `charts/` with the image it built.
- It runs the port-forward in the background instead of in a second terminal, restarts it
  when it drops, and waits up to 60 seconds for the inbox to answer before the run starts.

The job then approves the task through the inbox API, as the README says to do in the
browser. It checks the browser step only by loading `localhost:8080`. The job checks that
the task's title holds the mock's reply, which shows that the agent step ran, and that the run ends `Completed`. It fails as soon as the run
ends without a task. Then it starts a run with `{"input": {"skipAgent": true}}` and checks
it the same way.

`scope` runs `quickstart` on every pull request that runs `chart-install`, and on one that
changes `README.md`, `hack/readme_shell.py` or `hack/quickstart-mockllm.json`.

### Outdated runs

A new push to a pull request cancels the CI run of its previous push, if that run hasn't
finished. `chart-install` still deletes its image and cluster when it is cancelled. Rerunning
an older run of a pull request cancels its newer run the same way, so rerun only the latest.
Runs on `main`, in the merge queue, on the release-please pull request, on the schedule and
started by hand each have a concurrency group of their own, so a later run doesn't cancel them.

### Versions

Every release is an alpha for now, such as `0.39.0-alpha.1`. An alpha may break an API, a CRD
field or open runs, and its notes say so under `BREAKING CHANGES`. After it, any feature, fix or
breaking change makes `alpha.2`. After a stable release, only a feature or a breaking change moves
the minor version. A fix alone makes the first alpha of the next patch, such as `0.38.2-alpha.1`.

GitHub marks an alpha as a pre-release. Helm installs one only when you name its version or pass
`--devel`, so people who don't ask for an alpha stay on the last stable release.

Two changes to `main` lead to a stable release:

1. For a release candidate, put the footer `Release-As: 0.39.0-rc.1` in a new empty commit on a pull
   request's branch, as [Merge queue](#merge-queue) shows for a breaking change. The release after
   it is `0.39.0-rc.2`.
2. For the stable release, set `prerelease` to `false` in `release-please-config.json`. The next
   release is then `0.39.0`, and a fix after it makes `0.39.1`. Its notes list only the changes since
   the last alpha or release candidate, so add the earlier breaking changes to the GitHub Release
   once it is out. release-please overwrites edits to its pull request.

Set `prerelease` back to `true` to start the next alphas.

### Releases

release-please keeps a release pull request open from the Conventional Commits on `main`.
Merging it starts `release.yaml`, which publishes no tag, Release, image or chart for the
version until the README's Quickstart passes. Its jobs run in this order:

1. The `pending` job runs `hack/release-version.sh`, which reads the version when the commit
   merges the release pull request. It fails when another merged pull request is also
   labelled `autorelease: pending`, because release-please would tag that one too. At the
   same time, the `image` job pushes the image `sha-<short>` and the chart
   `0.1.0-sha-<short>`, as it does for every commit on `main`.
2. `published-quickstart` runs the README's Quickstart against that chart and image from
   ghcr.io, on amd64 and arm64, with Helm 3.8.0, the oldest the README supports, and Helm
   4.3.3. It changes what [the quickstart gate](#the-quickstart-gate) changes, except that
   it replaces `<version>` with `0.1.0-sha-<short>` instead of installing from `charts/`.
3. The `release` job runs `hack/release-version.sh` again, so a rerun after the label
   changed publishes nothing. Then it runs `hack/release_gate.py`, which waits for the
   `quickstart` job of CI's push run on `main` for the same commit and fails unless it
   passed, or at once when that run finished without the job. A pull request's run doesn't
   count, because it tests the pull request's merge commit.
4. The `release` job tags the image `<version>` and publishes the chart at `<version>`.
5. The `tag` job runs `hack/release-version.sh` again and has release-please tag
   `v<version>` and create the GitHub Release.
   release-please then labels the release pull request `autorelease: tagged`.

release-please finds the release from the merged pull request labelled
`autorelease: pending`, and tags that pull request's merge commit. While that label stays,
it opens no new release pull request. Every job before `tag` can run again, so when one
fails, do one of these:

- When the failure is a flake or an outage, such as a runner, ghcr.io or the GitHub API,
  rerun it. If CI's `quickstart` failed, rerun that job in CI's push run for the release
  commit first. Then rerun the failed jobs of the Release image run for that commit. If
  that run skipped `published-quickstart` even though the commit merges the release pull
  request, rerun all its jobs.
- When the release commit is broken and `release` hasn't started, it must not ship. If
  `release` has started, the image or chart for `<version>` may already be public. Let the
  run finish, rerunning `tag` as the next bullet says, and ship the fix as the next
  version. Otherwise cancel the Release image run for
  that commit if it is still running, and don't rerun it. Merge a pull request that
  reverts the release commit, which puts the last released version back in
  `.release-please-manifest.json`, and the fix. Only then remove the `autorelease: pending`
  label from the merged release pull request, so release-please won't tag it. While the
  label stays, release-please opens no release pull request. Without it, a push before the
  revert would open one whose changelog lists every commit since the first, because no tag
  matches the version in the manifest. On the next push to `main` after you remove the
  label, release-please opens a new release pull request, for the same version unless the
  fix changes the bump. Merge it when its CI passes.
- When `tag` fails after `release` passed, the image and chart for `<version>` are already
  public. Rerun `tag`. Don't revert the release commit or remove the label, because the
  version is out and still needs its tag and Release. If release-please created the Release
  but failed before it relabelled the pull request, the rerun finds the Release, moves the
  label to `autorelease: tagged` and then fails. That failure is harmless. If the rerun
  fails at its first step with "no longer merges the only pull request", the pull request
  lost its `autorelease: pending` label without getting `autorelease: tagged`. Add
  `autorelease: tagged` to it by hand. The tag and Release already exist.
- When `pending` fails because another merged pull request is labelled
  `autorelease: pending`, find out why that one has the label. If it is an old release
  that shipped, label it `autorelease: tagged` instead. Then rerun all jobs of the run.

Two things are left for a repository admin:

1. CI on the release-please pull request waits for a maintainer's approval, because
   `GITHUB_TOKEN` opens and updates it. Set up a GitHub App to do that instead.
   GitHub gives `release.yaml` a token for the app in exchange for the run's OIDC token, so
   there is no key or secret to store. This is a
   [public preview](https://docs.github.com/actions/how-tos/secure-your-work/security-harden-deployments/workload-federation-in-github-apps).
   1. In the organization's settings, under **Developer settings**, register a GitHub App
      with **Contents**, **Issues** and **Pull requests** set to read and write. The form
      needs a homepage URL, which can be this repository's. Turn the app's webhook off, and
      let it be installed **Only on this account**. Install it on this repository only.
   2. In the app's settings, open **Credentials**, then **Workload federation**, and add a
      policy for this repository, the workflow file `.github/workflows/release.yaml`, the
      branch `main` and only the `push` event.
   3. Save the app's client ID, which isn't secret, as the Actions variable
      `RELEASE_APP_CLIENT_ID`.

   A release pull request that is already open starts CI by itself after the next push to
   `main` that changes its changelog. Until then, approve its waiting runs.

   Without the variable, `release.yaml` uses `GITHUB_TOKEN`. With a wrong policy, the
   `release-please` job fails, but no release job needs it.
2. `main` has no protection. Add the ruleset that [Merge queue](#merge-queue) describes.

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
