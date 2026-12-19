# Review loop

A GitHub issue labelled `kworkflow` starts a run. The `coder` agent fixes the issue and
pushes a commit, GitHub Actions checks the commit, and the `reviewer` agent reviews it. A
maintainer approves the merge in the inbox. A failed check, review findings or a rejection
sends the run back to `coder`, which continues the same kagent conversation and gets the
feedback in its data. When `coder` has made five attempts, a maintainer decides whether to
take the issue over.

```mermaid
flowchart LR
  implement --> ci
  ci -- failed --> implement
  ci -- passed --> review
  review -- findings --> implement
  review -- clean --> approve
  approve -- rejected --> implement
  approve -- approved --> done([end])
  implement -- 5th visit --> stuck
  stuck --> done
```

[Stages](../../docs/stages.md) explains each part of this workflow.
`TestReviewLoopThroughTheBinaries` in `test/e2e` runs the same stages without the CI wait.

## Files

`workflow.yaml` holds the `EventSource` for the webhook, the `Workflow` and the
`WorkflowTrigger`. The `EventSource` is the one in [`pr-review/ci.yaml`](../pr-review/),
which keys `check_suite` events on `<repo>@<head sha>`.

The example has no agents. Coding agents differ in their runtime and in how they push to
GitHub, so bring your own and name them `coder` and `reviewer`, or change `agentRef` in
the workflow. They must do the following:

- `coder` pushes a commit to the branch `kw/issue-<number>`, opens or updates the pull
  request, and replies with JSON such as `{"sha": "<commit>"}`. It must reply with a new
  commit on each visit, because the `ci` stage never takes a check suite event that an
  earlier visit took. [GitHub access](../../docs/github-access.md) covers its credentials.
- `reviewer` reads the commit and replies with JSON such as `{"findings": []}`. The
  `pr-reviewer` agent in [`pr-review`](../pr-review/) can read a commit but replies with a
  different shape, so change its system prompt.

## Fill in

- The webhook secret:

  ```sh
  kubectl -n kagent create secret generic github-hook \
    --from-literal=current="$(openssl rand -hex 32)"
  kubectl -n kagent annotate secret github-hook kworkflow.dev/event-sources=github
  ```

- The `maintainers` users, who must exist in the inbox tokens or sign in through OIDC.

## Try it

Point a repository webhook at `POST /hooks/kagent/github` on the kworkflow server
Service, with content type `application/json`, the secret above, and the "Issues" and
"Check suites" events. Label an issue `kworkflow`.

If GitHub can't reach the server, `test/e2e/send-github-check-suite.sh <owner/repo> <sha>
<server-url>` replays the latest GitHub Actions suite of the commit `coder` reported.
Upgrade the controller and the worker to a release with stages before you apply the
workflow.
