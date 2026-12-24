# Release review

A `release.cut` CloudEvent lists a release's pull requests. A `forEach` step reviews each
one with the `pr-reviewer` agent, asks the reviewers to approve the ones it rates high risk,
and waits for GitHub Actions to pass on its head commit. At most five pull requests are in
flight, and `onFailure: continue` lets the others finish when one fails. A summary step
then writes release notes from every result. The run's output lists the pull requests that
are not ready.

## Files

1. `workflow.yaml`. The `release-train` `EventSource`, a `direct` source for the release
   event, the `Workflow` and the `WorkflowTrigger`.

The example reuses two things from [`../pr-review`](../pr-review/). One is the
`pr-reviewer` agent from `agent.yaml` and `github-mcp.yaml`. The other is the `github`
`EventSource` from `ci.yaml`, whose `commit` correlation key the `ci` step waits on. Apply
those first.

## Fill in

- The bearer token the release tooling sends:

  ```sh
  kubectl -n kagent create secret generic release-train-token \
    --from-literal=current="$(openssl rand -hex 32)"
  kubectl -n kagent annotate secret release-train-token kworkflow.dev/event-sources=release-train
  ```

- In `workflow.yaml`, the `reviewers` users, who must exist in the inbox tokens or sign in
  through OIDC.

## Try it

Post a CloudEvent to `POST /v1/events/kagent/release-train` on the kworkflow server
Service. `data.prs` lists each pull request's `number`, `title`, `repo` and `headSha`.
`test/e2e/send-release-cut.sh` builds that list from real pull requests:

```sh
RELEASE_TRAIN_TOKEN=... test/e2e/send-release-cut.sh <owner/repo> <version> <server-url> <pr-number>...
```

Each item's `ci` step ends when a successful GitHub Actions suite on its head commit arrives
on the `github` source. The correlation key reads only `item`, so every pull request
subscribes when the `forEach` starts. A suite that passes while its pull request is still
queued waits for it. Without a webhook, `test/e2e/send-github-check-suite.sh` replays a
commit's latest suite.

The inbox shows each approval with the item's index next to the step, and its title names
the pull request. When the run ends, `output.notReady` lists the numbers of the pull
requests whose review, approval or CI did not succeed.

The `reviews` step has 72 hours for the whole release. When they run out, the step ends as
`timed_out` and the summary still runs. A pull request that finished keeps its result. One
that was running reads `timed_out`, and one that never started reads `skipped`. `notReady`
lists both.

The run's history keeps every agent reply, so the prompt asks for at most three sentences.
A release of more than 200 pull requests fails with `TooManyItems`.
