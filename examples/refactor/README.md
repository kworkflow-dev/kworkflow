# Refactor in waves

A platform lead starts one refactor of many repositories. It goes wave by wave. In each wave,
every repository gets a run of its own, in which an agent opens a pull request and an owner
approves the merge. After each wave, a lead reads which repositories it left open and decides
whether to go on. Each step has a `description`, which the run's Slack thread shows in place of the
step's name.

```mermaid
flowchart LR
  lead([A lead]) -- "inbox" --> wave
  subgraph refactor["refactor"]
    wave --> gate
    gate -- "approved, more waves" --> wave
  end
  gate -- "approved, last wave" --> done([end])
  wave -. "calls, once a wave" .-> units
  subgraph refactorWave["refactor-wave"]
    units["units, ten at a time"]
  end
  units -. "calls, once a repository" .-> change
  subgraph changeRepo["change-repo"]
    change --> merge
  end
```

- `refactor.yaml` loops over the waves. It calls `refactor-wave` and not `change-repo`, because a
  `forEach` stage can't sit in a loop. [Limits](../../docs/stages.md#limits) says why. The gate
  comes after every wave, the last one too, so a refactor can't complete until a lead approves
  how that wave went. Its title names the first ten repositories left open, or says that the wave
  returned no list or that the input had no waves. When there is no list, open the wave's run for
  the reason.
- `refactor-wave.yaml` calls `change-repo` for each repository. With `onFailure: continue`, a
  repository that fails doesn't stop the others, and the wave returns it in `open` with its
  status and its run's ID. Nobody decides anything in a wave, so its `conversation.place` is
  `whenNeeded`, and a wave gets a Slack thread only when the wave itself fails. The refactor and
  each repository have threads of their own.
- `change-repo.yaml` does the work on one repository. `coder` opens the pull request, and an
  owner approves it. `separationOfDuties: excludeInitiator` keeps the person who started the
  refactor from approving, though they started `refactor` and not this run.

Each called Workflow lists its one caller in `allowedStarters.workflows`, so nobody starts a
wave or a change alone. [Calling another
Workflow](../../docs/runtime.md#calling-another-workflow) describes the step, and [who may call
a Workflow](../../docs/auth.md#who-may-call-a-workflow) the checks.

`change-repo` doesn't merge the pull request or wait for its CI. Add both for real use, as the
[`review-loop`](../review-loop/) example does for CI, or have `coder` merge in a step after
`merge`. `TestRefactorInWavesThroughTheBinaries` in `test/e2e` applies the three files
unchanged and runs two waves through the worker and server binaries, with a fake agent.
`TestTheRefactorExampleAsksALeadHowItWent` in `internal/inbox` runs the waves that go wrong.

## Fill in

- An agent named `coder` that can push to the repositories and open pull requests. It replies
  with JSON such as `{"pr": "https://github.com/acme/orders/pull/9"}`.
  [GitHub access](../../docs/github-access.md) covers its credentials.
- The `leads` users in `refactor.yaml` and the `owners` in `change-repo.yaml`, who must exist in
  the inbox tokens or sign in through OIDC. List at least two owners, because the one who starts
  the refactor can't approve.

## Try it

Apply the three files, then start a refactor as a lead. Set `SERVER` to the server's URL and
`TOKEN` to the lead's inbox token. Put one repository in the first wave, to find a mistake before
it costs a whole wave:

```sh
curl -sS -X POST "$SERVER/v1/runs/kagent/refactor" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"input": {"waves": [
    [{"repo": "acme/protos", "issue": 12}],
    [{"repo": "acme/orders", "issue": 41}, {"repo": "acme/billing", "issue": 7}]
  ]}}'
```

A refactor takes at most 8 waves, `maxVisits` of the `wave` stage, and a wave at most 200
repositories. The input holds at most 64 KiB. When one owner rejects a merge, that repository's
run fails and the wave lists it as open. When a lead rejects the gate, the refactor fails
there. Start a new one with the repositories that are left.
