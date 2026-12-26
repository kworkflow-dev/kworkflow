# Weekly cost review through Vantage's MCP server

Every Monday at 08:00 New York time, Temporal fires the schedule. The `cost-reader` agent
reads one Vantage Cost Report through
[Vantage's hosted MCP server](https://docs.vantage.sh/vantage_mcp) and replies with last
week's total, the total for the week before, and a short summary. If spend rose by more than
the trigger's `maxIncrease`, someone in the `finance` group signs off on the rise in the
inbox. The run's output is the summary and the result of the review.

The agent binds one tool, `list-costs`, which Vantage documents as "Display all the costs in
an associated Cost Report". The model reports the two totals, and the `if` on the `signoff`
step compares them in CEL. The model does no arithmetic for the threshold.

## Files

1. `agent.yaml`. The `RemoteMCPServer` for `https://mcp.vantage.sh/mcp`, with the token from
   a Secret, and the `Harness` and the `Agent`.
2. `workflow.yaml`. The `Workflow` and the `WorkflowTrigger` with the schedule.

## Fill in

- A Vantage API token with the Read scope. Vantage's MCP server signs in with OAuth by
  default and also accepts an API token as a bearer token. Use a service token, which
  belongs to the account instead of to a user. See
  [Vantage's API authentication docs](https://docs.vantage.sh/api/authentication). Store the
  token with the `Bearer ` prefix:

  ```sh
  kubectl -n kagent create secret generic vantage-mcp \
    --from-literal=authorization="Bearer $VANTAGE_API_TOKEN"
  ```

- In `agent.yaml`, the Harness's `workerPoolRef` and `snapshotPolicy.location`.
- In `workflow.yaml`, the `finance` policy. Its `finance` group must appear in the inbox
  tokens of the people who sign off. For people who sign in with OIDC, the inbox names the
  issuer's `finance` group `oidc:finance`, so list that instead, or set
  `server.oidc.groupsPrefix: "-"`.
- In `workflow.yaml`, the trigger's `costReport` input, which is the Vantage token of the
  Cost Report to review. Change `maxIncrease` to set the threshold. It is a fraction, so
  `0.2` means 20 percent.

## Try it

Apply the files in order:

```sh
kubectl apply -f agent.yaml -f workflow.yaml
kubectl -n kagent get workflows,workflowtriggers
```

The `Compiled` column reads `True` for both. To start a run without waiting for Monday, fire
the trigger's Temporal Schedule by hand. The controller names it
`sched/<namespace>/<trigger>/<key>`, where the key is a hash of the source's `cron` and
`timeZone`. Read the ID from the trigger's `status.schedules`:

```sh
id=$(kubectl -n kagent get workflowtrigger cost-review -o jsonpath='{.status.schedules[0]}')
temporal schedule trigger --schedule-id "$id" \
  --namespace kworkflow --address temporal-frontend.temporal.svc:7233
```

## What to expect

- If last week's spend is at or below the threshold, or the agent answers in prose instead
  of JSON, the run skips the sign-off and completes. The output's `review` is `skipped`.
- `conversation.place` is `whenNeeded`, so with the [Slack bridge](../../docs/slack.md) such a
  week posts nothing. A rise that needs a sign-off opens a thread with the checklist and the
  buttons, and so does a run that fails.
- If spend rose by more than the threshold, the inbox shows a task to the `finance` group
  with both totals in its title. Approve it, and `review` is `succeeded`.
- If someone rejects the task or nobody answers within 48 hours, `review` is `rejected` and
  the run still completes, because the step sets `onReject: continue`.

Vantage limits Cost Report endpoints to 5 requests every 5 seconds across the whole
account, so a call can fail when other clients use the same account. If the agent fails,
`retry.maxAttempts: 2` gives the step one more attempt, about 10 seconds later.
