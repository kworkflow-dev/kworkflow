# Alert remediation with tool approval

A firing alert, posted as a CloudEvent, starts a run. The `sre` agent reads the workload's
pods, events and logs with kagent's built-in Kubernetes tools, which run without a pause.
The one tool that changes the cluster, `k8s_rollout`, is in a binding with
`requireApproval: true`. The agent's call to it pauses as a `tool_approval` task in the
inbox, which shows the tool name and its arguments, such as `action: restart` on
`deployment/checkout`. Someone in the `oncall` policy approves that exact call. If they
reject it, the agent finishes without it.

A person can also report a broken workload to the `coordinator` agent in chat. The
workflow's `allowedStarters.agents` names `coordinator`, so it starts a run with the
authoring server's `startRun` tool and follows it with `runStatus`, as
[starting a run](../../docs/runtime.md#starting-a-run) describes. The run's initiator is
`coordinator`, and the restart still waits for the `oncall` policy.

## Files

1. `agent.yaml`. The `Harness` and two agents. `sre` has two bindings to
   `kagent-tool-server`. `requireApproval` applies to every tool in its binding, so the
   read tools and the write tool are in separate bindings to the same server.
   `coordinator` is bound to the `authoring` server and holds only `startRun` and
   `runStatus`.
2. `workflow.yaml`. The `direct` `EventSource`, the `Workflow` and the `WorkflowTrigger`.

## Fill in

- The bearer token that senders use:

  ```sh
  kubectl -n kagent create secret generic alert-token \
    --from-literal=current="$(openssl rand -hex 32)"
  kubectl -n kagent annotate secret alert-token kworkflow.dev/event-sources=alerts
  ```

- In `agent.yaml`, the Harness's `workerPoolRef` and `snapshotPolicy.location`.
- For `coordinator`, the authoring server in direct mode with `authoring.namespace=kagent`,
  and the `authoring` `RemoteMCPServer` from `agent-authoring/authoring-server.yaml`.
  [`agent-authoring`](../agent-authoring/README.md#fill-in) shows the chart settings. If you
  don't run direct mode, leave the `coordinator` agent out of `agent.yaml`.
- In `workflow.yaml`, the `oncall` policy. Its `sre` group must appear in the inbox tokens
  of the people who approve. For people who sign in with OIDC, the inbox names the issuer's
  `sre` group `oidc:sre`, so list that instead, or set `server.oidc.groupsPrefix: "-"`.

## Try it

Post a CloudEvent to `POST /v1/events/kagent/alerts` on the kworkflow server
Service. The gateway requires `id`, `source` and `type`, and dedupes on `source` plus `id`.

```sh
curl -sS -X POST "$server/v1/events/kagent/alerts" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "specversion": "1.0",
    "id": "KubePodCrashLooping/shop/checkout/2026-11-08T07:00:00Z",
    "source": "alertmanager",
    "type": "alert.firing",
    "data": {
      "alertname": "KubePodCrashLooping",
      "namespace": "shop",
      "workload": "deployment/checkout",
      "summary": "Pod shop/checkout-7d9f4b8c6-x2k9q is crash looping"
    }
  }'
```

Or ask `coordinator` something like "checkout in shop keeps crash looping, can you look?".
It starts a run with an input such as
`{"alertname": "ManualReport", "namespace": "shop", "workload": "deployment/checkout", "summary": "checkout keeps crash looping"}`
and replies with the run's ID.

If nobody decides before the policy's deadline, the engine answers the tool approval with
no, and the agent carries on without the tool. This works only when the policy deadline is
shorter than the step's `timeout`. The task's deadline is the smaller of the two. If that is
the step's timeout, the step fails with `StepTimedOut` at the same moment. To
fail the step on a missed deadline instead, set `onDeadline: fail` on the policy.
