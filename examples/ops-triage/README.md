# Ops triage from Alertmanager

A critical alert group from Prometheus Alertmanager starts a run. The `incident-manager`
agent owns the alert. It reads the cluster with kagent's built-in read tools and replies
with a JSON object that holds the likely cause, the evidence, a suggested fix, and the agent
or team it believes owns the fix. The run then waits up to a day for the group to resolve,
so its output records how the alert ended.

This version only triages. The agent changes nothing and dispatches nothing. The result
stays in the run's output.
[#214](https://github.com/jayaras/kagent-workflows/issues/214) designs how a run
hands the fix to the owning agent.

## Files

1. `agent.yaml`. The `Harness` and the `incident-manager` `Agent`, bound to four read tools
   on `kagent-tool-server`.
2. `workflow.yaml`. The `alertmanager` `EventSource`, the `ops-triage` `Workflow` and the
   `critical-alerts` `WorkflowTrigger`.

## How it runs

Alertmanager sends one notification per alert group, and the `alertmanager` profile turns
each into one event:

- `event.type` is `alertmanager.firing` or `alertmanager.resolved`.
- `event.subject` is the group's `groupKey`.
- `event.source` is the EventSource, `kagent/alertmanager`.
- `event.data` is the whole notification.

The event ID names the group's status and the alerts in that status. Alertmanager repeats an
unchanged group every `repeat_interval`. A repeat has the same event ID, so it starts no
second run. Each of these is a new event:

- An alert joins the group. This starts a triage run.
- An alert resolves while the group still fires. This also starts a triage run, so a
  partial resolve gives a still-firing group a second run, for the alerts left.
- The group resolves. The trigger skips it, so it starts no run, and it ends the wait of
  every open run for the group.
- The group fires again after it resolved, or one of its alerts fires again with a new
  `startsAt`. This starts a triage run.

A notification whose firing alerts match an earlier notification is a duplicate. So a group
that goes back to the alerts it had before starts no run.

Dedupe lasts only as long as the Temporal namespace keeps the closed dispatch, which is its
retention period. A repeat does not extend it. A group that fires for longer than the
retention starts a new triage run at its first repeat after that, about once per retention
period. Keep `repeat_interval` shorter than the retention, or every repeat starts a run.
With a 72h retention, `repeat_interval: 4h` re-triages a group that never resolves about
every three days.

The trigger keeps groups whose common `severity` label is `critical`, and passes the group's
labels and alerts to the agent in `data`. Alert text can come from any workload, so it never
goes in `message`. The `resolved` step waits for an `alertmanager.resolved` event on the
`group` correlation key. If the group is still firing after 24 hours, the step times out and
the run ends with `resolved: false`.

## Fill in

- In `agent.yaml`, the Harness's `workerPoolRef` and `snapshotPolicy.location`.
- Alertmanager's credential. The `EventSource` has no `secretRef`, so it takes only a
  Kubernetes token for the server's event audience (`kagent-workflows` by default) from an
  identity allowed to send to it. If Alertmanager runs as ServiceAccount `alertmanager` in
  namespace `monitoring`, grant it:

  ```yaml
  apiVersion: rbac.authorization.k8s.io/v1
  kind: Role
  metadata: {name: send-alerts, namespace: kagent}
  rules:
    - apiGroups: [kworkflow.dev]
      resources: [eventsources/events]
      resourceNames: [alertmanager]
      verbs: [create]
  ---
  apiVersion: rbac.authorization.k8s.io/v1
  kind: RoleBinding
  metadata: {name: alertmanager-sends-alerts, namespace: kagent}
  roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: send-alerts}
  subjects:
    - {kind: ServiceAccount, name: alertmanager, namespace: monitoring}
  ```

  Mount a projected ServiceAccount token with that audience into the Alertmanager pod, at
  `/etc/alertmanager/kw-token/token`. With kube-prometheus-stack, add a `volumes` and a
  `volumeMounts` entry to `alertmanager.alertmanagerSpec`:

  ```yaml
  volumes:
    - name: kw-token
      projected:
        sources:
          - serviceAccountToken:
              audience: kagent-workflows
              expirationSeconds: 3600
              path: token
  volumeMounts:
    - {name: kw-token, mountPath: /etc/alertmanager/kw-token, readOnly: true}
  ```

  To use a shared token instead, add `secretRef: {name: alertmanager-token, keys: [current,
  previous]}` to the source, annotate the Secret with
  `kworkflow.dev/event-sources: alertmanager`, and put the same value in a file
  Alertmanager reads.

## Alertmanager configuration

Add a receiver and a route. Alertmanager reads `credentials_file` again on each request, so it
picks up a rotated ServiceAccount token without a restart.

```yaml
receivers:
  - name: kagent-workflows
    webhook_configs:
      - url: http://kagent-workflows-server.kagent-workflows.svc:8080/hooks/kagent/alertmanager
        send_resolved: true
        max_alerts: 20
        http_config:
          authorization:
            credentials_file: /etc/alertmanager/kw-token/token
route:
  routes:
    - receiver: kagent-workflows
      matchers:
        - severity = "critical"
      continue: true
```

- `send_resolved: true` sends the resolved notification that ends the wait.
- `max_alerts: 20` keeps a large group's body under the source's 1 MiB limit
  (`maxBodyBytes`). Alertmanager keeps the first 20 alerts and puts the count it dropped in
  `truncatedAlerts`. An alert past the 20th is not in the event ID, so its joining or leaving
  starts no run.
- `continue: true` lets the alert reach your other receivers too.
- Route only alerts worth a run. Each new group change starts one.

## Try it

Without Alertmanager, post a notification with a token for an identity allowed to send:

```sh
curl -sS -X POST "$server/hooks/kagent/alertmanager" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "version": "4",
    "status": "firing",
    "receiver": "kagent-workflows",
    "groupKey": "{}/{severity=\"critical\"}:{alertname=\"KubePodCrashLooping\"}",
    "externalURL": "http://alertmanager.monitoring:9093",
    "commonLabels": {"alertname": "KubePodCrashLooping", "severity": "critical", "namespace": "shop"},
    "alerts": [{
      "status": "firing",
      "labels": {"alertname": "KubePodCrashLooping", "severity": "critical", "namespace": "shop", "pod": "checkout-7d9f4b8c6-x2k9q"},
      "annotations": {"summary": "Pod shop/checkout-7d9f4b8c6-x2k9q is crash looping"},
      "startsAt": "2026-11-28T10:00:00Z",
      "fingerprint": "3f1b2c4d5e6f7a8b"
    }]
  }'
```

Post the same body again and the response's `outcome` is `duplicate`. Change `status` to
`resolved` (both at the top and on the alert) and post it to end the run's wait.
