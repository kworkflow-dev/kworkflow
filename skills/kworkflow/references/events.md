# Events

Every run starts from one event. A trigger's `filter` and `input`, and every step, read it
as `event`. A source's `correlation.keys` and a `waitEvent` step's `filter` read each
incoming event as `event` too. An event from a source has five fields. A schedule tick has
only `type`, `source` and `data`.

| Field | Holds |
|---|---|
| `event.id` | The key the gateway dedupes on within one EventSource. A redelivery starts no second run, and the same ID from two EventSources starts two runs. Treat it as opaque. For a CloudEvent it is the `source`, a NUL byte and the `id`. |
| `event.source` | Where the event came from |
| `event.type` | What happened. Filters usually test this. |
| `event.subject` | An optional subject. Empty for `github` and `genericHMAC` webhooks. |
| `event.data` | The payload, usually a JSON object |

Visits of one `waitEvent` stage never return the same event twice. Any two different `waitEvent` waits in one
run on the same key value can both match one event. That includes sequential steps, parallel
branches and forEach items. For sequential waits, add
`(!has(steps.<earlier>.output.event) || event.id != steps.<earlier>.output.event.id)` to the
later wait's filter. The `has()` test covers an earlier wait that timed out or was skipped.
For parallel
branches or forEach items, give the waits filters that no one event passes, such as a
different `event.type` or a test on `item`, or use different keys or key values.

Each source fills them differently.

## webhook, profile github

GitHub posts to `POST /hooks/<namespace>/<source>` on the kworkflow server. The
server checks `X-Hub-Signature-256` against each key in `secretRef.keys`.

| Field | Value |
|---|---|
| `event.id` | The SHA-256 of the body, in hex. Two deliveries with the same body are one event, whatever their `X-GitHub-Delivery` header says. |
| `event.source` | `<namespace>/<source>` of the EventSource |
| `event.type` | The `X-GitHub-Event` header, then `.` and the payload's `action` when it has one, such as `pull_request.opened` or `push` |
| `event.data` | The payload, such as `event.data.number` and `event.data.pull_request.title` |
| initiator | `event.data.sender.login`, available to steps as `run.initiator`, with `run.initiatorSystem` set to `github`. The run also keeps `event.data.sender.id`. `excludeInitiator` compares it with each responder's `githubID`, or the login with their `github` account when one side has no ID |

GitHub signs only the body, so the server checks the unsigned `X-GitHub-Event` header
against the body's top-level fields. A delivery with no `X-GitHub-Event`, or one whose body
doesn't have the shape of the event it names, gets 400 and starts nothing. A
`pull_request` body sent as `issues` is refused, and so is an `issue_comment` body sent as
`issues`. The server checks these events, by their top-level keys:

| `X-GitHub-Event` | The body has | The body doesn't have |
|---|---|---|
| `check_run` | `check_run` | `deployment_status` |
| `check_suite` | `check_suite` |  |
| `commit_comment` | `comment` | `issue`, `pull_request`, `discussion`, `workflow_run` |
| `create` | `ref`, `ref_type`, `master_branch` |  |
| `delete` | `ref`, `ref_type` | `master_branch` |
| `deployment` | `deployment` | `deployment_status`, `workflow_job`, `deployment_callback_url` |
| `deployment_status` | `deployment_status` |  |
| `discussion` | `discussion` | `comment` |
| `discussion_comment` | `discussion`, `comment` |  |
| `issue_comment` | `issue`, `comment` |  |
| `issues` | `issue` | `comment`, `related_issue` |
| `label` | `label` | `issue`, `pull_request`, `discussion` |
| `merge_group` | `merge_group` |  |
| `milestone` | `milestone` | `issue`, `pull_request` |
| `pull_request` | `pull_request`, `number` |  |
| `pull_request_review` | `pull_request`, `review` |  |
| `pull_request_review_comment` | `pull_request`, `comment` |  |
| `pull_request_review_thread` | `pull_request`, `thread` |  |
| `push` | `ref`, `commits` |  |
| `release` | `release` |  |
| `status` | `sha`, `state`, `context` |  |
| `workflow_dispatch` | `inputs`, `workflow` |  |
| `workflow_job` | `workflow_job` |  |
| `workflow_run` | `workflow_run`, `workflow` | `deployment` |

Any other event, such as `ping`, `star` or `team`, keeps the type its header names. A
filter on that type also matches a signed body of another event resent under that name.
Dedupe stops that resend only when the genuine delivery started a run. A delivery that
matched no trigger leaves no record, so the same body under another name can still start
one.

Two deliveries with the same body are one event, so they start one run. Most bodies hold
object IDs, timestamps or commit SHAs that differ from one event to the next. A
`workflow_dispatch` or `repository_dispatch` body has no ID of its own, so two dispatches
with identical inputs can have identical bodies, and then the second starts no run. Dedupe lasts as long as the Temporal
namespace keeps the closed dispatch, which is its retention period.

## webhook, profile genericHMAC

Any sender that signs as [Standard Webhooks](https://www.standardwebhooks.com/) specifies
posts to the same path. Standard Webhooks libraries sign this way.

| Header | Holds |
|---|---|
| `webhook-id` | Required. Becomes `event.id`. |
| `webhook-timestamp` | Required. The time of sending, in Unix seconds. |
| `webhook-signature` | Required. `v1,` and the base64 HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<body>` with one of the keys. Several signatures may be separated by spaces. |

A key is the Secret's value as it is. A value that starts with `whsec_` is a Standard
Webhooks secret. Its key is the bytes that the base64 after the prefix decodes to. If
the part after the prefix is empty or not base64, as in `whsec_whsec_...`, every delivery
to the source gets a 503 and the server logs the Secret and key names.

The server refuses a delivery whose timestamp is more than five minutes from its clock.
The signature covers the ID, so a replay of a signed delivery has the same `event.id`
and starts no second run.

| Field | Value |
|---|---|
| `event.id` | The `webhook-id` header |
| `event.source` | `<namespace>/<source>` of the EventSource |
| `event.type` | The body's `type` field |
| `event.data` | The whole body, which must be JSON |
| initiator | The body's `initiator` field, available to steps as `run.initiator`. The sender chose it, so `run.initiatorSystem` is empty and a task whose policy sets `excludeInitiator` fails with `InitiatorUnmapped` |

## webhook, profile alertmanager

Prometheus Alertmanager posts each notification for an alert group to the same path, with
`Authorization: Bearer <token>`. The token is checked as on a `direct` source: one of the
keys in `secretRef`, or a Kubernetes token from an identity allowed to `create`
`eventsources/events` on the source. `secretRef` is optional here.

| Field | Value |
|---|---|
| `event.id` | A hash of the body's `groupKey` and `status`, and the `fingerprint` and `startsAt` of each alert whose own `status` is the group's |
| `event.source` | `<namespace>/<source>` |
| `event.type` | `alertmanager.firing` or `alertmanager.resolved`, from the body's `status` |
| `event.subject` | The body's `groupKey` |
| `event.data` | The whole body: `event.data.alerts`, `event.data.commonLabels`, `event.data.commonAnnotations` and so on |
| initiator | None. `run.initiator` and `run.initiatorSystem` are empty, even for a Kubernetes token, so a task whose policy sets `excludeInitiator` fails with `InitiatorUnmapped` |

One notification is one event, for the whole group. The ID names the group's status and the
alerts in that status. For a firing group, those are the alerts still firing. Alertmanager
repeats an unchanged group every `repeat_interval`, and the repeat has the same `event.id`,
so it starts no second run. Each of these gives a new ID:

- An alert joins the group.
- An alert resolves while the group still fires. With `send_resolved: true`, the resolved
  alert stays in the next notification with its own `status` of `resolved`, and the ID
  leaves it out at once. The repeat after that, without the alert, has the same ID.
- The group resolves.
- An alert fires again, with a new `startsAt`.

A notification whose ID the gateway has already seen is a duplicate. So a group that goes
from alert A, to A and B, and back to A, starts no run on the last step.

Dedupe lasts only as long as the Temporal namespace keeps the closed dispatch, which is its
retention period. A repeat does not extend it. A group that fires for longer than the
retention starts a new run at its first repeat after the retention ends, about once per
retention period. Keep `repeat_interval` shorter than the retention, or every repeat
starts a run. For example, with a 72h retention, a `repeat_interval` of `4h` triages a
group that never resolves about every three days.

`max_alerts` caps the alerts in the body. Alertmanager keeps the first ones and puts the
count it dropped in `event.data.truncatedAlerts`, so an alert past the cap changes no ID.

The body needs a `groupKey` and a `status` of `firing` or `resolved`, or the delivery gets
400.

Alert labels and annotations can hold text from any workload. Pass them to an agent in
`data`, never in `message`.

To wait for the group to resolve, key the source on the group:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: alertmanager
  namespace: team-a
spec:
  webhook:
    profile: alertmanager
  correlation:
    keys:
      group: ${{ event.data.groupKey }}
```

## direct

A caller posts a structured CloudEvent to `POST /v1/events/<namespace>/<source>` with
`Authorization: Bearer <token>`. The token is one of these:

- The value of one of the keys in the source's `secretRef`, when it has one.
- A Kubernetes ServiceAccount token for the server's event audience (the chart's
  `server.eventTokenAudience`, `kworkflow` by default), from an identity allowed to `create`
  `eventsources/events` on the source by name. One of the cluster's ServiceAccount signing keys must
  have signed it, and it must be at most 8 KiB. A token from an authentication webhook or an
  OIDC issuer gets 401. A token for the audience signed with a key the server
  hasn't loaded yet gets 503, and the server loads new keys within 5 minutes. A workload gets one from a projected ServiceAccount token volume with
  that audience. Grant access with a Role in the source's namespace whose rule has
  `apiGroups: [kworkflow.dev]`, `resources: [eventsources/events]`,
  `resourceNames: [<source>]` and `verbs: [create]`.

```json
{
  "specversion": "1.0",
  "id": "deploy-checkout-2026-11-08-01",
  "source": "ci/checkout",
  "type": "deploy.requested",
  "subject": "checkout",
  "initiator": "alice",
  "data": {"service": "checkout", "version": "1.4.2", "changelog": "Fix the retry loop"}
}
```

`id`, `source` and `type` are required. The gateway dedupes on `source` plus `id`.
A payload that is not JSON can go in `data_base64`, as CloudEvents specifies, in place of
`data`. The gateway decodes it and reads the bytes as it reads a Kafka message body: `event.data` is the
parsed JSON when the bytes are JSON, and a string otherwise. It ignores `datacontenttype`, so `text/plain`
bytes `1.10` become the number 1.1. An event with both `data` and `data_base64` (a `data` of `null` counts as
none), with a `data_base64` that is not base64, or with bytes that are not valid UTF-8, such as an
image, gets a 400. A NATS message or Kafka record like that goes to the dead-letter subject or topic,
or is dropped with a warning when the source has none.
`initiator` is an extension attribute that becomes `run.initiator` for a shared token. For a
Kubernetes token, `run.initiator` is the authenticated identity, such as
`system:serviceaccount:team-a:ci`, whatever the body says, and `run.initiatorSystem` is
`kubernetes`. For a shared token, `run.initiatorSystem` is empty. `excludeInitiator` matches a
Kubernetes identity with each responder's `kubernetes` account. A shared-token sender chose
the initiator, so a task whose policy sets `excludeInitiator` fails with `InitiatorUnmapped`.
The same holds for the `initiator` of a NATS message or a Kafka record. The body is limited to 1 MiB.

## nats

The server reads the stream itself. A message whose body is a structured CloudEvent (JSON
with `specversion`) reads like a `direct` event. Any other message becomes:

| Field | Value |
|---|---|
| `event.id` | `<stream>-<sequence>` |
| `event.type` | The message's subject |
| `event.source` | The stream name |
| `event.data` | The body, parsed when it is JSON and a string otherwise. Bytes that are not UTF-8 become U+FFFD |

## kafka

The server reads the topic itself. A message whose body is a structured CloudEvent reads like
a `direct` event. A binary-mode CloudEvent, with a `ce_specversion` header, takes `id`,
`source`, `type`, `subject` and `initiator` from its `ce_` headers. Any other message becomes:

| Field | Value |
|---|---|
| `event.id` | `<topic>-<partition>-<offset>` |
| `event.type` | The topic |
| `event.source` | The topic |
| `event.data` | The body, parsed when it is JSON and a string otherwise. Bytes that are not UTF-8 become U+FFFD |

## schedule

A tick's event is fixed when the controller reconciles the trigger. It has no `id` and
no `subject`:

| Field | Value |
|---|---|
| `event.type` | `schedule.tick` |
| `event.source` | The trigger's name |
| `event.data.cron` | The source's cron, on a `cron` source |
| `event.data.at` | The source's `at` in RFC 3339, on a one-shot `at` source |

The trigger's `filter` does not apply to ticks. The event holds no fire time, so `input`
can't read it. A step that needs it reads `run.scheduledTime`.

## What the sender gets back

| Status | Meaning |
|---|---|
| 202 | `accepted`. At least one trigger matched or one correlation key had a value, and a durable dispatch starts its runs and delivers it to waiting runs. The body lists the runs as `targets` and the keys' mailboxes as `mailboxes`. Each run and each delivery succeeds or fails on its own, with retries for 24 hours. After that the dispatch drops it, and the worker logs `event dropped` at ERROR and counts it under `kw_dispatch_dropped_total`. The dispatch's history is at most 18 times the start's size, so every start Temporal accepts stays under its 50 MB history limit. A run of a trigger with `concurrency` is listed once it has reached its lane, which may still skip or supersede it. |
| 200 | `duplicate` (the event ID was seen before) or `noMatch` (no trigger matched and no correlation key had a value). The body's `outcome` says which. The gateway evaluates each delivery again, so a `duplicate` body lists the `targets` and `mailboxes` the event matches now, and a redelivery that now matches nothing gets `noMatch` instead of `duplicate`. Either can differ from what the first delivery started when the evaluation differs, for example after a trigger or key changed, a trigger was suspended or deleted, or a trigger was skipped on the evaluation deadline. |
| 400 | The delivery is malformed: a body that is not JSON, a GitHub delivery without `X-GitHub-Event` or whose `X-GitHub-Event` does not match the body's shape, a CloudEvent without `id`, `source` or `type`, or with both `data` and `data_base64`, or a `data_base64` that is not base64 or not UTF-8, or an Alertmanager notification without `groupKey` or a `firing` or `resolved` status. |
| 401 | The signature or token does not match any key, and on a `direct` or `alertmanager` source it is not a valid Kubernetes token for the event audience either. A `genericHMAC` delivery without its `webhook-id`, `webhook-timestamp` or `webhook-signature` header, or with a timestamp more than five minutes off, gets 401 too. Keys compare as exact bytes, so a trailing newline in the Secret breaks every delivery. |
| 403 | A valid Kubernetes token whose identity may not `create` `eventsources/events` on this source. |
| 404 | No such source, or the wrong route for its kind, such as a `direct` source posted to `/hooks/...`. |
| 408 | The body took more than 10 seconds to arrive. |
| 413 | The body is over the limit: `maxBodyBytes` for a webhook, at most 25 MiB, and 1 MiB for `direct`. |
| 431 | The request's headers are over 64 KiB. |
| 503 | Temporal or Kubernetes is unavailable, or a Kubernetes token names a signing key the server hasn't loaded yet, or the source's Secret or all of its listed keys are missing, or the Secret's `kworkflow.dev/event-sources` annotation doesn't list the source, or a `genericHMAC` key is a `whsec_` value that does not decode, or the event didn't reach its durable start within the request's 8 seconds, or external storage is off and the event is itself near or over Temporal's 2 MB limit on a start, or matched too many triggers for it, about 700 when each has its own Workflow and 1.7 KB of inputs, and fewer with a larger event, or the runs of the triggers on one `concurrency` group and key would send that lane more than 2 MiB, such as two runs of a 1 MiB event. Slow reads of the matching triggers' Workflows can cause it. So can one expression call that no deadline stops, such as `matches` on a long string, when it runs far past the 4 seconds of expression time. Then no run starts. Retry after the `Retry-After` header. |

A `noMatch` for an event you expected to start a run usually means the filter is wrong,
the trigger is suspended, or an `input` expression failed. The server's log line
`event matched no trigger` names the triggers whose filter said no, those that failed and those
that are suspended. The server logs a failed `input` expression as `trigger skipped` and counts
it in `kw_trigger_skips_total`.
