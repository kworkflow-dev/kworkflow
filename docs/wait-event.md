# The waitEvent step

Status: implemented in phase 4. This is the design.
[Waiting for events](runtime.md#waiting-for-events) describes the step as built, with its
limits.

## The problem

The phase 4 demo reviews a pull request with an agent, asks a human to approve it, and then
waits for CI to pass on that pull request before it continues. A run could wait for an agent
or a person, but not for an event. The gateway turned each event into new runs and nothing
else, so a `check_suite.completed` delivery could not reach a run already in progress.

Three things make this harder than a signal to a known workflow ID:

- The gateway does not know which runs care about an event. Run IDs are hashes of the source
  and event that started them (`run/<ns>/<trigger>/<hash>`), and a CI event carries no such hash.
- The event can arrive before the run reaches its wait. In the demo, CI often finishes while
  the human is still deciding, hours before the wait starts. Two webhooks sent for one push
  can also arrive in either order.
- The gateway's ack contract allows one durable call per event, and redelivery must stay
  harmless.

The plan closed the race with buffered events and subscriptions written in one Postgres
transaction. The platform has no Postgres, so this design closes it with Temporal alone.

## The answer

Each correlation key value gets its own small Temporal workflow, a mailbox, with a workflow
ID derived from the key. Both sides reach it with Signal-With-Start, which creates the
mailbox or signals the running one in one call. Events go in through `EventDispatch`, and a
waiting run sends a subscription. One workflow history orders both kinds of signal, so the
mailbox sees the second arrival after the first, whichever comes first. The mailbox buffers
an event that arrives first for the source's retention window. A subscription that arrives
first receives the event when it comes.

The run subscribes as early as it can. When the key reads only `input` and `run`, the run
subscribes when it starts, before step one. Events after that point wait in the run's own
signal channel until the step reads them, however long the earlier steps take. So the
mailbox buffer only has to cover the seconds between an event and the start of the run.

This is the single-writer pattern. The subscription list and the event buffer for one key
are state that two actors write, and each must see the other's writes, so one writer per key
is the invariant. A Temporal workflow is that writer with no extra storage. Zeebe's message
correlation has the same shape: a correlation key, a buffer with a time to live, and
subscriptions opened when a process reaches the catch event. That comparison is from memory
of the Zeebe docs and was not checked for this design.

## Example

The demo's pull request review, extended to wait for GitHub Actions to pass on the head
commit. The `EventSource` names a key, and the step names the same key with a value from
the run. [`examples/pr-review/ci.yaml`](../examples/pr-review/ci.yaml) is the version that
shipped.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: github
  namespace: kagent
spec:
  webhook:
    profile: github
    secretRef: { name: github-hook, keys: [current] }
  correlation:
    keys:
      # An event whose expression fails, such as a pull_request event here, has no key.
      commit: ${{ event.data.repository.full_name + '@' + event.data.check_suite.head_sha }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: pr-review
  namespace: kagent
spec:
  humanPolicies:
    reviewers: { users: [alice, bob], separationOfDuties: excludeInitiator, deadline: 48h }
  steps:
    - name: analyze
      agent:
        agentRef: { name: assistant }
        message: Review pull request ${{ input.pr }} and reply with JSON with "risk" and "summary".
        data: { title: "${{ input.title }}" }
        policy: reviewers
    - name: approve
      if: has(steps.analyze.output.data.risk) && steps.analyze.output.data.risk == 'high'
      approval: { policy: reviewers, title: "Merge high-risk PR ${{ input.pr }}?" }
    - name: ci
      timeout: 2h
      waitEvent:
        sourceRef: { name: github }
        correlation:
          key: commit
          value: ${{ input.repo + '@' + input.headSha }}
        filter: >-
          event.type == 'check_suite.completed' &&
          event.data.check_suite.app.slug == 'github-actions' &&
          event.data.check_suite.conclusion == 'success'
        onTimeout: fail
  output:
    ciRun: ${{ steps.ci.output.event.data.check_suite.id }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-opened
  namespace: kagent
spec:
  workflowRef: { name: pr-review }
  sources: [{ eventSourceRef: { name: github } }]
  # A push to the pull request starts a fresh review of the new head commit.
  filter: event.type == 'pull_request.opened' || event.type == 'pull_request.synchronize'
  input:
    pr: ${{ event.data.number }}
    title: ${{ event.data.pull_request.title }}
    repo: ${{ event.data.repository.full_name }}
    headSha: ${{ event.data.pull_request.head.sha }}
```

The `ci` key reads only `input`, so the run subscribes to `mbx/kagent/github/commit/<hash>`
when it starts. A passing check suite that completes during the 48-hour approval waits in
the run, and the step succeeds as soon as it starts.

## Shape in the CRD

`EventSourceSpec` gains `correlation`:

| Field | Meaning |
|---|---|
| `keys` | A map from key name to a template over `event`, checked against `TriggerScope`. It holds 1 to 64 keys. A string result is one key value. A list result gives one value per element, so a `check_suite` with two pull requests reaches both. A failed or empty result gives no key, as a failed trigger filter is a non-match. |
| `retention` | How long the mailbox keeps an event no run has subscribed to. Default and maximum `24h`. A change applies to events that arrive after it. |

`Step` gains `waitEvent` as a third body. The CEL rule on `Step` becomes "exactly one of
agent, approval or waitEvent".

| Field | Meaning |
|---|---|
| `sourceRef` | A `LocalRef` to an `EventSource`, so a run can only wait on sources in its own namespace. |
| `correlation.key` | A key name from that source's `correlation.keys`. |
| `correlation.value` | A template over `input`, `run` and earlier `steps`, at most 8 KiB. It cannot read `event`, so inside a `waitEvent` step `event` means only the incoming event. A trigger maps what a wait needs from the starting event into `input`. |
| `filter` | Optional bare CEL over each incoming event. `event` is the incoming event, as in a trigger filter, and `input`, `steps` and `run` are in scope. |
| `show` | Optional. What the run's chat thread [shows of each event](runtime.md#waiting-for-events): `filter`, `author`, `text`, `link` and `group`, all over the incoming `event`. |
| `asks` | Optional. A template for [what a person can do](stages.md#say-what-a-person-can-do) while the run waits. It reads what `correlation.value` reads, and `arrived`. |
| `now` | Optional. A template for [what the run waits for now](stages.md#say-what-the-run-waits-for-now), shown in place of the description and of `asks` while it has a text. It reads what `asks` reads. `arrived` is every event that came for the key value. |
| `onTimeout` | `fail`, the default, fails the step with `StepTimedOut`. `continue` ends the step with status `timed_out` and lets the run continue. |

The step's `timeout` bounds the wait from when the step starts. `if` works as on any step,
and a skipped wait drops its subscription. Retries do not apply.

The step's output is `{event, events}`. `events` lists every matching event that had arrived when the step
ended, in order, and `event` is the first. Each is `{id, source, type, subject, data}`, the same map a
trigger's `input` expressions read as `event`, so trigger mappings copy over unchanged. After
a `continue` timeout the output is `{events: []}`, and `steps.ci.status == 'timed_out'` tells the two
cases apart. [Waiting for events](runtime.md#waiting-for-events) has the limits.

`ir.Step` gains `WaitEvent *ir.WaitEventStep` with `json:",omitempty"`. Without the tag every
existing definition's digest changes, which `TestExamplesCompileToKnownDigests` catches. The
compiler marks the step `Early` when `correlation.value` reads no `steps`, from the AST walk
that `checkScope` already does. The compiler does not read the `EventSource`, so `Compile`
stays a pure function. The workflow reconciler reports `Compiled=False` when the source or
the key name does not exist, because otherwise the run waits until its timeout for an event
that cannot come.

## Correlation

| | Search attribute query, then signal | Deterministic run ID | Mailbox per key with Signal-With-Start | Temporal Updates |
|---|---|---|---|---|
| Ack contract | Holds if `EventDispatch` runs the query | Holds | Holds. `EventDispatch` adds one signal per key. | Holds if `EventDispatch` sends them |
| Race | Open. Visibility is eventually consistent, and an event before the wait has nowhere to go. | Open. Signalling a run that does not exist yet fails. | Closed by one history per key | Open. An update needs the target running with its handler registered. |
| Redelivery | Run dedupes by event ID | Run dedupes by event ID | Mailbox and run both dedupe by event ID | Update ID dedupe, within one run only |
| Fan-out to several runs | Yes | No. One run per key per trigger. | Yes. The mailbox signals each subscriber. | Yes, with a lookup |
| History | Run gets correlated events | Run gets correlated events | Run gets correlated events. The mailbox holds events for its key. | Like the mailbox |
| New parts | A query per event and a visibility dependency | A trigger field that fixes run IDs and drops event-ID dedupe | One workflow type and two activities | One workflow type, plus a second delivery path |

The mailbox wins because it is the only option that closes the race, and the race is the
phase 4 exit criterion. A search attribute registry also needs a buffer for events that
arrive first, and that buffer needs one writer per key, which is the mailbox. Updates were a
candidate for the subscribe call, because Update-With-Start could return the buffered events
in its reply. But then the run receives events two ways, in the reply and in later signals.
With signals only, every event takes the same path. Updates also block on a worker, while a
signal lands in history with no worker running.

`EventMailbox_v1` holds this state:

```go
type MailboxState struct {
	Retention   time.Duration   // for a carried event with no retention of its own
	Events      []BufferedEvent // ID, accept time, retention and the event map, oldest first
	Subscribers []Subscriber    // run workflow ID and run ID, step name, and Until
}
```

It handles three signals:

- `event` drops a known event ID, appends the event, and forwards it to each subscriber.
- `subscribe` adds one subscriber and forwards every buffered event to it in one signal. For a
  subscriber that the mailbox has, it only changes `Until`
  (`TestMailboxSendsASubscriberItHasNothingAgain`).
- `unsubscribe` removes one subscriber.

A stage that the run comes back to keeps its subscription between visits, and never takes an event twice, as
[Stages](runtime.md#stages) describes. Different waits can take the same event. A feed skips only the event that
started the run and repeats of events it already holds. A wait that starts while the run
holds a feed for its mailbox key value joins that feed and reads it from its first event.
Early waits do, and so do waits in parallel branches, forEach items whose values render the
same, and a wait that runs while an early wait or an earlier stage on the key is still subscribed. A forEach's
early waits subscribe when the forEach starts, and the forEach's timeout ends their
`Subscribe` calls too. When the values of one wait come to more than 1.5 MiB for all items, each item
subscribes when its wait starts, and misses an event that came more than `retention` before that. The run drops a feed when its last wait ends, or in a graph when no wait can come back to it.
A wait that starts after that gets a new feed, and `subscribe` forwards the whole buffer to
it again. So two waits whose filters accept the same event can both match it.
`TestTwoWaitsOnOneKeyCanMatchTheSameEvent` covers the run's side of both cases. The "event
then subscribe" case of `TestMailboxDeliversInEitherOrder` covers the mailbox forwarding its
buffer to a new subscriber.

To keep sequential waits apart, add
`(!has(steps.<earlier>.output.event) || event.id != steps.<earlier>.output.event.id)` to the
later wait's filter. The run evaluates a filter when it tests events, with the step outputs
it has then. The `has()` test covers an earlier wait that was skipped or that timed out
with `onTimeout: continue`, whose output has no `event`. Without it the filter fails on every
event, and the later wait times out. That doesn't work across parallel branches, which can't read each other's
steps, or for the items of one forEach step. There, give the waits filters that no one event
passes, such as a test on `item` or `index` for forEach items, or wait on different keys or
key values.

A forward is `SignalExternalWorkflow` with the signal name `kw-wait-event` and the payload
`{step, events}`. A forward fails to a closed run, or to a run that has taken Temporal's
limit of signals per execution, 10000 by default. The mailbox then drops that subscriber. It
also drops a subscriber past its `Until`, which is the subscription time plus the timeouts of
the steps up to and including the wait, each agent step's timeout counted once per attempt
with the longest waits between them,
plus the `Subscribe` activity's 24-hour schedule-to-close timeout. `waitBound` in
`internal/engine/waitevent.go` sums the step timeouts from the definition, and `subscribe`
adds the 24 hours. Inside a fan-out, the bound is the fan-out's deadline instead.

The mailbox completes when it has no subscribers and every event is past the retention it
arrived with. It drains its signal channels before it returns. Temporal also rejects a
completion while a new signal is pending and runs another workflow task, so the mailbox
handles a signal that races the close. A Signal-With-Start after the close starts a new
mailbox, because its ID reuse policy allows duplicates. The mailbox continues as new when
Temporal suggests it and carries `MailboxState` across.

The gateway adds no new call to Temporal. It already evaluates trigger filters, and it now
also evaluates the source's `correlation.keys`, which are pure CEL. Each key value becomes a
delivery to `mbx/<ns>/<source>/<key>/<ids.Short(value)>`. `DispatchInput` gains
`Mailboxes`, and `EventDispatch` delivers to all of them from one `DeliverAll` activity
with the same day-long retry as `StartRuns`. It schedules `DeliverAll` before any
`StartRuns`, so a run waiting in a `waitEvent` step gets the event without waiting for
the dispatch's runs to start. Each delivery is Signal-With-Start, and the
mailbox drops a repeated signal as a duplicate.

On the run side, `Subscribe` is an activity, because workflow code cannot Signal-With-Start.
A repeated `Subscribe` changes nothing but `Until`, because the mailbox has sent this subscriber everything
it holds. A run that was reset has a new Temporal run ID, so it gets the buffer again, and the run dedupes
it. A wait starts waiting once its `Subscribe` succeeds. A wait that shares a mailbox
with a wait whose `Subscribe` is still running waits for that one. When that `Subscribe`
fails after its 24 hours of retries, the wait that sent it fails. The first wait that joined
it sends one new `Subscribe` for every wait still on the mailbox, with the latest `Until` any
of them needs, and the other joined waits wait for that one. A joined
wait whose parallel or forEach times out or is cancelled ends at once. The `Subscribe` it
joined goes on for the other waits, and so does one it sent for them after a failure.
`unsubscribe` is a plain `SignalExternalWorkflow` that the run sends when the step
ends and, in a disconnected context, when the run ends. Every operation on both sides is safe
to repeat. The `Until` and failed-forward rules clean up after a run that was terminated
without unsubscribing.

## The race

The mailbox history orders `event` and `subscribe`, and both orders deliver the event once:

| Order | What happens |
|---|---|
| Event, then subscribe | The mailbox buffers the event, and `subscribe` forwards it. |
| Subscribe, then event | `subscribe` forwards nothing. `event` forwards to the new subscriber. |
| Both in one workflow task | Temporal records them in order, so one of the rows above applies. |

In the run, events for every subscribed step arrive on one signal channel. The interpreter
moves them into a per-step list keyed by event ID, so it ignores a repeated forward. The list
starts with the run's own starting event ID, so a run started by a `check_suite` event does
not match itself. When the step starts, it evaluates `filter` against the list in arrival
order, in a local activity like every other expression, so history records the result. When none
matches, it waits on the channel with the step's timer. When some match, the step ends with
all of them. With `collectFor` it first waits for a second timer.

A mailbox loses any event older than `retention` when the subscription arrives. With an early
subscription that gap is only the time between the event and the start of the run. With a
key that reads `steps`, the gap runs from the event to the step, so the step misses a CI
result that came more than `retention` before it and waits until its timeout. The compiler
cannot fix that case, so the docs tell authors to prefer keys from `input`.

## Events that start runs and resume them

One event can do both. The gateway computes trigger targets and correlation keys from the
same normalized event and puts both in one `DispatchInput`, so the ack still follows one
`StartWorkflow(EventDispatch)`. The order inside `EventDispatch` does not matter, because a
run it starts subscribes and receives any buffered event. `Outcome` is `noMatch` only when an
event has no target and no key. An event with only keys is `accepted`, and `Result` gains
`mailboxes` next to `targets`. `EventDispatch` fails only when nothing in it succeeded.

## Replay and versioning

`TestReplayRecordedHistories` replays the recorded `wait_event_v1` and `event_mailbox_v1`
histories.

## Off-the-shelf check

| Considered | Verdict |
|---|---|
| Temporal Signal-With-Start | Used. It is the create-or-signal call for workflows keyed by an entity. |
| Temporal Updates and Update-With-Start | Rejected for delivery and subscription, see Correlation. Still used for human tasks. |
| Temporal batch signal by visibility query | Rejected. It is asynchronous, depends on visibility lag, and is built for operator actions, not one event at a time. |
| Temporal Nexus | Does not apply. It calls across namespaces and offers no correlation or buffering. |
| CloudEvents | The core spec has no correlation attribute. `subject` is an ordinary field a `keys` expression reads, so nothing new goes on the envelope. The gateway drops extension attributes, such as the partitioning extension's `partitionkey`, so a sender puts such a key in `data`. |
| Argo Events with an Argo Workflows `resume` trigger | The sensor names the workflow to resume, which is the deterministic ID option without a buffer. The plan also decided against Argo Events. |
| Knative Eventing triggers | Route events to services by attribute and hold no state for a waiting process. |
| Zeebe message correlation | The precedent for this design, not a dependency. |

Nothing off the shelf correlates an event with a waiting Temporal workflow. The custom part
is one workflow type built from Temporal's own calls.

## Observability

The rules in [Metrics](operations.md#metrics) hold. No label carries a key value or an ID.

| Signal | Change |
|---|---|
| `kw_steps_total` | `kind` gains `wait_event`. `status` reads `succeeded`, `skipped`, `timed_out`, `failed` or `canceled`. A step that times out has the `failure_type` `StepTimedOut`, even with `onTimeout: continue`. |
| `kw_correlated_events_total` | New counter with `namespace`, `source`, `key` and `outcome`. `outcome` is `forwarded` (at least one subscriber), `buffered` (none), `duplicate` or `dropped`. A full mailbox drops the buffered event that expires soonest, the oldest on a tie, and it does not keep an event that alone is over the byte cap. Each drop counts as `dropped`, in addition to the arriving event's own outcome. The mailbox emits it through the replay-safe workflow metrics handler. |
| `kw_event_waits_open` | New gauge of runs with `KwWaitKey` set, counted on each server scrape like `kw_human_tasks_open`. |
| `kw_event_waits_overdue` | New gauge of open waits past `KwDeadline`. A value that stays above zero means the worker is down. |
| `kw_events_total` | No new outcome. `noMatch` now means no trigger and no key. |
| Search attributes | While a run waits it upserts `KwStep`, `KwKind=wait_event`, `KwDeadline` and the new Keyword `KwWaitKey`, the mailbox ID, and clears them when the step ends. The inbox queries filter on `WorkflowType = 'HumanTask_v1'`, so these runs do not appear there. Mailboxes set `KwNamespace`. |
| Logs | Mailbox lines carry `WorkflowID=mbx/...`, `event` and the target `run`, so `{namespace="kworkflow", container="worker"} \| json \| run=~"run/team-a/review/.*"` finds every event forwarded to one run. |
| Traces | The Temporal interceptor carries trace context through signals, so an event's trace runs from the gateway through `DeliverAll` and the mailbox to the forward. The waiting run stays in the trace of the event that started it. |

## Tests

| Layer | Test |
|---|---|
| Compiler | Scope errors in `filter` and `value`. `Early` set exactly when `value` reads no `steps`. The example digest unchanged. |
| Gateway | A key from a matching event, no key on an expression error, one delivery per list element, `noMatch` only with no target and no key, and a starting event that also carries keys. |
| Mailbox, time-skipping suite | Event then subscribe, subscribe then event, a duplicate event ID forwarded once, two subscribers both forwarded to, an event past retention not forwarded, each event kept for the retention it arrived with, a forward to a closed run dropping the subscriber, idle completion, and continue-as-new keeping state. |
| Run, time-skipping suite | A matching event before the run starts, after the start but before the step, and during the step. A non-matching event followed by a match. A timeout with `fail` and with `continue`. A skipped step unsubscribing, and the starting event not matching itself. |
| Replay | The four existing histories, then the two new ones. |
| Real Temporal, e2e | `TestWaitEventRace` posts a signed `check_suite.completed` and a `pull_request.opened` through the real gateway handler in each order, then both at once 20 times. Every run completes with exactly one `ci` event. It also sends an event while a mailbox is closing, which must not be lost. This is the phase 4 "race tests pass in both orders" criterion. |
| Real kagent, e2e | `TestEventToAgentToHuman` gains a last phase. After the approval, a new `send-github-check-suite.sh` posts the CI result. The run completes, and the test asserts that `kw_correlated_events_total` and `kw_steps_total{kind="wait_event"}` moved. |

## Decisions

These were decided on 2026-11-10.

1. **A wait accepts a matching event that arrived before the run started**, within
   `retention`. Waits are for facts that stay true, such as "CI passed on this commit". For
   a condition that can change, such as a full disk, a workflow checks the state directly in
   an agent step instead of waiting for a later signal that could be lost or stale. So there
   is no `since: runStart` option.
2. **`retention` defaults to its 24-hour maximum.** Losing an event costs a run. An idle
   mailbox only costs clutter in Temporal's UI, which is for debugging.
3. **Inside a `waitEvent` step, `event` means only the incoming event.** The filter reads it
   as a trigger filter does, and `correlation.value` cannot read `event` at all. A trigger
   maps what the wait needs from the starting event into `input`, as the example does with
   `repo` and `headSha`. That needs no new variable name and shadows nothing. The compiler's
   error for `event` in `correlation.value` says to map it into `input`.
4. **The demo keys on the commit**, which works for pull requests from forks. Its trigger
   also starts on `pull_request.synchronize`, so each push gets a fresh review. A run for an
   older commit ends at its timeout.
