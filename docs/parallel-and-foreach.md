# The parallel and forEach steps

Status: implemented in phase 4. This design builds on [`wait-event.md`](wait-event.md).

## The problem

Before phase 4, a run was one list of steps that the interpreter ran one at a time. Phase 4
adds two ways to do work at once:

- `parallel` runs a few different lists of steps side by side, such as a security review
  and a docs review of one pull request.
- `forEach` runs one list of steps once per item of a list, such as review, approve and
  wait for CI on each pull request of a release.

The phase 4 exit criterion is "a 50-branch fan-out respects limits". The limits protect
kagent, which gets one session per agent step, and the run's Temporal history, which
records every step of every item. A fan-out also keeps what a sequential run guarantees.
Replay gives the same commands, child workflow IDs are unique, every human task is its own
`HumanTask_v1` workflow, and a CI event that arrives early still reaches its wait.

## The answer

Both are new kinds of `Step` that hold lists of `agent`, `approval` and `waitEvent` steps.
Those inner steps cannot hold another `parallel` or `forEach`. The run interprets each
branch or item in its own workflow coroutine (`workflow.Go`), with the same step loop as a
top-level step, so there is no new workflow type. A `forEach` caps how many items run at
once with `workflow.NewSemaphore`, and refuses a list longer than 200 items.

The structure copies AWS Step Functions' `Map` and `Parallel` states: nested steps, a
concurrency cap, and a result list in item order. The failure default copies GitHub Actions'
`fail-fast`, which defaults to `true`. The loop variable is `item`, as in Serverless
Workflow's `for` task and Argo Workflows' `withItems`.

## Example

A release lists its pull requests in one CloudEvent. Each pull request gets an agent review,
an approval when the agent flags a high risk, and a wait for CI on its head commit. At most
five are in flight at once. A pull request that fails does not stop the others, and a
summary step reads every result.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: release-review
  namespace: kagent
spec:
  humanPolicies:
    reviewers: { users: [alice, bob], separationOfDuties: excludeInitiator, deadline: 48h }
  steps:
    - name: reviews
      timeout: 72h
      forEach:
        items: ${{ input.prs }}       # [{number, title, repo, headSha}, ...]
        concurrency: 5
        onFailure: continue
        steps:
          - name: analyze
            retry: { maxAttempts: 2 }
            agent:
              agentRef: { name: assistant }
              message: Review pull request ${{ item.number }} and reply with JSON with "risk" and "summary".
              data: { title: "${{ item.title }}" }
              policy: reviewers
          - name: approve
            if: has(steps.analyze.output.data.risk) && steps.analyze.output.data.risk == 'high'
            approval: { policy: reviewers, title: "Merge high-risk PR ${{ item.number }}?" }
          - name: ci
            timeout: 2h
            waitEvent:
              sourceRef: { name: github }
              correlation: { key: commit, value: "${{ item.repo + '@' + item.headSha }}" }
              filter: >-
                event.type == 'check_suite.completed' &&
                event.data.check_suite.conclusion == 'success'
    - name: summary
      agent:
        agentRef: { name: assistant }
        message: Write release notes from the review results in the JSON data below.
        data: { results: "${{ steps.reviews.output.items }}" }
  output:
    notReady: ${{ steps.reviews.output.items.filter(i, i.status != 'succeeded').map(i, i.item.number) }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: release-cut
  namespace: kagent
spec:
  workflowRef: { name: release-review }
  sources: [{ eventSourceRef: { name: release-train } }]
  filter: event.type == 'release.cut'
  input:
    prs: ${{ event.data.prs }}
```

The `ci` key reads only `item`, so the run subscribes all of the release's commits when
`reviews` starts. A pull request queued behind the five in flight still receives a CI result
that arrived while it waited for a slot. The full demo is
`examples/release-review/workflow.yaml`, and `test/e2e/send-release-cut.sh` sends its event.

A `parallel` step lists branches. Steps inside a branch run in order, and the branches run at
the same time:

```yaml
    - name: checks
      parallel:
        branches:
          - steps:
              - name: security
                agent: { agentRef: { name: security-reviewer }, message: "Review ${{ input.pr }}" }
          - steps:
              - name: docs
                agent: { agentRef: { name: docs-reviewer }, message: "Review ${{ input.pr }}" }
              - name: docsSignoff
                approval: { policy: reviewers, title: "Docs for ${{ input.pr }} OK?" }
    - name: merge
      if: has(steps.security.output.data.ok) && steps.security.output.data.ok && steps.docsSignoff.status == 'succeeded'
      approval: { policy: reviewers, title: "Merge ${{ input.pr }}?" }
```

## Shape in the CRD

`Step` gains `parallel` and `forEach`, and its CEL rule becomes "exactly one of agent,
approval, waitEvent, parallel or forEach". `if` and `timeout` apply to the whole fan-out.
`retry` is rejected on a fan-out step and stays on the inner steps.

| Field | Meaning |
|---|---|
| `parallel.branches` | 2 to 50 branches. Each branch is `{steps: [...]}`, with at least one step. |
| `parallel.onFailure` | `fail` (the default) or `continue`. |
| `forEach.items` | A template that returns a list, evaluated once when the step starts. More than 200 elements fails the step with `TooManyItems`. An empty list succeeds with no items. |
| `forEach.concurrency` | How many items run at once. Default 5, minimum 1, maximum 50. The compiler checks the range too, for callers that skip the API server. |
| `forEach.steps` | The body, at least one step, run once per item in order. |
| `forEach.onFailure` | `fail` (the default) or `continue`. |

Branches have no names, because step names are already unique across the workflow.
`listType=map` covers one list only, so the compiler checks inner names against every other
step name.

**Nesting is one level.** The inner steps are a new type, `LeafStep`, which holds `name`,
`description`, `if`, `timeout`, `retry` and exactly one of `agent`, `approval`, `waitEvent` or `workflow`.
`Step` embeds `LeafStep` inline and adds the two fan-out bodies. A Kubernetes structural schema
has no `$ref`, so the API server cannot validate a recursive `Step`. With controller-gen
v0.23.0, the version the README pins, a `Step` with a field `[]Step` generated `items: {}`, an
empty schema with no type, which the API server either refuses or uses to drop the nested
fields.

`ir.Step` gains `Parallel *ir.ParallelStep` and `ForEach *ir.ForEachStep`, both with
`json:",omitempty"`, so the example digests in `TestExamplesCompileToKnownDigests` stay the
same. The IR type may nest. Only the CRD and the compiler hold the depth at one. The compiler
copies `concurrency` into the IR with its default applied, so a later change to the default
cannot change a run in flight.

```go
type ParallelStep struct {
	Branches          [][]Step
	ContinueOnFailure bool
}

type ForEachStep struct {
	Items             string
	Concurrency       int
	Steps             []Step
	ContinueOnFailure bool
}
```

## Expressions and scope

`expr` gains two root variables, `item` and `index`, which the compiler allows only inside a
`forEach` body. A fixed name keeps one CEL environment for every definition.

| Where | Reads |
|---|---|
| A step inside a branch | `input`, `event`, `run`, the steps before the `parallel`, and the earlier steps of its own branch. Steps in other branches run at the same time, so they are out of scope. |
| A step inside a `forEach` body | The same, plus `item`, `index`, and the earlier body steps of its own item. |
| `forEach.items` and a fan-out's `if` | `input`, `event`, `run` and the steps before the fan-out. |
| Steps after a `parallel` | Each inner step by its own name, as `steps.<name>`. Each ran at most once. |
| Steps after a `forEach` | `steps.<forEach>.output.items`. The body's step names ran once per item, so they are out of scope. |

A `forEach` output is a list in item order, whatever order the items finished in:

```yaml
items:
  - item: {number: 41, ...}             # the element of forEach.items
    index: 0
    status: succeeded                   # succeeded, failed, timed_out or skipped
    steps:
      analyze: {status: succeeded, output: {text: ..., data: {...}}}
      approve: {status: skipped, output: {}}
      ci: {status: succeeded, output: {event: {...}}}
```

A `parallel` step's output is `{}`, and its inner steps hold the results. When its `if`
skips a `parallel`, each inner step records `skipped`, so a later read of `steps.security`
does not fail on a missing key.

An item reads `timed_out` or `skipped` only after the `forEach` itself
[times out](#when-a-fan-out-times-out).

`StepStatus` gains `failed` and `canceled`. With `onFailure: continue`, a later step can see
a failed step.

## Failure and cancellation

| `onFailure` | When a branch or item fails |
|---|---|
| `fail` (default) | The fan-out cancels every running branch or item, starts no queued item, waits for the cancellations to finish, and fails with the first failure. The run then fails. |
| `continue` | The others run to their end and the fan-out step succeeds, unless it [times out](#when-a-fan-out-times-out). Each item records `failed` or `succeeded`, and each inner step of a branch records its own status. |

A failure is anything that fails a top-level step: an agent error after its last attempt, a
rejection or a missed approval deadline without `onReject: continue`, any missed human deadline
with `onDeadline: fail`, or
a `waitEvent` timeout with `onTimeout: fail`. An item cancelled from outside the run, such
as a child cancelled in the Temporal UI, fails with `StepFailed`, so `onFailure: fail`
cancels the rest.

Each branch or item runs under a context from `workflow.WithCancel`. Cancelling it requests
cancellation of the child workflows it started. `AgentStep` children set
`WaitForCancellation`, so the fan-out does not return while kagent is still cancelling an
agent task. A cancelled `waitEvent` unsubscribes in a disconnected context. A step
cancelled this way records `canceled`. A queued item checks for cancellation once it has a
slot, because the SDK's `Acquire` takes a free slot before it checks.

### When a fan-out times out

A fan-out's own `timeout` cancels everything inside it, starts nothing more, and waits for
the agent steps to cancel their kagent tasks and for the human tasks to close. With
`onFailure: fail`, the step then fails with `StepTimedOut`, and so does the run. With
`onFailure: continue`, the step's status is `timed_out`, it keeps every result, and the run
goes on:

| When the timeout came | The item | Its steps |
|---|---|---|
| The item had ended | `succeeded` or `failed`, as it was | As they were |
| The item was running | `timed_out` | The finished ones keep their results, the running one reads `timed_out`, and the later ones `skipped` |
| The item had not started | `skipped` | `skipped` |

The steps in a `parallel`'s branches follow the same table. A branch has no status of its own.

An item can still end by itself while the fan-out stops, such as when its agent's opening
fails. It then keeps the result it ended with. An approval that the inbox accepted before the
timeout counts, even when its audit line was not yet written. The answer to an agent's question
doesn't reach the agent after the timeout, so that step reads `timed_out`. A result over the
[size limit](#limits) still fails the run with `ResultTooLarge`.

**`timed_out` doesn't mean that nothing happened.** The step polls kagent every 5 seconds, so
an agent that finished just before the timeout can read `timed_out`, without its reply. Any
agent may also have done part of its work before the cancel. Before a later step or another
run repeats an item, have it check what is already there, such as an open pull request on the
item's branch.

A later step can't assume that every item was tried. Test for `succeeded`, because a test for
`failed` misses the items that timed out or never started. In a stage, `next` can branch on
the timeout:

```yaml
next:
  - when: steps.reviews.status == 'timed_out'
    to: triage
  - to: publish
```

### When the run is cancelled

Cancelling the run also cancels everything inside a fan-out. The fan-out step and the run
then end as `canceled`, and the run doesn't count as failed. If the timeout and the cancel
reach the worker in the same workflow task, the cancel wins. If the cancel arrives after the
fan-out has started to time out, the run still ends `Canceled`, but `kw_steps_total` counts
the step as `timed_out`.
When an item fails under `onFailure: fail` and the run is cancelled while the other items
are still stopping, the run ends `Canceled` and its error doesn't name the item's failure.
`TestCancellingARunDuringAFanOutIsNotATimeout`, `TestCancellingARunAsItsForEachEnds` and
`TestACancelledRunEndsCanceled` check these cases on a Temporal server.

Nothing retries a failed item as a whole. Step Functions' `Retry` on an inline `Map` retries
every iteration, so an agent review that already passed would run again.

## Limits

| Limit | Value | Enforced by |
|---|---|---|
| Nesting | One level | The CRD schema |
| Branches per `parallel` | 50 | CRD `MaxItems` |
| Items in flight per `forEach` | `concurrency`, default 5, at most 50 | CRD `Maximum`, then the semaphore |
| Items per `forEach` | 200 (`ir.MaxItems`) | The interpreter, inside the local activity that evaluates `items`, so history never records a refused list |
| In flight per run | 50 | Top-level steps run one at a time, so one fan-out is active at once |
| Calls to kagent across runs | Worker activity slots | The worker flag `--max-concurrent-activities` (chart value `worker.maxConcurrentActivities`), unset by default |
| Open agent sessions across runs | Not capped yet | [Roadmap](../ROADMAP.md) |

The caps live in the definition, not in worker flags. A worker flag that changed how many
coroutines start before one blocks would change the order of commands, and an open run would
fail replay after a restart with a new value. Activity slots only delay an activity and
change no command, so they are the safe place for a cluster-wide limit on kagent calls.
They bound calls in flight, not open sessions, because an agent task returns as soon as it
is opened and its polls hold no slot between attempts.

**Why 200 items.** Temporal warns at 10,240 events or 10 MB of history and fails at 51,200
events or 50 MB. The example's body costs at most 38 to 40 events per item (see
[Measured events per item](#measured-events-per-item)). At 200 items that is about 8,000
events. 200 is the largest round number that keeps this worst case about 20% under the
warning. The first cap, 256, reached 9,800 to 10,280 events. A
body with an agent retry or more steps costs more per item.

For agents with long replies, payload size limits the fan-out first. Temporal fails a
payload over 2 MB. The run's `RunResult` carries every item's outputs, so without
[external storage](operations.md#large-payloads), 200 replies of 8 KB fail the run with
`ResultTooLarge` at the item that passes 1.5 MiB, and no further item starts. External
storage moves large payloads out of history. Without it, keep agent replies short in a
large `forEach`.

Temporal also limits one execution to 2,000 pending activities, child workflows, signals
and cancellation requests. A run has at most 50 children in flight, and at most 200
`Subscribe` activities when a `forEach` starts, one per distinct key.

**Bodies run as coroutines, not child workflows.** A child workflow per item cuts the run's
history to about four events per item. But each child's start event carries a copy of the
scope it reads, so the run's history bytes grow by that scope times the item count, and the
run still records every item's result. Continue-as-new cannot carry in-flight children to
the next run. If 200 items is too few, use one child workflow per batch of 200.

## Determinism and replay

The Go SDK runs workflow coroutines one at a time in a deterministic order, and history
orders the completions they wait on. The design adds no other source of order.

- Each branch and item writes only its own step results map and its own slot in the output
  list. After every branch and item ends, the fan-out merges the maps into the run's
  `result.Steps`. No lock is needed and there is no append order to replay.
- `interpret` and every branch and item call the same `runSteps(ctx, scope, steps)`.
  Top-level steps call it inline, with no coroutine.
- `forEach.items` renders once in the step's own local activity, together with its `if`, so
  history pins the list. Each inner step renders in its own local activity.
- Child workflow IDs carry the index. Inside a `forEach`, an agent attempt is
  `<run>/s/<forEach>/<index>/s/<step>/a<attempt>` and an approval is
  `<run>/s/<forEach>/<index>/s/<step>/h`. Inside a `parallel`, inner step names are unique,
  so the IDs keep the top-level form, `<run>/s/<step>/a1`. A Loki query on
  `WorkflowID=~"run/.*/s/reviews/3/.*"` follows one item.
- `NewSemaphore`, `WithCancel` and `NewWaitGroup` issue no commands of their own. Each
  coroutine records its own outcome and cancels its siblings, so no `Selector` is needed.

`TestReplayRecordedHistories` replays `for_each_v1` and `for_each_review_v1` from
`internal/engine/testdata`. The second replays a `parallel` and a `forEach` with an approval
and a CI wait in every item.

## Humans in branches and items

Each approval and each agent question is one `HumanTask_v1` workflow, and the child IDs make them unique
per item. The inbox needs no new search attribute. `KwStep` keeps the inner step name, so a filter by
step lists every item's task together, and the `KwAssignees` and `KwDeadline` queries are
unchanged. `TaskMemo` gains `item`, the index, which the inbox shows next to the step.
`kw_human_tasks_total` counts each item's task under the inner step name, with no item
label.

A person tells the tasks apart by the title or the `body`. The compiler rejects an `approval` inside
a `forEach` when neither reads anything that varies per item, meaning `item`, `index` or an earlier body
step. An agent's question has a fixed title, so the item index in the inbox is what tells
those apart.

With [`askFirst`](runtime.md#when-the-agent-asks-a-question), an agent in a branch or a body can ask the
agent of a step before the fan-out, or of an earlier step of its own branch or item (test
`TestAnAgentAsksTheColleagueInItsOwnScope`).

## Waits inside a forEach

A `waitEvent` inside a body works as in `wait-event.md`, with two changes.

**A run subscribes once per correlation key.** The mailbox keeps one subscriber per run and
step path, such as `reviews/3/ci`, and the first wait on a key makes the subscription. The
run copies each forward to every wait on that key, each event ID once. The wait that wakes
first moves every pending forward into its mailbox's feed, and the others wake on their feed
growing. A later wait whose bound outlasts the subscription subscribes again to extend
`Until`. The last wait on the key to end unsubscribes, unless the run can come
[back to the stage](runtime.md#stages). A wait that joins a subscription
reads every event the run has received on that key since it subscribed.

A mailbox forwards its whole buffer, up to 100 events or 1 MB, to each new subscriber. With
one subscription per item, 200 items that wait on one commit would receive up to 200 MB
and pass the hard limits. With one per key they receive the buffer once.

**Early subscription happens when the forEach starts.** A body wait whose key reads only
`input`, `run`, `item`, `index` and the steps before the `forEach` is marked `Early`. The
`forEach` subscribes every such key before it starts the first item, including items queued
behind `concurrency`. An event that arrived earlier still reaches it if it is within the
source's `retention`. A key that reads an earlier body step subscribes when that item
reaches the wait, with the retention gap the `waitEvent` design describes.

The subscription's `Until` is the subscription time plus the `forEach` step's `timeout`. A
cancelled or skipped item unsubscribes its path. While several waits are open at once, the
run's wait search attributes name the first, and `KwDeadline` is the fan-out's deadline.

## Off-the-shelf check

| Considered | Verdict |
|---|---|
| Temporal `workflow.Go`, `NewSemaphore`, `WithCancel`, `NewWaitGroup` | Used. The Go SDK's deterministic concurrency types, all in v1.50.0. |
| Temporal child workflows | Used as before, one per agent attempt and one per human task. Rejected as the container for a body, see Limits. |
| Temporal `Selector` | Not needed. The coroutines report their own outcome. |
| AWS Step Functions `Map` and `Parallel` | Copied: nested steps, `MaxConcurrency` as `concurrency`, a result list in item order, and branches. Inline `Map` fails every iteration when one fails, like `onFailure: fail`. AWS caps inline `Map` at 40 concurrent iterations and advises history under 25,000 entries. |
| GitHub Actions `strategy.matrix` | `fail-fast` defaults to `true`, and `continue-on-error` lets one job fail alone. `onFailure` takes both. A matrix generates at most 256 jobs, and its cross product can be built with CEL in `items`. |
| Argo Workflows `withItems`, `withParam`, `parallelism`, `failFast` | `withItems` runs one template per item, so a multi-step body needs a nested steps template. `item` is copied from Argo. |
| Serverless Workflow `for` and `fork` | `for.each` defaults to `item` and `for.at` to `index`. The spec does not say whether `for` iterations run concurrently. `fork.branches` returns outputs in declaration order, like `parallel`. |

## Alternatives

| Alternative | Why it lost |
|---|---|
| A child workflow per item or branch | More history bytes from copied scope, a new workflow type to version, and a subscriber one hop away. It wins only past about 1,000 items, where batches of 200 are better. |
| Arbitrary nesting | The API server cannot validate a recursive `Step`. `x-kubernetes-preserve-unknown-fields` would give up `kubectl explain` and admission errors for every nested field. No example needs two levels. |
| A dependency graph (`dependsOn`), as in Argo's DAG | "Earlier steps" becomes graph reachability in the compiler and the scope checker. A `parallel` block covers the examples with a list. |
| `forEach` on a single step, as `withItems` | The demo needs review, approve and wait in sequence per item. |
| A configurable loop variable (`as:`) | A CEL environment per definition, to solve shadowing that one level of nesting does not have. |
| Named branches | Step names already identify a branch's work, in IDs, logs and scope. |
| `retry` on the fan-out | It reruns items that succeeded. |
| A worker flag for the per-run cap | It changes command order under a running definition, so replay fails. |

## Observability

The rules in [Metrics](operations.md#metrics) hold. No label carries an item value or an
index, and there is no new metric.

| Signal | Change |
|---|---|
| `kw_steps_total` | `kind` gains `parallel` and `for_each`, counted once per fan-out. Inner steps count once per branch or item under their own name. `status` can read `canceled` for a step cancelled by a sibling's failure, by the fan-out's timeout or with its run. A fan-out that times out counts as `timed_out`, whatever its `onFailure`. `failure_type` says why an inner step failed. |
| `kw_human_tasks_total` | No change. Items share the inner step's label. |
| Logs | Not built. No log line carries `item` or the index. Each item's child workflow IDs hold its index, as `<run>/s/<forEach>/<index>/s/<step>`, so one `WorkflowID` regex finds one item's agent and human work. |
| Traces | Each item's children are spans under the run's span, and so is a `step failed` span for each inner step that failed. |

## Tests

| Layer | Covers |
|---|---|
| Compiler | Unique names across bodies. Rejects `item` outside a body, a branch reading a sibling branch's step, a step after a `forEach` reading a body step, and `retry` on a fan-out. Sets `Early` for a body wait whose key reads `item` and no body step. Keeps the example digest. |
| CRD, on envtest | The API server refuses a `forEach` inside a `parallel` and `concurrency: 51`. |
| Run, time-skipping suite with the fake gateway | 50 items at `concurrency: 5` never exceed 5 open sessions, and the output stays in item order when items finish in reverse. With `onFailure: fail`, item 7 fails, running siblings get `CancelTask`, queued items never start, and the run fails with item 7's error. With `onFailure: continue`, item 7 reads `failed` and the others finish. 201 items fail with `TooManyItems`. A skipped `parallel` marks its inner steps `skipped`. A fan-out timeout cancels everything inside, and with `onFailure: continue` it keeps the results of finished, running and unstarted items. |
| Waits | A CI event before the `forEach` starts reaches a queued item. Two items that wait on one commit both receive it. 50 items on one commit subscribe once and receive the buffer once. A cancelled item unsubscribes its path. |
| Replay | The histories `for_each_v1`, `for_each_review_v1` and `workflow_run_for_each_timed_out_v1`, a run that goes on after its `forEach` times out. |
| Real Temporal, e2e | `TestFanOutRespectsLimits` runs 50 items at `concurrency: 10` against the fake gateway, asserts at most 10 concurrent sessions, and reads the history length from `DescribeWorkflow`. This is the phase 4 criterion. |

## Decisions

These were decided on 2026-11-10.

1. One level of nesting. A body that needs two reviews at once runs them in order or uses
   one agent for both. A fixed second level can be added later without breaking
   definitions.
2. `concurrency` defaults to 5, not 10, because each agent step may get its own kagent
   sandbox, and no one has measured what a session uses.
3. No `wait` mode. `continue` with an output such as `notReady` covers the release case. A
   third `onFailure` value can be added later.
4. Org-wide change campaigns are out of scope. Sourcegraph Batch Changes or multi-gitter
   open and track hundreds of pull requests. A workflow can still review or gate each one
   as its events arrive, one run per pull request.

## Measured events per item

`TestFanOutRespectsLimits` ran on a Temporal 1.10 dev server with the fake gateway. Each
figure is the slope between runs of 10 and 30 items, so the run's fixed events cancel out.

| Body | Items in flight | Events per item | 200 items |
|---|---|---|---|
| One agent step | 10 | 6.9 to 7.1 over 5 runs, including the run's fixed events | about 1,400 |
| Review, approval and CI wait, as in the example | 10, CI events before the waits | 21.4 to 24.5 over 10 runs | 4,300 to 4,900 |
| The same | 1, each CI event arriving while its item waits | 38.3 to 40.1 over 8 runs | 7,700 to 8,050 |
| One CI wait, 50 items on one commit whose mailbox holds 3 events | 10 | 6.7, including the run's fixed events | about 1,300 |

Items in flight share workflow tasks, so the second row is the cheap case. With one item at
a time, every child completion and signal takes its own workflow task of three events, so
the third row is the most an item of this body costs. Real agents finish at different
times, so a real run sits nearer the third row. The test holds both rows 10% under the
10,240-event warning.

In the last row the run received the mailbox's 3 events once. Before waits on one key
shared a subscription, the same run received 150 forwards and wrote 1,242 events.
