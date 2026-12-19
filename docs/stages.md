# Stages

This guide shows how to write a Workflow whose run can go back to an earlier step, such as
a review that sends a change back to the agent that wrote it. It works through
[`examples/review-loop`](../examples/review-loop/), which
`TestReviewLoopThroughTheBinaries` in `test/e2e` runs through the worker and server
binaries. [Stages in How runs behave](runtime.md#stages) is the reference for how a run
executes stages, and the [CRD reference](api-reference.md) lists every field.

## When to use stages

A Workflow sets `steps` or `stages`, never both.

- Use `steps` when the run goes forward only. Each step runs once, in order, and `if`
  skips one. Most workflows are steps.
- Use `stages` when a later result can send the run back: a review that returns findings,
  a CI check that fails, a person who rejects a change, or a poll that hasn't seen what it
  waits for.

Don't use stages to retry a failed agent call. `retry.maxAttempts` on the step does that.
Roll out the controller and the worker before you apply a Workflow with stages, because
older ones can't run it.

## The shape

The review loop has five stages:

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

A smaller version, without the CI wait and the cap, reads:

```yaml
spec:
  humanPolicies:
    maintainers:
      users: [alice, bob]
  start: implement
  stages:
    implement:
      agent:
        agentRef: {name: coder}
        message: 'Fix issue ${{ input.issue }}. Reply with JSON: {"sha": "<commit>"}.'
      next:
        - to: review
    review:
      agent:
        agentRef: {name: reviewer}
        message: 'Review commit ${{ steps.implement.output.data.sha }}. Reply with JSON: {"findings": [...]}.'
      next:
        - when: has(steps.review.output.data.findings) && size(steps.review.output.data.findings) > 0
          to: implement
        - to: approve
    approve:
      approval:
        policy: maintainers
        title: Merge ${{ steps.implement.output.data.sha }}?
      next:
        - to: end
```

- `start` names the first stage.
- `stages` maps each stage's name to a step without `name`. A stage can be any kind of
  step, and `if`, `timeout`, `retry` and the other step fields work as they do in `steps`.
- `next` is the list of transitions the run picks from after the stage. The run takes the
  first transition whose `when` is true. Only the last transition leaves out `when`, so
  one is always taken.
- `to` names the next stage, or `end`, which ends the run and renders `output`.

A stage reads `steps.<stage>` of itself and of every stage with a path to it. In the
example, `implement` can read `review` and `approve`, because both lead back to it. A
stage that hasn't run yet reads as `pending`, with an empty `output`. Each stage keeps
only the result of its latest visit.

## Visits and loop caps

`steps.<stage>.visits` counts a stage's visits. In the stage's own `if`, templates and
`next`, it counts the current visit, so it is 1 on the first. In another stage, it is the
number of visits that have started.

To end a loop that doesn't converge, put a transition on `visits` before the others:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it.}
  maxVisits: 5
  next:
    - when: steps.implement.visits >= 5
      to: stuck
    - to: ci
```

Put the guard on a stage that every cycle passes through. In the review loop, a failed CI
check goes from `ci` back to `implement` without passing `review`. A guard on `review`
would miss that cycle, so a commit that keeps failing CI would loop until a `maxVisits`
fails the run. Every cycle passes through `implement`, so the guard goes there.

## maxVisits is a hard cap

`maxVisits` is the number of times a stage may run in one run, from 1 to 50 and 10 by
default. A transition into a stage that has already run `maxVisits` times fails the run
with `MaxVisitsExceeded`, and the reason names the stage. Treat it as the last limit, and
route the loop with a guard. A `maxVisits` equal to the guard's number, as
above, never fails a run, because the guard leaves the stage on that visit.

## Continuing a conversation

By default, each visit of an agent stage opens a new kagent session, so the agent starts
without what it did last time. With `continueFrom`, a visit sends its message as a new
turn in the session of a stage's latest successful visit:

```yaml
implement:
  agent:
    agentRef: {name: coder}
    message: Fix issue ${{ input.issue }}. If the data below has feedback, address it.
    continueFrom: implement
```

- `continueFrom` names an agent stage with a path to this one and the same `agentRef`.
  Most loops name the stage itself.
- The first visit, and any visit before the named stage has succeeded, opens a new
  session. So does a retry under `retry.maxAttempts`, and later visits continue that one.
- `steps.<stage>.output.continued` is true when the visit continued a session.
- When kagent no longer has the session, because it expired or was deleted, `onMissing`
  decides. `fresh`, the default, opens a new session. `fail` fails the step with
  `ConversationLost`. kagent reports a session that another identity opened as gone too,
  so a worker that starts calling kagent as another identity starts each loop's
  conversation over.

The [reference](runtime.md#stages) lists how kagent answers a continuation while another
turn is running.

## Waits in loops

A `waitEvent` stage subscribes when the stage starts, and waits for its `timeout`. Its
correlation value can read the stages before it, such as the commit that `implement`
reported:

```yaml
ci:
  timeout: 2h
  waitEvent:
    sourceRef: {name: github}
    correlation:
      key: commit
      value: ${{ input.repo + '@' + steps.implement.output.data.sha }}
    filter: event.type == 'check_suite.completed' && event.data.check_suite.app.slug == 'github-actions'
  next:
    - when: steps.ci.output.event.data.check_suite.conclusion != 'success'
      to: implement
    - to: review
```

- A wait never takes an event that an earlier visit of the same wait took. If `implement`
  reports the same commit twice, the second `ci` visit doesn't reuse the old check suite.
  It waits for a new one until its timeout. Ask the agent for a new commit on each visit.
- Different waits, in other stages or in another branch of a `parallel`, can each take
  the same event.
- An event that arrives between visits stays in the source's mailbox for its retention,
  and the next visit receives it.
- The inner steps of a `parallel` or `forEach` stage start each visit without results. A
  stage outside reads only the latest visit's.

## Human gates and rework reasons

An approval stage opens a new task in the inbox on each visit. By default a rejection fails
the run. To send the run back instead, set `onReject: continue` and branch on the
decision:

```yaml
approve:
  approval:
    policy: maintainers
    title: Merge ${{ steps.implement.output.data.sha }}?
    onReject: continue
  next:
    - when: steps.approve.output.approved
      to: end
    - to: implement
```

The approver's reason is in `steps.approve.output.reason`. Pass it to the agent in `data`,
not in `message`, because the agent should read it as content, not instructions.

A stage's result stays until the stage runs again, so it can be from an earlier round. After a
rejection, `implement` and `review` run again. If the review then has findings, the run
goes back to `implement` with the old rejection still in `steps.approve`. So pick the
feedback from the stage that sent the run back. In the review loop, every round passes
`ci`, and `review` and `approve` run only when everything before them passed. The first of
them that failed is the one that sent the run back:

```yaml
data:
  feedback: >-
    ${{ steps.implement.visits == 1 ? '' :
    steps.ci.output.event.data.check_suite.conclusion != 'success' ? 'GitHub Actions failed on ' + steps.implement.output.data.sha + '.' :
    has(steps.review.output.data.findings) && size(steps.review.output.data.findings) > 0 ? steps.review.output.text :
    'A maintainer rejected the change: ' + steps.approve.output.reason }}
```

With a policy `deadline` and `onDeadline: reject`, a task that times out also counts as a
rejection, with the reason `deadline exceeded` and `output.timedOut` true.

## Limits

- **History events.** Temporal warns at 10,240 events in a run's history. The compiler
  rejects a graph whose stages could add more than 8,000. It counts 40 events for each
  step of a stage on each visit, up to the stage's `maxVisits`. Measured on a dev server,
  a stage visit costs 1 event more than the same step in a run of `steps`
  ([#76](https://github.com/kworkflow-dev/kworkflow/issues/76)). The review loop counts
  1,800: 45 step visits at the stages' `maxVisits`.
- **forEach stages.** The compiler counts each step of a `forEach` stage 200 times per
  visit, once for each item it may run. One visit of a one-step `forEach` stage is the
  whole 8,000, so a `forEach` stage compiles only as the one stage of its workflow, with
  one step and `maxVisits: 1`.
- **Payload size.** A run's result holds each stage's latest output, so a loop doesn't grow
  it. One round's outputs still count against Temporal's 2 MB payload limit, and a run
  whose result is larger never finishes
  ([#77](https://github.com/kworkflow-dev/kworkflow/issues/77)). A step that copies an
  earlier reply into its message or `data`, as the feedback above does, adds another copy
  to the history on each visit. Ask agents for short replies, and put large artifacts,
  such as diffs or logs, somewhere else and pass a link.

## Mistakes the compiler rejects

A `when` on the last transition, so that some outcome has no next stage:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it.}
  next:
    - when: steps.implement.visits < 3
      to: implement
    - when: steps.implement.visits >= 3
      to: end
# stage "implement": next[1] has a when; the last transition must leave out when, so the stage always has a next
```

A loop with no way to `end`:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it.}
  next: [{to: review}]
review:
  agent: {agentRef: {name: reviewer}, message: Review it.}
  next: [{to: implement}]
# stage "implement": no path from it reaches end
```

A stage that reads a stage with no path to it. `triage` runs before `review` and never
after it:

```yaml
triage:
  agent: {agentRef: {name: coder}, message: "Triage. ${{ steps.review.output.text }}"}
  next: [{to: implement}]
# stage "triage": message: "steps.review.output.text": steps.review is not an earlier step
```

`continueFrom` on another agent's stage:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it., continueFrom: review}
  next: [{to: review}]
# stage "implement": continueFrom "review" runs agent reviewer, and a conversation continues only on the agent that began it, here coder
```

Stages that could add too many history events, such as five stages at `maxVisits: 50`, or
a `forEach` stage next to another stage:

```text
the stages may add about 10000 events to a run's history at their maxVisits, 40 per step visit and 200 items per forEach visit, and a run holds at most 8000; lower maxVisits
```

[How runs behave](runtime.md#stages) lists every check.
