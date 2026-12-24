# The workflow step

Status: proposed. Nothing here is built. A throwaway prototype on a Temporal dev server gave
the numbers, and [Measurements](#measurements) says how. This design builds on
[`parallel-and-foreach.md`](parallel-and-foreach.md) and [`stages.md`](stages.md).

## The problem

A run can't start a run of another Workflow and use its result. A refactor across an
organization needs that. Each repository has its own code, CI and review loop, and a `forEach`
body can't loop, so each repository needs a run of its own. A parent run has to:

- start one run per repository, up to 200 in a wave, a limited number at a time;
- wait days or weeks for all of them;
- collect what each one returned, and go on when some fail;
- ask a person, then start the next wave.

Release, continuous integration (CI) triage and an agent that splits work into units need the
same step.

## The answer

A new leaf step, `workflow`, starts a run of another Workflow in the same namespace as a
Temporal child workflow, and waits for it. It works wherever an `agent` step does: in `steps`,
as a stage, in a `parallel` branch and in a `forEach` body.

The child is an ordinary run. It has its own run ID, history, human tasks, messages and
Slack thread. It reads and compiles its own definition when it starts, and it decides then
whether the parent may call it. The parent's history holds only the child's input and its
output.

## Example

`refactor` works through a list of waves. For each wave it calls `refactor-wave`, which
starts one `issue-to-merge` run per repository. A person approves each wave before the next
one starts.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: refactor
  namespace: refactor
spec:
  humanPolicies:
    leads: { groups: [platform-leads], deadline: 336h, onDeadline: fail }
  allowedStarters: { policies: [leads] }
  start: swarm
  stages:
    swarm:
      timeout: 1368h
      maxVisits: 8
      workflow:
        workflowRef: { name: refactor-wave }
        input:
          units: ${{ input.waves[steps.wave_gate.visits] }}   # [{repo, issue}, ...]
        onFailure: continue
      next:
        - to: wave_gate
    wave_gate:
      timeout: 336h
      maxVisits: 8
      approval:
        policy: leads
        title: >-
          Wave ${{ steps.wave_gate.visits }} of ${{ size(input.waves) }}:
          ${{ has(steps.swarm.output.result) ?
          string(size(steps.swarm.output.result.open)) + ' repositories are not merged' :
          'there is no list, and the wave run ended as ' + steps.swarm.status }}. Go on?
      next:
        - when: steps.wave_gate.visits < size(input.waves)
          to: swarm
        - to: end
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: refactor-wave
  namespace: refactor
spec:
  allowedStarters: { workflows: [refactor] }
  steps:
    - name: units
      timeout: 1344h
      forEach:
        items: ${{ input.units }}
        concurrency: 10
        onFailure: continue
        steps:
          - name: merge
            timeout: 336h
            workflow:
              workflowRef: { name: issue-to-merge }
              input:
                repo: ${{ item.repo }}
                issue: ${{ item.issue }}
              onFailure: continue
  output:
    units: >-
      ${{ steps.units.output.items.map(i, {'repo': i.item.repo,
      'status': i.steps.merge.status, 'run': i.steps.merge.output.run}) }}
    open: >-
      ${{ steps.units.output.items.filter(i, i.steps.merge.status != 'succeeded')
      .map(i, i.item.repo) }}
```

`issue-to-merge` sets `allowedStarters: {workflows: [refactor-wave]}` and an `output`. A person
starts `refactor` through the inbox with an input such as:

```json
{"input": {"waves": [
  [{"repo": "acme/protos", "issue": 12}],
  [{"repo": "acme/orders", "issue": 41}, {"repo": "acme/billing", "issue": 7}]
]}}
```

The wave is a Workflow of its own because a stage graph has a history budget and a list of
steps doesn't. [History](#history) has the numbers. A rejected gate ends the run here. Set
`onReject: continue` and a transition back to `swarm` to run a wave again.

Each step sets its `timeout`, because the default is 6 days. Here a repository gets 2 weeks, a
wave gets 8, and `swarm` gets a day more than the wave. Give an outer step at least 2 hours
more than the step inside it, so that the inner one ends first and returns its results. See [A
wave that runs out of time](#a-wave-that-runs-out-of-time).

## Shape in the CRD

| Field | Meaning |
|---|---|
| `workflow.workflowRef.name` | A Workflow in the same namespace. A fixed name, not a template. |
| `workflow.input` | A map of templates, as in a WorkflowTrigger. It becomes the child's `input`. |
| `workflow.onFailure` | `fail` (the default) or `continue`. |
| `timeout` | Bounds the child run, as on any step. |
| `retry` | Refused. A second run would repeat work the first one finished, such as opening a pull request. Loop a stage instead. |
| `allowedStarters.workflows` | On the called Workflow, the Workflows that may call it. |

The step's name follows the [roadmap](../ROADMAP.md). `workflowRef` and `input` follow
WorkflowTrigger.

A later step reads these:

| Expression | Value |
|---|---|
| `steps.<name>.status` | `succeeded`, or `failed` or `timed_out` with `onFailure: continue`. `skipped` when `if` is false. |
| `steps.<name>.output.run` | Always set. The child's run ID, or `""` when no child started. |
| `steps.<name>.output.result` | The child's `spec.output`. Set when it succeeded and `resultDropped` is false. |
| `steps.<name>.output.resultDropped` | Set when the child succeeded. True when its `output` was over the [limit](#payload-sizes). |
| `steps.<name>.output.failure.type` | Why it failed, such as `AgentFailed`, `StepTimedOut` or `Canceled`. |

With `onFailure: continue`, a child that failed, timed out, was cancelled or was refused is a
result. So is an `if` or `input` that fails to evaluate, or an input over the limit, before any
child starts. A stage branches on it in `next`, outside a fan-out too. With `fail`, the step
fails with a new type, `CalledRunFailed`, and the message names the child and its failure type.
The step doesn't fail with the child's own type. A `forEach` stops every item on
`ResultTooLarge`, even with `onFailure: continue`, so one child's `ResultTooLarge` would end
the wave.

Inside a `forEach`, set `onFailure: continue` on both. The one on the `forEach` keeps the
other items going, and the one on the step keeps the reason a child failed.

### A wave that runs out of time

Today a `forEach` that reaches its `timeout` fails with `StepTimedOut` and discards every
result, even with `onFailure: continue`. In a test of 20 units, 19 had finished and the parent
got none of them. This design changes every `forEach` with `onFailure: continue`, whether or
not it holds a call:

- the step's status is `timed_out`, its output has every item, and the run goes on;
- an item that was running reads `timed_out`, and so does its unfinished step;
- an item that never started reads `skipped`.

With `onFailure: fail`, a timeout still fails the step. A `parallel` follows the same rules,
except that a branch has no status of its own. An approval that the inbox accepted before the
timeout or a cancel counts.

This changes what existing Workflows do. A later step now runs where the run used to fail. An
expression that looks only for `failed` misses the unfinished items, so test for
`succeeded` instead, as the examples in this repository do. One rule for every `forEach` is
simpler than a rule that depends on what is in its body.

Rejected:

- **Naming a WorkflowTrigger.** It would add a filter, an input mapping and a lane. A filter
  reads an event, and a call has none.
- **A template for the name.** An agent's output could then choose what runs.
- **A child per `forEach` item, without a new step.** It hides which definition an item runs, and
  it doesn't help a stage.

## Which definition runs

The child reads the Workflow from the API server when it starts, compiles it, and keeps the
result in its own history. An edit reaches children that start after it. So a fix to
`issue-to-merge` after the first wave reaches the second, and children of one long wave can
run different versions. Each run records its digest.

| The target | Result |
|---|---|
| Carries `kworkflow.dev/authored-by` or `kworkflow.dev/approval-gated` | The child fails at once with `CallRefused`, whether or not the target compiles |
| Doesn't list the caller | The same |
| Can't be read, doesn't exist, or doesn't compile | The child retries, up to a minute apart, for 1 hour or the step's `timeout` if that is shorter. Then it fails with `WorkflowUnavailable`. Only the worker's log has the compile error |
| Fails another check below | The child fails at once with `CallRefused` |

Without the retry, a target that didn't compile for 10 seconds cost a wave 190 of its 200
units. With it, none was lost. The cost is that a misspelt name takes an hour to fail, for each
group of items that run together. Call one repository first, as a pilot, to find that early.

The run answers status queries from its start, so the run list and `GET /v1/runs` work while it
loads. The parent passes on its session idle budget, because the worker has no such setting and
compiling needs it.

Pinning the child at the parent's start lost for three reasons:

- **Size.** The definition would be in the parent's start and again in every child's start
  event. With a 20 KiB definition, 200 calls took 4.5 MB of the parent's history, against
  0.36 MB when each child read its own.
- **Four starters would resolve it.** The gateway, the inbox, the authoring server and the
  controller each start runs. The controller writes the definition into a Temporal Schedule, so
  it would have to rewrite that whenever a called Workflow changed.
- **Weeks pass.** A fix couldn't reach a refactor that is already open.

## Temporal mechanics

**A child workflow, not a started run and a signal.** The parent starts `WorkflowRun_v1` as a
child, with `WaitForCancellation` and a parent close policy that cancels the child, as it
starts an agent step. An activity that starts a run, with a signal back, cost 11 history events
a call against 10. It would also need a poll for a child that was terminated and can't signal,
and code to cancel children.

**Run ID.** `run/<namespace>/<called Workflow>/call<hash>`. The hash covers the parent's
workflow ID, the step, the item's index and the stage's visit, so each is unique and a replay
gives the same one. It keeps the form that the inbox, the bridge and the run tools read. `call`
isn't hexadecimal, so it can't match a trigger's run. An ID under the parent's own, such as
`<parent>/s/<step>`, lost because the parent's page would list the child's tasks as its own.

**Timeout.** The child runs the timer and ends itself with `StepTimedOut`, after its agent
tasks are cancelled. That keeps the timer's two events out of the parent. The time it spends
loading counts.

A child whose code can't run, such as one that a new release can't replay, never fires that
timer. Without a second limit, the parent waited for it past its own `forEach` timeout. So the
parent also gives the child a Temporal execution timeout, 30 minutes past the step's `timeout`.
The step then reads `timed_out`. Temporal ends such a child with no cleanup of its own, and
cancels the child's agent steps.

**Duplicate starts.** The parent starts a child with
`WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE`, so Temporal refuses an ID it has seen, even after
that child closed. If the ID exists, the parent run fails with `CallConflict`, whatever
`onFailure` says. That lasts until Temporal's retention removes the closed child. The case that
causes it is `temporal workflow reset` on a parent. With Temporal's default policy, a reset
after every child had closed ran them all again.

Don't reset a parent. Its open children go on without it, and nothing cancels them. To redo a
parent, cancel it and start a new run. After a reset, cancel what is left:

```shell
temporal workflow cancel --namespace <namespace> --reason "parent was reset" \
  --query "RootWorkflowId = '<parent run ID>' AND ExecutionStatus = 'Running'"
```

**Cancellation.**

| Event | Result |
|---|---|
| The parent is cancelled | Every descendant is cancelled, and the parent closes after its children have cleaned up, or after 10 minutes |
| The parent is terminated | Temporal cancels the children. The parent doesn't wait |
| The parent's `forEach` or `parallel` stops | As when the parent is cancelled, for that step's children |
| One child is cancelled | The step reads `failed` with type `Canceled`, and the others go on |

The 10 minutes are for a child that can't run its code. It can't act on a cancel, and a parent
that waited for it stayed open. The parent now logs the child's run ID and closes. The child
stays open until its execution timeout, which can be weeks away, so terminate it with
`temporal workflow terminate`.

A trigger with `concurrency.policy: replace` cancels its running run, so on a parent it
cancels the whole tree.

**To stop new calls**, remove the caller from the called Workflow's
`allowedStarters.workflows`. Setting `suspend` on a trigger doesn't stop them, because a call
uses no trigger. Runs that have loaded their definition go on.

**Upgrades.** Before 1.0, a release may change what a run does, and its notes then say that
open runs must finish or be cancelled first. A refactor that is open for weeks is one of those
runs. Before such an upgrade, cancel it. Afterwards, start it again with the waves that are
left. An input that names the approved plan and the first wave makes that possible.

`worker.versioning` doesn't avoid this. Every workflow type is AutoUpgrade, so an open run moves
to the new version at its next workflow task, and the old worker gets no more of them. Pinning runs to a version would need a code change, and would keep each old worker
for as long as its last refactor.

Across other releases the parent replays its history on the new worker, as any open run does. A
worker from before this step fails it, so upgrade every worker before you apply a Workflow that
uses it.

**Lanes.** A child joins no concurrency lane, as a run started through the inbox doesn't. So a
run that a webhook started and a called run can work on one issue at the same time. Keep the
called Workflow in a namespace where no trigger starts it, or have the trigger's filter refuse
the issues that the parent works on, by a label.

## History

A call adds at most 10 events to its parent: one marker, three child events, and two workflow
tasks of three events each. Calls in flight together share workflow tasks, so a large wave
costs less. The [run limit](#recursion-and-runaway-fan-out) adds an activity, at most six
events, for each `forEach` or single call. The table is from the prototype, which used one event.

| Parent | Events | Size |
|---|---|---|
| `forEach` of 200 calls, 50 at once | 920 to 1,202 over 5 runs | 0.33 MB, when each returns a link |
| `forEach` of 200 calls, 10 at once | 1,535 | 0.41 MB |
| 1 at a time | 10.0 a call | 2.3 KB a call |
| Graph whose stage is a `forEach` of 200 calls, 3 visits | 3,263 | 0.97 MB |
| Graph whose stage calls a wave Workflow of 200, 3 visits | 38 | 0.03 MB |

Temporal warns at 10,240 events or 10 MB. So 200 calls fit at any concurrency, at about 2,000
events, and a graph that calls a wave Workflow pays about 16 events a wave.

**The stage budget doesn't change in the first version.** A call as a stage counts 40 events a
visit, as other steps do, which is four times its cost. A graph can hold up to 200 such visits.

**A `forEach` of calls still can't sit in a looping graph.** The budget counts it as 200 items
at 40 events, the whole 8,000.
[#76](https://github.com/kworkflow-dev/kworkflow/issues/76) can count a call at its measured
10. Then one visit is 2,000, and three visits leave room for other stages. A wave
Workflow needs none of that and has no such cap, so #76 doesn't block a refactor. #76 still
matters to a graph that loops over a `forEach` of agent steps.

### Payload sizes

Temporal ends a run that passes one of its limits, with no named error and no cleanup. A wave
whose children are done must not be lost to a size limit either. So the parent refuses a call
that is too large, or drops its output. With `onFailure: continue`, a refusal is a result, and
the parent goes on. Its other steps fill the same history, so the parent also ends itself, with a
named error, before the history is full.

| Limit | Value | What it protects | What the author sees |
|---|---|---|---|
| Inputs that start together | 1.5 MiB, divided by `concurrency` (or by the items, when there are fewer) or by the number of branches. That is 31 KiB at 50 | Temporal's 4 MiB request. Each input is in it twice | `InputTooLarge` on the call. No child starts |
| All the inputs of a fan-out | A quarter of the history left under 40 MiB, divided by its calls. That is about 50 KiB at 200 in a new run | Temporal's 50 MiB history, which holds each input twice | `InputTooLarge` on the call. No child starts |
| Outputs of a fan-out | 1 MiB divided by its calls, about 5 KiB at 200, and at most 256 KiB each. Less when a quarter of the history left is less | The history | `succeeded` with `resultDropped: true` and no `result` |
| History | Room for 4 KiB a call under 40 MiB, and for 10 events a call under 40,000 events | Temporal's 50 MiB and 51,200 events | `CallRefused` on each call of the fan-out. No input renders |
| History, for any step of a run that makes calls | 45 MiB and 46,000 events | The same limits | The run fails with `CallRefused`. The message says to start a new run for the work that is left. The failure's details list each call that ended, with its step, item, run ID and status |
| Runs in the tree | [5,000](#recursion-and-runaway-fan-out) | The cluster, from runaway fan-out | `CallRefused` on each call of the fan-out. In a `forEach`, no input renders |
| The run's own result | 1.5 MiB | Temporal's 2 MiB payload | The run completes, and the worker logs a warning. The record keeps each step's status without its output, and lists each call that ended. A run whose `spec.output` alone is too large completes without it |

**A long parent.** A parent that runs many waves keeps every input and output in one history. The
parent reads the history's size before each fan-out and offers it part of what is left, so an
early wave leaves room for later ones. The shares shrink, and then the parent refuses calls with
a message that says to start a new run. In a test, a parent ran four waves of 200 near these
limits, refused the fifth, and completed with 42 MiB and 4,012 to 6,136 events, more on a busy
machine. With eight more waves, or with 200 agents that read 31 KB each and a last step, it failed
at 45 to 46 MiB, and its failure listed all 800 calls. Small inputs last much longer. A wave of 200
that passes and returns a link adds about 0.4 MiB. Continue-as-new would remove the limit.

**The list and the inputs go in separate requests.** A `forEach` list may be 1.5 MiB, and it was
in the same request as the first inputs, which ended the parent. The parent now counts the tree
in an activity between the two, and that sends the list first.

**The limits hold with external storage too**, because payloads under its threshold, up to 256
KiB, stay in the request and in the history. Return links and a status from a child, not logs.

**What can still end a parent.** Agent steps have no limit on what they send together, with calls
or without them. [#94](https://github.com/kworkflow-dev/kworkflow/issues/94) stays open for that.

- A request passes 4 MiB when agent messages start together and are large, because each message
  is in the request twice. One 1.5 MiB message beside nine calls in a `parallel` did it. Two
  agents with 1.2 MiB messages do it without any call.
- Steps that are already running when the history reaches 45 MiB can add the last 5 MiB. That
  takes 50 agents at once with over 100 KB of messages and reply each.
- A called run that makes no calls of its own fails with `ResultTooLarge` when its step outputs
  pass 1.5 MiB, as a run does today.

The child returns only its `spec.output` and each step's status. Its step outputs stay in its
own history.

## Who may call, and who is responsible

A call must not let someone do what they couldn't do by starting the child directly. Each rule
below closes one way around a check that exists today.

| Way around | Rule |
|---|---|
| Alice starts a parent, which starts a deployment that excludes its initiator from approving. If the child's initiator were the parent, Alice could approve it. | The child inherits `run.initiator` and `run.initiatorSystem` from the parent. No field sets them. |
| A schedule starts the parent, so it has no initiator. Alice answers the parent's question, her answer becomes the child's input, and she approves the child's gate, which excludes its initiator. A test on the first prototype let her. | A Workflow in which any approval or agent step's policy sets `excludeInitiator` refuses a run that can't name the person who caused it. That is a run with no initiator, an unmapped one, or an agent. |
| An agent, which `startRun` refuses such a Workflow, starts a parent without such a policy instead. | The same rule. |
| An unverified event starts the parent, and the child loses that fact. | The child inherits `InitiatorUnmapped`, and the same rule applies. |
| Someone who may write Workflows calls one whose author allowed no starts by API. | The called Workflow must list the caller in `allowedStarters.workflows`. Without it, every call is refused. |
| An agent applies a Workflow that calls a person's Workflow. The admission policy checked the agents and assignees of the first, not of the second. Under `autoApprove`, no person reviewed either. | A Workflow with the `kworkflow.dev/authored-by` label or the `kworkflow.dev/approval-gated` annotation can't use the step. The compiler and the admission policy both refuse it. |
| A person's Workflow calls one that an agent applied and may change at any time. | A Workflow with `kworkflow.dev/approval-gated` can't be called, as it can't be started through the inbox. |
| One team's Workflow calls another's, and so uses its agents and credentials. | Same namespace only. The child takes the namespace from the parent's definition. |

**The admission policy must change with the CRD.** Today's policy checks each `agent` and
`waitEvent` it knows about. It would admit a `workflow` step unchecked. The compiler's rule
covers an operator who upgrades the CRDs and turns the policy off.

**What listing a caller means.** `allowedStarters.workflows: [refactor-wave]` trusts everyone
who can shape what `refactor-wave` passes on:

- those who may edit it or start it, and the agents in its `allowedStarters.agents`;
- those who may answer its tasks or send it messages;
- those who may send the events that start it or that it waits for.

The same goes for each Workflow above `refactor-wave`. The child doesn't check its other
`allowedStarters` against the person, because a run from a webhook or a schedule may have none.
The list holds names. If the caller is deleted, whoever may create Workflows in the namespace
can take its name.

`allowedStarters` already stops a Workflow's expressions from reading `event`, which is right
here, because a call has none.

**Where the checks run.** The child's first activity reads the Workflow, makes every check and
returns the compiled definition, so there is no gap between the check and the use. The worker
gains `get` on `workflows.kworkflow.dev`, in each namespace in the chart's `server.namespaces`,
or in every namespace when that list is empty. A scheduled Workflow can run in a namespace
outside the list, and its calls then fail with `WorkflowUnavailable`. The activity logs the
child, the parent and the initiator.

**What this doesn't fix.** `excludeInitiator` excludes only the person who caused the run at
the top. If Bob starts the parent and Alice steers it with an answer or a message, Alice may
approve in the child. A person who approved a wave in the parent may also approve a merge in a
child. Both are possible within one run today.
[#125](https://github.com/kworkflow-dev/kworkflow/issues/125) tracks separation across gates,
and it should cover the tree. A run that the coordinator agent starts can't call a Workflow
that sets `excludeInitiator` until [#93](https://github.com/kworkflow-dev/kworkflow/issues/93)
records the person. A scheduled run never can.

**Messages.** The initiator can send a child messages where `starter` may. An agent that
started the parent can't read or message the children, because the child has no `run` memo that
names it.

## Recursion and runaway fan-out

A run carries the names of the Workflows above it. The child's first activity refuses with
`CallRefused`:

- **a cycle.** A Workflow that is already running above this one can't run again below it;
- **depth.** A run has at most 3 runs above it. A refactor uses 2.

**Size.** A tree has at most 5,000 runs. The parent checks once, before a `forEach` starts its
calls or before a call outside one. It counts the tree with `RootWorkflowId = '<root>' AND
WorkflowType = 'WorkflowRun_v1'` and adds the calls it is about to make. Without the type, the
count includes agent steps, and 11 runs counted as 21. Over the limit, no call starts, and each
one fails with `CallRefused`.

The size limit is a brake and not a guarantee. Temporal's visibility store lags behind starts,
two waves can check at once, and closed runs leave the count after the namespace's retention.
If the count fails six times, the calls go ahead. Time in the queue doesn't count as a failure, so
when no worker is free, the parent waits. The limit stops the accident that depth alone
allows, three levels of 200, which is 8 million runs. Someone who may write Workflows and
triggers can already start any number of runs with a schedule.

A static check for cycles lost, because either Workflow can change after it passes.

## What people see

- **The run list.** `GET /v1/runs` reads one page of 50 running runs, newest first. Fifty children
  would push their own parent off it, and other teams' runs with it. The inbox will list runs
  with and without a parent in separate queries, so children can't crowd out the rest.
- **One run.** `GET /v1/runs/{namespace}/{id}` on a child adds `parent`, the parent's run ID. The
  parent shows the stage or step it is in, as now. Counts of its children come later.
- **Tasks.** A child's tasks are in its assignees' inbox like any other. The task names the called
  Workflow, so its title should name the repository.
- **Slack.** Each child gets its own thread, in the channel mapped to the called Workflow's name,
  so people can steer one repository and answer its gates. The bridge opens threads for the 50
  newest running children that its reader can see, across all parents. An older one gets no
  thread, though its tasks are in the inbox. So keep `concurrency` across open waves under 50,
  counting the waves' own runs. The example uses 10. An item
  in `slack.channels` without `name` takes them too, so give the called Workflow a channel of
  its own. The parent's thread shows its stages.
- **Traces.** The child's spans sit under the parent's, as an agent step's do. A 200-child
  trace is large, and the first version doesn't split it.
- **Metrics.** `kw_steps_total` gains `kind="workflow"`. `kw_runs_total` counts each child under
  its own Workflow's name, so `KworkflowRunsFailing` fires for children that fail.

## The first version

It has the step, `allowedStarters.workflows`, the checks above, the size limits, the `forEach`
timeout, the split run list and `parent` on a run. That serves the example. A call in a
`parallel` stays in, because it needed no code of its own in the prototype.

It leaves out:

- counts and a list of children on the parent's run;
- progress of a wave in the parent's Slack thread;
- a cheaper count in the stage budget (#76);
- a condition on a Workflow whose `workflowRef` names nothing. The first call finds out;
- calls across namespaces, and calls from Workflows that agents write;
- a concurrency lane for a called run. Two refactors can work on one repository at once;
- a limit on open agent sessions across runs, which is on the [roadmap](../ROADMAP.md);
- Slack threads past 50 running children;
- continue-as-new.

## Measurements

The prototype ran on Temporal CLI 1.10.2 (server 1.32.3), with the real worker code and the
fake kagent. Each child ran one agent step of 0.2 to 4.2 seconds and returned a link. Counts
come from the parent's history, and sizes from `HistorySizeBytes`. Each figure is from one run,
except where a range is given. How many workflow tasks the calls share varies between runs.

| Question | Result |
|---|---|
| Events a call, one at a time | 10.0, the slope between 10 calls (109 events) and 30 (309) |
| An activity and a signal instead | 11.0, the slope between 5 and 15, from a bare parent and child without the engine |
| The child's own overhead | 24 events in all for one agent step, about 8 of them to load its definition and run its timer |
| Cancel a parent with 50 of 200 open | The parent closed in 1.3 s, with 50 children cancelled and none started after |
| Cancel the top of three levels, 10 units open | Closed in 0.7 s. All 10 kagent tasks were cancelled |
| Terminate a parent with 50 open | All 50 children cancelled within 1.3 s |
| Replay | Every parent's history replayed, cancelled ones included. 3,263 events took 1.3 s |
| A child that can't run its code, `forEach` timeout 10 s | Without the backstop, the parent was open after 45 s, and still open 20 s after a cancel. With it, the parent completed |
| Cancel a parent whose child, or grandchild, can't run | The top closed when the wait ended, set to 5 s in the test. The stuck run stayed open until its backstop |
| Reset a parent with 50 open | The parent failed with `CallConflict`. 3 s later, 48 children were running and none was cancelled |
| Reset a parent after 10 children closed | With the default policy, all 10 ran again. When Temporal refuses duplicates, none did |
| A `forEach` that times out, with calls and with agents | Items read `succeeded`, `timed_out` and `skipped`, and the run went on |
| Restart the worker with 50 open | The new worker finished the wave, and no child started twice |
| 200 count queries at once | 3.2 s, with no errors |

These are fast children on one machine. No parent was open for weeks, no real agent ran, and no
other Temporal version was tried.

The prototype also ran each refusal above except the approval-gated one, the retry, a render
failure, a dropped output and a call in a `parallel`. It shortened the hour, the 10 minutes and
the 30 minutes to seconds. It has no input limit, no 5,000-run limit, no compiler or admission
rules, and no changes to the inbox or the bridge. Nobody looked at the traces.
