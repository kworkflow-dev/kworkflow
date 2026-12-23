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
      timeout: 1440h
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
          ${{ steps.swarm.status == 'succeeded' ?
          string(size(steps.swarm.output.result.open)) + ' repositories are not merged' :
          'the wave run ended as ' + steps.swarm.status }}. Go on?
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
      timeout: 1416h
      forEach:
        items: ${{ input.units }}
        concurrency: 10
        onFailure: continue
        steps:
          - name: merge
            timeout: 672h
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
steps doesn't. [History](#history) has the numbers. Each step sets its `timeout`, because
the default is 6 days. A rejected gate ends the run here. Set `onReject: continue` and a
transition back to `swarm` to run a wave again.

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
| `steps.<name>.output.run` | The child's run ID, whenever the step started one. |
| `steps.<name>.output.result` | The child's `spec.output`. Set when it succeeded. |
| `steps.<name>.output.failure.type` | Why it failed, such as `AgentFailed`, `StepTimedOut` or `Canceled`. |

With `onFailure: continue`, a child that failed, timed out, was cancelled or was refused is a
result. A stage branches on it in `next`, outside a fan-out too. With `fail`, the step fails
with a new type, `CalledRunFailed`, and the message names the child and its failure type. The
step doesn't fail with the child's own type. A `forEach` stops every item on `ResultTooLarge`,
even with `onFailure: continue`, so one child's `ResultTooLarge` would end the wave.

Inside a `forEach`, set `onFailure: continue` on both. The one on the `forEach` keeps the
other items going, and the one on the step keeps the failed child's run ID.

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
| Doesn't exist, or doesn't compile | The child fails with `WorkflowUnavailable` |
| Carries `kworkflow.dev/approval-gated` | The child fails with `CallRefused` |
| Doesn't list the caller | The child fails with `CallRefused` |

The API server being down is not a result. The read retries until the step's `timeout`.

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
starts an agent step. An activity that starts a run, with a signal back, cost 11 history events a
call against 10. It would also need a poll for a child that was terminated and can't signal,
and code to cancel children.

**Run ID.** `run/<namespace>/<called Workflow>/call<hash>`. The hash covers the parent's
workflow ID, the step, the item's index and the stage's visit, so each is unique and a replay
gives the same one. It keeps the form that the inbox, the bridge and the run tools read. `call`
isn't hexadecimal, so it can't match a trigger's run. An ID under the parent's own, such as
`<parent>/s/<step>`, lost because the parent's page would list the child's tasks as its own.

**Timeout.** The child runs the timer and ends itself with `StepTimedOut`, after its agent
tasks are cancelled. That keeps the timer's two events out of the parent. Temporal's own
execution timeout would end the child with no cleanup.

**Duplicate starts.** Temporal starts a child once per ID. If a running child already has the
ID, the parent run fails with `CallConflict`, whatever `onFailure` says. The case that causes
it is `temporal workflow reset` on a parent with children open. The prototype reported those
50 children as failed while they were still running, and a graph would then have started the
next wave. To redo a parent, cancel it and start a new run.

**Cancellation.**

| Event | Result |
|---|---|
| The parent is cancelled | Every descendant is cancelled, and the parent closes after its children have cleaned up |
| The parent is terminated | Temporal cancels the children. The parent doesn't wait |
| The parent's `forEach` or `parallel` stops | As when the parent is cancelled, for that step's children |
| One child is cancelled | The step reads `failed` with type `Canceled`, and the others go on |

A trigger with `concurrency.policy: replace` cancels its running run, so on a parent it
cancels the whole tree.

**Worker upgrades.** The parent replays its history on the new worker, as any open run does. A
new worker finished a wave that another had started. A release that says open runs must finish
first applies to a parent that is open for weeks. A worker from before this step fails it, so
upgrade every worker before you apply a Workflow that uses it. The parent holds a copy of each
result, so it doesn't matter when Temporal's retention removes a closed child.

**Lanes.** A child joins no concurrency lane, as a run started through the inbox doesn't.

## History

A call adds at most 10 events to its parent: one marker, three child events, and two workflow
tasks of three events each. Calls in flight together share workflow tasks, so a large wave
costs less.

| Parent | Events | Size |
|---|---|---|
| `forEach` of 200 calls, 50 at once | 920 to 1,202 over 4 runs | 0.33 MB, when each returns a link |
| `forEach` of 200 calls, 10 at once | 1,535 | 0.41 MB |
| 1 at a time | 10.0 a call | 2.3 KB a call |
| Graph whose stage is a `forEach` of 200 calls, 3 visits | 3,263 | 0.97 MB |
| Graph whose stage calls a wave Workflow of 200, 3 visits | 38 | 0.03 MB |

Temporal warns at 10,240 events or 10 MB. So 200 calls fit at any concurrency, at about 2,000
events, and a graph that calls a wave Workflow pays about 11 events a wave.

**The stage budget doesn't change in the first version.** A call as a stage counts 40 events a
visit, as other steps do, which is four times its cost. A graph can hold up to 200 such visits.

**A `forEach` of calls still can't sit in a looping graph.** The budget counts it as 200 items
at 40 events, the whole 8,000.
[#76](https://github.com/kworkflow-dev/kworkflow/issues/76) can count a call at its measured
10. Then one visit is 2,000, and three visits leave room for other stages. A wave
Workflow needs none of that and has no such cap, so #76 doesn't block a refactor. #76 still
matters to a graph that loops over a `forEach` of agent steps.

### Payload sizes

**Input.** A call's input is in the parent's history twice, in the render's marker and in the
start. Calls that start together put both copies in one request, and Temporal refuses a request
over 4 MiB. That is [#94](https://github.com/kworkflow-dev/kworkflow/issues/94). Fifty starts
of 38 KiB passed. Fifty of 42 KiB got the parent terminated with no named error and no
cleanup. So calls that can start together share 1.5 MiB:

- in a `forEach`, each input is at most 1.5 MiB divided by `concurrency`, which is 31 KiB at 50
  and 157 KiB at 10;
- in a `parallel`, it is 1.5 MiB divided by the number of branches;
- elsewhere, it is 1.5 MiB.

A larger input fails the step with `InputTooLarge`. The limit holds with external storage too,
because payloads under its threshold, up to 256 KiB, stay in the request. This bounds calls
only. #94 stays open for agent steps.

**Output.** The parent's result holds every child's output, up to 1.5 MiB. With 200 children,
7 KiB each passed. At 8 KiB each, the parent failed with `ResultTooLarge` after the children had
done their work. So the parent gives each child a limit: 1 MiB divided by the number of items in
a `forEach`, about 5 KB at 200, and 256 KiB elsewhere. A child with a larger `output` fails with
`OutputTooLarge`, and the others are unaffected. Return links and a status, not logs.

The child returns only its `spec.output` and each step's status. Its step outputs stay in its
own history.

## Who may call, and who is responsible

A call must not let someone do what they couldn't do by starting the child directly. Each rule
below closes one way around a check that exists today.

| Way around | Rule |
|---|---|
| Alice starts a parent, which starts a deployment that excludes its initiator from approving. If the child's initiator were the parent, Alice could approve it. | The child inherits `run.initiator` and `run.initiatorSystem` from the parent. No field sets them. |
| An unverified event starts the parent. A child that lost that fact would look like a run nobody caused, and anyone in the policy could approve. | The child inherits `InitiatorUnmapped` too, so its task fails with `InitiatorUnmapped`. |
| `startRun` refuses an agent a Workflow whose policy sets `excludeInitiator`, because the run can't name the person who asked. The agent starts a parent without such a policy instead. | The child makes the same check when it loads, and fails with `CallRefused`. |
| Someone who may write Workflows calls one whose author allowed no starts by API. | The called Workflow must list the caller in `allowedStarters.workflows`. Without it, every call is refused. |
| An agent applies a Workflow that calls a person's Workflow. The admission policy checked the agents and assignees of the first, not of the second. Under `autoApprove`, no person reviewed either. | A Workflow with the `kworkflow.dev/authored-by` label or the `kworkflow.dev/approval-gated` annotation can't use the step. The compiler and the admission policy both refuse it. |
| A person's Workflow calls one that an agent applied and may change at any time. | A Workflow with `kworkflow.dev/approval-gated` can't be called, as it can't be started through the inbox. |
| One team's Workflow calls another's, and so uses its agents and credentials. | Same namespace only. The child takes the namespace from the parent's definition. |

**The admission policy must change with the CRD.** Today's policy checks each `agent` and
`waitEvent` it knows about. It would admit a `workflow` step unchecked. The compiler's rule covers
an operator who upgrades the CRDs and turns the policy off.

**What listing a caller means.** `allowedStarters.workflows: [refactor-wave]` trusts everyone
who may edit `refactor-wave` and everyone who may start it. The child doesn't check its other
`allowedStarters` against the person, because a run from a webhook or a schedule may have none.
The list holds names. If the caller is deleted, whoever may create Workflows in the namespace
can take its name.

`allowedStarters` already stops a Workflow's expressions from reading `event`, which is right
here, because a call has none.

**Where the checks run.** The child's first activity reads the Workflow, makes every check and
returns the compiled definition, so there is no gap between the check and the use. The worker's
ClusterRole gains `get` on `workflows.kworkflow.dev`. The activity logs the child, the parent
and the initiator.

**What this doesn't fix.** `excludeInitiator` excludes only the person who caused the run at the
top. A person who approved a wave in the parent may also approve a merge in a child, as they may
approve twice in one run today.
[#125](https://github.com/kworkflow-dev/kworkflow/issues/125) tracks separation across gates,
and it should cover the tree. A run that the coordinator agent starts has an agent as its
initiator, so it can't call a Workflow that sets `excludeInitiator` until
[#93](https://github.com/kworkflow-dev/kworkflow/issues/93) records the person.

**Messages.** The initiator can send a child messages where `starter` may. An agent that started
the parent can't read or message the children, because the child has no `run` memo that names it.

## Recursion and runaway fan-out

A run carries the names of the Workflows above it. The child's first activity refuses with
`CallRefused`:

- **a cycle.** A Workflow that is already running above this one can't run again below it;
- **depth.** A run has at most 4 runs above it. A refactor uses 2, or 3 if `issue-to-merge`
  calls a triage Workflow;
- **size.** A tree has at most 5,000 runs. The activity counts the runs whose
  `RootWorkflowId` is the tree's root.

The size limit is a brake and not a guarantee. Temporal's visibility store lags behind
starts, and it forgets closed runs after the namespace's retention. It stops the accident that
depth alone allows, three levels of 200, which is 8 million runs. Someone who may write
Workflows and triggers can already start any number of runs with a schedule.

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
  so people can steer one repository and answer its gates. A wave of 50 opens 50 threads. An item
  in `slack.channels` without `name` takes them too, so give the called Workflow a channel of
  its own. The parent's thread shows its stages.
- **Traces.** The child's spans sit under the parent's, as an agent step's do. A 200-child
  trace is large, and the first version doesn't split it.
- **Metrics.** `kw_steps_total` gains `kind="workflow"`. `kw_runs_total` counts each child under
  its own Workflow's name, so `KworkflowRunsFailing` fires for children that fail.

## The first version

It has the step, `allowedStarters.workflows`, the checks above, the size limits, the split run
list and `parent` on a run. That serves the example.

It leaves out:

- counts and a list of children on the parent's run;
- progress of a wave in the parent's Slack thread;
- a cheaper count in the stage budget (#76);
- a condition on a Workflow whose `workflowRef` names nothing. The first call finds out;
- calls across namespaces, and calls from Workflows that agents write;
- a concurrency lane for a called run. Two refactors can work on one repository at once;
- a limit on open agent sessions across runs, which is on the [roadmap](../ROADMAP.md);
- continue-as-new.

## Measurements

The prototype ran on Temporal CLI 1.10.2 (server 1.32.3), with the real worker code and the fake
kagent. Each child ran one agent step of 0.2 to 4.2 seconds and returned a link. Counts come from
the parent's history, and sizes from `HistorySizeBytes`. Each figure is from one run, except
where a range is given. How many workflow tasks the calls share varies between runs.

| Question | Result |
|---|---|
| Events a call, one at a time | 10.0, the slope between 10 calls (109 events) and 30 (309) |
| An activity and a signal instead | 11.0, the slope between 5 and 15, from a bare parent and child without the engine |
| The child's own overhead | 24 events in all for one agent step, about 8 of them to load its definition and run its timer |
| Cancel a parent with 50 of 200 open | The parent closed in 1.3 s, with 50 children cancelled and none started after |
| Cancel the top of three levels, 10 units open | Closed in 0.7 s. All 10 kagent tasks were cancelled |
| Terminate a parent with 50 open | All 50 children cancelled within 1.3 s |
| Replay | Every parent's history replayed, cancelled ones included. 3,263 events took 1.3 s |
| Restart the worker with 50 open | The new worker finished the wave, and no child started twice |
| 200 count queries at once | 3.2 s, with no errors |

These are fast children on one machine. No parent was open for weeks, no real agent ran, and no
other Temporal version was tried.

The prototype checked these rules: the child inherits the initiator and `InitiatorUnmapped`, an
agent can't start a child that excludes its initiator, and a caller that isn't listed, a missing
target and a cycle are refused. It has no size limits, no `CallConflict`, no 5,000-run limit, no
compiler or admission rules, and no changes to the inbox or the bridge. Its depth check was never
run. Nobody looked at the traces.
