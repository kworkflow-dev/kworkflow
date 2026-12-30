# Agent-authored workflows and tools

Status: phase 4 design, implemented. The `authoring` process serves direct mode and the
`authoring-gitops` process serves GitOps mode. Each serves `compileWorkflow`, `listMine`,
`listRuns`, `runStatus`, `deleteWorkflow` and `deleteTool`, plus its own mode's propose or
apply calls. Direct mode also serves the run tools, `startRun` and `sendToRun`.

## The agent writes declarations

A person tells their assistant agent, "Watch this Jira dashboard every ten minutes and
Slack me the changes." The agent does not change itself or touch the engine. It writes a
`Workflow` with one agent step that reads Jira and posts to Slack, and a `WorkflowTrigger`
with a `schedule` source on a ten-minute interval. The platform compiles, runs and audits
those objects the same way as hand-written ones.

Agents reach the platform through an authoring server, registered in kagent as a
`RemoteMCPServer`. Each mode is a separate server, and the tool allowlist on the agent's
`Agent` resource decides which one an agent gets, so a prompt cannot change it.

## Calls

| Call | Does | Side effects |
|---|---|---|
| `compileWorkflow(yaml)` | Runs the compiler in-process and returns the errors or the digest. Direct mode also dry-runs both objects against the API server, and refuses an agent step with no `policy` whose Agent binds a tool with `requireApproval`, because that step would fail at its first approval. It also refuses a policy's `remind` agent that binds one, because nothing answers a notifier's approval and the notifier stays paused. Both checks follow the Agent's `subAgent` bindings, whose tools pause it the same way. It refuses any agent step or `remind` agent whose Agent, a subagent it binds, or its Harness reaches a `RemoteMCPServer` or `ModelConfig` with `tokenPassthrough`, because the worker would refuse to call it (see [Agent forwards token](operations.md#agent-forwards-token)). | None. `proposeWorkflow` and `applyWorkflow` run it first, and an agent can call it alone to fix its YAML. |
| `proposeWorkflow(yaml)` | GitOps mode. Commits the objects as one file to a branch of the GitOps repo and opens a pull request. | A branch and a pull request. Review is the gate, and git is the audit trail. |
| `applyWorkflow(yaml)` | Direct mode. Applies the objects with the server's own ServiceAccount. | Objects in one namespace. The trigger starts suspended until a person approves it, or, with `authoring.autoApprove`, starts live. |
| `listMine()` | Lists the objects this agent authored. Direct mode reads the cluster and reports each trigger's `Compiled` condition and approval state. GitOps mode reads the repository's files and the agent's open pull requests. In GitOps mode, a file whose contents cannot be decoded is skipped and logged, while other errors still fail the list. The first list after a restart still reads every file once; later lists reuse the cached author and digest while a file's blob SHA is unchanged. | None. |
| `listRuns(name, limit)` | Lists up to `limit` recent runs of one workflow this agent authored, or in direct mode the runs this agent started with `startRun` of one whose `allowedStarters.agents` names it, 10 by default and at most 50. For runs it started, it looks through up to about 500 runs that the inbox and `startRun` started. It sets `incomplete` when it stops there before it finds `limit` runs, or when it can't read who started a run, so a short list without `incomplete` has them all. A run started a moment ago may not show yet. The runs come in the order Temporal's visibility store returns them, which nothing here sorts. Each run has its ID, start and close time and status. A failed run also has the step that failed, its error type and the error message. It reads Temporal's visibility store and each failed run's close event, never a step's input or output. Direct mode reads only runs that started at or after the second the `Workflow` was created, which hides an earlier holder's runs of the name that started before then. A run that starts later, from an event accepted for the earlier holder's trigger before its delete, still shows ([#147](https://github.com/kworkflow-dev/kworkflow/issues/147)). GitOps mode reads every run of the name. | None. |
| `runStatus(id)` | Reads one run that `listRuns` would list, by its ID. It has the run's `workflow` name, its [steps or stages](runtime.md#the-steps-of-a-run) in order with the state, count and times of each, how its latest 20 approvals ended without who decided or why, the descriptions its Workflow gives its steps, how many messages it has taken, how many no agent step has read, and in `discussed` the number of the last message it had when a message last sent it back to an agent. An open run adds whether someone asked it to stop, and up to 20 of its open human tasks, each with its kind, step, item, deadline and assignees but not its title. A failed run has the same failure fields as in `listRuns`. It reads the run through Temporal's describe call, the run's `kw-status` query, visibility and the close event, never a step's input or output. It leaves out the run's title, [`about`](runtime.md#what-a-run-is-about), [reports and result](runtime.md#reports-and-a-runs-result), which can quote them. Direct mode answers `no run` for a run that started before the `Workflow` was created, as it does for a run that doesn't exist. It decides this before it queries the run. The call fails when reading the run and its tasks takes over 10 seconds. | None. The query adds no event to the run's history. |
| `startRun(name, input, id)` | Direct mode. Starts a run of a Workflow in the server's namespace whose `allowedStarters.agents` names this agent, unless an agent applied it or a task policy in it sets `excludeInitiator`. A Workflow that doesn't exist gets the same refusal as one that doesn't name the agent. Returns the run's ID for `runStatus` and `sendToRun`. The agent is the run's initiator, in the system `agent`. With an `id`, a retry returns the same run until Temporal's retention removes it after it closes. A retry after that starts a new run. When the Workflow has a `concurrencyKey` and a run with the same key is open, nothing starts, and the answer has `alreadyOpen`, with that run's ID only if this agent may read the run. See [the run tools](auth.md#who-may-start-and-message-a-run-through-the-run-tools). | A run. |
| `sendToRun(run, text, id)` | Direct mode. Queues a message for an open run this agent started, when the run lets its starter send. The agent that works on the run gets it [when it finishes its turn](runtime.md#a-message-while-an-agent-works), or the next agent step gets it. It refuses a run that `runStatus` wouldn't read, and answers a run from before the `Workflow` was created as it answers a run that doesn't exist. It also refuses a message that doesn't fit in the [run's queue](runtime.md#messages-to-a-run) until an agent takes those that wait. With an `id`, a retry sends nothing new. The call fails after 10 seconds when no worker runs, and sends nothing. When the worker dies during the call, it fails after at most 20 seconds, and the run may still take the message. Retry with the same `id`. | A message in the run's history. |
| `deleteWorkflow(name)` | Removes an object this agent authored. | Direct mode deletes objects with the agent's label. GitOps mode opens a pull request that removes the file, or, for a name that was never merged, closes the agent's pull request and deletes its branch. A name that doesn't exist gets the same refusal as one another author holds. |
| `proposeTool(yaml)`, `applyTool(yaml)` | The same two modes for a kagent `RemoteMCPServer` that a new workflow needs. | GitOps mode opens a pull request. Direct mode creates the object only after a person approves it. See [Tools](#tools). |
| `deleteTool(name)` | Removes a `RemoteMCPServer` this agent authored, or withdraws its waiting approval. | As `deleteWorkflow`. |

## Who is calling

The `kworkflow.dev/authored-by` label names the authoring agent. Policy, listing and
cleanup use it, so its value must come from something the agent cannot forge from its
prompt. kagent adds no header that names the calling agent, but its egress gateway can
inject a credential into a `RemoteMCPServer` call that the agent's runtime never sees:

- An actor JWT (`spec.actorJwt`) that Substrate mints for the agent's session. The server
  verifies it against Substrate's issuer for its own audience, `kworkflow-authoring`.
  It then sends the token to kagent's `AgentIdentityService/ResolveAgentIdentity` (audience
  `kagent-agent-info`), which answers with the Agent's namespace and name. One
  `RemoteMCPServer` serves every agent. The server refuses an Agent whose name can't be a
  label value, such as one longer than 63 characters.
- A static per-agent token in a Secret named in `headersFrom`, where there is no Substrate.
  It needs one `RemoteMCPServer` and one Secret per agent. The e2e test runs this way.

## Concurrency groups

An agent's trigger may set `concurrency`. Its group belongs to the agent. The runs share lanes
only with those of the agent's other triggers and Workflows, even when `concurrency.group` or the
trigger's name is also the group of a person's trigger. So the runs neither wait for nor cancel a
person's or another agent's. This holds in both modes and needs no setting. The approval and the
pull request show the group as the agent wrote it, without the agent's name in front. To let an
agent's trigger take turns with a person's, take the trigger and its Workflow over by removing
their `kworkflow.dev/authored-by` label. [Concurrency keys](runtime.md#concurrency-keys) says how lanes work.

## The gate in direct mode

`applyWorkflow` takes one Workflow and one WorkflowTrigger that share a name. The server
keeps their names, labels, annotations and specs. It refuses an annotation that starts with
`kworkflow.dev/`, and annotations that total more than 64 KiB on one object, so its own
annotations always fit under the API server's limit. It stamps the namespace and the label
on both, the mark `kworkflow.dev/approval-gated` on the Workflow, and on the trigger
`suspend: true`, a fresh approval ID as `kworkflow.dev/approval`, and an empty
`kworkflow.dev/approved-workflow`. It dry-runs both objects as it will write them, so
schema and admission errors come back before a write. Then it applies the workflow, then
the trigger, and starts `TriggerApproval_v1` on the worker's task queue with the ID
`approve/<ns>/<name>`, which replaces the approval open for that name. The worker runs the
approval and carries out the decision. So direct mode needs the worker, started with
`--namespace` set to the authoring namespace, and the admission policy, which limits the
worker and the authoring server to agent-authored objects. The chart sets the flag and
refuses `authoring.enabled` without `authoring.policy.enabled`. The policy needs Kubernetes
1.30 or later. If the worker fails to start an approval, `listMine` says so. The worker
fails an approval for another namespace before it opens a task in the inbox, and `listMine`
then reports the watch `rejected` with that cause. The worker carries out a decision only on
a trigger the requesting agent authored. It drops a decision on a trigger that a person took
over or gave to another agent, and only the worker's log says so. When the admission policy
refuses a decision, the approval fails at once, and the trigger's `Approved` condition
records reason `Refused` with the policy's message. `listMine` reports the watch `rejected`,
with the decision and the policy's message. The worker retries any other error for up to a
day. While it can't record a decision, as through an API server outage, `listMine` reports
the watch `pendingApproval`, with a detail that says the worker is recording the decision
and, after a failed attempt, gives the attempt and its error.

The mark says an agent applied the Workflow's content, so a trigger may run it only at a
version a person approved for that trigger. Its presence is the mark, whatever its value. A
Workflow's version is its UID and generation, written `<uid>/<generation>`. A Workflow
deleted and created again gets a new UID, so no two specs share a version.
`kworkflow.dev/approved-workflow` is a trigger's pin, the version of a marked Workflow it
may run. The gateway and the controller run a live trigger on a marked Workflow only when
its pin names the Workflow's version. A trigger with no pin, or an empty one, runs nothing
on a marked Workflow, whoever created the trigger. So a trigger an admin creates with
`kubectl` that names an agent's Workflow runs nothing until the admin pins it to a version
they vouch for. A trigger that named a Workflow before an agent applied one of that name
stops running when the agent's lands. The trigger's `Compiled` condition says which.
A live trigger with a `kworkflow.dev/authored-by` label runs only a Workflow whose label has
the same value. So an agent's trigger runs no person's Workflow and no other agent's, marked
or not.

A Workflow without the mark needs no pin, so it runs under any live trigger that the label
rule above allows. Such a Workflow is one Flux applied from a merged pull request in GitOps
mode, or one an admin wrote. An admin who removes the mark takes the Workflow over, and it
runs that way until an agent applies the name again, which marks it again and asks for
approval. An admin who wants the name for good removes the label from both the Workflow and
the trigger, or deletes them, because the agent's label is what lets its apply through. With the label off the Workflow alone, the trigger runs nothing.

`TriggerApproval_v1` runs the engine's `HumanTask_v1` as a child on the engine's queue, so
the task appears in the inbox like any approval step. The task shows the Workflow spec, named
with its generation, and the trigger spec without `suspend`, both as the apply wrote them.
Each Unicode format character, such as a right-to-left override, shows as `<U+XXXX>`. The
server refuses an apply whose Workflow spec or trigger spec is over 16 KiB as the task shows
it, before it writes anything, so the approver reads all of both. The request carries the approval ID,
the trigger's UID, a hash of its spec apart from `suspend`, the Workflow's version and the
agent's name, as the apply left them. When the person decides, the decision is carried out
only if that approval is still the one open for the name, and the trigger, its author and
the Workflow still match. Approval clears `spec.suspend` and writes the approved version as
the pin, even on a trigger that is already live. Rejection or timeout sets `spec.suspend`.
Either way the trigger's `Approved` condition then records the decision, `True`, or `False`
with the reason.

Every apply that writes replaces the approval open for the name, an identical re-apply of a
suspended watch included. An apply identical to a live watch that runs on a marked Workflow
writes nothing and returns `unchanged`. A decision on a replaced approval changes nothing,
however late its activity runs. It finds
its approval replaced, logs that, and stops. The trigger's approval ID doesn't decide this.
Two applies of one watch at once can write the trigger in one order and open their
approvals in the other, so the trigger can name the replaced approval while the open one is
the one the inbox offers, and the decision on the open one is carried out all the same. A
decision on the open approval when the trigger or the Workflow changed since sets `Approved`
to `False` with reason `Superseded`. So does an apply whose approval could not be opened,
after it has written the trigger.

`listMine` reports a suspended trigger whose Workflow exists as `pendingApproval` while an
approval is open for its name, which it asks Temporal. Otherwise it reports the newer of two outcomes: the latest
approval of the name, if it closed without a decision, and the `Approved` condition. A failed
approval is `rejected`, with the failure's message. One terminated, as by a person, is
`superseded`, and its detail says it closed without a decision. When the worker records a
decision, it sets the condition's `lastTransitionTime` to the time the person decided, even
if it writes the condition later. Every other write, such as `Refused` or an approval that
could not be opened, sets it to the time of the write.
The time has whole seconds, so an approval that closed in the same second counts as the
newer.
The condition reports the decision it records for the trigger's generation, `rejected`,
`timedOut` or `superseded`. A suspended trigger with no open approval and no decision for
its generation, whatever left it so, is `superseded` too, with a detail that says no
approval is open. So is a live trigger whose
pin does not allow the Workflow in place. It runs nothing. `listMine` asks Temporal only
about suspended triggers, so the detail gives the gate's reason and says to wait for the
open approval, or to apply again if none is open. A Workflow with no trigger, or a trigger
with no Workflow, is `superseded` as well, even while an approval is open, with a detail that
says to apply it again or delete it. Applying again is always the way back. An apply that writes closes the approval open for the name
before it writes the trigger. A decision that the worker reads after the close changes
nothing, even when the watch is identical. A decision the worker read just before the close
can still set the trigger live, but only with the spec the person approved, and only until
the apply's trigger write suspends it again. The new spec never runs on that decision. Once
the apply's own approval opens, `listMine` reports the watch pending on it. If the trigger write then fails, no approval is open, and `listMine`
says to apply again. Two applies at once can still cross, as described above.

`deleteWorkflow` reads which approval run is open, terminates that run alone, then deletes
the trigger and the Workflow. The approval closes even while the controller's finalizer
still holds a scheduled trigger, and if Temporal is unreachable the call fails before it
deletes anything, so a retry finds the watch and closes the approval. An apply of the same
name that lands after the read opens its own approval, which the delete leaves open, so the
new watch waits in the inbox as the agent was told. An apply that lands between the delete's
read and its deletes loses its objects and keeps its approval. Nothing can carry out a
decision on it. Settle finds no trigger, logs that and drops the decision, and `listMine`
shows nothing for the name.

`applyWorkflow` refuses a watch whose trigger or Workflow is being deleted, with an error
that says to try again. A trigger stuck terminating, because its finalizer is blocked by a
Temporal outage for example, refuses every apply of the name until the finalizer clears.
`deleteWorkflow` still works on it. Otherwise it would write into a trigger the controller's
finalizer is about to release, and report it pending. A delete that lands after that check
and before the trigger write can still leave a Workflow with no trigger, which `listMine`
labels, or an approval for a trigger that then goes, which Settle drops. A delete that removes
both between the two writes of an apply to an existing watch fails the apply and leaves
nothing, because the trigger's write carries the UID of the trigger that is gone. On a first
apply, a delete there can leave a trigger with no Workflow, suspended with an approval open,
or live under auto-approve. The apply still answers `pendingApproval` or `live`. The trigger
runs nothing, and an approval doesn't set it live. `listMine` reports it `superseded`.

An apply that changes a live watch writes the Workflow first. Between that write and the
trigger's, and after a trigger write that fails, the trigger's pin names an old version of
a marked Workflow, or no version for a watch that GitOps mode landed, so the trigger
runs nothing. Applying again converges either way.

An edit made outside the authoring server can leave a live trigger on a Workflow nobody
approved. Then the trigger starts no run, its schedules pause, its `Compiled` condition is
`False` with a message that names both versions, and `listMine` reports it `superseded`
with that message. Applying the watch again suspends the trigger and asks for approval. A
suspended trigger starts no run, so the controller doesn't check its pin.

When the gateway's cache holds a trigger with the `kworkflow.dev/approved-workflow`
annotation on the event's source, the gateway lists the triggers from the API server for
that event, and reads the Workflow from it too when the cached one isn't the pinned
version. So an event right after an approval sees both
([how the gateway reads triggers](runtime.md#how-the-gateway-reads-triggers)). The
controller reads them from its cache, which can hold the trigger's new annotation before
the Workflow's new version. Then it reports
`Compiled` `False` and pauses the schedules until the Workflow's version reaches the cache,
which re-queues the trigger. A tick in that window is skipped, not run on the wrong
Workflow.

### Landing a change without approval

With `authoring.autoApprove`, `applyWorkflow` marks the Workflow as in direct mode, applies
the trigger live, pinned to the Workflow version it applied with it, and starts no approval.
Before it writes the trigger, it closes an approval that a direct-mode apply of the same
name left open, so nothing waits in the inbox for a decision that would change nothing. A
rejection of that approval then can't suspend the watch the agent was told is live. The
admission policy's `agents`,
`eventSources` and `assignees` lists are then the gate. The operator approves those agents,
event sources and assignees once, in advance, so a change that uses only them lets the agent
do nothing it could not already do. An authored Workflow's `humanPolicies`,
`conversation.allowedSenders` and `allowedStarters` may name only users and groups in
`authoring.policy.assignees`. So the agent cannot send its tool approvals or `approval`
steps to someone the operator did not choose, or let such a person message its runs.
Admission refuses a change that names anything else, as it does without `autoApprove`.
The inbox and `startRun` start no Workflow that direct mode applied, so the
`allowedStarters` rule matters for a Workflow merged through GitOps. A workflow cannot add a tool, and `applyTool` still waits for a person.
GitOps mode has no equivalent, because a merge already needs a person.

The chart refuses direct mode, `autoApprove` included, without `authoring.policy.enabled`.
With `autoApprove`, the server also checks on each `compileWorkflow` and `applyWorkflow`
that the policy refuses its writes in the namespace, and refuses the change when it
doesn't.
With `autoApprove`, the chart leaves out the policy rule that makes the direct-mode
ServiceAccount write triggers suspended.

Two limits bound how much a runaway agent can start. `compileWorkflow` and `applyWorkflow`
both refuse a change past either limit, and the message says what to change.

- `authoring.maxTriggersPerAgent`, 20 by default, is the most live triggers one agent may
  author. A change to one of them does not count as another. A suspended trigger whose
  approval is still open counts as live, because a person can still approve it. Such an
  approval is one that an apply opened before the operator turned on auto-approve. The server
  handles one agent's applies one at a time, so an agent can't pass the limit by applying
  several at once to one pod. The chart runs one authoring pod. In a rollout the old pod finishes its calls while
  the new one serves, and two applies, one to each pod, can then pass the limit.
- `authoring.minScheduleInterval`, 5 minutes by default, is the shortest time allowed
  between two fires of one trigger. The server measures all the trigger's schedules together,
  in their time zones, so five crons that each fire every 5 minutes, a minute apart, count as
  one a minute. It checks every fire in the coming year, and around
  each later `at` (`TestCheckInterval`). It counts an hour that a time zone repeats once. A lone `at`
  passes. The server refuses an `at` that is closer than the limit to another `at` or to a
  cron's fire, and ignores one that has passed.

Each change that lands this way writes a log line with `audit=true`, the agent, the
workflow, the generations of both objects, the digest and the reason. The receipt reports
`live`, and its detail says the change landed without approval.

## The gate in GitOps mode

`proposeWorkflow` parses and compiles the YAML and stamps the namespace and the label. It
refuses an annotation that starts with `kworkflow.dev/`, as direct mode does. It leaves
`suspend` unset, because the merge is the approval. It writes both objects to
`<directory>/<name>.yaml` on the branch `kagent-workflows/<agent>/<name>`, so a name in the
namespace is a path in the repository. It refuses these:

- A name that is not a Kubernetes object name, which keeps the path inside the directory.
  Direct mode refuses it too.
- `kustomization`, whose file would replace the one Flux generates.
- A file at that path whose objects carry another agent's label, or no label.

The server commits on top of the target branch's head, points the branch at that commit, and
opens a pull request or retitles the open one. Proposing the same name again replaces the
commit. The branch moves only after the new commit exists. So when a GitHub call fails, an
open pull request holds either its old change or the new one
(`TestAFailedGitHubCallKeepsTheOpenPullRequest`). Proposing the file that is already merged
opens nothing and closes the agent's open pull request for that name. The server never
merges.

The merge is a gate only when GitHub enforces it. The target branch needs a branch
protection rule or ruleset that requires an approving review from a code owner, dismisses
stale approvals on new commits, requires approval of the most recent reviewable push, and allows no bypass.
Without that, the token can push to the target branch, and a new proposal can change a pull
request after someone approved it. See "Protect the target branch" in
[`github-access.md`](github-access.md).

Two proposals for one name at the same time both move the same branch, and the pull request
holds whichever commit landed last. The next proposal overwrites any commit a reviewer
pushes to the agent's branch.

Flux, or another GitOps tool, applies the merged file under its own identity, which the
admission policy checks, so the agent, event source and assignee allowlists hold for merged
files too.
Four rules apply only to the writes of the direct-mode ServiceAccount and the worker's
ServiceAccount. The first policy holds three of them. Both write only labelled objects, the
direct-mode ServiceAccount writes triggers suspended, and it keeps the
`kworkflow.dev/approval-gated` annotation on every Workflow. The second policy holds the
fourth, on what they may change or delete. A refused file fails the whole Flux Kustomization
that applies it, so give the directory a Kustomization of its own.

GitOps mode cannot dry-run or read Agents, so `compileWorkflow` runs the compiler and the
API server's checks on a create, as [`kworkflow compile`](operations.md#compile-in-ci)
does, and admission policy errors appear when Flux applies the merge. The reviewer checks
these:

- Every agent step whose agent needs tool approvals has a `policy`.
- No human policy's `remind` agent needs tool approvals.
- Every step and stage, including steps inside `parallel` and `forEach`, and every human
  policy's `remind` runs only agents in `authoring.policy.agents`.
- No step or stage [calls another Workflow](auth.md#who-may-call-a-workflow).
- The trigger, and every `waitEvent` step and stage, use only event sources in
  `authoring.policy.eventSources`.
- Every human policy, `conversation.allowedSenders` and `allowedStarters` name only users
  and groups in `authoring.policy.assignees`.

The process reads its GitHub token from a mounted file on every request, so a rotated
Secret takes effect without a restart. The token needs Contents and Pull requests read and
write on the one repository. [`github-access.md`](github-access.md) shows how to mint it
from a GitHub App.

### Running both modes

The chart enables one mode per release. GitOps mode checks ownership only in the
repository, so in a shared `authoring.namespace` a merged pull request could take over a
name that direct mode gave another agent. To run both, install a second release that runs
only the GitOps authoring server:

- Set `controller.enabled`, `worker.enabled` and `server.enabled` to false.
- Give it its own `authoring.namespace` and agents. The first release's controller watches
  every namespace, so it compiles and schedules what lands there.
- Add that namespace to the first release's `server.namespaces` if its triggers use event
  sources.
- Install it without CRDs, because the first release owns them.

## Tools

`applyTool` and `proposeTool` take one kagent `RemoteMCPServer` (`api.kagent.dev/v1alpha3`),
the only kind of tool the server accepts. A prompt can steer the caller, so the server
decodes strictly into the fields an agent may set: `description`, `protocol`, `url`,
`timeout`, `sseReadTimeout` and `terminateOnClose`. It refuses every other field, because
each one hands the tool a credential or widens it:

- `headersFrom`, from a Secret or ConfigMap, would let an agent read any Secret in the
  namespace through kagent's egress gateway.
- A literal header could carry a credential the agent chose, or a `Host` that routes an
  allowed host to another backend.
- `tokenPassthrough` and `actorJwt` would send a caller's token to the URL.
- `allowedNamespaces` would share the tool with other namespaces.
- `tls` only turns verification off.

The URL must be `http` or `https` on a host in `authoring.policy.toolHosts`, on any port,
with no userinfo. The server parses it as the API server's `url()` does, so
`https://allowed@evil` names `evil` and is refused. The server stamps the namespace and the
label and drops every other label and annotation.

In GitOps mode the file is `<directory>/tools/<name>.yaml` on the branch
`kagent-workflows-tools/<agent>/<name>`, with the same rules as a watch. The subdirectory
and prefix keep a tool apart from a watch of the same name.

In direct mode nothing reaches the cluster before approval. A `RemoteMCPServer` has no
`suspend`, and kagent's controller connects to its URL for tool discovery as soon as it
exists. `applyTool` checks ownership, dry-runs the object, and starts `ToolApproval_v1` with
the ID `approve-tool/<ns>/<agent>/<name>`. The ID names the agent because no object holds
the name yet. The approver sees the URL and the description. On approval the workflow
creates the object from the spec in its input, so what was approved is what lands. A
rejection or a timeout creates nothing. A change waits for a new approval while the old spec
stays live, and applying the live spec again withdraws a waiting change. A withdrawal, by
`deleteTool` or by applying the live spec, first tells the approval to create nothing. If the
worker is already creating the approved tool, the call waits for that write to finish, so
`deleteTool` deletes what it wrote and the apply asks for approval of the live spec again.
The call waits up to a minute. If no worker answers in that time, or the write takes
longer, the call fails and says to try again. The approval closes as it takes the
withdrawal, even while it still checks the namespace. Its task leaves the inbox, even if the
call fails after that. `listMine` reads live tools from the cluster and waiting ones from
Temporal's visibility store. It also reads from there each tool approval that failed, if it
is the latest approval of the name and Temporal still keeps it. A failed approval, as when
the admission policy refused the approved tool, is `rejected`, with the failure's message. When the tool
is live, a failed approval of a change to it leaves it `live`, and the message is its
detail.

An approved tool is still unusable until a person adds it to an `Agent`'s `tools`. Agents
cannot edit `Agent` resources, so that is a second gate.

The admission policy holds the same rules for every labelled `RemoteMCPServer`, so it also
checks a merged file. `ToolSpec` in `internal/authoring/tool.go` and the policy's two
`RemoteMCPServer` rules state the rules twice, so change them together.

## Controls

Under prompt injection, an agent that can author workflows that call tools is a confused
deputy. Four controls reduce that risk, and direct mode needs all four.

- The per-agent mode allowlist. Each mode's server offers only its own propose or apply
  calls, so an agent's mode is the `RemoteMCPServer` it is bound to, never its prompt.
- The per-mode identity. A Deployment that can push to git never writes to the cluster, and
  the reverse. The chart runs one Deployment of one image per mode.
  `kworkflow authoring` has a ServiceAccount that writes the kworkflow kinds and
  `RemoteMCPServer`s in one namespace and reads no Secrets. The worker carries out each
  decision, and it already ran every approval's task. In that namespace it reads Workflows, patches
  WorkflowTriggers and `RemoteMCPServer`s, and creates `RemoteMCPServer`s. It can't create
  or delete a Workflow or a trigger. `kworkflow
  authoring-gitops` has no Role and no mounted API token, builds no Kubernetes client, and
  alone mounts the GitHub token. It uses its Temporal client only to read runs for
  `listRuns`. Temporal authenticates no caller unless its frontend requires mutual TLS
  ([Require mutual TLS in Temporal](operations.md#require-mutual-tls-in-temporal)). Even
  then, every process holds the same client certificate unless each has its own
  ([A client certificate per process](operations.md#a-client-certificate-per-process)).
  Temporal configures no authorizer by default, so that client can do anything. Its
  `respond` update needs the server's signature, but it can poll the worker's task queue
  and decide a task that way
  ([auth.md](auth.md#temporal-and-the-payload-codec)), unless the chart's
  [Temporal proxy](operations.md#let-only-the-worker-poll) is on. So the real limit on any
  process is network access to the Temporal frontend, and without a NetworkPolicy every pod
  has that access. [Who can decide tasks through Temporal](operations.md#who-can-decide-tasks-through-temporal)
  has an example NetworkPolicy.
- The admission policy. A `ValidatingAdmissionPolicy` limits which agents, event sources,
  assignees and tool hosts an agent-authored object may reference, and lets an authored
  trigger run only the Workflow of the same name. It also refuses any write
  by the direct-mode ServiceAccount or the worker that lacks the label, so neither can skip
  the policy. A second policy refuses their updates, status writes and deletes of any object
  that lacks the label. The chart refuses direct mode without the policy.
- The human gate, either the trigger approval or the merge. With `authoring.autoApprove`,
  the operator approves the admission policy's lists in advance instead of each trigger.

The server never runs a workflow, calls Jira or Slack, or creates Temporal Schedules or
sessions. The agent's authoring reference is the skill in `skills/kworkflow`, which
an `Agent` mounts through `template.inline.skills`.

## Example

The prompt above becomes these objects. The agent calls `compileWorkflow` until they
compile, then `proposeWorkflow` in GitOps mode or `applyWorkflow` in direct mode.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: jira-dashboard-watch
  labels:
    kworkflow.dev/authored-by: assistant
spec:
  steps:
    - name: diff
      agent:
        agentRef:
          name: assistant
        message: >-
          List the issues on the Jira dashboard ${{ input.dashboard }} that were created
          or updated from ${{ string(run.scheduledTime - duration('10m')) }} to
          ${{ string(run.scheduledTime) }}, by adding that range to the JQL of its filters,
          and post a summary of them to the Slack channel ${{ input.channel }}. Post
          nothing if there are none.
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: jira-dashboard-watch
  labels:
    kworkflow.dev/authored-by: assistant
spec:
  workflowRef:
    name: jira-dashboard-watch
  sources:
    - schedule:
        cron: "*/10 * * * *"
        overlap: skip
  input:
    dashboard: "https://jira.example.com/secure/Dashboard.jspa?selectPageId=10100"
    channel: "#jay"
  suspend: true   # Direct mode sets this, and the approval clears it. With autoApprove it is false. GitOps mode leaves it out.
```

The watch keeps no state between runs. Each run asks Jira for what changed in the ten minutes
before its fire time, which it reads as `run.scheduledTime`, so the platform needs no store
that a step reads across runs. The windows meet end to end even when a run starts late, so an
update appears once. A tick that Temporal skips, because the previous run is still going or
an outage outlasted the catch-up window, leaves its ten minutes unread.

## Workflows that change themselves

An agent with the authoring tools can grow and repair its own workflows: add a schedule when
asked, change a prompt that keeps failing, and remove a watch nobody needs. Everything it
changes is a declaration the platform compiles, gates and records, so a change never touches
a running run. Each run keeps the revision it started with.

These constructs exist:

| Construct | What it lets the agent do |
|---|---|
| `compileWorkflow` | Check a change before landing it, and fix its own compile errors |
| `applyWorkflow` and `proposeWorkflow` with an existing name | Replace one of its workflows. Direct mode suspends the trigger and asks again, and GitOps mode updates the open pull request |
| `authoring.autoApprove` | Land a change live with no approval when the admission policy allows every agent, event source and assignee it names, within limits on live triggers and on how often a schedule fires. See [Landing a change without approval](#landing-a-change-without-approval) |
| `listMine` | See what it authored, whether each object compiled, and whether it is live |
| `listRuns` | See how its workflow ran: which runs failed, at which step and why |
| `runStatus` | See where one of its runs is now, and who it waits on |
| `startRun` and `sendToRun` | Start a run of a Workflow that lists it in `allowedStarters.agents`, and send that run messages. Nothing lets it answer a human task |
| `deleteWorkflow` | Remove a workflow, or withdraw one still waiting for approval |
| `applyTool` and `proposeTool` | Ask for a new MCP server, always behind a person |
| The `kworkflow.dev/authored-by` label | Lets the policy, `listMine` and cleanup tell its objects from everyone else's |
| A `schedule` source with `at`, and `run.scheduledTime` | Run once at a time it chose, such as "remind me on Thursday", and name the exact window a scheduled run covers |

State that the agent learns, such as who owns what or what a team decided, is not a workflow
construct. It belongs in the agent's own memory or in a system the agent reads through its
tools, such as Jira or a document, and the workflow passes it along as data. kagent's memory
(`spec.kagent.memory` on the Harness, for agents on the kagent runtime) stores what the agent
saves with `save_memory` and finds it again by embedding search. It is keyed by the agent and
the session's creator. Every run reaches kagent as the same identity, the engine's or with
[tenancy](tenancy.md) its namespace's invoker, so all runs of a workflow share the agent's
memory. Search can miss an entry and entries expire, so it suits context,
not exact state such as a snapshot to diff against.
