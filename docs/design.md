# kworkflow: durable workflows across kagent agents

Status: proposal for the kagent maintainers. It describes a working system, built outside
kagent on kagent's public APIs only, and asks where it should live.

## Summary

kagent runs agents. Teams also need the work around an agent. They start it from a webhook
or a schedule, chain it with other agents, ask a person before something risky, wait days
for an answer or a CI result, and keep going through crashes and upgrades.
kworkflow adds that as three Kubernetes resources in the style of a kagent `Agent`,
run by Temporal.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata: {name: pr-review, namespace: team-a}
spec:
  humanPolicies:
    reviewers: {groups: [team-a-reviewers], deadline: 48h, onDeadline: reject}
  steps:
    - name: analyze
      agent:
        agentRef: {name: reviewer}
        message: Review pull request ${{ input.pr }} and rate its risk.
        policy: reviewers            # the agent's questions and tool approvals go here
    - name: approve
      if: steps.analyze.output.text.contains('high')
      approval: {policy: reviewers, title: "Merge PR ${{ input.pr }}?"}
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata: {name: pr-opened, namespace: team-a}
spec:
  workflowRef: {name: pr-review}
  sources: [{eventSourceRef: {name: github}}]
  filter: event.type == 'pull_request.opened'
  input: {pr: '${{ event.data.number }}'}
```

## The gap in kagent today

| Need | kagent v1.1.0, the latest release as of 2026-12-18 |
|---|---|
| Start an agent from an event | No event triggers. [#2185](https://github.com/kagent-dev/kagent/issues/2185) proposes webhooks, without code |
| Run several agents as one durable process | One agent per session. [#3344](https://github.com/kagent-dev/kagent/pull/3344) and [#3673](https://github.com/kagent-dev/kagent/pull/3673) proposed a graph inside one agent's actor. Both closed unmerged |
| Ask a person and wait for days | HITL works inside one session, which idles out after `sessions.idleTtl` (7 days), and only the session's owner can answer |
| Approvals with no agent, with audit of who decided | Not covered |
| Survive a crash or an upgrade mid-run | Not covered across agents |

kworkflow sits one layer above a single agent, so a graph agent, if kagent gains one, can
be one step of a workflow. Its triggers cover everything #2185 proposes.

## Design

### Resources

| Resource | Holds |
|---|---|
| `Workflow` | Steps: `agent`, `approval`, `waitEvent`, `workflow`, `parallel`, `forEach`, each with `if`, `timeout` and `retry`. They run in order, or as `stages` in a graph whose transitions can loop back, with a cap on visits. Expressions are CEL. Human policies name who answers. `allowedStarters` names the people, agents and Workflows that may start a run without an event, and `conversation.allowedSenders` who may send a run messages. `conversation.title` and `conversation.about` say what a run is about, and `conversation.place` when it gets a thread. |
| `EventSource` | A shared ingress: a signed webhook or an Alertmanager webhook with a bearer token, a CloudEvents endpoint (`direct`), a NATS JetStream stream or a Kafka topic, with correlation keys for `waitEvent`. |
| `WorkflowTrigger` | Which sources or cron schedules start a workflow, with a CEL filter, an input mapping, and a concurrency key that queues, skips or replaces runs about the same thing. |

The controller compiles each Workflow into an immutable definition addressed by digest.
A run carries its digest, so editing a Workflow never changes a run in flight.

```mermaid
flowchart LR
	trigger["WorkflowTrigger"] -- "sources[].eventSourceRef" --> source["EventSource"]
	trigger -- "workflowRef" --> workflow["Workflow"]
	workflow -. "waitEvent source and key" .-> source
	trigger -- "sources[].schedule" --> schedule["Temporal Schedule"]
	workflow -- "compiles to" --> definition["Definition, digest in status.latestRevision"]
	source -- "event, through the server" --> run["Run"]
	schedule -- "starts" --> run
	starters(["People and agents that allowedStarters names"]) -- "inbox API or startRun" --> run
	run -- "carries its own copy" --> definition
	run -- "workflow step" --> called["Run of another Workflow"]
```

For an event, the server compiles the Workflow when the event arrives. For a schedule, the
controller compiles it when it reconciles the trigger. For a run that a person starts in the
inbox or an agent starts with `startRun`, the server that takes the request compiles it then.
A run that [another run called](runtime.md#calling-another-workflow) compiles its own when it
starts. Each way, the run carries that copy.

### Runtime

Temporal runs a generic interpreter over the compiled definition. No code is generated per
workflow. One image runs as six Deployments, split by what each may touch:

| Component | Does | Holds |
|---|---|---|
| `controller` | Compiles resources, sets their `Compiled`, `CallsBlocked`, `Scheduled` and `SeparationOfDutiesUnenforced` conditions, keeps one Temporal Schedule per schedule source. Controllers elect one leader through a Lease, and only it reconciles | Status writes, the Lease, Temporal. Reads the Person records |
| `worker` | Runs workflows, calls kagent, and carries out direct-mode approvals | The kagent credential. Trusts the response public keys. Reads kagent Agents, AgentTemplates, Harnesses, ModelConfigs and RemoteMCPServers in every namespace, and may `get` Workflows in the served ones. Mints tenant tokens. With direct-mode authoring, patches WorkflowTriggers, and creates and patches RemoteMCPServers in the authoring namespace. No other Kubernetes API |
| `server` | Event gateway, inbox API and UI, JetStream and Kafka consumers | Source Secrets and the response signing key. No kagent credential |
| `authoring` | Lets agents apply Workflows and WorkflowTriggers, follow their runs, and start and message runs of a Workflow whose `allowedStarters.agents` names them. Off by default | Writes those two kinds and RemoteMCPServers in one namespace. Reads kagent Agents, AgentTemplates and Harnesses in that namespace, and ModelConfigs and RemoteMCPServers in every namespace |
| `authoring-gitops` | Lets agents propose the same objects as a pull request. Off by default | A GitHub token for one repository. Reads runs from Temporal. No Kubernetes access |
| `tools` | [Calls MCP tools for the worker](operations.md#call-an-mcp-tool-without-a-model), from a list that the operator keeps. No step uses it yet. Off by default | The credentials of the listed MCP servers. Reads those RemoteMCPServers and their Secrets by name. No access to Temporal |

```mermaid
flowchart TB
	people(["People"]) -- "inbox, OIDC" --> server
	senders(["Event senders"]) -- "webhook, CloudEvents" --> server
	bus[("NATS JetStream, Kafka")] -- "pull" --> server
	worker -- "A2A" --> kagent["kagent A2A gateway and agents"]
	kagent -- "MCP" --> authoring
	kagent -- "MCP" --> gitops["authoring-gitops"]
	server -- "read, Secrets, TokenReview" --> k8s[("Kubernetes API")]
	server -- "start, update, list" --> temporal[("Temporal")]
	controller -- "watch, status" --> k8s
	controller -- "Schedules" --> temporal
	worker -- "poll, start runs" --> temporal
	worker -- "TokenRequest, with per-namespace invokers,<br/>approval decisions" --> k8s
	authoring -- "write" --> k8s
	authoring -- "approvals, runs" --> temporal
	gitops -- "read runs" --> temporal
	gitops -- "pull requests" --> github[("GitHub repository")]
	signingKey[("Response signing private key")] -- "only the server mounts it" --> server
	publicKeys[("Response public keys")] -- "verify each answer" --> worker
	server & worker & controller & authoring & gitops -- "OTLP" --> otel[("OpenTelemetry Collector,<br/>when otlpEndpoint is set")]
```

### Agent steps over kagent's public API

A step calls an agent through kagent's A2A gateway (`POST /agents/{ns}/{name}`) as a
ServiceAccount, never through internal routes. It opens a task with a message ID derived
from the step, so a retry never opens a second task. It then polls with an activity's
retry delay, so a step that waits days adds almost nothing to history. On
`input-required` it opens a human task and relays the decision with the HITL extension.
kagent accepts a stale request ID and then fails the task, so the step checks the pending
request again before every send. The decision is made exactly once. Delivery to kagent is
at least once, and the step recognizes a resend in the task's history.

### Events

The gateway evaluates filters and makes one durable `StartWorkflow` per event before it
acks, so a sender's retry never starts a second run. Each source has a dedupe key: a hash
of a GitHub delivery's signed body, a Standard Webhooks delivery's signed ID, a hash of an
Alertmanager notification's group, status and the alerts in that status, the CloudEvents `source` and `id`,
or the stream position. The
server acknowledges JetStream messages and commits Kafka offsets only after the durable
start, and sends poison messages to a dead-letter subject or topic. While the dead-letter
publish fails, as when no stream captures the subject, the server retries the message, and
a Kafka partition waits behind it. The retries go on until the publish succeeds. A stream
or topic can delete the message first, as a JetStream [`MaxAge`](runtime.md#jetstream-sources)
does, and then the message has no run and no dead letter. A trigger with a
concurrency key sends its runs through a per-key lane workflow, which runs them one at a
time, skips an event, or replaces the running run, so a push and a comment on one pull
request can't both post a review. A `waitEvent` step waits for a correlated event, such as
CI passing on the commit a review is about. An event that arrives before the run reaches
its wait is kept for it.

### People

Every question and approval is a Temporal child workflow with a deadline. The inbox lists
tasks from Temporal's visibility store and records who answered. The task's own update
validator decides who may answer. Notifications go to a chat webhook, or to a phone through
Home Assistant's companion app with Approve and Reject buttons. A policy can also start a
notifier agent on an interval while its task is open. The engine owns when a reminder starts
and who may answer, and the agent decides who to message and how to escalate. People sign
in with OIDC.

The inbox also starts runs and serves open ones. It starts a run for a person whom the
Workflow's `allowedStarters` names, takes messages that the run's working agent or its next
agent step receives in its data, and reports which stage or step a run is in and the open tasks assigned to
the reader. It also carries a conversation between people and one agent, for a person whom
RBAC lets talk to that agent. The [Slack bridge](slack.md) carries both to Slack threads.

The sequence below follows one event through an agent step that asks a person a question.

```mermaid
sequenceDiagram
	participant S as Sender
	participant G as server
	participant T as Temporal
	participant W as worker
	participant K as kagent
	participant P as Person
	S->>G: event
	G->>G: verify, filter triggers, compile Workflow
	G->>T: start EventDispatch, one ID per event
	G-->>S: 202 Accepted
	T->>W: EventDispatch
	W->>T: StartRuns starts each WorkflowRun with its definition
	W->>K: open task, message ID from the step
	loop until the task changes
		W->>K: poll task
	end
	K-->>W: input-required
	W->>T: start HumanTask child workflow
	W-->>P: notice through the chat webhook, when one is set
	P->>G: answer in the inbox
	G->>T: signed respond update on the HumanTask
	T->>W: decision
	W->>K: send the answer with the HITL extension
	K-->>W: completed
```

### Agents that author workflows

Agents add workflows through an MCP server. They call `compileWorkflow`, then either
`applyWorkflow` or `proposeWorkflow`. `applyWorkflow` lands the objects suspended until a
person approves, or live when the operator turns on `authoring.autoApprove`.
`proposeWorkflow` opens a pull request on a GitOps repository. The agent's tool
binding picks the mode, not its prompt. The server checks proposals against the CRD schema
before they land, and labels authored objects with the agent's name.

In both modes, an agent follows the runs of a workflow it authored with `listRuns` and
`runStatus`. In direct mode, an agent that a Workflow's `allowedStarters.agents` names can
also start a run of it with `startRun`, follow that run, and send it messages with
`sendToRun`. No tool answers a human task.

### Tenancy

A tenant is a namespace. kagent v1.0.1 and v1.1.0 authenticate callers but authorize
nothing per caller, so kworkflow enforces the boundaries itself:

- Workflows reference agents, sources and policies in their own namespace only.
- The worker calls each namespace's agents as that namespace's invoker ServiceAccount,
  minted through TokenRequest, so kagent keeps sessions and agent memory per tenant.
- Machines send events with their own Kubernetes token, checked by TokenReview and RBAC on
  `eventsources/events`, and become the run's initiator.
- The inbox shows a namespace's runs only to people RBAC lets read its Workflows.

[`tenancy.md`](tenancy.md) has the details.

### Operations

Every process exports OpenTelemetry metrics and traces. Each event, each run
and each message to an agent has a trace of its own, linked to the one that started it. A failed
step's span carries the type of its failure. The run's trace, the agent traces it links to and
one log query diagnose a failed run, without Temporal's UI.

Outputs over a threshold go to S3 through Temporal's External Storage. Payloads can be
encrypted with AES-256-GCM and a rotating key ring. Temporal's UI decodes them through the
server's codec endpoint, open only to an allow-list of users and groups.

The worker supports Temporal Worker Versioning with AutoUpgrade, and CI replays recorded
histories of each workflow type.

## Evidence

Each claim above has a test that runs in CI, against real Temporal and, where it matters,
a real Kubernetes API server.

| Claim | Test |
|---|---|
| A decision is made once, under concurrent answers | `TestRealTemporalSemantics` |
| A `waitEvent` gets its event whichever arrives first | `TestWaitEventRace` |
| A 50-item fan-out holds at most its concurrency in kagent sessions | `TestFanOutRespectsLimits` |
| A 1 MB agent reply stays out of history | `TestLargePayloadsStayOutOfHistory` |
| A trace for the webhook, a linked one for the run it starts, and a linked one per agent message | `TestTraceFromWebhookToKagent` |
| A conversation turn runs in the trace of the message that asked for it | `TestTraceFromAConversationMessageToKagent` |
| A Kafka message starts one run and its offset commits after the durable start | `TestKafkaMessageStartsARun` |
| Payloads are encrypted in Temporal | `TestPayloadsAreEncrypted` |
| A machine sends events as its own identity, limited by RBAC | `TestCallersAskTheAPIServer` |
| Two tenants stay isolated end to end | `TestTwoTenantsAreIsolated` |
| A run survives a worker restart | `TestAContinuedStageLoopSurvivesAWorkerRestart` |
| The current code replays a recorded history of each workflow type | `TestReplayRecordedHistories`, `TestReplayRecordedApprovals` |
| An agent authors a workflow, and it lands through review | `TestAgentAuthorsAWorkflowUnderApproval`, `TestAgentProposesAWorkflowByPullRequest` |

`TestEventToAgentToHuman` needs a real kagent, so it runs outside CI. In it, a run survives
`kill -9` on the worker twice. It has also run on a four-node k3s cluster against
kagent v1.0.1 with Substrate.

[`load.md`](load.md) has load results with the limiter of each number. With Temporal
on a four-node cluster (Postgres on replicated network storage), the gateway accepted 50
events/s at p99 166 ms. Temporal's persistence, not kworkflow, limited how fast runs
started. On a local dev server the gateway accepted 100 events/s.

## Limits and security

### Stand-ins to replace

A real deployment must replace these:

- The inbox takes OIDC ID tokens or static tokens and has no login page. A browser needs a
  login proxy such as oauth2-proxy in front.
- `excludeInitiator` holds only for an initiator the server verifies: a GitHub sender, by
  user ID or login, the Kubernetes identity that sends to a `direct` source, or the person who starts
  the run in the inbox. The run records which of these systems the initiator is in. When
  an agent starts a run with `startRun`, the run records the `agent` system, where no person
  has an account, so `startRun` refuses a Workflow whose task policy uses `excludeInitiator`. The
  inbox compares it with the responder's account in that system, which an ID token claim
  or a static token names, and refuses a responder with no account there. For webhooks of other profiles, shared tokens, NATS and
  Kafka, the sender chooses the initiator or names none. A step that excludes such an
  initiator fails with `InitiatorUnmapped` when its task would open, as does one whose
  initiator is in a system the inbox knows no accounts in. The inbox also knows the GitHub
  accounts that Person records list. The trigger reports sources
  whose runs would fail with a `SeparationOfDutiesUnenforced` condition. Only the issuer
  may set the account claims. A person who can set their own `github` claim can name
  another account and approve their own run.
- Audit is a log line, not an append-only store.
- The server can read every Secret in the namespaces it serves. Tenancy separates kagent
  identities and inbox views per namespace, but kagent itself enforces nothing per caller.
- The authoring server's static token file (`--agent-tokens`) is for clusters without
  Substrate. With Substrate, the server verifies kagent's per-session actor JWT.

### Known limits

- Without [external storage](operations.md#large-payloads), an agent reply or request for
  input over 256 KiB fails its step with `OutputTooLarge`, a rendered step over 1.5 MiB
  fails with `InputTooLarge`, and a `spec.output` over 1.5 MiB fails the run with
  `ResultTooLarge`. A step that no longer fits in 45 MiB of history fails the run with `RunTooLarge`.
- Sessions stay after a step and expire at kagent's `sessions.idleTtl`, 7 days by default.
  If a session expires while a human task is open, the answer fails as `SessionLost`.
- Each run pins its workflow definition, but each step uses the agent's latest revision.
- A locked session (kagent #3312) needs an operator. No kagent release fixes it as of
  2026-12-18, when v1.1.0 is the latest. See [Locked sessions](operations.md#locked-sessions).
- Dedupe lasts as long as Temporal's retention. A later redelivery starts a new run.
- Senders that don't retry, such as GitHub, can lose events during a Temporal outage.
- Temporal TLS and client authentication are opt-in. Without them, anything that reaches
  the Temporal frontend can read every run. A task accepts only an answer the server signed
  ([Response signing](operations.md#response-signing)), but any client Temporal accepts can
  poll the worker's task queue and decide a task that way, unless the chart's
  [Temporal proxy](operations.md#let-only-the-worker-poll) is on. See
  [Who can decide tasks through Temporal](operations.md#who-can-decide-tasks-through-temporal).
- Failure messages stay plain text with payload encryption on
  ([#7](https://github.com/kworkflow-dev/kworkflow/issues/7)).
- The real-kagent test used a trivial agent and short waits. No test covers a long
  conversation's suspend and resume, what open sessions do when the worker's
  ServiceAccount is recreated, or a repeated opening after its session was deleted.

### Security

- Under kagent's default authorizer, the worker's kagent credential can reach any agent.
  The compiler allows only agents in the workflow's namespace, so restrict who can create
  Workflows.
- kagent's insecure auth mode trusts `X-User-Id`, so any in-cluster caller can act as the
  engine. Turn on ServiceAccount auth and restrict port 8083.
- Webhooks can drive tool-using agents. Put event content in `data`, use a least-privilege
  `EgressPolicy`, and require approval on destructive tools. These steps reduce
  prompt-injection risk but don't remove it.
- Temporal's database and UI show payloads unless you turn on payload encryption. Even
  then, workflow IDs and search attributes stay readable, including the user and group
  names a task is assigned to. See [Payload encryption](operations.md#payload-encryption).

## What kagent could provide

The asks, smallest first:

1. **An authorizer the shipped controller can use**
   ([#3326](https://github.com/kagent-dev/kagent/issues/3326) asks for a webhook one, open
   with no fix PR as of 2026-11-19), so kagent, not every client, enforces which caller may
   invoke which agent.
2. **Recovery from a locked session**
   ([#3312](https://github.com/kagent-dev/kagent/issues/3312), fix in
   [#3654](https://github.com/kagent-dev/kagent/pull/3654), open as of 2026-11-19). A
   suspend with an unknown outcome locks the session, and kagent then refuses answers,
   cancel and delete.
3. **A way to tell an expired session from a hidden one**, so a client can tell a lost
   session from a missing permission.
4. **A per-session TTL**, so a long human wait does not depend on a cluster-wide
   `sessions.idleTtl`.
5. **A published HITL schema** ([#3412](https://github.com/kagent-dev/kagent/issues/3412),
   with #3414 and #3424 open as of 2026-11-19), so clients can validate against it
   instead of copying wire types.
6. **`go/api` as its own Go module**, so clients can import kagent's types.
7. **A trusted per-user claim on MCP calls**, so one agent can act for many people.

## Where should it live

The maintainers choose one of three options:

| Option | Fit |
|---|---|
| A kagent-dev project beside kagent | Keeps kagent small, and Temporal stays an optional dependency |
| Part of kagent | One install, but Temporal becomes kagent's dependency |
| Stays separate | No coordination, but CRD names and the API group need agreement before v1 |

The API group is `kworkflow.dev` today and can change before v1.

## Try it

[`demo.md`](demo.md) walks through the end-to-end demo. A pull request starts a review, the
agent asks a question, and a person answers. A high-risk result waits for an approval and a
CI result, and the run survives a worker crash.
