# kagent-workflows and Argo Workflows

Status: compared on 2026-12-07 against Argo Workflows v4.1.7 and Argo Events v1.9.13, the
latest releases on that day. The links go to Argo's documentation at `/en/latest/`. Read
the Docs builds those pages from Argo's `main` branch, so a page can describe a feature
newer than v4.1.7. The comparison says so where that matters.

## The question

Both projects run multi-step workflows declared as Kubernetes resources. Which one fits a
given job, and can they work together?

## The short answer

Argo Workflows runs containers. Each step is a pod, and a workflow is a pipeline or a DAG
of pods that pass parameters and artifacts. It suits CI, data processing, machine learning
and batch jobs. It is a mature CNCF project.

kagent-workflows runs kagent agents and asks people. Each step is a call to an agent over
A2A, an approval in an inbox, or a wait for an event. A run can wait days for a person or
for CI and survive restarts while it waits. It is a young proof of concept with changing
APIs.

When a step's work is a program to run, pick Argo. When a step's work is a conversation
with an agent or a decision by a person, pick kagent-workflows. Many teams will want both,
and [Using both](#using-both) shows how they connect.

| If you need | Use |
|---|---|
| To run containers, scripts or Kubernetes jobs as steps | Argo |
| To pass files between steps | Argo |
| A DAG, deep nesting or thousands of parallel tasks | Argo |
| Retry policies with backoff, memoization, exit handlers | Argo |
| A UI that draws each run's graph | Argo |
| A simple yes-or-no gate in a container pipeline | Argo |
| A mature, CNCF graduated project | Argo |
| Steps that are kagent agents | kagent-workflows |
| Approvals with named approvers, deadlines, reminders and `excludeInitiator` | kagent-workflows |
| Agent questions and tool approvals answered in one inbox | kagent-workflows |
| A wait for a correlated event that may arrive early | kagent-workflows |
| Agents that author workflows under review ([agent-authored workflows](agent-authored-workflows.md)) | kagent-workflows |
| An agent that decides and a pipeline that acts | Both, through a `direct` EventSource |

Picking kagent-workflows also means accepting an alpha API and running Temporal.

## Comparison

| Area | Argo Workflows | kagent-workflows |
|---|---|---|
| Built for | Container pipelines, DAGs, CI, data and ML jobs | Runs across kagent agents and people, started by events and schedules |
| Unit of work | A pod per step, or HTTP and plugin steps in one agent pod per workflow | An A2A task on a kagent agent, an approval, or a `waitEvent` |
| Run state | The Workflow object's status, offloaded to SQL when large, archived to SQL when done | Temporal's workflow history |
| Human input | A `suspend` step, resumed by a person or after a `duration` | Approval steps and agent questions with policies: assignees, deadlines, reminders, `excludeInitiator` |
| Events | Argo Events sensors, or Argo's own event API to submit a template | `EventSource` and `WorkflowTrigger` in the same API, with correlation keys for running workflows |
| Expressions | govaluate in `when`, expr in `{{= }}` tags | CEL with an allowlist and a cost limit |
| Fan-out | Steps, DAGs with `depends`, loops, nesting, parallelism limits at every level | `parallel` and `forEach`, one level deep, 200 items per `forEach` |
| Retries | `retryStrategy` with policy, backoff and an expression | `retry.maxAttempts` on agent steps |
| Artifacts | S3, GCS, Azure, Artifactory, HDFS, OSS, Git, HTTP, Raw and plugins, with garbage collection | None |
| UI | A UI with each workflow's graph, logs and controls | An inbox of tasks and a list of runs. Temporal's UI for history |
| Tenancy | Cluster-wide or namespaced installs, a ServiceAccount per workflow, SSO mapped to ServiceAccounts | References within a namespace. With tenancy on: an invoker ServiceAccount per namespace and inbox access by RBAC |
| To run | Controller, Argo Server, an optional database | Temporal and its database, kagent, and three to five kagent-workflows Deployments |
| Maturity | CNCF graduated in 2022 | A proof of concept, `v1alpha1` |

The sections below explain each row.

## What each is for

Argo Workflows describes itself as a container-native workflow engine. A template is a
container, a script, a Kubernetes resource to create, a `suspend`, an HTTP request or a
plugin call, and `steps` and `dag` templates arrange them
([core concepts](https://argo-workflows.readthedocs.io/en/latest/workflow-concepts/)).
Steps pass parameters and files to each other, so a build, a test and a deploy fit in
one workflow.

kagent-workflows has no step that runs a container. A step is an `agent` step, an
`approval` step or a `waitEvent` step, or a `parallel` or `forEach` step that holds those
([design](design.md#resources)). Anything that runs code does so inside a kagent agent,
through the agent's tools. The engine adds what a single kagent session lacks: event and
schedule triggers, several agents in one durable run, human decisions with audit, and
waits of days ([the gap in kagent today](design.md#the-gap-in-kagent-today)).

## The unit of work

In Argo, each step or DAG task makes a pod with a `main` container and Argo's `init` and
`wait` containers ([architecture](https://argo-workflows.readthedocs.io/en/latest/architecture/)).
HTTP and plugin templates are the exception. They run in one agent pod per workflow, and
when that pod fails, its replacement reruns every task that has no result yet
([HTTP template](https://argo-workflows.readthedocs.io/en/latest/http-template/#argo-agent-pod-failures)).
Argo's docs at `/en/latest/` also describe hot workers, which run tasks on long-lived pods,
but they are experimental and arrive in v4.2, after v4.1.7
([hot workers](https://argo-workflows.readthedocs.io/en/latest/hot-workers/)).

In kagent-workflows, an agent step opens an A2A task on a kagent agent, with a message ID
derived from the step, so a retry of the call never opens a second task. The worker then
polls the task. When the agent asks a question or a tool needs approval, the step opens a
human task and relays the answer ([agent steps](design.md#agent-steps-over-kagents-public-api)).
No pod starts per step. The agent's own runtime does the work, and a step that waits days
for it adds almost nothing to the run's history.

So the cost model differs. An Argo step costs a pod's startup and resources. An agent step
costs a kagent session and the model's tokens.

## Durable state

Argo keeps a workflow's progress in the Workflow object's status, compressed. A Kubernetes
object must stay under 1 MB, so a large workflow's node status can be offloaded to
PostgreSQL, MySQL or MariaDB ([offloading large
workflows](https://argo-workflows.readthedocs.io/en/latest/offloading-large-workflows/)).
Finished workflows can be archived to the same kinds of database, kept forever by default
([workflow archive](https://argo-workflows.readthedocs.io/en/latest/workflow-archive/)).
The controller reconciles from the object, so its state is as durable as etcd and the
offload database.

kagent-workflows keeps nothing of its own. Each run is a Temporal workflow, and Temporal's
history records every step, answer and event
([other engines](other-engines.md#what-depends-on-temporal)). A worker that crashes
replays the history and continues. Each run carries the compiled definition it started
with, so editing a Workflow never changes a run in flight. Step outputs stay in history,
which fails a payload over 2 MB unless [external storage](operations.md#large-payloads) is
on.

Both are durable. The difference is where the limits sit. Argo's limit is the object's
size in etcd, and offloading moves past it. kagent-workflows' limits are Temporal's
history and payload sizes, and Temporal must be run and backed up.

## Long waits and people

Argo's `suspend` template pauses a workflow until someone runs `argo resume`, or until an
optional `duration` passes
([suspending](https://argo-workflows.readthedocs.io/en/latest/walk-through/suspending/)).
A suspend step can declare parameters that a person fills in through the UI, as text or a
choice from a list, and the docs' first example is a YES or NO approval before a
production deploy
([intermediate inputs](https://argo-workflows.readthedocs.io/en/latest/intermediate-inputs/)).
The CLI can resume one node or set a node's outputs
([argo resume](https://argo-workflows.readthedocs.io/en/latest/cli/argo_resume/),
[argo node](https://argo-workflows.readthedocs.io/en/latest/cli/argo_node/)). Argo's docs
describe no approver list, no deadline that rejects, no reminders and no rule that the
person who started a workflow may not approve it. Who can resume a workflow follows from
who can act on it through the Argo Server or the Kubernetes API.

In kagent-workflows, a person's decision is a step with a policy:

- A `humanPolicies` entry names the users and groups who may answer, a `deadline`, and
  whether a missed deadline rejects or fails.
- `separationOfDuties: excludeInitiator` refuses the person who caused the event, when the
  source verified who that was
  ([rule 7 of the skill](../skills/kagent-workflows/SKILL.md#rules)).
- `remind` starts a notifier agent on an interval while a task is open
  ([reminders](runtime.md#reminders)).
- The inbox lists each person's tasks, records who answered, and accepts exactly one answer
  per task ([the inbox list](runtime.md#the-inbox-list)).
- An agent's own questions and tool approvals in the middle of a step go to the same
  inbox, under the same policy.

If the approval is one gate in a container pipeline, Argo's suspend step is enough. If
approvals carry policy, deadlines and audit, or come from agents mid-task, kagent-workflows
does more of the work.

## Events

Argo Workflows accepts events on its own API, `POST /api/v1/events/{namespace}/{discriminator}`.
A WorkflowEventBinding selects the events and submits a WorkflowTemplate. That is all it
does with an event ([events](https://argo-workflows.readthedocs.io/en/latest/events/)).

Argo Events is the separate project for the rest. It has more than 20 event sources,
including webhooks, GitHub, GitLab, Kafka, NATS, SQS and calendars, an event bus on NATS or
Kafka, and sensors that filter events and fire triggers
([Argo Events](https://argoproj.github.io/argo-events/),
[filters](https://argoproj.github.io/argo-events/sensors/filters/intro/)). Its Argo
Workflow trigger runs the Argo CLI's submit, submit-from, resubmit, resume, retry,
suspend, stop or terminate on a workflow
([Argo Workflow trigger](https://argoproj.github.io/argo-events/sensors/triggers/argo-workflow/)).
A resume names the workflow to resume, so the sensor has to know that name. An event that
arrives before the workflow suspends has nowhere to wait. The resume finds no suspended
step and returns success without doing anything
([Argo source](https://github.com/argoproj/argo-workflows/blob/v4.1.7/workflow/util/util.go#L521)),
so a retry strategy on the trigger doesn't catch it.
[`wait-event.md`](wait-event.md#off-the-shelf-check) weighed this and chose not to build on
Argo Events.

kagent-workflows has fewer sources: signed webhooks, Alertmanager, CloudEvents over HTTP,
NATS JetStream and Kafka. They are in the same API as the workflows. An `EventSource`
declares `correlation` keys, such as a commit SHA, and a `waitEvent` step waits for the
event with its key. An event that arrives before the run reaches the wait is kept for up
to 24 hours ([waiting for events](runtime.md#waiting-for-events)). The gateway dedupes
each event and starts at most one run per matching trigger, and a trigger's `concurrency`
key queues, skips or replaces runs about the same thing ([concurrency
keys](runtime.md#concurrency-keys)).

Argo Events reaches far more systems. kagent-workflows matches an event to the run that is
waiting for it. With Argo Events, you build that matching yourself.

## Expressions

Argo evaluates `when` conditions with govaluate
([conditionals](https://argo-workflows.readthedocs.io/en/latest/walk-through/conditionals/))
and `{{=...}}` expression tags with expr, plus Sprig functions
([variables](https://argo-workflows.readthedocs.io/en/latest/variables/)). DAG tasks use a
separate `depends` syntax, such as `task.Succeeded || task.Skipped`
([enhanced depends](https://argo-workflows.readthedocs.io/en/latest/enhanced-depends-logic/)).
Argo's docs describe no cost limit on an expression.

kagent-workflows uses CEL everywhere: trigger filters, inputs, step conditions, templates
and correlation keys. Only allowlisted functions compile, each is charged for its work,
and one evaluation may cost at most 1,000,000 units and run for at most 1 second
([expressions](../skills/kagent-workflows/SKILL.md#expressions),
[CEL functions](cel-functions.md)). The bound matters because a webhook's payload reaches
these expressions, and the gateway evaluates them inside the sender's request. The cost is
a smaller function set than Sprig offers.

## Parallelism and DAGs

Argo has both a steps template and a DAG template, with `dependencies` or a `depends`
expression. Loops come from `withItems`, `withParam` and `withSequence`
([loops](https://argo-workflows.readthedocs.io/en/latest/walk-through/loops/)). Templates
nest freely. `parallelism` limits pods per workflow and per template
([fields](https://argo-workflows.readthedocs.io/en/latest/fields/#workflowspec)), the
controller limits workflows per cluster and per namespace
([parallelism](https://argo-workflows.readthedocs.io/en/latest/parallelism/)), and
semaphores and mutexes limit concurrency across workflows
([synchronization](https://argo-workflows.readthedocs.io/en/latest/synchronization/)).

kagent-workflows runs steps in order, with `parallel` for a few different branches and
`forEach` for one body per item. Fan-out nests one level. A `forEach` refuses more than
200 items and runs 5 at once by default. There is no DAG.
[`parallel-and-foreach.md`](parallel-and-foreach.md#alternatives) explains why: a
`dependsOn` graph was considered and rejected, the loop variable `item` is copied from
Argo's `withItems`, and a list of nested steps replaces Argo's nested steps template. The
limits protect two things: kagent, which opens a session per agent step, and the run's
Temporal history.

For large, deep or irregular graphs, Argo is the better tool.

## Retries and timeouts

Argo's `retryStrategy` sets a limit, a policy (Always, OnFailure, OnError or
OnTransientError), exponential backoff with a cap, an expr expression over the last
attempt's exit code, status, duration and message, and node anti-affinity for the next
attempt ([retries](https://argo-workflows.readthedocs.io/en/latest/retries/)). `argo
retry` reruns the failed steps of a finished workflow, and `argo resubmit --memoized`
reuses steps that succeeded ([argo
retry](https://argo-workflows.readthedocs.io/en/latest/cli/argo_retry/), [argo
resubmit](https://argo-workflows.readthedocs.io/en/latest/cli/argo_resubmit/),
[memoization](https://argo-workflows.readthedocs.io/en/latest/memoization/)).
`activeDeadlineSeconds` bounds a workflow or a template, and `onExit` and lifecycle hooks
run cleanup
([timeouts](https://argo-workflows.readthedocs.io/en/latest/walk-through/timeouts/),
[lifecycle hooks](https://argo-workflows.readthedocs.io/en/latest/lifecyclehook/)).

kagent-workflows has `retry.maxAttempts` on agent steps only. Each attempt opens a new
kagent session after named failures such as `SessionLost` or `StepTimedOut`, and a
rejection is never retried. There is no backoff setting, no retry of a finished run, no
memoization and no exit handler. Each step has a `timeout`, six days by default. Retrying
an agent is riskier than retrying a container, because an agent's tools may have acted
before it failed, so the skill tells authors to retry only agents whose work is safe to
repeat.

## Artifacts

Argo passes files between steps through artifact repositories: S3, GCS, Azure Blob,
Artifactory, HDFS, Alibaba OSS, HTTP and drivers that run as plugins, plus Git and Raw
for inputs only, with garbage collection for several of them ([artifact
repositories](https://argo-workflows.readthedocs.io/en/latest/configure-artifact-repository/),
[artifact plugins](https://argo-workflows.readthedocs.io/en/latest/artifact-plugin/)).

kagent-workflows has no artifacts. Steps pass JSON values: an agent's reply text and the
JSON object it returns. External storage moves large payloads out of Temporal's history,
but a step cannot name a file for the next step. Agents that need to share files use their
own tools, such as a Git repository or a bucket an MCP server exposes.

## UI and observability

Argo Server serves a UI to see and manage workflows
([Argo Server](https://argo-workflows.readthedocs.io/en/latest/argo-server/)), and the
controller exports Prometheus or OpenTelemetry metrics, with custom metrics declared in a
workflow ([metrics](https://argo-workflows.readthedocs.io/en/latest/metrics/)).

kagent-workflows' server has an inbox page that lists a person's tasks and the runs they
may see that are running or finished in the last day, with each run's ID, status and start
time. It draws no graph and shows no step logs. Temporal's UI shows a run's full history
to operators. Every process exports OpenTelemetry metrics and traces, one trace follows an
event from the webhook to the call to kagent, and the chart ships alerts and Grafana dashboards
([metrics](operations.md#metrics), [diagnose a failed run](operations.md#diagnose-a-failed-run)).

Argo's UI is the better place to watch a pipeline run. kagent-workflows' only page is the
inbox, where people act on a run. Operators use traces and logs.

## Multi-tenancy and access

Argo installs cluster-wide or in one namespace
([managed namespace](https://argo-workflows.readthedocs.io/en/latest/managed-namespace/)).
Each workflow or template runs pods as a ServiceAccount it names
([service accounts](https://argo-workflows.readthedocs.io/en/latest/service-accounts/)).
The Argo Server authenticates with the caller's Kubernetes token or with SSO through OIDC
or Dex, and SSO RBAC maps groups to ServiceAccounts
([auth modes](https://argo-workflows.readthedocs.io/en/latest/argo-server-auth-mode/),
[SSO RBAC](https://argo-workflows.readthedocs.io/en/latest/argo-server-sso/#sso-rbac)).
ClusterWorkflowTemplates share templates across namespaces
([cluster workflow templates](https://argo-workflows.readthedocs.io/en/latest/cluster-workflow-templates/)).

kagent-workflows makes a namespace the tenant. A workflow references agents, sources and
policies in its own namespace only. Tenancy is off until you set
`tenancy.invokerServiceAccount`. With it on, the worker calls each namespace's agents as
that namespace's invoker ServiceAccount, and the inbox shows a namespace's runs only to
people RBAC lets read its Workflows. With it off, the worker calls every agent as itself
and the inbox shows every run to every user ([tenancy](tenancy.md)). There is nothing like
a cluster-scoped template. kagent itself does not authorize which caller may invoke which
agent, so kagent-workflows enforces the boundary, and [`auth.md`](auth.md#findings) lists
the open findings.

## What you run

Argo needs the workflow controller, and the Argo Server for the UI and API. The archive and
node status offloading need PostgreSQL, MySQL or MariaDB
([architecture](https://argo-workflows.readthedocs.io/en/latest/architecture/)). Argo
Events, when you need it, adds its own controller and an event bus on NATS or Kafka
([event bus](https://argoproj.github.io/argo-events/eventbus/eventbus/)).

kagent-workflows needs a Temporal cluster with its own database, kagent, and its own
`controller`, `worker` and `server` Deployments, plus two optional authoring servers
([runtime](design.md#runtime), [deploying](operations.md#deploying)). A browser needs a
login proxy in front of the inbox. [`other-engines.md`](other-engines.md) names Temporal
as the platform's main operational risk. If you already run Temporal, you add three to
five Deployments. If you don't, running Temporal is most of the work.

## Maturity

Argo joined the CNCF as an incubating project in 2020 and graduated in December 2022
([CNCF](https://www.cncf.io/projects/argo/)). Its 4.x line was at v4.1.7 when this was
written.

kagent-workflows is a proof of concept. Its API group is `v1alpha1` and will change. Its
README says to read its [limits and security](design.md#limits-and-security) before you
run it anywhere real. Its tests cover crash recovery, races, tenancy and upgrades
([evidence](design.md#evidence)), but tests are not production history.

## Using both

kagent-workflows has no Argo step, and Argo has no kagent step. The paths below connect
them. The first is built from existing pieces that each have tests, though no test posts
from an Argo workflow end to end. The others are possible, but no test or example in this
repository covers them.

**Argo starts a run or wakes a waiting one (works today, no end-to-end test).** A `direct`
EventSource takes a CloudEvent at `POST /v1/events/<namespace>/<source>` with a bearer
token ([direct](../skills/kagent-workflows/references/events.md#direct)). An Argo HTTP
template ([HTTP template](https://argo-workflows.readthedocs.io/en/latest/http-template/))
can post it, with the token in a header whose `valueFrom.secretKeyRef` reads a Secret
([HTTPHeader](https://argo-workflows.readthedocs.io/en/latest/fields/#httpheader)). The
agent pod resolves the Secret as the workflow's ServiceAccount, so that account needs
`get` on it. A container step can instead send a projected ServiceAccount token whose
audience is the server's event audience, `kagent-workflows` by default. The run's
initiator is then that ServiceAccount, and RBAC limits which sources it may send to. The
event either starts a run through a `WorkflowTrigger` or reaches a run waiting in a
`waitEvent` step by its correlation key. Put the post in the workflow's `onExit` handler,
and a waiting run learns when the Argo workflow ends, whether it succeeded or failed.

**A run starts an Argo workflow (possible, not built).** An agent step can start an Argo
workflow only through a tool its agent has: an MCP server that calls the Argo Server's
submit API or creates Workflow objects
([Argo Server API](https://argo-workflows.readthedocs.io/en/latest/swagger/)). No such
server ships with kagent-workflows. Together with the first path, this gives the common
shape: an agent decides, a person approves, the agent submits an Argo pipeline, and a
`waitEvent` step waits for the pipeline's `onExit` event, keyed by an ID the run passed
in.

**Argo calls a kagent agent directly (possible, awkward).** kagent's A2A gateway is a
JSON-RPC task that the caller polls, and the agent can pause for input. One HTTP template
request does not cover that. A container step with an A2A client can, but it gets none of
kagent-workflows' approvals or durability. Send the work to kagent-workflows through the
first path instead.

**Argo Events feeds kagent-workflows (possible, not built).** An Argo Events HTTP trigger
can post a CloudEvent to a `direct` source, so kagent-workflows can use Argo Events'
sources. With a shared token the sensor chooses the run's initiator, so a policy with
`excludeInitiator` fails such runs with `InitiatorUnmapped`.

## Sources

Argo Workflows v4.1.7, Argo Events v1.9.13, and documentation read on 2026-12-07:

- [Argo Workflows releases](https://github.com/argoproj/argo-workflows/releases/tag/v4.1.7)
- [Argo Events releases](https://github.com/argoproj/argo-events/releases)
- [Argo Workflows documentation](https://argo-workflows.readthedocs.io/en/latest/), each
  page linked where it is used above
- [Argo Events documentation](https://argoproj.github.io/argo-events/)
- [CNCF: Argo](https://www.cncf.io/projects/argo/)
