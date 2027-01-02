# Examples

Each directory is one scenario, with every object it needs from the MCP server to the
`WorkflowTrigger`. The files apply as is once you fill in the values the scenario's README
lists.

| Scenario | Trigger | MCP server | Shows |
|---|---|---|---|
| [`pr-review`](pr-review/) | GitHub webhook | GitHub's hosted server, read-only, limited to `pull_request_read` and `get_file_contents` | An agent bound to two tools, a question policy and an approval step. `ci.yaml` also waits for GitHub Actions on the head commit with a `waitEvent` step |
| [`alert-remediation`](alert-remediation/) | A CloudEvent on a `direct` source, or a `coordinator` agent's `startRun` | kagent's built-in tool server, and the kworkflow authoring server for `coordinator` | A tool that changes the cluster, approved call by call in the inbox. `allowedStarters.agents` lets the `coordinator` agent start a run when a person reports a broken workload |
| [`ops-triage`](ops-triage/) | Prometheus Alertmanager webhook | kagent's built-in tool server, read tools only | An incident-manager agent that triages an alert group and names its owner, with the alert in `data`, then a `waitEvent` for the group to resolve |
| [`cluster-digest`](cluster-digest/) | Cron schedule | Grafana's `mcp-grafana`, installed with its chart, plus kagent's built-in tools | Two agents in sequence, the second reading the first's output from `data` |
| [`cost-review`](cost-review/) | Cron schedule | Vantage's hosted server, one read tool | An external MCP server with a token in a Secret, a threshold that CEL checks on the agent's JSON reply, and a finance sign-off that records a rejection without failing the run. `conversation.place: whenNeeded` keeps a quiet week out of Slack |
| [`order-approval`](order-approval/) | JetStream or Kafka message | none | An approval with no agent step, with redelivery and a dead-letter subject or topic, and a `remind` that starts a notifier agent every six hours while the approval is open |
| [`home-assistant-approvals`](home-assistant-approvals/) | Any human task | none | A Home Assistant package that sends tasks to the companion app and answers approvals from its buttons through the inbox |
| [`release-review`](release-review/) | A CloudEvent on a `direct` source | GitHub's hosted server, from `pr-review` | A `forEach` over a release's pull requests: a review, an approval and a CI wait per item, five at a time, then notes from every result |
| [`review-loop`](review-loop/) | GitHub webhook, or a maintainer through the inbox API | none, bring your own `coder`, `reviewer` and `coordinator` agents | Stages that send an issue's fix back to the coder after a failed CI run, a review that asks for changes or a rejection, with the coder continuing its conversation and a cap of five rounds. `askFirst` sends the coder's questions to the reviewer before a maintainer. `allowedStarters` lets a maintainer start a run, `allowedStarters.requests` lets them ask for one in Slack in their own words, `conversation.place: channel` gives such a run a channel of its own, `allowedStarters.concurrencyKey` and the trigger's `concurrency` keep one run open per issue, and `conversation.allowedSenders` lets the maintainers message the coder mid-run. `conversation.title` names the issue in the run's Slack thread, `conversation.checklist` picks the stages that the thread lists, `conversation.detail: full` posts the agents' words and tool calls in it, `conversation.agent` names who answers replies there, and each stage's `description` says there what it does. The `report` of `implement`, `ci` and `review` says what came out of each, and what the agent answers a maintainer who writes while it works, and `conversation.result` ends the thread with the pull request, the reviewer's words and what to do next, also for a run that failed. `conversation.messagesTo` sends their messages to the coder while CI runs, and to the reviewer at the merge approval |
| [`pull-request-feedback`](pull-request-feedback/) | GitHub webhook | none, bring your own `planner` and `coder` agents | A summary of the issue in the first message of the Slack thread, through `conversation.about`, a plan that is a `document` with versions, its approval that shows the document as its body, a coder, and then one `waitEvent` stage for everything that happens to the pull request until it is merged or closed. The coder gets all the reviews, comments and failed CI runs that came since its last round, from `output.events`. GitHub's events say which pull request it is, so the coder reports no commit. `show` puts what people write there, and failed CI runs, in the run's Slack thread, `now` says there which checks have no green run on the newest commit, from `arrived`, and `asks` says what people can do after that. The coder replies with a short `summary` for people |
| [`review-panel`](review-panel/) | A maintainer, through the inbox API or in Slack | none, bring your own `coder`, `security-reviewer` and `test-reviewer` agents | A review inside the run by two agents at once, a phrase with `threadInput` that gives the coder what the Slack thread said, and a `button` that starts it from the bot's reply. `inputs` declares what a run takes. `conversation.messagesTo` sends every message to the coder: after the reviewers finish, or at once while the approval is open. When the coder only answered a question, its `next` goes back to the approval without another review |
| [`refactor`](refactor/) | A platform lead, through the inbox API | none, bring your own `coder` agent | A change to many repositories in waves. `refactor` calls `refactor-wave` for each wave, then asks a lead whether to go on. `refactor-wave` calls `change-repo` once per repository, ten at a time. A repository that fails doesn't stop the others. `allowedStarters.workflows` says which Workflow may call which. Each step's `description` says what it does in the run's Slack thread. `conversation.place: whenNeeded` gives a wave no thread unless it fails |
| [`agentevals-regression`](agentevals-regression/) | Cron schedule | kagent's built-in tool server, read tools only | An agent step scored in agentevals against a golden EvalSet. The [scorer](https://github.com/kworkflow-dev/agentevals-scorer) sends the verdict to a `direct` source with its ServiceAccount token, and a `waitEvent` alerts on-call unless it passed |
| [`agent-authoring`](agent-authoring/) | A person's request to an agent | The kworkflow authoring server | An agent that writes a `Workflow` and `WorkflowTrigger`, which go live after an inbox approval or a merged pull request |
| [`web-research`](web-research/) | A CloudEvent on a `direct` source | Microsoft's Playwright MCP in the cluster, driving a browserless Chromium, behind agentgateway | An agent that browses the public web and replies with a summary and citations as JSON. agentgateway limits its tools and URLs, NetworkPolicies keep the browser off the cluster's network, and runs go one at a time |
| [`people`](people/) | none | none | `Person` records: one with groups and accounts, one named by the hash of an email address, one that is suspended and so refused at the inbox, one that an identity provider made inactive, which is refused too, and a pushed one with an address and no Slack account, which `people.connect.byEmail` connects at the first message, a hand-made `Group` that gives the people it lists the group `release-approvers`, and a `Group` of pushed people that gives its members the group `pocket-id:Site Team` |
| [`temporal-network-policy`](temporal-network-policy/) | none | none | A NetworkPolicy that admits only kworkflow and Temporal's own services to Temporal's frontend, so other pods can't poll the worker's task queue |

## What every scenario needs

- kagent 1.1.0 or 1.0.x, installed with Helm as release `kagent` in namespace `kagent`.
  Its chart creates the `default-model-config` ModelConfig, the `kagent-default` WorkerPool
  and the `kagent-tool-server` RemoteMCPServer that the agents use. To list them, run
  `kubectl -n kagent get modelconfigs,workerpools,remotemcpservers`.
- kworkflow, installed from [the chart](../charts/kworkflow) with `kagent` in
  `server.namespaces`.
- Inbox users and groups that match the `humanPolicies` of the workflow you apply, from an
  `inbox-tokens` Secret or from OIDC with `server.oidc`. The installation section of the
  repository README shows the Secret's format, and [tenancy](../docs/tenancy.md#people)
  covers OIDC sign-in.

In each `Harness`, set `substrate.workerPoolRef.name` to the WorkerPool the kagent chart
created and `substrate.snapshotPolicy.location` to your snapshot bucket.

## How the pieces connect

A `RemoteMCPServer` names an MCP endpoint and the Secret that holds its credential. kagent's
egress gateway adds the credential to each request, so the agent never sees it. An `Agent`
binds to a server with `tools`, which lists the tool names it may call. A binding with
`requireApproval: true` pauses before each call to its tools. The engine relays that pause
to the inbox as a `tool_approval` task for the step's `policy`, with the tool name and
arguments. A `Workflow` step names the agent and the message. An `EventSource` or a
`schedule` on the `WorkflowTrigger` starts the run. A person, an agent or another
Workflow that `allowedStarters` names can also start one without a trigger, as
[starting a run](../docs/runtime.md#starting-a-run) describes.

Apply the files in the order each README lists. The kworkflow objects can go in any order,
because the controller recompiles a trigger when its workflow appears.
