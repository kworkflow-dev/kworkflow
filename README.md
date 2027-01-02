# kworkflow

Multi-step workflows for [kagent](https://github.com/kagent-dev/kagent), declared as
Kubernetes resources and run by Temporal. A run starts from an event, a schedule, a
person's request to the inbox API, or an agent's `startRun` tool call. It runs agents in a
list of steps or in stages that can loop back, asks people, and can wait for days. While it
runs, people can send messages to the agent that works on it or to the next one, and read which
stage or step it is in. People can also hold a conversation with one agent, in Slack or through the inbox API.

This is a proof of concept, and its APIs will change. It is tested against kagent 1.1.0;
1.0.x is supported. Before you run it anywhere real, read
[Limits and security](docs/design.md#limits-and-security).

CI tests the Kafka source only against `kfake`, the in-memory broker from franz-go, and
never against a real Kafka cluster. Those tests cover all three SASL mechanisms, over
plaintext only, and never the source's `tls` option. The tests run the JetStream source
against a real NATS server that they start in-process.

```
signed webhook, CloudEvent,              person: the inbox's POST /v1/runs/{ns}/{workflow}
JetStream or Kafka message               agent: startRun on the authoring server
        │  gateway acks after one durable    │  when the Workflow's
        │  start, so retries can't           │  allowedStarters names them
        │  duplicate runs                    │
        ▼                                    ▼
   EventDispatch ────────────────────► WorkflowRun ──► AgentStep ──► kagent agent (real A2A task)
     (Temporal)                            │               │  agent asks a question
                                           │               ▼
                                           └──────────► HumanTask ◄── inbox (authenticated responder)
                                           approval step   │
                                                           └── answer relayed, agent resumes
```

| Resource | Declares |
|---|---|
| `Workflow` | Steps (`agent`, `approval`, `waitEvent`, `workflow`, `parallel`, `forEach`), each with optional `description`, `if`, `timeout` and `retry`. A `description` says what the step does, for the run's Slack thread. A list of `steps` runs in order. `stages` run as a graph from `start`: each stage's `next` picks the stage after it, `maxVisits` caps a loop, and an agent stage's `continueFrom` continues an earlier stage's conversation. `inputs` declares what a run takes, each with a type and a default. `conversation.messagesTo` lists the agent stages that get people's messages, also while the run waits for an approval or an event. A `waitEvent` step's `asks` says what a person can do while the run waits, its `now` what the run waits for first, such as the checks that have no green run yet, and its `show` puts events in the run's Slack thread. An agent step's `askFirst` sends its agent's questions to the agent of an earlier step, and to a person only when that one gives no answer. A `workflow` step runs another Workflow and reads its output. `allowedStarters` names the people, agents and Workflows that may start a run without an event, and `conversation.allowedSenders` who may send a run messages. `allowedStarters.requests` are the phrases by which people ask for a run in Slack, each with an optional `button` under the bot's newest reply, and `allowedStarters.concurrencyKey` gives a second request for the same work the run that is open. `conversation.place` says whether a run gets a Slack thread at its start, only when it needs a person or fails, or never, or whether a run that somebody asked for in Slack gets a channel of its own. `conversation.title` says what a run is about, `conversation.about` adds a summary that a step can write, `conversation.checklist` which steps its Slack thread lists, and `conversation.agent` who answers the replies there. A `report` says what came out of a step, an approval's `body` what people decide on, and `conversation.result` what the run leaves, such as a link to its pull request. Conditions are bare CEL. Templates use `${{ }}`. |
| `EventSource` | A shared ingress: a `webhook` (signed `github` or `genericHMAC`, or Prometheus `alertmanager`), a `direct` CloudEvents endpoint, a JetStream stream (`nats`) or a Kafka topic (`kafka`). A `direct` or `alertmanager` source takes a shared bearer token or a Kubernetes identity allowed to send. `correlation` keys route events to runs in a `waitEvent` step. |
| `WorkflowTrigger` | Which sources start a workflow, with a filter, an input mapping, and a `concurrency` key that queues, skips or replaces runs about the same thing. A source is an `EventSource` or a `schedule`, a cron or one time. |
| `Person` | The record of one person: the name that policies use, groups, accounts in Slack, in GitHub and at an identity provider, `suspended`, and a `scim` block that an identity provider's push owns, when `people.scim` is on. With `people.connect.byEmail`, the Slack bridge adds the Slack account of a pushed person from the address that Slack confirms. Whoever signs in or acts in Slack from an account that a record lists is that person. See [auth](docs/auth.md#people-and-their-records). |
| `Group` | A group of people. Write one by hand with `users`, the names of people, and its object name is the group's name, for a person in Slack who has no token. An identity provider's push writes one with `scim`, and a member has `<source>:<displayName>`. Both count beside the groups of a record, wherever a group counts, and on the web a group by name reaches only a person whose record lists their `oidc` sign-in. See [auth](docs/auth.md#groups-of-people). |

[`examples/`](examples/) has one directory per scenario. Each README says what to fill in.

## Software factory

A software factory here is a set of Workflows and agents that turn a request into reviewed
code. Agents plan, write and review the change, and people approve at the steps you choose.
kworkflow runs the Workflows. You bring the agents.

| Use case | Status | Where to look |
|---|---|---|
| **Issue to pull request.** A label on a GitHub issue starts a run. A planner writes a plan, a person approves it, and a coder opens a pull request. A CI failure or a reviewer's requested changes send the run back to the coder. | Works today. It has completed one real run, described below. | [`examples/review-loop`](examples/review-loop/) is the closest example. It has the CI and review loop, but no planner or plan approval. [`examples/pull-request-feedback`](examples/pull-request-feedback/) plans first, and then waits for reviews and CI on GitHub. You supply the agents. |
| **Talk to an agent.** A person holds a conversation with one agent, in Slack or through the inbox API. | Works today, since 0.30.0. | [Slack](docs/slack.md#talk-to-an-agent), [inbox API](docs/runtime.md#conversations-with-an-agent) |
| **Conversation to merged work (AI-DLC).** People agree on an intent with an agent and approve it. Agents split it into units and build each one. | Design only. A [`workflow` step](docs/runtime.md#calling-another-workflow) can now start one run for each unit. The Workflows and agents that plan the units aren't built. | [Design under review](https://github.com/kworkflow-dev/factories/pull/1) in the factories repository |
| **Refactor across an organization.** One change goes to many repositories in waves, with a run for each repository. | The Workflows exist and no real run has used them. The end-to-end tests run two waves with a fake agent, and you supply the `coder` agent. | [`examples/refactor`](examples/refactor/) |

The one real issue-to-pull-request run used 0.29.0. It took
[an issue](https://github.com/kworkflow-dev/kworkflow/issues/238) to
[a pull request](https://github.com/kworkflow-dev/kworkflow/pull/239) that a person merged.
The run ended by asking a person to take over, because kworkflow couldn't read the reviewer's
approval. 0.29.1 fixes that bug. No real run has gone back to the coder yet. The end-to-end
tests cover that loop with fake agents.

## Quickstart

To try kworkflow on a test cluster such as kind, first install kagent 1.1 with its CLI. The
CLI also installs Agent Substrate, a development PostgreSQL and the example agent
`platform-agent`. The kagent Helm charts alone need a PostgreSQL and Agent Substrate that you
provide. Download the CLI from kagent's v1.1.0 release:

```sh
os=$(uname -s | tr '[:upper:]' '[:lower:]')
arch=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
curl -fsSL -o kagent "https://github.com/kagent-dev/kagent/releases/download/v1.1.0/kagent-$os-$arch"
chmod +x kagent
```

kworkflow's worker calls kagent with a ServiceAccount token, so turn that on. The CLI's
config file takes kagent's Helm values under `install.kagent.values`:

```sh
cat > kagent-config.yaml <<'YAML'
install:
  kagent:
    values:
      config:
        server:
          auth:
            serviceAccount:
              authority: kubernetes
YAML
export OPENAI_API_KEY=<your key>
./kagent --config kagent-config.yaml install
```

Then install kworkflow with `quickstart.enabled`. It runs a Temporal dev server, makes the
inbox's signing key and an inbox token for the user `admin`, and adds the demo Workflow
`kworkflow-quickstart` in the `kagent` namespace. The quickstart needs a chart release newer
than 0.25.0, and Helm 3.8.0 or later:

```sh
helm install kworkflow oci://ghcr.io/kworkflow-dev/charts/kworkflow --version <version> \
  -n kworkflow --create-namespace --set quickstart.enabled=true --wait
```

In a second terminal, forward the inbox:

```sh
kubectl -n kworkflow port-forward svc/kworkflow-server 8080:8080
```

Start a run. `platform-agent` lists the namespaces, then the run waits for `admin` to approve:

```sh
TOKEN=$(kubectl -n kworkflow get secret inbox-tokens -o jsonpath='{.data.token}' | base64 -d)
curl -sS -H "Authorization: Bearer $TOKEN" -d '{"input": {}}' localhost:8080/v1/runs/kagent/kworkflow-quickstart
```

Open <http://localhost:8080>, enter the token, and approve the task. To skip the agent, send
`{"input": {"skipAgent": true}}`.

The quickstart keeps every run in memory, so a restart of the Temporal pod loses them, open
runs too. Install and upgrade it with `helm install` and `helm upgrade`, not `helm template`
or Argo CD, which make a new signing key and inbox token on every render. Don't use it in
production. [Quickstart](docs/operations.md#quickstart) says why and lists what to change.

## Install

The chart needs Temporal, kagent, a Secret with the inbox tokens, and the key the inbox
signs answers with:

```sh
kubectl create namespace kworkflow
kubectl -n kworkflow create secret generic inbox-tokens \
  --from-literal=tokens.json='{"<token>": {"user": "alice", "groups": ["reviewers"]}}'
openssl genpkey -algorithm ed25519 -out key.pem
openssl pkey -in key.pem -pubout -out public.pem
kubectl -n kworkflow create secret generic response-signing --from-file=key.pem
helm install kworkflow oci://ghcr.io/kworkflow-dev/charts/kworkflow \
  --version <version> -n kworkflow --set-file 'responseSigning.publicKeys[0]=public.pem'
```

The chart runs two pods each of the server, the worker and the controller. [Run without a single point of
failure](docs/operations.md#run-without-a-single-point-of-failure) says what Temporal, its database and the rest need.

Read [Deploying](docs/operations.md#deploying) first. The chart needs Kubernetes 1.30 or later, kagent needs ServiceAccount auth, the
release name must not change, and Helm never upgrades the CRDs.

A new install tells nobody when something fails. Metrics, alerts, dashboards and traces are off
by default, because they need the Prometheus Operator, Grafana and an OTLP collector. Turn on what you
have:

| Value | What you get |
|---|---|
| `podMonitor.enabled=true` | Prometheus scrapes kworkflow. The next two need it |
| `prometheusRule.enabled=true` | [Alerts](docs/operations.md#alerts) for failed runs, lost events and processes that are down |
| `dashboards.enabled=true` | Grafana dashboards. Their log panels need Loki |
| `otlpEndpoint=http://<collector>:4317` | A trace of each event and run, for Tempo or another store |

Two alerts and some panels also need [Temporal's own metrics](docs/operations.md#scrape-temporal-too).

## Docs

| Doc | Covers |
|---|---|
| [`docs/design.md`](docs/design.md) | The design, its components, the tests behind it, limits, and what kagent could provide. Start here |
| [`docs/decisions.md`](docs/decisions.md) | Why it is built this way, what we turned down, and when we would look again |
| [`docs/demo.md`](docs/demo.md) | The end-to-end demo, step by step |
| [`docs/tenancy.md`](docs/tenancy.md) | How one namespace's runs stay apart from another's |
| [`docs/sign-in.md`](docs/sign-in.md) | How to sign in to the inbox page with an identity provider, with Pocket ID and oauth2-proxy as the example, how a Person record makes that sign-in the same person as in Slack, how Pocket ID pushes people, how a person connects a Slack account from a link, how to sign in with Slack or with GitHub through Dex, and how to let `kw` sign in |
| [`docs/terminal.md`](docs/terminal.md) | How to sign in, and read and answer your tasks, in a terminal with `kw`, and follow and message runs |
| [`docs/auth.md`](docs/auth.md) | Who can start, see and answer a run, whose credentials it uses, the `Person` record and who it refuses, who may push people over SCIM, and the open security findings |
| [`docs/identity-and-auth.md`](docs/identity-and-auth.md) | The proposed design for MCP calls that act as an app, as a person, or with a token the IdP issues |
| [`docs/runtime.md`](docs/runtime.md) | Schedules, JetStream and Kafka sources, `waitEvent`, cancelling a run, fan-out limits, stages, calling another Workflow, the inbox list, declared inputs, starting a run through the API, reading where a run is, messages to a run, interrupting an agent, and conversations with an agent |
| [`docs/stages.md`](docs/stages.md) | How to write a Workflow whose run goes back to an earlier stage, such as a review loop: loop caps, continued conversations, waits and approvals in loops, sending messages to one agent, and the limits |
| [`docs/operations.md`](docs/operations.md) | Deploying, running without a single point of failure, releases, upgrades, metrics, alert routing, logs, traces, failed runs, events that started no run, large payloads, compiling Workflows in CI, taking people from an identity provider, what to do for each alert, flags |
| [`docs/api-reference.md`](docs/api-reference.md) | Every CRD field, generated from `api/v1alpha1` |
| [`charts/kworkflow/README.md`](charts/kworkflow/README.md) | Every chart value, generated from `values.yaml` |
| [`docs/agent-authored-workflows.md`](docs/agent-authored-workflows.md) | How agents add workflows, directly or through GitOps, and the tools that let an agent start, message and follow runs |
| [`docs/argo-workflows.md`](docs/argo-workflows.md) | How kworkflow compares with Argo Workflows, when to pick each, and how to use both |
| [`docs/slack.md`](docs/slack.md) | The Slack bridge: a thread per run, asking for a run in your own words or with a button, replies and the agent that answers them, talking to each other in a run's thread, interrupting an agent, stopping a run, approvals, `/kw`, talking to an agent in a channel or a direct message, and what the agent knows of a thread. How to set up the Slack app, webhook mode for Slack's HTTP requests, how to find what happened in Tempo, and how to hear when the bridge fails |
| [`docs/load.md`](docs/load.md) | Gateway throughput, event-to-run latency, the inbox with 10,000 open tasks, and how to rerun the test |
| [`docs/git-egress.md`](docs/git-egress.md) | Whether an agent in a kagent sandbox can push over git while the egress gateway holds the token, and how to rerun the test |
| [`skills/kworkflow`](skills/kworkflow/SKILL.md) | The authoring skill for Claude Code and kagent agents. `go test ./internal/compiler` compiles every YAML block in it |
| [`test/e2e/README.md`](test/e2e/README.md) | The end-to-end suites and how to run them |
| [`ROADMAP.md`](ROADMAP.md) | Ideas nobody has scheduled yet |
| [`SECURITY.md`](SECURITY.md) | How to report a vulnerability |
| [`docs/`](docs/) | Designs for `waitEvent`, fan-out and Slack identity, and the guide to GitHub access |

## Development

```sh
go test ./... -race
```

Tests that need a Temporal dev server or a real API server skip unless `TEMPORAL_ADDRESS` or
`KUBEBUILDER_ASSETS` (from setup-envtest) is set. CI sets both, and also installs the chart
in a throwaway kind cluster.

After changing `api/`, regenerate the CRDs and deepcopy code:

```sh
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0 object paths=./api/...
go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0 crd paths=./api/... output:crd:artifacts:config=deploy/crds
```

A change to workflow code that fails `TestReplayRecordedHistories` or
`TestReplayRecordedApprovals` breaks open runs. AGENTS.md says
[what such a change needs](AGENTS.md#sources-of-truth).

## License

kworkflow is licensed under the [Apache License 2.0](LICENSE).
