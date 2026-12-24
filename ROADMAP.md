# Roadmap

These are ideas for kworkflow that nobody has scheduled yet. Some have a full design and some are one sentence. To take one on, open an issue or a discussion first, so we can agree on the shape before you write code.

## Workflow language

**Declared inputs.** A Workflow doesn't declare the inputs it reads, so a typo such as `input.titel` fails only at run time. Add `spec.inputs`, a list of names with a type, a default and a description, and have the compiler check each `input.x` read and each trigger's `input` keys against it.

**One expression form for conditions.** `if` and `filter` take bare CEL while most other fields take `${{ }}` templates, and mixing them up is the most common compile error. Accept a condition that is exactly one `${{ }}` hole, keep rejecting mixed text, and let `forEach.items` take bare CEL too.

**One vocabulary for step outcomes.** `onReject`, `onTimeout` and `onFailure` take `fail` or `continue`, while `onDeadline` takes `reject` or `fail`. Make them all `fail` or `continue`, in the same breaking release as the next item.

**`humanPolicies` as a list.** `humanPolicies` is a map, which breaks the Kubernetes list-map convention and kube-api-linter's `nomaps` rule. Make it a list keyed by `name`, as `steps` already is, so server-side apply can merge single entries.

**Reject fields the engine ignores.** The API server accepts `retry` on an `approval` or `waitEvent` step, and the engine ignores it. Reject it with a CEL validation rule instead.

**A compute step.** Every step output today comes from an agent, a person or an event, so no step can compute exact values such as a sum by service or an approval tier by amount. Add a `compute` leaf step whose output is a map of CEL expressions, recorded in history so replay never evaluates it again.

**Checks on step results.** A step can't verify an agent's output and fail when it is wrong. Add CEL `checks` on every step that see the step's own `output`, fail the attempt with a message when a rule is false, and so trigger `retry`. The same idea covers an output contract on agent steps, such as required JSON fields.

**A step that runs another Workflow.** A Workflow can't start another and use its result, so shared sequences get copied between Workflows. Add a `workflow` step that runs a Workflow in the same namespace as a Temporal child, waits for it and returns its `output`, with a run-time depth limit. Calling through the child's WorkflowTrigger would keep its filter, input mapping, concurrency lane and approval.

**State shared between runs.** Each run starts empty, so Workflows that need state across runs keep it in PR comments, labels or agent memory. One direction is engine-owned stores declared in the Workflow, keyed by a template, read once when a run starts and written only by an explicit `remember` step, with provenance, a size cap and a TTL. Check first whether kagent's memory can carry this instead of building a store here.

**A "case" construct.** A pull request or an alert goes through several Workflows over its life (review, reply, fix, merge), and they share state outside the engine. Before designing anything, write a few real lifecycles with today's API and measure the friction. If it is real, add a layer over `Workflow` with a key, a set of event handlers, per-case state and agent session reuse.

## Events and ingress

**A durable webhook receiver.** JetStream and Kafka sources keep their events through an outage, but a webhook fails back to its sender while Temporal or the gateway is down, and GitHub doesn't retry. Add a small receiver that checks the signature, writes the request to a stream and acknowledges only after the write, so the gateway reads webhooks like any broker source. Compare an off-the-shelf HTTP-to-stream bridge before building one.

**Recover missed GitHub deliveries.** GitHub keeps a few days of delivery history and lets an App ask for a redelivery. At startup and on a configurable interval, list the App's recent deliveries and request a redelivery of each one that failed. The existing delivery-ID dedupe drops any that already arrived.

**More webhook profiles.** Add built-in profiles for common senders, such as Standard Webhooks, Slack, Stripe, GitLab and Grafana, so a basic install needs no extra event tooling. The `direct` source should also accept binary-mode CloudEvents (`ce-*` headers).

**Argo Events and Knative as intake.** An Argo Events Sensor can already post a CloudEvent to a `direct` source, but nothing documents it or says how each tenant gets its own token. Knative Eventing could deliver too, once `direct` accepts binary-mode CloudEvents and Knative's OIDC sender tokens.

**Correlation inside the wait.** A `waitEvent` names a correlation key, but the template that computes the key lives on the EventSource, so a reader has to open both objects and the source's owner owns every consumer's keys. Let a `waitEvent` declare its match inline, with the gateway indexing the keys each Workflow declares for a source.

**Bound loops between workflows.** An agent's action can send an event that starts another run, or the same one, and only hand-written trigger filters stop the chain. Carry a causation depth with each event between our own sources and refuse a run past a limit. Later, a static check could find cycles between triggers before they run.

## People and identity

**Approvers chosen from run data.** A human policy lists fixed users and groups, so a run can't ask the team an earlier step found. Add `groupsFrom` and `usersFrom` expressions limited by a required `allowedGroups` list, plus an `excludePriorResponders` rule so two approvals in one run need two different people.

**Approvals that collect input.** An approval is yes or no. Let it offer choices or a few typed fields and return them in the step's output.

**More than one OIDC issuer.** The inbox trusts one issuer. Accept a list, checking each token against the issuer named in its `iss`, so a cluster can sign people in through its IdP and through a chat bridge at once.

**A Slack bridge.** People should reach agents and answer inbox tasks from Slack as themselves. A bridge component would map Slack users to people, issue short-lived tokens for them, and show human tasks with Approve and Reject buttons that act as the person who tapped.

**Tool calls as the person who caused the run.** A tool call uses the namespace's service credential, so the server sees one identity for every run. Per-user OAuth delegation would let a person connect their account once and let a step call the server as that person, only for a verified initiator.

## Agents and tools

**A step that calls an MCP tool.** No step can call a tool or service without an LLM. Add a `tool` step that calls a tool on a kagent `RemoteMCPServer` in the same namespace, runs in a separate tools Deployment under that namespace's identity, and returns structured output that `checks` can judge.

**Containers and sandboxed checks.** Some checks need more than CEL or an MCP tool. One later option is a WASM module that the worker runs with no I/O, referenced by digest. Another is a step that runs a container as a Kubernetes Job under its own executor identity. A step that starts an Argo Workflow and waits for it could cover heavy container work instead.

**Route a step to the owning agent.** `agentRef.name` is fixed, so a triage agent can't hand work to the agent that owns the problem. Let the name be a template, required to match a label selector the worker enforces, and require a human policy on such a step.

**Agents that start workflows.** An agent has no safe way to start another workflow. An MCP tool such as `emitEvent` would post a CloudEvent to a `direct` source under the agent's own Kubernetes identity, so RBAC decides which sources each agent may write to.

**An agent that answers another agent's question.** A human policy could name a responder agent. When a step's agent pauses with a question, the worker asks the responder first and falls back to people if it can't answer or the deadline passes. Tool approvals always stay with people.

**Exact cleanup of a failed agent opening.** After a failed send, the engine finds the kagent task by resending the opening, which can briefly create a task that never existed. Choosing the A2A `contextId` ourselves would let cleanup list the tasks in that context and cancel them without sending anything, if kagent accepts a client-chosen context ID.

**Evals as a service.** Expose agent evaluation as a gRPC service with pluggable evaluators, in the style of Envoy's external filters, with agentevals as the first backend. A native `eval` step, CI jobs and the authoring server would all be clients.

## Operations and observability

**Readable `kubectl` output.** The CRDs have no short names, no category and no Age column, and `webhook` and `direct` sources have no status condition. Add short names and a `kworkflow` category, more printer columns, and a `Ready` condition that reports a Secret that isn't shared with the source.

**Agent conversations in traces.** Traces show each agent step's timing but not what was sent or replied. Record the prompt, the `data` part and the reply on the step's span using OpenTelemetry's GenAI conventions, off by default and size-capped, since the content would sit in the trace store.

**Cap open agent sessions across runs.** `forEach.concurrency` caps sessions within one fan-out, but nothing caps them across runs. A per-namespace or per-agent semaphore, as a long-lived Temporal workflow that grants slots, or an admission limit in kagent itself would.

## Authoring

**Start a run by hand.** Testing a Workflow today means a `direct` source, a trigger and a curl. Add `POST /v1/runs` to the inbox API, authorised by RBAC on a `workflows/run` subresource, and a button in the inbox UI.

**Refuse a Workflow that doesn't compile.** The controller reports a compile error as a condition after the API server has stored the Workflow. A validating webhook that runs the compiler would refuse it at `kubectl apply`, as `kworkflow compile` does in CI.

**Serve the skill to agents in the cluster.** The kworkflow authoring skill reaches only agents that run from a checkout. Embed it in the authoring server and serve it over MCP, so an agent always reads the version that matches the server's compiler.

**Workflow and run views in chat clients.** MCP Apps let a tool result carry an interactive view. A spike rendered a workflow graph and a run view, but no host people use today can both render them and authenticate to the authoring server. Build read-only views once a person can reach a read-only MCP endpoint with their own token, or kagent's UI renders MCP Apps.

## Integrations and catalog

**A catalog of workflow and agent templates.** Concrete integrations, such as a PR reviewer or alert triage, should live outside the framework as installable templates. Publish each as an OCI Helm chart built on a shared library chart, with Workflow bodies kept as static files because Helm templating breaks `${{ }}`, and index them on Artifact Hub once there are several. [software-factory](https://github.com/kworkflow-dev/software-factory) is the repository for the software development templates. They are still designs, and it has no chart yet.

**agentregistry integration.** agentregistry can't yet store a workflow template or deploy to kagent 1.x. Recheck when it supports kagent 1.x, and consider publishing the skill and MCP servers there for discovery.

**Coding-agent harnesses as agents.** A headless coding-agent harness, such as microsoft/FreeHand, could run as a kagent BYO agent that workflows call with plan, approve and execute steps. It belongs in the template catalog as an example rather than in the framework.
