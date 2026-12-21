# Agent-authored workflow

A person asks an agent to "watch this Jira dashboard every ten minutes and Slack me the
changes". The agent writes a `Workflow` and a `WorkflowTrigger`, checks that they compile,
and submits them through an authoring server. The server has two modes, each its own
Deployment:

- In direct mode, the `assistant` agent calls `applyWorkflow`. The server applies the
  objects with the trigger suspended and opens an approval in the inbox. When a person
  approves, the schedule starts. With `authoring.autoApprove`, the schedule starts at once,
  because the admission policy's lists are the approval.
- In GitOps mode, the `gitops-assistant` agent calls `proposeWorkflow`. The server writes
  the objects as one file in a GitHub repository and opens a pull request. When a person
  merges it, the cluster's GitOps tool applies it.

The agent can also ask for a new `RemoteMCPServer` with `applyTool` or `proposeTool`,
behind the same gate (see [Try a tool](#try-a-tool)).

The prompt can't change the mode or skip its gate. An agent's mode is the
`RemoteMCPServer` it is bound to, and each server offers only its own landing tool. The
server, not the YAML, sets `suspend` and the label.

## Files

1. `authoring-server.yaml`. One `RemoteMCPServer` per mode, `authoring` and
   `authoring-gitops`. Both send the calling agent's identity token with each request.
2. `agent.yaml`. The `Harness`, the `assistant` `Agent` bound to `authoring`, and the
   `gitops-assistant` `Agent` bound to `authoring-gitops`. Both agents hold
   `compileWorkflow`, `listMine`, `listRuns`, `runStatus`, `deleteWorkflow` and `deleteTool`.
   `assistant` adds `applyWorkflow` and `applyTool`, and `gitops-assistant` adds
   `proposeWorkflow` and `proposeTool`. Apply only the agents for the modes you enable.
   Neither holds `startRun` or `sendToRun`. A direct-mode agent can use them only on a
   Workflow whose `allowedStarters.agents` names it, and `jira-dashboard-watch.yaml` names
   none. [`alert-remediation`](../alert-remediation/) has an agent that starts runs.
3. `jira-dashboard-watch.yaml`. The two objects the agent writes for the prompt above.
   Don't apply it. Paste it into `compileWorkflow` to see a good result compile.

## Fill in

- Point the authoring server at the `kagent` namespace, where the agents live. A Workflow
  names agents in its own namespace, so the objects an agent writes land there, and the
  server accepts only an agent from that namespace. Enable one mode. First create the
  inbox's response signing key and its `public.pem`, as
  [Response signing](../../docs/operations.md#response-signing) describes. The chart
  refuses to render without the public key. For direct mode:

  ```sh
  helm upgrade --install kworkflow ./charts/kworkflow --namespace kworkflow \
    --set-file 'responseSigning.publicKeys[0]=public.pem' \
    --set authoring.namespace=kagent \
    --set authoring.identity.actorJwt.issuer=https://idp.ate-system.svc \
    --set 'authoring.policy.enabled=true,authoring.policy.agents={assistant}' \
    --set 'authoring.policy.toolHosts={mcp.example.com}' \
    --set authoring.enabled=true \
    --set 'authoring.approvers.users={alice}'
  ```

  For GitOps mode, replace the last two lines with:

  ```sh
    --set authoring.gitops.enabled=true \
    --set authoring.gitops.repository=<owner>/<repo> \
    --set authoring.gitops.directory=<path synced into kagent> \
    --set authoring.gitops.tokenSecret=github-authoring
  ```

  - `authoring.enabled` turns on direct mode. The chart refuses it without
    `authoring.policy.enabled`, because the policy limits the authoring server and the worker
    to objects an agent authored. `authoring.approvers` names who may approve a new trigger.
    They must exist in the inbox tokens or sign in through OIDC.
  - `authoring.autoApprove`, off by default, lands a workflow change live with no approval.
    It needs `authoring.policy.enabled`, because the policy's lists of agents and event
    sources are then the approval. `authoring.maxTriggersPerAgent` and
    `authoring.minScheduleInterval` limit what lands this way. Tools still wait for a person.
  - `authoring.gitops.enabled` turns on GitOps mode, which is off by default. The chart
    refuses both modes in one release. Both land objects in `authoring.namespace`, and
    GitOps mode checks ownership only in the repository, so a merged pull request could
    take over a name that direct mode gave another agent.
  - `authoring.policy.agents` lists the agents an authored workflow may run.
    `authoring.policy.eventSources` lists the event sources an authored trigger may use.
    With the policy on, a Workflow that names another agent is refused when the server
    applies it in direct mode, or when the GitOps tool applies the merged file.
  - `authoring.policy.toolHosts` lists the hosts an authored `RemoteMCPServer` may reach.
    Both servers refuse any other host, with or without the policy. An empty list means
    agents can author no tools.
- For GitOps mode, create the Secret `github-authoring` in `kworkflow` with the key
  `token`. On that one repository only, the token needs Contents read and write and Pull
  requests read and write. A fine-grained personal access token works for a test. For the
  long term, see "The GitOps authoring credential" in
  [`docs/github-access.md`](../../docs/github-access.md).
- For GitOps mode, you must protect the target branch. Without protection the token can
  push to the branch directly, and an approved pull request can change before it merges.
  Add a branch protection rule or a ruleset that turns on "Require a pull request before
  merging", "Require approvals" (at least 1), "Dismiss stale pull request approvals when new
  commits are pushed" and "Require approval of the most recent reviewable push", and allows
  no bypass. See "Protect the target branch" in
  [`docs/github-access.md`](../../docs/github-access.md).
- For GitOps mode, sync the directory with a Flux `Kustomization` of its own, and keep it
  out of every other Kustomization's path. A merged file that the admission policy refuses,
  such as a Workflow that runs an agent outside `authoring.policy.agents`, fails the whole
  Kustomization that applies it. In a Kustomization of its own, it stalls only the agents'
  watches. Give the directory no `kustomization.yaml`, so that Flux generates one and
  applies a merged file as is. Set `prune: true`, so that a merged delete removes the
  objects:

  ```yaml
  apiVersion: kustomize.toolkit.fluxcd.io/v1
  kind: Kustomization
  metadata:
    name: agent-workflows
    namespace: flux-system
  spec:
    interval: 10m
    path: ./<authoring.gitops.directory>
    prune: true
    sourceRef:
      kind: GitRepository
      name: flux-system
  ```
- In `agent.yaml`, the Harness's `workerPoolRef` and `snapshotPolicy.location`.

`authoring.identity.actorJwt.issuer` is the production identity. For development without
Substrate, set `authoring.identity.agentTokensSecret` to a Secret with the key
`tokens.json`, of the form `{"<token>": "<agent name>"}`, and send the token as a bearer
header. Its tokens are static and prove nothing about which agent holds them, so don't use
it anywhere that matters. Set exactly one of `actorJwt.issuer` and `agentTokensSecret`, or
the chart refuses to render. Both modes use the same identity.

## Try direct mode

1. Apply `authoring-server.yaml` and `agent.yaml`, then ask `assistant`:

   > Watch https://jira.example.com/secure/Dashboard.jspa?selectPageId=10100 every ten
   > minutes and Slack me the changes in #jay.

2. The agent writes the two objects of `jira-dashboard-watch.yaml` and calls
   `compileWorkflow` with them. The tool returns either the compiler's errors, which the
   agent fixes, or the digest when both compile.
3. The agent calls `applyWorkflow` with the same YAML. The server stamps the namespace and
   the `kworkflow.dev/authored-by: assistant` label, sets `suspend: true`, applies both
   objects, and starts an approval. The agent tells you to look in the inbox.
4. In the inbox, `alice` finds "Set jira-dashboard-watch live?" and approves it.
5. Check the trigger:

   ```sh
   kubectl -n kagent get workflowtrigger jira-dashboard-watch \
     -o jsonpath='{.spec.suspend}{"\n"}{.status.conditions[?(@.type=="Approved")].status}{"\n"}'
   ```

   It prints `false` and then `True`. A rejection or a timeout leaves `suspend: true` and
   sets the `Approved` condition to `False`, with the reason `Rejected` or `TimedOut`.

With `authoring.autoApprove`, step 3 applies the trigger with `suspend: false` and starts no
approval, so skip step 4. The check prints `false` and an empty line, because no approval set
the condition. The authoring server logs the change with `audit=true`.

`listMine` shows the agent its objects, with their `Compiled` condition and whether they
are live. `listRuns` shows the runs of one of them, with the step and the error of each
failed run. `deleteWorkflow` removes one of them, and only an object that carries the
agent's label.

## Try GitOps mode

1. Ask `gitops-assistant` the same thing. It calls `compileWorkflow` until the YAML
   compiles.
2. It calls `proposeWorkflow`. The server stamps the namespace and the
   `kworkflow.dev/authored-by: gitops-assistant` label and leaves `suspend` out. It
   commits `<directory>/jira-dashboard-watch.yaml` to the branch
   `kagent-workflows/gitops-assistant/jira-dashboard-watch` and opens a pull request. The
   agent gives you its URL. If you ask for a change before you merge, the next proposal
   updates the same pull request.
3. Before you merge, check that `authoring.policy.agents` holds every agent the Workflow's
   steps name, and that `authoring.policy.eventSources` holds every event source the
   trigger uses. Nothing checks them before the merge. After the merge, Flux applies the
   file and the trigger runs.
4. `listMine` shows the watch as `merged`, or as `proposed` with the pull request while
   one is open. For a merged watch, `deleteWorkflow` opens a pull request that removes the
   file. For a watch that was never merged, it closes the open pull request and deletes
   its branch. It refuses a file that carries another agent's label, or no label.

## Try a tool

Ask `assistant` for a watch that needs an MCP server it has no binding for. The agent calls
`applyTool` with a `RemoteMCPServer` like this one, on a host in `authoring.policy.toolHosts`:

```yaml
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata:
  name: jira
spec:
  description: Jira issues, read-only
  url: https://mcp.example.com/jira
```

The server creates nothing yet. In the inbox, `alice` finds "Add the tool jira for
assistant?" with its URL and description, and approves it. The `RemoteMCPServer` then
appears in `kagent` with the agent's label:

```sh
kubectl -n kagent get remotemcpserver jira -o jsonpath='{.metadata.labels}{"\n"}'
```

A rejection or a timeout creates nothing. The server refuses `headersFrom`,
`tokenPassthrough`, `actorJwt`, `allowedNamespaces`, `tls`, userinfo in the URL and any
other host, so an authored tool carries no credential. No agent can call the tool until you
add it to that agent's `tools`.

In GitOps mode, `gitops-assistant` calls `proposeTool`, which opens a pull request for
`<directory>/tools/jira.yaml` on the branch `kagent-workflows-tools/gitops-assistant/jira`.
`listMine` lists tools under `tools`, and `deleteTool` removes one.

## Give the watch an agent that can do the work

The watch's step runs the `assistant` agent, which holds only the authoring tools. The step
can't read Jira or post to Slack. Before you expect the schedule to do real work, give
`assistant` tool bindings for both. Or point the step at another agent and add that agent
to `authoring.policy.agents`.
