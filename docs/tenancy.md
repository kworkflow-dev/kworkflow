# Tenancy

A tenant is a Kubernetes namespace. A team's Workflows, WorkflowTriggers, EventSources,
agents and Secrets live in its namespace. kworkflow keeps one team's runs from
reaching another's.

## What kagent does and does not do

kagent v1.0.1 and v1.1.0 authenticate every caller but authorize nothing per caller. The
authorizer is a Go field the shipped controller never sets, so any authenticated caller may
invoke any agent. [kagent #3326](https://github.com/kagent-dev/kagent/issues/3326) asks for a
webhook implementation of it. As of 2026-12-18 it is open. kagent does bind each session
to the caller that opened it, and keys an agent's memory by agent and caller.
kworkflow enforces the isolation below, and kagent only keeps sessions and memory
apart by caller.

So an agent must not hand the token it was called with to a tool or a model. kagent does
that in two ways. A `RemoteMCPServer` or a `ModelConfig` with `tokenPassthrough: true` gets
the caller's token. The worker reads each agent before it calls it and refuses one that
reaches such a server or model (see
[Agent forwards token](operations.md#agent-forwards-token)). Token propagation in the
`runtimeDefaults` of kagent's controller configuration forwards the token to every MCP
server of every agent. kagent compiles it into each agent's runtime as
`token_propagation.enabled`. No kagent object the worker can read shows it, so the worker
can't check it. Keep it off in a cluster that runs kworkflow.

## Agent identity

| Layer | Rule |
|---|---|
| Compiler | A workflow references agents, policies, event sources and the workflows it calls in its own namespace only. |
| Called run | A run that [another run called](auth.md#who-may-call-a-workflow) takes its namespace from the calling run, and calls agents as that namespace's invoker. |
| Worker | With `tenancy.invokerServiceAccount` set, the worker calls each namespace's agents as that namespace's invoker ServiceAccount. It mints one-hour `kagent-invocation` tokens for it through the TokenRequest API, and mints a new one for a namespace after four fifths of the last one's life. A slow mint delays only that namespace's agent steps. |
| kagent | Sees one caller per namespace, so sessions and agent memory are per tenant. |

The chart creates the invoker ServiceAccount in every namespace in `server.namespaces`.
Each gets a Role that lets the worker create tokens for that one ServiceAccount and nothing
else.

A session keeps the identity that opened it. Runs that were waiting when you turned on
tenancy finish as the worker, and new agent steps open as the invoker. kagent ties a session
to the caller's UID. Deleting and recreating a namespace's invoker ServiceAccount orphans
that namespace's open sessions, as it does for the worker's. kagent then refuses the old
ServiceAccount's tokens with HTTP 401. The worker mints a new token and sends the call once
more, so new agent steps start and you don't need to restart the worker. If kagent refuses
the new token too, the call fails. The worker replaces a namespace's refused token at most
once a minute.

## People

The inbox accepts an OIDC ID token, or a static token from `inbox-tokens` for development
and machines. It watches the mounted file and reloads it when the kubelet updates the
volume, so an added token works and a removed token stops working with no restart. While the
file can't be read or parsed, the inbox accepts no static token, logs the error, and
retries every 10 seconds. With
`server.oidc.issuer` set, it verifies each token's signature, issuer, audience and expiry
itself. It reads the person's name and groups from the configured claims and prefixes them
as the Kubernetes API server does:

- `server.oidc.usernameClaim` is `email` by default. With `email`, the inbox refuses a
  token whose `email_verified` claim is anything but `true`, so nobody signs in with an
  address the issuer hasn't verified. It accepts a token with no `email_verified` claim,
  as the API server does.
- `server.oidc.usernamePrefix` is empty by default. Empty means no prefix for `email` and
  the issuer followed by `#` for any other claim. With `usernameClaim: sub`, Alice is
  `https://idp.example.com#a1b2c3`, so a subject from one issuer can't pass for an email, a
  static token's user or another issuer's subject. `-` turns the prefix off.
- `server.oidc.groupsPrefix` is empty by default. Empty means `oidc:`, so the issuer's
  `sre` group is `oidc:sre`. `oidc` names the inbox's one issuer. `-` turns the prefix off,
  and any other value is used as given.
- The inbox refuses a token whose username or any group starts with `system:`, `kworkflow:`
  or `machine:` after the prefix is added. kworkflow keeps the last two for itself. Kubernetes reserves `system:` for its own users and groups, and
  tenancy sends the person's groups to the API server, so an issuer that hands out a group
  named `system:masters` would otherwise give its holder every tenant's runs. The API server
  does this only when its `userValidationRules` say so, and the inbox always does. With the
  default prefix, the issuer's `system:masters` becomes `oidc:system:masters` and the token
  is accepted.
- With the prefix, the issuer can't name any other group the cluster binds. A kubeadm
  cluster binds `kubeadm:cluster-admins` to `cluster-admin`, and an operator may bind
  groups such as `platform-admins`. With `groupsPrefix: "-"`, the issuer can name any of
  them, so turn the prefix off only if you control every group name the issuer can produce.

Approval policies, `server.codecAccess` and RBAC bindings name people and groups as the
inbox names them, prefix included. A policy for the issuer's `sre` group lists `oidc:sre`.
A browser reaches the inbox through a login proxy such as oauth2-proxy, which forwards the
ID token as a bearer token. The inbox never trusts a forwarded user header, because
anything in the cluster could set one. [Sign in to the web inbox](sign-in.md) sets one up.

The inbox accepts one issuer today, and `oidc` is its name. When the inbox accepts more
than one issuer ([roadmap](../ROADMAP.md)), each will
have a name, and its groups prefix will default to that name and a colon. The issuer set
with `server.oidc.issuer` will be the one named `oidc`, so its group names stay the same.

| View | Who sees what |
|---|---|
| Tasks | A task is listed to its assignees, from the policy's users and groups. |
| Answers | The task's own validator decides who may answer, by the same assignees. |
| Runs | With tenancy on, a namespace's runs are listed only to people the API server's authorizer lets `get` Workflows there. The server asks with a SubjectAccessReview carrying the person's name and groups, and remembers the answer for a minute from when the reviews finish. A RoleBinding removed while they run still shows the runs for that minute plus the time the reviews took. |
| Conversations | A person needs a grant on `conversations` in `inbox.kworkflow.dev` for the agent, with tenancy on or off. With tenancy on, they also need the read the runs row describes, so a grant alone gives no access in a namespace they can't read. See [who may talk to an agent](auth.md#who-may-talk-to-an-agent). |

A team's access to its own runs is ordinary RBAC. For example, bind a namespace's `view`
ClusterRole, or a Role on `workflows.kworkflow.dev`, to the team's OIDC group.

## Machines

A direct source, and a webhook source with the `alertmanager` profile, takes a shared
bearer token from its Secret or a Kubernetes token. A
Kubernetes token must be for the server's event audience (`kworkflow` by default),
and its identity must be allowed to `create` `eventsources/events` on the source by name:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: send-builds, namespace: team-a}
rules:
  - apiGroups: [kworkflow.dev]
    resources: [eventsources/events]
    resourceNames: [builds]
    verbs: [create]
```

The authenticated identity, such as `system:serviceaccount:team-a:ci`, becomes the run's
initiator whatever the event body says. The run records that the initiator is a Kubernetes
username. `separationOfDuties: excludeInitiator` compares it with each responder's
`kubernetes` account. The inbox reads that account from the ID token claim that
`server.oidc.accountClaims.kubernetes` names, or from `accounts` in a static token's entry.
The claim must hold the username exactly as the API server reports it, prefix included.
Otherwise the person who sent the event looks like someone else and may approve it. A
ServiceAccount can't sign in to the inbox, so it never responds. The inbox refuses a
responder with no `kubernetes` account, because it can't tell whether they sent the event.

A GitHub run is matched the same way, through each responder's `github` account, the login, or
`githubID`, the numeric user ID. A [Person record](auth.md#the-github-id-in-a-record) can hold the ID
too. [Only the ID survives a rename](auth.md#who-counts-as-the-initiator). GitHub ignores case in
logins, so the inbox does too. Every other source gives an initiator that
its sender chose, or none: `genericHMAC`, shared tokens, NATS, Kafka and `alertmanager`. A
step whose policy sets `excludeInitiator` fails with `InitiatorUnmapped` on runs from
those sources, and on GitHub and Kubernetes runs when the inbox knows no accounts in that
system. A trigger on any source whose runs would fail this way reports
`SeparationOfDutiesUnenforced=True`. A source with no `secretRef` takes Kubernetes
identities only. A workload gets such a token from a projected ServiceAccount token volume
with that audience.

## Credentials

Every source can name a Secret. A `nats` or `kafka` source names one in `credentialsRef`,
and the server sends its login to the URL or brokers the source names. A `webhook` or
`direct` source names one in `secretRef`, and the server checks each sender's signature or
token against its keys. The server may read every Secret in the namespaces it serves. Two
checks keep a source author from using a Secret they can't read, either by sending it to a
server they run or by posting guesses at its keys:

- The server uses a Secret only when its `kworkflow.dev/event-sources` annotation lists
  the source by name. Commas, spaces or new lines separate the names. A name matches
  exactly, case included, and names a source in the Secret's namespace. There is no
  wildcard. Without it, a `nats` or `kafka` source doesn't start, and its `Ready` condition
  is `False` with reason `SecretNotShared`. A `webhook` or `direct` source answers every
  delivery 503, and the server logs `secret <name> is not shared with this EventSource: add
  <source> to its kworkflow.dev/event-sources annotation`.
- The chart's credentials policy, on by default (`server.credentialsPolicy.enabled`), is a
  ValidatingAdmissionPolicy. It refuses to create or update a source whose `credentialsRef`
  or `secretRef` names a Secret the requester may not `get`. Without it, anyone who may
  update a listed source could point it at another server, or at other keys of the Secret.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: orders-nats
  namespace: team-a
  annotations:
    kworkflow.dev/event-sources: orders
```

## Limits

- With the credentials policy off, anyone who may create or update an EventSource whose
  name a Secret lists can read that Secret's login, or test guesses against its keys.
  Creating a source under a listed name is enough, and RBAC `resourceNames` can't limit
  `create`. Keep the policy on, or grant `create` and `update` on EventSources only to
  people who may read every Secret that names a source in their namespace.
- A sender can still test guesses against a Secret that lists their source. That is by
  design: the Secret's owner shared it with that source.
- Anything in the cluster that can create a `kagent-invocation` token for its own
  ServiceAccount can call any agent, because kagent does not authorize. Restrict who reaches
  kagent's port 8083 with a NetworkPolicy.
- A namespace that runs workflows but is not in `server.namespaces` has no invoker, so its
  agent steps fail with `mint a token for <namespace>/<invoker>`.
- In a namespace that is not in `server.namespaces`, a call to another Workflow fails with
  `WorkflowUnavailable`, because the worker may not read Workflows there. With an empty list, the
  worker may read them in every namespace.
- With tenancy on, the inbox lists runs only from the namespaces in the server's
  `--event-namespaces`, which the chart sets from `server.namespaces`. The server refuses
  to start with `--tenancy` and an empty list, because the runs list would show nothing.
