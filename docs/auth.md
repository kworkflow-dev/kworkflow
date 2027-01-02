# Authentication and authorization

Status: describes the code as of 2026-12-20.

This page is reference. It covers every place where an identity enters kworkflow,
where the code trusts it, and where the code uses it. It ends with an audit of what the code gets
wrong, and which issue tracks each problem. [#37](https://github.com/kworkflow-dev/kworkflow/issues/37)
tracks the design risks it leaves open. The hardening design is
[Hardening identity and auth for MCP calls](identity-and-auth.md).

Each claim cites the function or chart resource that enforces it, as `file:function`. Where
a test proves a claim, the page names the test. "Reading only" marks a claim that no test
proves. Tests marked "envtest" need the API server that [AGENTS.md](../AGENTS.md#check-before-you-commit)
describes, and skip without it. kagent's own behavior is not our code, so for kagent this page
cites [tenancy](tenancy.md), which describes kagent v1.0.1 and v1.1.0.

Out of scope, because the code doesn't exist:

- Per-person delegation of tool credentials.
- Tool steps. A step is
  `agent`, `approval`, `waitEvent` or `workflow` (`api/v1alpha1/types.go:LeafStep`).

Other pages own the details that this page links to:

- [Tenancy](tenancy.md) covers invoker ServiceAccounts, and what kagent does and does not
  authorize.
- [Agent-authored workflows](agent-authored-workflows.md) covers the authoring modes and
  their gates.
- [GitHub access](github-access.md) covers webhook delivery and the GitOps GitHub token.
- [The Slack bridge](slack.md) covers who the bridge reads runs as and acts for, and the
  grant the chart gives it.
- [Operations](operations.md#agent-forwards-token) covers what to do when the worker refuses
  an agent that would forward its token.

## Kinds of workflow

A tenant is a Kubernetes namespace. Nothing in the API marks a workflow as private or
shared. The difference is who can reach its namespace and its event sources.

- **Private.** One team's namespace. The team's own systems send its events, and the team
  answers its tasks.
- **Shared.** A namespace whose triggers many people can cause, such as a GitHub
  organization webhook. A different person causes each run.
- **Agent-authored.** An agent adds the Workflow and WorkflowTrigger through the authoring
  server, into either kind of namespace. See [authoring](#authoring).

## The four questions

Once a workflow runs, private and shared workflows go through the same code. The shared
column says only what changes when many people cause runs in one namespace.

| Question | Private | Shared, in addition |
|---|---|---|
| Who can start a run | Anyone who can deliver an event that one of the namespace's sources accepts, anyone who may create or update WorkflowTriggers or EventSources there, and the people and agents a Workflow's `allowedStarters` lists. See [who can start a run](#who-can-start-a-run). | Everyone who can cause the upstream event, such as anyone who can open a pull request in the organization. `run.initiator` names that person, but only the `github` profile, Kubernetes tokens on direct sources, the inbox and the authoring server's `startRun` verify the name. `run.initiatorSystem` says which of the four did. |
| Who can see inputs and outputs | A task's assignees see its title, body, questions and tool arguments, and the runs list shows each run's ID, status and start time. Anyone in `server.codecAccess`, or any client Temporal accepts, can read every payload. | Nothing separates one person's runs from another's in a namespace. Everyone who may `get` Workflows there sees every run in the runs list, and with tenancy off every inbox user does. |
| Who can answer approvals and questions | The users and groups that the step's policy names, from the Workflow's `humanPolicies`. Nothing checks the task's namespace. | `separationOfDuties: excludeInitiator` keeps the person who caused a run from answering. It compares the initiator with the responder's account in the initiator's system, and fails closed when it can't tell them apart. |
| Whose credentials steps use | kagent sees the worker ServiceAccount as the caller when tenancy is off, and the namespace's invoker ServiceAccount when it is on. MCP tools use the credentials kagent attaches from each `RemoteMCPServer`, not a person's. | Every person's runs use the same namespace credentials, and share kagent sessions and agent memory. See [decisions needed](#decisions-needed). |

The code and tests behind each row:

- **Who can start a run.** The gateway checks a webhook's HMAC key or a source's shared
  token (`internal/gateway/gateway.go:Gateway.accept`, `profiles.go:signature`,
  `standardWebhook`, `bearer`). It checks that a Kubernetes identity may `create`
  `eventsources/events` on the source (`internal/gateway/callers.go:Callers.authorize`).
  NATS and Kafka senders need only publish to a subject or topic the server consumes. Tests:
  `TestSourceKindsAreNotInterchangeable`, `TestGenericHMACRejections`,
  `TestAGitHubEventHeaderThatContradictsTheBodyIsRefused`,
  `TestCallersRefuseAReviewWithoutOurAudience` (`internal/gateway`), and
  `TestCallersAskTheAPIServer` (envtest). The shared column's initiator rules are under
  [`run.initiator`](#runinitiator).
- **Who can see inputs and outputs.** The inbox lists a task to its assignees, and renders the
  title from run data (`internal/inbox/inbox.go:tasksQuery`, `listTasks`,
  `internal/engine/run.go:runner.approval`). Tests:
  `TestListTasksAsksForTheCallersAssignmentsInOneCall`, `TestTaskItemWireShape`. The runs
  list is `inbox.go:listRuns` (test `TestListRuns`), filtered with tenancy on by
  `internal/inbox/access.go:Access.readable` (test `TestListRunsShowsOnlyReadableNamespaces`).
  The codec is `internal/encryption/encryption.go:Handler` (test `TestHandler`). Temporal
  access is under [Temporal and the payload codec](#temporal-and-the-payload-codec). See
  [who sees run data](#who-sees-run-data).
- **Who can answer approvals and questions.** With `askFirst`, [another agent](#what-an-agents-answer-stands-for)
  can answer a question and never an approval. For people, the responder comes from authentication, never
  from the request (`inbox.go:respond`), and `canRespond` decides
  (`internal/engine/humantask.go:canRespond`). Tests: `TestRespond` (`internal/inbox`),
  `TestResponseValidation`, `TestEligibleRespondersDecide`,
  `TestResponseAfterTheDeadlineInTheSameTaskIsRefused` (`internal/engine`). The
  controller sets `SeparationOfDutiesUnenforced` on a trigger whose sources can't name an
  inbox user (`internal/controller/trigger.go:checkSeparationOfDuties`, test
  `TestSeparationOfDutiesUnenforcedForInitiatorsTheInboxCantMap`). See
  [who sees and answers a task](#who-sees-and-answers-a-task).
- **Whose credentials steps use.** The worker picks the identity in
  `internal/engine/activities.go:Activities.PinOpening`, and the token in
  `internal/engine/activities.go:Activities.SendOpening` and
  `internal/kagent/invoker.go:InvokerTokens.Token`. Tests:
  `TestASessionKeepsTheIdentityThatOpenedIt` (`internal/engine`),
  `TestInvokerTokensMintOneIdentityPerNamespace` (envtest). The worker refuses an agent that
  would forward its own token (`internal/kagent/client.go:Client.refuseForwarding`, test
  `TestASendIsRefusedWhenTheAgentForwardsItsToken`). See [agent invocation](#agent-invocation).

Agent-authored workflows answer the same way once they are live. What differs is how they
become live, which [authoring](#authoring) covers.

### Who can start a run

Six kinds of caller can start a run in a namespace:

- A sender whose event one of the namespace's sources accepts. [Event ingress](#event-ingress)
  lists what each kind of source checks.
- Anyone who may create or update a WorkflowTrigger there. A schedule trigger starts runs with
  inputs its author writes and an empty initiator
  (`internal/controller/schedule.go:desiredSchedules`). The controller serves triggers in every
  namespace, because its manager sets no namespace limit (`controllerFlags.run` in `cmd/kworkflow/main.go`) and its ClusterRole reads triggers everywhere (`templates/controller.yaml`).
  Reading only.
- Anyone who may create or update an EventSource there, if the server serves the namespace.
  The source's author chooses what authenticates its senders. For a webhook or direct source
  that is the profile and the `secretRef` Secret and keys it accepts. For NATS or Kafka it is
  the server and a `credentialsRef` Secret. Either Secret must be shared with the source, as
  [event ingress](#event-ingress) describes. The server's Role reaches only the namespaces in
  `server.namespaces`, and the chart passes the same list as `--event-namespaces`, the
  namespaces whose NATS and Kafka sources it consumes. With an empty list, the server may
  read EventSources and Secrets in every namespace and consumes no NATS or Kafka source.
  Reading only.
- A person a Workflow's `spec.allowedStarters` names, through the inbox, and a bridge that
  may impersonate them. See [who may start a run in the inbox](#who-may-start-a-run-in-the-inbox).
- An agent that `spec.allowedStarters.agents` names, through the authoring server's
  `startRun` tool. See [the run tools](#who-may-start-and-message-a-run-through-the-run-tools).
- A run of a Workflow that `spec.allowedStarters.workflows` names. See
  [who may call a Workflow](#who-may-call-a-workflow).

## The identities a run carries

```mermaid
flowchart LR
	person["Person or system"] -- "HMAC key, bearer token,<br/>Kubernetes token, or broker login" --> gateway["Event gateway"]
	gateway -- "run.initiator and<br/>run.initiatorSystem" --> run["Run in Temporal"]
	run -- "TaskInput.Initiator" --> task["Human task"]
	run -- "worker or invoker token" --> kagent["kagent A2A"]
	kagent -- "session owner" --> memory["Sessions and agent memory"]
	kagent -- "RemoteMCPServer credentials" --> mcp["MCP tools"]
	responder["Inbox user"] -- "static token or OIDC ID token" --> inbox["Inbox"]
	bridge["Bridge"] -- "ServiceAccount token,<br/>Impersonate-User" --> inbox
	inbox -- "Responder" --> task
	author["Authoring agent"] -- "actor JWT" --> authoring["Authoring server"]
	authoring -- "authored-by label,<br/>approval initiator" --> task
```

| Identity | Where it comes from | Who verifies it | Where it becomes another identity, or stops |
|---|---|---|---|
| Event sender | A webhook's HMAC key, a direct source's shared token, a Kubernetes token, or the broker login for NATS and Kafka | The gateway, per source. See [event ingress](#event-ingress) | Stops at the gateway. Only `run.initiator` and `run.initiatorSystem` go on (`internal/gateway/gateway.go:Gateway.target`) |
| `run.initiator` | Set per source. See [`run.initiator`](#runinitiator) | Verified only for the `github` profile and for Kubernetes tokens on direct sources | The CEL variable `run.initiator` (`internal/engine/run.go:interpret`), and each human task's `TaskInput.Initiator` (`run.go:runner.agent`, `runner.approval`). It never reaches kagent, because `SendOpeningInput` has no initiator field (`internal/engine/activities.go`). Reading only. A workflow can still write it into a message |
| Worker ServiceAccount | The worker's projected token, audience `kagent-invocation` (`charts/kworkflow/templates/worker.yaml`, `internal/kagent/client.go:TokenFile.Token`) | kagent | Becomes the kagent session owner for every namespace when tenancy is off |
| Invoker ServiceAccount | One per served namespace. The worker mints its token through TokenRequest, for one hour, and reuses it for four fifths of that, or until kagent refuses it with 401 (`internal/kagent/invoker.go:InvokerTokens.Token`, `mint`). Tests: `TestInvokerTokensRefreshBeforeTheGrantedExpiry`, `TestARefusedInvokerTokenIsReplaced`, `TestInvokerTokensShareAMintPerNamespace` | kagent | Becomes the kagent session owner for that namespace when tenancy is on. A session keeps the identity that opened it (`internal/engine/activities.go:Activities.kagent`, test `TestASessionKeepsTheIdentityThatOpenedIt`) |
| kagent session owner | The caller of the A2A call, so the worker or the invoker | kagent | kagent keys sessions and agent memory by it ([tenancy](tenancy.md)). The person who caused the run is not part of the key |
| Tool credentials | The `RemoteMCPServer`'s `headersFrom`, `actorJwt` or other settings, which kagent applies. For a call [without an agent](#who-may-have-a-tool-called), the tools process applies `headersFrom` | kagent | Reach the MCP server. The worker refuses an agent whose spec, templates, Harness, servers or models set `tokenPassthrough` (`internal/kagent/agents.go:Agent.Forwarding`, test `TestASendIsRefusedWhenTheAgentForwardsItsToken`). The check has windows, listed under [decisions needed](#decisions-needed) |
| Inbox user | A static token, or an OIDC ID token (`internal/inbox/inbox.go:Inbox.identify`) | The server | Becomes the task's `Responder` and `Groups` (`inbox.go:respond`), the `run.initiator` of a run it starts (`internal/inbox/start.go:Inbox.startRun`), and the caller of `/codec/` (`inbox.go:Inbox.Authorize`) |
| Authoring agent | A Substrate actor JWT, or a static token in development (`internal/authoring/identity.go:ActorJWT.Verify`, `Tokens.Verify`) | The authoring server, then kagent's identity service | The `kworkflow.dev/authored-by` label (`internal/authoring/bundle.go:stamp`), and the initiator of the approval task (`internal/authoring/approval.go:TriggerApproval`) |

A GitHub login, a Kubernetes username, an OIDC username and a static-token user are
different namespaces of names. The inbox maps a person to their GitHub and Kubernetes
accounts only through `server.oidc.accountClaims` or a static token's `accounts`
(`internal/inbox/oidc.go`, `inbox.go:LoadTokens`). A GitHub account there is the login,
the numeric user ID or both. [Who counts as the initiator](#who-counts-as-the-initiator) says why
to use the ID. The event that a
trigger's `filter` and `inputs` see has no `event.initiator` field
(`internal/gateway/gateway.go:Event.data`). For the `github` and `genericHMAC` profiles the
same value is in the body, so a filter or input can read it as `event.data.sender.login` or
`event.data.initiator`. For direct, NATS and Kafka sources the initiator is a CloudEvent
attribute or a Kubernetes username, outside `event.data`.

### `run.initiator`

| Source | Where the initiator comes from | Verified | `run.initiatorSystem` |
|---|---|---|---|
| Webhook, `github` profile | `sender.login` from the signed body. The run also records `sender.id`, the numeric user ID (`internal/gateway/profiles.go:githubEvent`) | Yes, as GitHub's word | `github` |
| Webhook, `genericHMAC` profile | The body's `initiator`. The Standard Webhooks signature covers it (`profiles.go:standardWebhookEvent`). Test: `TestGenericHMACProfile` | Only that the key holder said it | Empty |
| Webhook, `alertmanager` profile | Always empty, even when the sender authenticates with a Kubernetes token. The parse closure drops the caller (`profiles.go:webhookSource`). Test: `TestAlertmanagerAuth`, case "Kubernetes identities" | Not applicable | Empty |
| Direct, shared token | The CloudEvent's `initiator`, as the sender wrote it (`profiles.go:directEvent`). Test: `TestDirectEvents` | No | Empty |
| Direct, Kubernetes token | The TokenReview username, which replaces any `initiator` in the body (`profiles.go:directEvent`). Test: `TestDirectSourceTakesKubernetesIdentities` | Yes | `kubernetes` |
| NATS JetStream, Kafka | The `initiator` of a structured CloudEvent, or Kafka's `ce_initiator` header (`internal/gateway/jetstream.go:natsEvent`, `kafka.go:kafkaEvent`) | No | Empty |
| Schedule | Empty (`internal/controller/schedule.go:desiredSchedules`) | Not applicable | Empty |
| Inbox, `POST /v1/runs/{namespace}/{workflow}` | The inbox user name of the person, or of the person a bridge impersonates (`internal/inbox/start.go:Inbox.startRun`). Test: `TestStartRun` | Yes, as the inbox's word | `inbox` |
| Authoring server, `startRun` | The agent's name, from its actor JWT or static token (`internal/authoring/runs.go:Server.startRun`, `internal/inbox/caller.go`). Test: `TestDirectMode` (envtest), its run tools subtest | Yes, as the authoring server's word | `agent` |

The gateway, the inbox or the authoring server records the system with the run (`internal/gateway/gateway.go:Gateway.target`),
and a workflow reads it as `run.initiatorSystem` (`internal/engine/run.go:interpret`). Test:
`TestAWorkflowReadsWhichSystemVerifiedItsInitiator`. A step whose policy sets
`excludeInitiator` fails with `InitiatorUnmapped` before its task opens when the inbox can't
tell a responder apart from the initiator. That happens when the source didn't verify the
name or named none, or when the inbox maps no one's accounts in that system. A run nobody caused, such as a schedule's,
opens the task (`internal/engine/humantask.go:ExecuteHumanTask`). Test:
`TestATaskThatExcludesAnUnmappedInitiatorFailsWhenItIsCreated`.

## Event ingress

The server serves `POST /hooks/{namespace}/{source}` for webhook sources and
`POST /v1/events/{namespace}/{source}` for direct sources (`internal/gateway/gateway.go:Gateway.Routes`).
It reads the body, authenticates it, then parses it (`Gateway.accept`). It reads the
`EventSource` and its Secret with its own ServiceAccount, whose Role reaches only the
namespaces in `server.namespaces` (`charts/kworkflow/templates/server.yaml`, Role
`<release>-server`). When that list is empty, a ClusterRole of the same name reaches every
namespace.

| Source | What the gateway verifies | Event ID |
|---|---|---|
| Webhook, `github` | HMAC-SHA256 of the body (`profiles.go:signature`). `X-GitHub-Event` must match the body's shape for the event types in `githubEventShapes` (`profiles.go:githubEvent`). Tests: `TestAGitHubEventHeaderThatContradictsTheBodyIsRefused`, `TestGitHubWebhookPayloadsPassOnlyAsTheirOwnEvent` | A SHA-256 of the signed body. Test: `TestAGitHubEventsIDIsTheBodysHash` |
| Webhook, `genericHMAC` | Standard Webhooks: a signature over the ID, the timestamp and the body, within five minutes (`profiles.go:standardWebhook`). Test: `TestGenericHMACRejections` | The signed `webhook-id` |
| Webhook, `alertmanager` | A shared bearer token, or a Kubernetes token through the same reviews as a direct source (`profiles.go:bearer`, `callers.go:Callers.authorize`). Test: `TestAlertmanagerAuth` | A hash of the group key, the status and the alerts in that status (`profiles.go:alertmanagerEvent`) |
| Direct, shared token | The bearer token equals the value under one of the keys that `secretRef.keys` names, compared in constant time (`profiles.go:bearer`, `gateway.go:Gateway.secrets`) | The CloudEvent's `source` and `id` |
| Direct, Kubernetes token | A ServiceAccount token for the audience in the chart's `server.eventTokenAudience`, `kworkflow` by default. The cluster's ServiceAccount issuer must have signed it, and it must not have expired. The gateway checks both against the issuer's keys (`keys.go:ServiceAccountKeys`). Then a TokenReview that must name that audience, then a SubjectAccessReview for `create` on `eventsources/events` for this source by name (`callers.go:Callers.authorize`). Tests: `TestCallersRefuseAReviewWithoutOurAudience`, `TestCallersAskTheAPIServer` (envtest) | The CloudEvent's `source` and `id` |
| NATS JetStream, Kafka | Nothing per message. The server logs in to the broker with the source's `credentialsRef` (`jetstream.go:Gateway.newNATSConsumer`, `kafka.go:Gateway.newKafkaConsumer`) | The CloudEvent's `source` and `id` |

The gateway reads the source and its Secret before it knows who sent a request. A sender
who can't authenticate can make it call the API server only within a fixed budget:

- It reads the `EventSource` from its watch cache.
- It keeps a source's Secret data for 10 seconds from when the read returns
  (`gateway.go:Gateway.secrets`). When the
  Secret is missing or not shared with the source, it keeps that answer for 10 seconds too,
  and the source answers 503. When the API server fails the read or throttles it, the
  gateway keeps that error for 1 second. Requests that arrive while the gateway reads the
  Secret wait for that one read. It keeps at most 1,024 source and Secret pairs, and reads a pair
  again once it drops it. Tests: `TestKeptSecretKeysExpire`, `TestAnUnreadableSecretIsKept`,
  `TestConcurrentRequestsReadTheSecretOnce`.
- It keeps each Kubernetes token's answer for one source for 10 seconds from when the
  review started, refusals included (`callers.go:Callers.authorize`). It keeps at most
  4,096 answers, under a SHA-256 of the token. A sender that repeats a token costs no API
  calls after its first request, and requests that arrive during the review wait for it.
  Tests: `TestRefusedSendersDontSpendAPICalls`, `TestAKeptAnswerExpires`,
  `TestAKeptAllowCountsFromTheReview`, `TestConcurrentRequestsWithOneTokenShareAReview`.
- It checks a token without a kept answer against the ServiceAccount signing keys before
  any API call. It refuses with 401, at no API cost, a token over 8 KiB, a token that
  another key signed, a token for another audience, an expired token and a token that isn't
  a JWT. A ServiceAccount token is about 3 KiB at most. An unexpired token for the
  audience that names a key ID the gateway hasn't loaded gets 503 with `Retry-After`, also
  at no API cost, so a sender such as Alertmanager, which retries only a 5xx, sends again
  after the next read. The gateway doesn't check the issuer, because the API server may
  trust more than one, and the TokenReview decides.
  It reads the keys from the API server's `/openid/v1/jwks` when it starts and every 5
  minutes after, or every 10 seconds while reads fail. A token that names an unknown key ID
  doesn't make it read them again. It skips a key it can't decode, and a read with no key
  it can decode counts as a failed read. Until the first read succeeds, every Kubernetes
  token gets 503. The chart binds the server's ServiceAccount to
  `system:service-account-issuer-discovery` for these reads (`internal/gateway/keys.go`).
  Tests: `TestBadTokensCostNoReviews`, `TestServiceAccountKeysRefresh`,
  `TestAnUnknownKeyIDGetsA503WithoutAnAlert`,
  `TestAPersonsRefusedIDTokenGets401WithTokenReviewOn`.
- Tokens that pass that check and have no kept answer share one budget of 50 reviews a
  second, with bursts of 100. A review is a TokenReview, then a SubjectAccessReview if the
  token is valid, so new tokens cost the API server a burst of up to 200 calls, then up to
  100 a second. When the budget is spent, the gateway answers 503 with `Retry-After` and
  keeps no answer. Only a token the issuer signed for the audience spends the budget. Test:
  `TestNewTokensShareOneReviewBudget`.

The gateway doesn't keep a review that the API server fails or throttles. The sender gets
503 with `Retry-After`. Test: `TestAFailedReviewIsNotKept`.

Keeping these answers has a cost. For up to 10 seconds after a change, and up to 8 seconds
more for a Secret whose read is slow to return:

- A key removed from the Secret, or a Secret changed or deleted, still works.
- A key added to the Secret doesn't work yet. Neither does a Secret created, or shared
  with the source, after the source answered 503.
- A Kubernetes token that has been revoked, or whose RoleBinding has been removed, still
  works on a source it was allowed on.
- A RoleBinding added for a token that was just refused doesn't work yet.

Checking the keys has costs too:

- The gateway takes only ServiceAccount tokens. A token from an authentication webhook, or
  a person's token from an OIDC issuer the API server trusts, gets 401, even when a
  TokenReview would pass it.
- A key the API server publishes after the last read isn't trusted until the next read, up
  to 5 minutes later. A token signed with it gets 503 until then. The API server publishes a
  key when it starts, so this happens after a restart that adds a signing key.
- A key the API server removes still passes the check until the next read that succeeds.
  The TokenReview still refuses its tokens, so they cost reviews but get no access.
- If the API server doesn't serve `/openid/v1/jwks`, as when its issuer isn't an `https`
  URL, kworkflow can't read the keys, and every Kubernetes token gets 503. `/readyz`
  doesn't wait for the keys, so watch `kw_kubernetes_tokens_total{outcome="noKeys"}`.
- A token must spell each part in canonical base64. Another spelling of a real token gets
  401, so a sender can't turn one token into many cache misses. Test:
  `TestOneTokenHasOneSpelling`.

The budget has a cost as well. Each server process has one budget for every source in every
namespace, so two server pods can make twice as many reviews. Only a sender that holds valid ServiceAccount tokens for the audience can spend
it. While such a sender sends many new tokens, another valid token without a kept answer can
get 503 on any source until it stops.

`kw_kubernetes_tokens_total` counts the checks the gateway and the inbox make, by
`audience` and `outcome`. Requests that wait on another request's review of the same token
count nothing. A rise in `invalid` means someone sends tokens the cluster didn't sign, at no API cost.
`unknownKey` counts the 503s for a key ID the last read didn't have. A rise in it means
either forged tokens or a new signing key the next read will load. `throttled` counts the 503s
of a spent budget, and `noKeys` the 503s before the first read of the keys.

The server refuses a request whose headers pass 64 KiB with 431, before any handler runs
(`internal/httpx/httpx.go:MaxHeaderBytes`, test `TestServe`). That fits a 16 KiB OIDC token
and 32 `Impersonate-Group` names of 1 KiB each.

`kw_events_total` counts each 503 at a source as `unavailable`, except one for an unknown
key ID or a spent budget. Callers alone can cause those, so they count as `rejected`, with the
reason `unknown_key` or `limited`, and don't fire `KworkflowGatewayUnavailable`. In
`kw_inbox_requests_total` they count as `unauthenticated` and don't fire
`KworkflowInboxUnavailable`.

Every ID the gateway and engine build starts with the source's namespace, which comes from
the object, not the request. The IDs are `evt/{ns}/{source}/…` (`Gateway.dispatch`), `run/{ns}/{trigger}/…`
(`internal/engine/run.go:EventRunID`), `lane/{ns}/{group}/…`, where
an agent's group is `{agent}/{group}`, and `mbx/{ns}/{source}/…`
(`internal/engine/types.go:LaneKey.ID`, `MailboxKey.ID`). So one namespace's events can't
collide with another's. Test: `TestNamespacesAreIsolated`. Within one source, a sender can
take another sender's event ID first
([#1](https://github.com/kworkflow-dev/kworkflow/issues/1)).

A `secretRef` or `credentialsRef` Secret is used only if its `kworkflow.dev/event-sources`
annotation names the source (`internal/gateway/consumers.go:Gateway.credentials`). Otherwise
a webhook or direct source answers every delivery 503, as it does for a missing Secret, so a
right guess and a wrong one get the same answer. A NATS or Kafka source doesn't start. Tests:
`TestAnUnsharedSecretRefAnswersEveryTokenAlike`, `TestAnUnsharedSecretIsNeverSent`,
`TestASourceStartsOnceItsSecretIsShared`. The chart also installs the
ValidatingAdmissionPolicy `<release>-credentials`, which refuses a write of an EventSource
whose `secretRef` or `credentialsRef` names a Secret the writer may not `get`
(`templates/credentials-policy.yaml`). Tests: `tests/credentials_policy_test.yaml` (Helm),
and `TestOnlyASecretReaderMayWriteASourceThatUsesIt` (`test/e2e`).

## The inbox

The inbox runs in the server. Its routes `GET /v1/tasks`, `GET /v1/tasks/{id}`,
`POST /v1/tasks/respond`, `GET /v1/runs`, `GET /v1/runs/{namespace}/{id}`, `GET /v1/runs/{namespace}/{id}/documents`,
`POST /v1/runs/{namespace}/{id}/messages`, `POST /v1/runs/{namespace}/{id}/interrupt`,
`POST /v1/runs/{namespace}/{id}/cancel`,
`POST /v1/runs/{namespace}/{workflow}`, `GET /v1/requests/{namespace}`, `GET /v1/admitted`,
`GET /v1/conversations/{namespace}/{agent}`,
`GET /v1/conversations/{namespace}/{agent}/{key}` and
`POST /v1/conversations/{namespace}/{agent}/{key}/messages` each require an identity
(`internal/inbox/inbox.go:Inbox.Routes`).
Each takes it from `Inbox.actingFor`. Test:
`TestRoutesRequireAuthExceptThePage`.
`Inbox.identify` tries three sources in order:

1. **A static token.** The token file maps each token to a user and groups, and the server
   reloads it when the Secret changes (`inbox.go:Tokens.identify`, `TokensFile.watch`).
   Test: `TestTokensFileChangesTakeEffectWithoutARestart`. The file's names get no prefix. A
   file that names a user or a group with a [reserved](#people-and-their-records) prefix
   doesn't load. The server doesn't start with it, and a reload of such a file leaves the
   server with no static tokens until you fix the file. Test:
   `TestLoadTokensRefusesReservedNames`.
2. **An OIDC ID token.** The inbox verifies the signature, the issuer, the expiry and the
   audience (`internal/inbox/oidc.go:NewOIDC`). The audience must name one of the clients in
   `server.oidc` (`TestOIDCAcceptsEachOfItsClients`). It refuses a token over 16 KiB before
   it parses it. An Entra ID token at its 200-group limit fits. With the `email` claim it refuses a token
   whose `email_verified` is present and not `true`. A token without `email_verified` passes,
   as it does at the API server. For any other claim it prefixes the username with `issuer#` by
   default, as the API server does. It prefixes groups with `oidc:` by default, and refuses a
   user or group that starts with `system:`, `kworkflow:` or `machine:` (`oidc.go:OIDC.identify`, `UsernamePrefix`, `GroupsPrefix`). Tests:
   `TestOIDCIdentifiesFromTheConfiguredClaims`, `TestOIDCPrefixesUsernamesAsTheAPIServerDoes`,
   `TestOIDCRefusesSystemIdentities`.
3. **A Kubernetes ServiceAccount token**, when `server.inboxTokenReview.enabled` is set. The
   inbox checks the token against the ServiceAccount signing keys as
   [event ingress](#event-ingress) does, for the audience in
   `server.inboxTokenReview.audience`, `kworkflow-inbox` by default. A token that fails gets
   401 at no API cost. Then the inbox sends a TokenReview for that audience, and accepts the
   token only when the review names it. So a token minted for another service, or for event ingress, doesn't sign in.
   The identity is the ServiceAccount's username, `system:serviceaccount:<namespace>:<name>`,
   with its groups. The inbox refuses any other username a review returns. It keeps each
   answer for 10 seconds. New tokens that pass the key check draw on the inbox's own budget
   of 50 reviews a second, with bursts of 100, separate from
   [event ingress](#event-ingress)'s (`internal/gateway/callers.go:Callers.Review`). A token
   the cluster didn't sign for the audience can't spend it, so a flood of junk tokens or of
   people's expired OIDC tokens can't lock a bridge out. Test: `TestBadTokensCostNoReviews`.
   The server needs `create` on
   `tokenreviews`, which its `system:auth-delegator` binding grants. Test:
   `TestServiceAccountTokensActOnlyForAPerson` (envtest).

A ServiceAccount may only act for a person. It must name one with `Impersonate-User`, or
send [a Slack account that a record lists](#a-slack-account-and-its-record), on a
route that honours it, or it gets 403. It can't see tasks, answer, send messages, read or
start runs, or use `/codec/` as itself (`inbox.go:Inbox.person`, `messages.go:Inbox.actAs`). An
`Impersonate-User` or `Impersonate-Group` that is empty or starts with `system:`,
`kworkflow:` or `machine:` also gets
403, as the inbox refuses such names from OIDC, even when the grant would allow them
(`messages.go:Inbox.actAs`, test `TestImpersonationRefusesSystemAndEmptyNames`).
Tests: `TestServiceAccountTokensActOnlyForAPerson`, `TestRespondForAPerson`.

The [Person records](#people-and-their-records) then say who the person is and whether they may act.

A browser reaches the inbox through a login proxy such as oauth2-proxy, which adds the ID
token to each request. The inbox trusts no forwarded user header, and it accepts one issuer.
[Sign in to the web inbox](sign-in.md) sets one up with Pocket ID.

The page first asks the inbox with no token of its own:

- Behind such a proxy, the request carries the person's token, and the page shows who is signed in. `GET
  /v1/tasks` answers with the person's name, source and `signIn` in `user`. To a person whose sign-in no
  record lists, the page says so and shows the sign-in once, as the line for the record's `oidc` account.
- With no proxy, the inbox answers 401, and the page shows its token box for a static token.
- When the proxy's session ends while the page is open, the proxy answers with a redirect, a 401 or its
  sign-in page. The page then says that the sign-in ended, and shows a link to sign in again in another tab.
  It never loads itself again, so it can't loop, and a half-written answer stays.

Test: `TestThePageSignsInWithAProxyAndWithAToken`, which needs `node`. Every answer of the inbox's
API has `Cache-Control: no-store`, so that no proxy keeps one person's answer for another. Test:
`TestNoCacheKeepsAnInboxAnswer`.

Behind such a proxy the browser holds the proxy's cookie and sends it with every request,
even with one that a page of another site or subdomain makes. So the inbox refuses a
request that changes something when it comes from another site or subdomain. That is every
request but a GET, a HEAD and an OPTIONS, on every inbox route. `/codec/` is not covered,
because Temporal's UI calls it from the origin in `server.codecCORSOrigin`
([Temporal and the payload codec](#temporal-and-the-payload-codec)).

- The answer is 403 with `Kworkflow-Reason: cross_site`. The server logs
  `request from another site refused` with the route, `Origin`, `Host` and `Sec-Fetch-Site`.
- The inbox reads the browser's `Sec-Fetch-Site` header. When a browser sends none, it
  compares the host and port of `Origin` with `Host`. A browser sends none over plain
  `http` to a name other than `localhost`, and no browser from before 2023 sends it.
- So the proxy must pass `Host` on as the browser sent it, and the inbox needs `https`.
  With a rewritten `Host` and no `Sec-Fetch-Site`, a person's own answer on the page gets
  403. So does `Host: inbox.example.com:443` beside `Origin: https://inbox.example.com`.
- A request with neither header passes, so a bridge and `curl` get through.
- The page answers with `Content-Security-Policy: frame-ancestors 'none'`, so no other
  site can show it in a frame and have the person click in it.

Tests: `TestTheInboxRefusesAPostFromAnotherSite`, which reads the routes from the inbox's
route table, and `TestNoOtherSiteFramesThePage`.

### People and their records

A person is a name, which Workflows, policies and the audit log use. A `Person` object in the
release namespace is the record of one person. It ties their sign-in, their Slack accounts and
their GitHub ID to that name, and it can suspend them.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Person
metadata:
  name: carol
spec:
  user: carol
  groups: [dev]
  accounts:
    - {system: slack, id: T0123/U0456}
    - {system: github, id: "583231"}
    - {system: oidc, id: "https://id.example.com#a1b2c3"}
  suspended: false
```

An optional `scim` block says that an identity provider owns the person's record. An identity
provider pushes people over SCIM when `people.scim.tokensSecret` is set, as
[Take people from an identity provider](operations.md#take-people-from-an-identity-provider)
says. An operator hands a record made by hand to the push by writing its `source` and `externalID`:

```yaml
spec:
  user: carol
  scim: {source: pocket-id, externalID: a1b2c3}   # the provider's ID of the person
```

The push owns this block and one account, and nothing else in the record. It writes the whole block
with a merge patch that fails if somebody else wrote the record since the server read it, and sets
`inactive` to `Disabled` when the provider says `active: false` and `Removed` when it deletes the person.
The block is what the push says, so a field that an administrator also wrote is cleared when the push
doesn't send it (`TestThePushClearsWhatSomebodyElseAlsoOwns`). Either refuses the
person wherever `suspended` does. The two are separate switches and either one refuses, so a push can't
lift a suspension. A later push with `active: true` clears `inactive`. The push never touches `suspended`,
groups, other accounts, or a record of another source or of none (`TestThePushLeavesWhatItDoesNotOwn`).
The push keeps a removed person's record and drops the address that it wrote.

`source` and `externalID` can't change. The API server also refuses `scim: null` and a write that would
remove the block, so neither turns an inactive person back on. An operator may add the block to a record
that has none. To take the block out, delete the record. A later server-side apply that holds only `source` and
`externalID` keeps the `inactive` that the push wrote (`TestAPushedInactiveSurvivesAGitOpsApply`).
The columns `Source` and `Inactive` of `kubectl get people` show them. Write the key as `inactive`.
`off` is a boolean in YAML 1.1, so Helm values turn `off: Disabled` into the key `false`, and the
chart refuses it. Roll out all servers before you add `scim` to a record, because an older server
doesn't know `inactive` and lets the person in.

A new pushed record has the `user` that the sign-in gives, the username prefix and the provider's
ID, which is the token's `sub`, and one account, the sign-in `<issuer>#<externalID>`. So a
pushed person signs in with no operator, and the chart refuses SCIM with any `usernameClaim` but `sub`.
The record's name is the one that its user gives, as for every record.

A push that lets somebody in, and would make a second record for them, gets `409`, because nobody could sign in with
either of two records that list one sign-in. That is so when another record lists the person's sign-in,
has the user that a push would give, or holds the same `source` and `externalID`. The log line names
both records, and the metric `kw_scim_requests_total` counts it with `outcome="conflict"`
(`TestAPushForSomebodyWithARecordIsRefused`). Records made by hand stay out of the push's reach: a push
never lists, changes or removes one. So with SCIM on, hand every person over, or removing them at the
provider does nothing here. A push that takes access away, `active: false` or a delete, never gets `409` or
`400` for the sign-in (`TestTakingAccessAwayAlwaysWorks`), and it needs no `userName` (`TestADisabledPersonWithoutAUserNameIsAccepted`). While an active person's record lacks their `oidc`
account, the list gives their address as not primary, or an empty one, so the provider's next sync
writes the person again and the sign-in comes back. The list's `active` always says what `inactive` says,
so a disable still arrives (`TestAMissingSignInShowsInTheList`, `TestAPersonWhoseSignInIsMissingIsStillTurnedOff`).
An active person whose record lists another issuer's sign-in gets `400` at each sync until an operator
corrects the record.

Nobody acts in Slack without a record that lists their Slack account. To sign in to the inbox a
person needs none, because the ID token or the static token gives their name and groups. What a
record adds depends on how the person comes in:

| The person comes with | What the record gives them |
|---|---|
| [A sign-in that it lists](#a-sign-in-and-its-record) | Its `user` as their name, its groups beside the token's, and its accounts |
| [A Slack account that it lists](#a-slack-account-and-its-record) | Its `user` as their name, its groups and its accounts |
| A name that [another caller](#who-may-send-a-run-a-message) acts for, which equals its `user` | Its groups and its accounts |
| A static token, or any other sign-in whose name equals its `user` | Nothing. It can only refuse them |

**Who may write a record.** Only those who administer kworkflow. Whoever can write one record
can add another person's sign-in or Slack account to it, and then is that person to kworkflow.
They can also list the account in a second record, which locks the person out. Whoever may write a `Group`
grants its name to every person whom it lists: `<source>:<displayName>` to each pushed person of that source whose UID it lists, and the object's name to each Person whose `spec.user` a hand-made one lists. Whoever may write a Person or a Group can give anyone any group, so RBAC on `people` and `groups` is RBAC on every approval that names a group: give it only to those whom you would let approve. Kubernetes RBAC on
`people` and `groups` in `kworkflow.dev` decides, for `kubectl`, GitOps and the chart's `people.records` alike. The
server may read the records and update their status, and the chart gives no other
ServiceAccount a right to change them. The `people` that the Slack bridge may `impersonate` are names in
`inbox.kworkflow.dev`, an API group that no CRD serves. They have nothing to do with these objects.

**The record's name.** The object's name follows from `spec.user`, so the API server keeps
one record per person. When the user is a valid object name, the object has that name. For
any other user, such as an email address, the name is `u-` and the first 32 hex digits of
the user's SHA-256. This prints the digits:

```shell
printf '%s' 'alice@example.com' | shasum -a 256 | cut -c1-32
```

The chart's `people.records` computes the name for you. Don't put a long list there. Helm stores
the whole release in one Secret, which Kubernetes limits to 1 MiB. Apply the `Person` objects
directly then.

**Names match exactly.** The server compares names byte for byte. It folds no case and no
Unicode form, so a suspension of `mail@example.com` doesn't stop a sign-in as
`Mail@example.com`. Write the name as the identity provider sends it, and switch the person
off at the identity provider too. A record that lists the person's sign-in doesn't have this
problem, because the server then matches the provider's subject. Test: `TestLookupByUser`.

**Reserved names.** No person or group may have a name that starts with `system:`,
`kworkflow:` or `machine:`. One check, `people.Reserved`, refuses such a name in an ID
token, in the token file, in `Impersonate-User` and `Impersonate-Group`, and on a record.
Tests: `TestReserved`, `TestOIDCRefusesSystemIdentities`,
`TestLoadTokensRefusesReservedNames`, `TestImpersonationRefusesSystemAndEmptyNames`.

**What the CRD refuses.** Test: `TestTheCRDRefusesWhatItCan` (envtest).

- A name that isn't `spec.user` when the user is a valid object name, and a name that
  isn't `u-` and 32 hex digits when it isn't.
- A change to `spec.user`. Delete the record and create another, as
  [One name for each person](#one-name-for-each-person) says.
- A `spec.user` that starts or ends with white space.
- A user or a group with a reserved name.
- More than 32 groups.
- An account in a system other than `slack`, `github` and `oidc`.
- A `slack` account whose `id` isn't a team ID, which starts with `T` or `E`, a slash, and a member
  ID, which starts with `U` or `W`, all in capitals and digits.
- A `github` account whose `id` isn't a number of 1 to 19 digits, such as a login.
- An `oidc` account whose `id` isn't the issuer, `#` and the subject, such as an email
  address or a subject alone. The issuer has no `?`, blank or control character, and the
  subject no control character.

**What the server refuses.** The CRD can't compute a hash or compare two records, so the server
checks those. It refuses everyone whose record is suspended or broken. This page calls a record
broken in these cases:

- Its name isn't the one that its user gives. It gets the condition `NameMismatch`.
- It lists more than 32 groups, or a reserved group. A record from before the CRD refused these
  can still have them.
- A second record has the same user.

A record that is inactive through `scim.inactive` counts as suspended wherever this page says
suspended or broken, and the log says why (`TestLookupByUser`).

When two records list the same account, or hold the same `scim.source` and `scim.externalID`, both get
the condition `Conflict`. An account then stands for neither person. A scim identity is read by
nothing but the push, which refuses to write for it. Each of the two people still comes in by name, or
by an account that only their record lists, unless the record is inactive. Tests: `TestTheServerMarksWhatTheCRDCanNotRefuse` (envtest),
`TestLookupByUser`, `TestTwoRecordsWithOneScimIdentityConflict`.

An account in a system that the server doesn't know refuses nobody, so the server locks nobody out while an
upgrade adds a system. A run that the person starts remembers that account like any other.

#### Groups of people

A `Group` gives a name to a list of people. There are two kinds, and a Group has one of them.
Write a **hand-made** Group when you manage groups in Git or with `kubectl`, and the person has no token that brings
groups, as in Slack. Let an identity provider **push** its Groups when it has the groups and SCIM is on.

A hand-made Group lists people by the `spec.user` of their Persons, so it can be in Git before anybody connects:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Group
metadata:
  name: release-approvers   # the group's name
  namespace: kworkflow
spec:
  users: [jane@example.com, omar@example.com]   # at most 10,000. Write [] for a group that nobody is in yet
```

The name of the object is the group's name, and every Person in good order whose `spec.user` the Group lists has
it, with or without a `scim` block of their own (`TestAHandMadeGroupGivesItsNameToAListedPerson`). A Person that is
suspended, inactive or broken gets nothing, and neither does a name that no Person has. A name that two Persons have is
refused as before, so its Group gives nothing to either. The group counts in every place that a group counts: policies and
`allowedStarters`, the answer of a task, RBAC checks, Slack and the inbox. A Group of the one kind can't turn into the other
(`TestAHandMadeGroupBeingDeletedCountsForNobodyAndKeepsItsKind`). `kubectl get groups.kworkflow.dev` shows `Users` for
a hand-made Group and `Source` and `Display name` for a pushed one.

- **Names.** An object name has no colon, so a hand-made name can't pass for `oidc:dev`, for `pocket-id:Site Team`, or for
  a cluster group such as `system:masters` or `kubeadm:cluster-admins`. With the prefix `-` for a token's groups, a
  token's group `dev` and a Group `dev` are one name. That is the point of a hand-made Group, and only an operator writes it.
- **The server never writes one.** With SCIM on, the admission policy keeps the server to pushed Groups, and a push never lists,
  takes over, counts or deletes a hand-made Group, also when its name is one that a push would give
  (`TestAPushLeavesAHandMadeGroupAlone`). Without SCIM the server only reads Groups.
- **On the web the Group reaches only a person whose Person lists their `oidc` sign-in.** Without that account the
  token's own groups are all that the person has.
- **A long list.** A Group lists at most 10,000 users, and the API server also limits an object to about 1.5 MiB. A
  list of 10,000 names of 20 characters takes about 230 kB, and names of up to 1,024 characters can reach the object limit first.
- **A group lost at the provider counts in Slack until an operator edits the Group.** Slack has no token, so nothing
  brings a change. On the web a token may name the same team differently, as `oidc:dev` for `dev`. List both names in a Workflow,
  or only the Group's name once every Person lists its `oidc` sign-in.

A pushed Group says which pushed people are in a group, so taking one person out is one write, and a group
can be empty. An identity provider's push writes the Groups of its source, as
[Who may push people](#who-may-push-people) says. An administrator can also write one by hand, for a source that
no push uses:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Group
metadata:
  name: g-c960ee6a5b7290af761b4b189860987a   # g- and the first 32 hex digits of the SHA-256 of source, a NUL byte and externalID
  namespace: kworkflow
spec:
  scim:
    source: pocket-id
    externalID: s1
    displayName: Site Team
    members: ["6c1f0a3e-8d24-4f5b-9a7c-2e4b6d8f0a1c"]   # the UIDs of Persons, at most 10,000
```

`printf '%s\0%s' pocket-id s1 | shasum -a 256 | cut -c1-32` prints the digits. The API server can't hash, so it
accepts any `g-` name of the right shape. The server ignores a pushed Group with another name, without a sign
(`TestAGroupNamedWrongCountsForNobody`). Put each member's UID in by hand from `kubectl get people`. The UID in the
example is a placeholder that no Person has, so it gives nobody the group. The server reads the
Groups in the release namespace, as it reads the Persons. A Person has the groups of its record, the name of each hand-made Group that lists its
`spec.user`, and `<source>:<displayName>`, here `pocket-id:Site Team`, for each pushed Group that lists its UID.

- **Who counts in a pushed Group.** Only a Person whose `scim.source` is the Group's source. A UID that no Person has, that a
  person of another source has, or that belonged to a person who was deleted and made again, counts for
  nobody (`TestOnlyAPushedMemberOfTheSameSourceCounts`). A person who is inactive, suspended or broken gets
  nothing from a group, and is refused as before (`TestAnInactiveMemberGetsNothingFromAGroup`).
- **A change counts when the watch brings it, and after 5 minutes at the latest.** Normally that is at once. A server
  whose watch is stuck on a Group, as on a Person, stops answering for everybody after 5 minutes rather than use old groups
  (`TestAWatchThatIsStuckOnAGroupStopsTheAnswers`).
- **Names.** A source has no colon, so a name says its source, whatever `displayName` holds
  (`TestAGroupNameSaysItsSource`). A `source` can't be `system`, `kworkflow`, `machine`, `oidc` or `kubeadm`,
  because `oidc:` is the prefix of a token's groups and `kubeadm:cluster-admins` is a cluster group
  (`TestTheListsOfReservedSourcesAgree`). The server and the chart refuse a prefix for the groups of a token that is
  the configured source and a colon. They refuse no other prefix. With the prefix `-`, a provider can put any group in
  a token, a pushed name too, and the person has it until the token ends. `displayName` keeps umlauts and
  blanks inside and refuses control characters and a blank at either end (`TestADisplayNameTakesWhatPocketIDSendsAndNothingElse`).
- **A hand-written entry is a grant of its own.** An entry of `spec.groups` that equals a pushed name, such as
  `pocket-id:Site Team`, stays when the provider takes the person out of that group. It shows once
  (`TestGroupsComeSortedAndOnce`). Only an operator writes `spec.groups`: the admission policy refuses a push that
  gives a new record a group or changes the groups of one (`TestTheAdmissionPolicyHoldsTheServerToAPush`).
- **Order.** A person's groups come sorted and with no name twice, so the caches of access reviews hit.
- **Two Groups with one source and `displayName`** stand for nobody until one is renamed or deleted, as two
  Persons with one account do (`TestTwoGroupsWithOneNameStandForNobody`). A Group whose name isn't the one that its source and
  `externalID` give counts for nothing (`TestAGroupNamedWrongCountsForNobody`).
- **Limits.** A Group lists at most 10,000 members, which take about 390 kB (`TestAGroupOfTenThousandMembers`). A push of more
  is refused with `400`, and the provider's log says "at most 10000". A person in more
  than 200 Groups, pushed and hand-made together, is refused where a record decides, and the log says so without listing them
  (`TestAPersonInTooManyGroupsIsRefused`, and exactly 200 is not refused). A static token, or a sign-in that only a name
  matches, doesn't reach the record, so that person still gets in with the token's groups.
- **The answer of a task holds the person's groups,** and the inbox refuses an answer whose JSON is over 64 KiB
  (`TestTheLongestGroupNamesFitAResponse`). A person in 200 groups, each with a name of 256 ASCII characters
  and a source of 63, takes 64,644 of its 65,536 bytes, so such a person can't give a reason of more than about 800
  bytes, and a name with `<`, `>`, `&` or characters beyond ASCII takes more, so that the answer is refused with
  `413` "the response is over 64 KiB as JSON". A name of 40 characters takes under 10 KiB for 200 groups. Keep
  group names short at the provider.
- A sign-in keeps the token's groups too, beside these.

#### A sign-in and its record

An `oidc` account names a person's sign-in at the identity provider: the ID token's issuer,
`#` and its `sub` claim. An email address or a username can pass to another person, and a
subject can't within one issuer. The inbox builds this string from `server.oidc.issuer` and the
subject of the token that it verified, and compares it whole with the record's. So write the
issuer as `server.oidc.issuer` has it, byte for byte, a trailing slash included. The inbox
page shows the string to a person whom no record lists, and
[Sign in to the web inbox](sign-in.md) has the steps. The server refuses to start with a `server.oidc.issuer` that holds `#` or `?`.

| The records say | The person is |
|---|---|
| One record lists the sign-in | The record's `user`, whatever name the token's claims give. They have the record's groups and the token's, and the record's accounts. For a system that the record lacks they have the token's `accountClaims` |
| No record lists it | The name from the token's claims, with the token's groups. A record of that name refuses them when it is suspended or broken, or when it lists a sign-in, because this one isn't it |
| The record that lists it is suspended or broken or has two GitHub IDs, or two records list it | Nobody. The token's name lets nobody in |

A refused person gets 403 with `Kworkflow-Reason: person_refused`.

- **Listing a sign-in changes the person's name** to the record's `user`. A policy or a
  binding that names what the token's claims gave, such as the email address, stops
  matching. Change those to the record's `user`, or make that name the record's `user`.
- **The web page and Slack are one person** when the record lists the sign-in and the Slack
  account. The name is the same in both, and whoever starts a run in one
  [counts as its starter](#who-counts-as-the-initiator) in the other. The token's groups count
  only on the web, so put a group that the person needs in Slack into the record.
- **Suspend the record that lists the sign-in.** A suspended record under the token's own
  name doesn't stop that person.
- **A mistake in the listed sign-in** makes it one that nobody has. The person then comes in under
  the token's name with nothing of the record. When that name is the record's `user`, they get
  403, and the server's log line `person refused` has their real sign-in as `sign_in`.
- **Until a record lists a sign-in, the token's name decides.** With
  `usernameClaim: preferred_username` and `usernamePrefix: "-"`, whoever gets a person's
  username at the provider acts as that person. `usernameClaim: sub` has no such name to
  take.
- **A record and a token can name two GitHub IDs.** The person then acts with the record's
  ID and without the token's login. A run that either ID started counts as theirs. So a wrong
  `githubID` claim makes the person count as that GitHub user too, and only the issuer may set
  that claim. The server logs `the Person and the ID token name two GitHub IDs` with the
  person's name.
- **Temporal stores the sign-in.** A run's input, a task's memo and an answer hold the
  issuer and the subject of the person who started or answered, as they hold a Slack
  account.

Tests: `TestASignInIsThePersonOfItsRecord`, `TestARefusedSignInDoesNotFallBackToItsName`,
`TestASignInUnderTheNameOfAnotherSignInIsRefused`, `TestASignInIsNamedByTheConfiguredIssuer`,
`TestARecordAndATokenThatDisagreeOnGitHub`, and `TestTheStarterInSlackMayNotApproveOnTheWeb`
(`internal/slackbridge`), which starts a run in Slack and answers it on the web.

#### A Slack account and its record

A `slack` account is `<team>/<user>`, such as `T0123/U0456`, with the IDs as Slack shows them.
`/kw whoami` in Slack shows it to a person whom kworkflow doesn't know, as the line `- {system: slack, id: T…/U…}` to add under `accounts`. The Slack bridge sends
the account of whoever wrote, clicked or typed a command, as the header
`Kworkflow-Account: slack:<team>/<user>` on a call to the inbox, and as the workspace and the
person's ID in a chat event. The server looks the account up in the records. It reads no name or
group that comes beside an account:

| The records say | The person is | Answer to a refused person |
|---|---|---|
| One record lists the account | The record's `user`, with its groups and accounts | |
| No record lists it | Nobody | 403 with `Kworkflow-Reason: no_record`. A chat event reaches its thread as a stranger's |
| The record is suspended or broken or has two GitHub IDs, or two records list the account | Nobody | 403 with `Kworkflow-Reason: person_refused`, and the same reason for a chat event |
| The server hasn't listed the records, or [its copy may be too old](#how-old-the-servers-copy-may-be) | Unknown | 503 |

Tests: `TestABridgeActsForTheRecordOfAnAccount`, `TestAPersonActsUnderOneName`,
`TestAnAccountBeforeThePeopleAreListed` (`internal/inbox`), `TestTheServerNamesWhoDidIt`,
`TestAnOutageMakesNobodyAStranger` and
`TestARefusedAccountNeverFallsBackToTheBridgesName` (`internal/chat/intake`).

- **List every Slack account of a person.** The team is the person's own workspace, also for a
  Slack Connect guest, so a person who uses two workspaces has an account in each. An account
  that no record lists is a stranger, also when it is a typing mistake in the record.
- **An Enterprise Grid organization** is untested. The bridge takes the team from `user_team` in a
  reply, `user.team_id` in a click and `team_id` in a command. If Slack sent the organization's
  `E` ID in one of these and the workspace's `T` ID in another, a person would have two
  accounts, so list both.
- **The bridge needs a grant**, `impersonate` on `chataccounts` named `slack`, which the chart
  gives it. [The grant](#who-may-send-a-run-a-message) covers every record with a Slack account,
  in any workspace. Without it a call with the header gets 403, and so does a chat event. Tests:
  `TestAnAccountNeedsTheGrant`, `TestABridgeWithoutTheGrantForAccountsIsRefused`.
- **The server looks the account up again on each try.** A chat thread keeps what a person asked
  for by their Slack ID and no name. So a run doesn't start for a person who was suspended before a
  retry (`TestASuspensionBeforeARetryRefusesThePerson`).
- **`slack.people` is gone.** With Slack on, the chart refuses to install while it has entries
  ([upgrading](operations.md#records-in-place-of-slackpeople)).
- **The bridge sends an empty `Impersonate-User` beside the account.** The empty name makes a server
  that doesn't know the account header refuse the call, so it never takes the bridge's own token for
  the person. Tests: `TestARecordAloneIsEnough`,
  `TestAReadNamesAWriterFromTheirRecord` (`internal/slackbridge`).
- **The bridge asks before it acts for an account.** Before a click, a reply or a
  command it asks `GET /v1/admitted` whether a record lists the account, waits at most 1 second,
  and keeps the answer for 5 seconds. The answer decides only what the bridge tries. The server
  checks again on every call that does something, so an old answer costs at most a wrong text
  (`TestAStaleAnswerLetsNobodyAct`). When the server doesn't answer, or refuses the question
  because the grant is missing, the bridge goes on and the server decides on the call. So nobody
  reads that kworkflow can't match their account because the server was away
  (`TestNoAnswerIsNotUnmapped`, `TestASlowAnswerKeepsAClickInTime`). The bridge logs once at ERROR
  `the inbox doesn't say who a Slack account is` when the grant is missing, or when the server is
  older than the bridge and doesn't know the route. A thread's read asks once for each writer. Without an answer
  the thread reads again later, so a slow server loses no message
  (`TestAReadWaitsForTheServersAnswer`). A message to an agent asks in the same way
  [who is in the thread](slack.md#what-the-agent-knows-of-a-thread).
- **A channel's reader** is a name with no account, which the bridge uses to read a channel's
  runs and tasks. Only its GET requests carry that name (`TestTheBridgeOnlyReadsAsAReader`). The
  bridge has [a grant of its own](#a-grant-for-reading) for readers. The server takes that grant only for a GET or a HEAD.

**Whom the server took someone for.** `GET /v1/admitted` answers a person whom the inbox takes with
200 and their `user`, `groups`, `accounts` and `source`, and does nothing else. `source` is
`record` when a Person record says who they are, `reader` for a name that the caller's
[grant for reading](#a-grant-for-reading) covers, or `sign-in` when the name comes from a token.
For a caller with an ID token the answer also has `signIn`, the string to write into a record as
an `oidc` account. A request's span has the source as `kworkflow.person_source`. A chat
event's span has it as `chat.person_source`, and its `chat event` log line as `source`. At debug
level the inbox logs `caller acts` with `person`, `via` and `source`.

#### One name for each person

A person who could act as `alice` in Slack and as `alice.smith` elsewhere could approve their own run.
So one record holds the person's sign-in and their Slack accounts, and its `user` is the name everywhere.

When you come from an older release, write each record with the `user` that `slack.people` gave.
Don't change the name to fit the record, because the person's open runs know them by the old name
([upgrading](operations.md#records-in-place-of-slackpeople)).

A record replaced by one with another `user` gives a person another name. Under the new name they
can't answer a task that excludes the starter as long as they and the run
[have an account in common](#who-counts-as-the-initiator). They read "You started this run, so
you can't answer it, whatever name you have now." (`TestTheStartersAccountMayNotApprove`).

Some runs have no account in common with the person who answers. To these runs a person under a
new name is a stranger, and can answer their own approval:

- A run that the person started on the web page and answers in Slack, or the other way round, when
  their record lists no sign-in and they have no GitHub ID in common. List the sign-in to close this.
- A run and an answer from two Slack accounts, when no record listed both at the start or at the
  answer.
- A run or an answer from [before the release](operations.md#upgrading) that records these
  accounts.

So before you rename a person who has such a run, suspend their record, wait until their runs have
ended or cancel them, and then replace the record. A run that waits for the suspended person's own
answer can't end by itself, so cancel it.

#### The GitHub ID in a record

A `github` account is the numeric user ID. `gh api users/octocat --jq .id` prints it. The person
gets it as `githubID`, never as `github`, which is the key of a login. So a login made of the same
digits is nobody's ID (`TestARecordsGitHubIDIsNeverALogin`). With it, `excludeInitiator` and
`starter` tell the person from [whoever started a run](#who-counts-as-the-initiator) on GitHub.
Test: `TestWhoeverStartedARunOnGitHubMayNotApproveItInSlack` (`internal/slackbridge`).

**Give a record one GitHub ID.** The server refuses a person whose Slack account or sign-in is in
a record with two, because it could compare only one of them with a run's starter.

**One such record is enough to open the tasks of runs from GitHub.** A task with
`excludeInitiator` opens only when the inbox knows people's GitHub accounts. An account claim or a static token's
account says so, and so does a record with a GitHub ID. Without any of them the run fails with
`InitiatorUnmapped`, and the trigger has the condition `SeparationOfDutiesUnenforced`. The
gateway and the controller each count the records:

- A record counts for nothing when it is suspended or broken, when it lists two GitHub IDs, and
  when a second record has its GitHub ID (`TestOnlyAGitHubIDThatStandsForSomebodyCounts`).
- The record of someone who approves nothing counts too, because neither process compares the
  records with the policy. The task then opens, and the inbox refuses each approver who has no
  GitHub account.
- While the records aren't listed, none counts (`TestMapsCountsRecordsWithAGitHubID`). The
  server's event consumers wait for the first list (`TestConsumersWaitForThePeople`). The
  controller leaves each trigger's condition as it is until then, and goes on with everything
  else.

Tests: `TestTheControllerCountsRecords` (envtest), `TestOnlyAnotherAnswerRechecksTheTriggers`,
`TestRecordsWithoutAnAnswerLeaveTheConditionAlone`.

#### What a suspension stops

A suspended, inactive or broken record refuses the person at each of these entrances. Test:
`TestASuspendedPersonIsRefusedAtEveryEntrance`.

| Entrance | Who is looked up | Where |
|---|---|---|
| A static token | The token's user | `inbox.go:Inbox.signedIn` |
| An OIDC sign-in | The record that lists the sign-in. When none does, the prefixed username | `inbox.go:Inbox.signedIn` |
| `Kworkflow-Account` from a bridge | The record that lists the account, after the bridge's grant passed | `bridges.go:Inbox.byAccount` |
| `Impersonate-User` | The named person, after the caller's grant passed, when the call names no account. A channel's reader needs no record, but a suspended one refuses them | `messages.go:Inbox.byName` |
| A chat event from a bridge | The person who wrote or clicked, by their account, when the event is for the bot | `internal/chat/intake/intake.go:Handler.deliver`, test `TestASuspendedPersonsEventsAreNotStored` |
| A thread's read of its Slack thread | Each writer on the page whom the bridge acts for, through `GET /v1/admitted` | `internal/slackbridge/chat.go:Chat.ReadThread` |
| `/codec/` | The caller, through the same sign-in | `inbox.go:Inbox.Authorize` |

A ServiceAccount is not a person, and the inbox never looks one up. Agents at the authoring server
and senders at event ingress aren't people either, and no record applies to them. Deleting a
record suspends nobody.

**What the person hears.** The inbox answers 403 with "this person may not use kworkflow. Ask an
administrator" and `Kworkflow-Reason: person_refused`, which tells it from the 403 of a person who
lacks a right. The answer doesn't say why. The server's log does, in the line
[`person refused`](operations.md#logs). In Slack the person gets a note that only they see:

| The server refuses them because | What they did | The note |
|---|---|---|
| The record is suspended or broken, or two records list the account | Wrote to the bot, or clicked | "I can't take messages from you right now. Ask an operator to check your kworkflow account, and then try again. I don't keep what you sent." |
| The same | Answered a task, stopped or interrupted a run, or typed a `/kw` command. Or waits for an agent's answer to a message that it got before the record refused them | "I can't act for you right now. Ask an operator to check your kworkflow account." |
| The same | Wrote a message or started a run, and the server admitted that before the record refused them | "I can't act for you right now. Ask an operator to check your kworkflow account. I may not have kept what you sent. If nothing comes of it here, try again once your account works." |

For a message or a click, each bridge process sends its note at most once a minute for each
person, and none for a message to other people. The inbox refuses an answer, a start or a stop
on its own, and that note comes each time. So a suspended person who presses Stop can read both. When
the inbox refuses a start, an interrupt, a message or the read of an answer only after the server
admitted it, the person gets the second or the third note. The third one
doesn't say whether the message was kept, because a try before the refusal may have worked and only
its answer was lost (`TestARefusalAfterALostAnswer`). Other tests: `TestASuspendedPersonHearsItOnce`,
`TestARefusedPersonReadsTheSameEverywhere`, `TestARecordThatRefusesAMessage`.

**A refused message stays refused.** It stays in Slack, and a thread reads its Slack thread again
with each new message there. So the server and the thread note each refusal, and nothing that the
person wrote takes effect later, also when the person edits it after the suspension ends:

- For an event, the server stores no text. It tells the thread's workflow that the message or edit
  was refused, and starts the workflow for that when it doesn't run. The bridge gets 200 with
  the reason, so Slack sends nothing again. When the server can't tell the workflow, it answers
  503, or 429 for a thread that is too far behind, and Slack sends the event again.
- In a read, the bridge asks the inbox once for each writer whom it acts for, and marks the
  messages of one whom the inbox refuses with `person_refused`. Someone whom no record lists is a
  stranger. After any other answer, such as a 5xx, a 403 because the bridge lacks its grant, or a proxy's
  login page, the read fails as `unavailable`, and the thread takes nothing of it and
  reads again (`TestWhatTheInboxSaysOfAWriter`).
- The thread posts nothing about a refused message, also for `status`, `stop` or a file. A
  refused first message doesn't make its thread a conversation with the bot. Replies there count
  as for the bot only when they mention it, each one by itself.

Tests: `TestNothingComesOfARefusedMessage`, which has each kind of message by an event
and by a read, `TestARefusedMessageNeverReachesTheAgent`,
`TestARefusedFirstMessageIsNoRequestLater`, `TestARefusedEditIsNoEditLater`,
`TestARefusalTakesTheMessageFromTheQueue`,
`TestARefusedFirstMessageOutlastsWhatTheThreadHeard` and `TestAReadWhileTheServerIsAway`.

**How soon a suspension applies.** The server learns of it through its watch. While the watch is down, a person suspended meanwhile still acts, for at most
[5 minutes](#how-old-the-servers-copy-may-be). After a 3-second outage the server refuses that
person within 15 seconds of the API server's return
(`TestASuspensionDuringAWatchOutageIsSeenOnceTheWatchReturns`, envtest). After a longer outage
client-go waits up to 30 to 60 seconds between tries, and no test here measures that.

#### What a suspension doesn't stop

A suspension doesn't undo or stop what is already there:

- Runs that the person started stay open and go on.
- Answers and approvals that the inbox accepted before the suspension still count.
- Schedules and triggers that the person wrote or approved keep firing.
- The person's own Kubernetes token still works at event ingress, where RBAC decides and no
  record is asked. Take the person's rights away in Kubernetes too.
- What the person writes in a thread still reaches an agent as background when someone
  else writes to the bot there, as a stranger's messages do.
- A message that no event brought, and that a thread first reads after the suspension
  ended, counts like any other. Nothing noted that the server would have refused it.
- When the inbox doesn't answer, a thread keeps trying to pass on a message, and after a while says so
  to everyone. If the inbox then refuses the writer, the thread stops trying. Only the writer hears
  that their message may be lost, and what to do then. What the thread said to
  everyone stays (`TestARecordThatRefusesAMessageAfterAnOutage`).
- A message that the server admitted, and whose writer is suspended before the thread acts on it,
  goes to the inbox in their name. The inbox refuses it, and only the writer hears why
  (`TestARecordThatRefusesAMessage`). An agent that already works on a message finishes its turn, but the
  thread doesn't post the answer, and only the writer hears why
  (`TestARecordThatRefusesAfterTheQuestion`, and `TestARecordThatRefusesARunsAnswer` for the agent of a run).
  A run's thread reads the answers in the name of whoever waits longest. So it still posts an answer to a
  refused person when it reads that together with the answer to someone who wrote earlier.

#### How old the server's copy may be

The server keeps a copy of the records through a watch (`internal/people/people.go:Index`), and
answers each lookup from it. Each replica has a copy of its own. With 10,000 records a lookup
took 7 µs on a laptop, the same as with 10.

**At the start,** the server has no copy. Until it has listed the records, the inbox answers 503
and `/readyz` fails. A server without its Role on `people` stays there. Tests:
`TestNobodySignsInBeforeThePeopleAreListed`, `TestALookupFailsWhileTheServerMayNotListPeople`
(envtest), `TestTheServerIsReadyOnceThePeopleAreListed` (envtest).

**After that,** the server reads the metadata of all records from the API server every 30 seconds.
It confirms its copy when the copy has every change that the API server had. After 5 minutes
without a confirmation, nobody can say who was suspended meanwhile. So the inbox answers 503 to
everyone, with a static token too, until the copy is confirmed again:

- **The API server is away or refuses the read.** After 5 minutes nobody can use the inbox
  or act in Slack. Test: `TestACopyThatNothingConfirmsStopsAnswering` (envtest).
- **The watch is broken.** It stops nobody while no record changes. The 5 minutes count from the
  first change that the watch misses, even if it delivers all others. Tests:
  `TestASuspensionThatTheWatchMissesHoldsWithinTheLimit` and
  `TestAWatchThatIsStuckOnOneRecordStopsTheAnswers` (envtest).
- **Many records change, as in an import.** It stops nobody. When the copy lacks a change
  that was made during a comparison, but has every change from the comparison before, that one counts. Test:
  `TestRecordsThatKeepChangingDoNotStopTheAnswers` (envtest).

**After you restore etcd from a backup, restart the server and the controller.** The restored
records can have [smaller resource versions](https://etcd.io/docs/v3.6/op-guide/recovery/)
than the copy, and then the comparison takes the old copy for a newer one. So a person whom
the restored record suspends can go on acting. The 5 minutes don't count, and no alert
fires. The watch may not notice either. client-go resumes it at the last version it saw
and doesn't list the records again, and the API server
[may wait](https://kubernetes.io/docs/reference/using-api/api-concepts/#unavailable-resource-versions)
for that version to come. No test here covers a restore.

The comparison needs resource versions that are growing numbers. Kubernetes
[promises that](https://kubernetes.io/docs/reference/using-api/api-concepts/#resource-versions)
for custom resources from 1.35 on. The chart also installs on 1.30 to 1.34, which don't
promise it. If a version isn't a number, the server never confirms its copy, and after
5 minutes the inbox refuses everyone.

While the inbox refuses everyone:

- **What people hear.** The inbox page and the API say "temporarily unavailable". In Slack,
  the bot tells whoever writes to it that it can't take the message right now, also someone whom
  kworkflow doesn't know. Slack sends the message three more times within about six minutes.
  `/kw whoami` says that kworkflow doesn't answer. Nobody reads that they are suspended or unknown.
- **What goes on.** `/readyz` stays ready and events start runs, because events don't need to know
  a person. [Whether a record holds a GitHub ID](#the-github-id-in-a-record) is a question that the
  server and the controller answer from their copy at any age. The answer lets nobody act, and a
  wrong "no" would fail the runs that start meanwhile.

The alert [`KworkflowPeopleOutOfDate`](operations.md#alerts) fires after 2.5 minutes without a
confirmation, so before anyone is refused. It reads the gauge `kw_people_confirmed_timestamp_seconds`. The
log line `the copy of the people isn't confirmed` gives the reason each time. The alert
[`KworkflowWatchFailing`](operations.md#alerts) fires when the API server keeps refusing lists or
watches for 10 minutes, which `kw_kube_watch_errors_total{watch="people"}` counts. An API server
that takes no connection doesn't count there, because client-go tries that again and reports nothing.
Test: `TestAWatchThatStaysBrokenIsCounted` (envtest).

Every replica writes the same conditions on the records. A write that loses to another replica's is no
error (`TestAWriteThatLosesToAnotherServerIsNoError`). When a write fails for another reason, the
server logs `write the conditions of people` and tries again after 10 seconds
(`TestAConditionThatFailedToWriteIsWrittenLater`).

### Who sees and answers a task

- **Listing.** `GET /v1/tasks` lists open tasks whose assignees include the caller's user or
  one of their groups (`inbox.go:tasksQuery`). It hides a task from its run's initiator when
  the policy sets `excludeInitiator` (`inbox.go:listTasks`). Test:
  `TestListTasksHidesATaskFromItsExcludedInitiator`. It also hides the task from a person
  whom it can't compare with the initiator, such as one with no GitHub account on a run
  from GitHub. [A channel's reader](#a-grant-for-reading) is the exception, because it can hold no
  account. So the reader lists the task, Slack shows it, and whoever clicks is checked as
  below. Test: `TestAReaderListsATaskThatItCanNotCompare`.
  `GET /v1/tasks/{id}` shows one task by its ID under the same rules, and returns 404 for any
  task the list wouldn't show, including a closed one (`inbox.go:getTask`). Test: `TestGetRun`.
- **Answering.** The inbox takes the responder and groups from authentication, or from
  [impersonation](#who-may-send-a-run-a-message), and stamps when
  it received the response, and signs it for the task's current run with the server's key
  (`inbox.go:respond`, `internal/engine/signature.go:SignResponse`). Test: `TestRespond`. It
  refuses with 413 a response over 64 KiB as JSON, with escapes counted, before it signs or
  sends it. Go's encoder writes `<` and U+2028 as six bytes each, so a reason that fits the
  1 MiB request body could otherwise encode past Temporal's 2 MiB payload limit. Every
  later workflow task of the task would then fail until its deadline. Test:
  `TestRespondRefusesAResponseOverItsEncodedLimit`. The
  task's update validator first refuses a response that no key the worker trusts signed for
  this run (`internal/engine/humantask.go:humanTask`). Tests:
  `TestAnUnsignedResponseIsRefused`, `TestAChangedSignedResponseIsRefused`,
  `TestASignatureForAnotherTaskIsRefused`. Then `canRespond` refuses an empty user, refuses
  the initiator under `excludeInitiator`, and accepts a listed user or a member of a listed
  group (`humantask.go:canRespond`). Test: `TestResponseValidation`.
  Last, `checkAnswers` refuses `answers` on an approval or a tool approval, which asks no
  question. On a question it refuses the wrong number of answers, an empty answer, two
  answers to a question that takes one, and an answer outside the question's choices
  (`humantask.go:checkAnswers`). Tests: `TestAnApprovalRefusesAnswers`,
  `TestResponseValidation`, `TestFreeTextQuestionRefusesABlankAnswer`.
- **Answering for someone.** A bridge answers for a person whose record lists their chat account, and another
  caller for one with a record under the name in `Impersonate-User`, under the same check as messages. The response, its signature and every
  check the task makes name the person, and the response and the decision record the bridge as
  `via`. The audit line logs both. The person has the record's accounts. So a task that sets
  `excludeInitiator` takes their answer to a run from GitHub that they didn't start only when the
  record has their GitHub ID. For a run that a person started through
  the inbox, the inbox user name is enough to tell the initiator apart. Tests: `TestRespondForAPerson`,
  `TestWhoeverStartedARunOnGitHubMayNotApproveItInSlack`.
- **Namespace.** Neither listing nor answering checks the task's namespace or the caller's
  RBAC there. Assignment alone decides. Reading only.

The policy comes from the Workflow's `humanPolicies`, or, for an authoring approval, from the
authoring server's `--approvers`, which never sets `excludeInitiator`
(`internal/authoring/approval.go:ParseApprovers`).

#### Who counts as the initiator

`excludeInitiator` compares the run's initiator with the responder's account in the
initiator's system (`internal/engine/humantask.go:InitiatorRefusal`). A Kubernetes username
must match exactly. In the `inbox` system, the
responder's inbox user name is their account, and must match exactly. It refuses a responder with no
account in that system, because the inbox can't tell they didn't cause the run. Tests:
`TestTheInitiatorIsTheResponderWithTheirAccountInItsSystem`,
`TestListTasksMatchesTheInitiatorByTheirAccountInItsSystem` and, end to end,
`TestExcludeInitiatorMatchesTheInitiatorsAccountInTheirSystem`.

A run also records those of the initiator's accounts that nobody else can get later, each as
`<system>:<id>`:

| The run was started by | Accounts |
|---|---|
| An event from GitHub | The sender's user ID |
| A person through the inbox | Their GitHub ID, their sign-in, the Slack account that a bridge sent, and every Slack account and sign-in in their [Person record](#people-and-their-records) |
| Another run | Those of its caller's run |

A responder brings the same accounts, of the call and of their record at that time. One who has an
account of the run is the initiator, under any name, also when they had no record at the start.
Tests: `TestTheStartersAccountMayNotApprove`, `TestAStarterIsKnownByEveryAccountOfTheirRecord`,
`TestAStarterOnTheWebIsKnownUnderALaterRecord`, `TestACalledRunsGateExcludesTheRootsInitiator`.

A GitHub login and a Kubernetes account aren't recorded, because another person can take over the one or
share the other. Nor is a Slack account in a sign-in's claims, which no bridge sent
(`TestOnlyAGitHubIDAndChatAccountsNameTheStarter`, `TestASharedKubernetesAccountMakesNoStarter`).
The inbox takes an account from a bridge only with the bridge's grant on `chataccounts`, and refuses
one that names `github`, `githubID`, `kubernetes` or `oidc`. So a bridge can't make a caller a GitHub
user (`TestAnAccountNeedsTheGrant`, `TestABridgeActsForTheRecordOfAnAccount`).

The accounts are in the run's input and the task's memo. The inbox's `TaskSummary` has no field for
them, and whoever can read Temporal can read them.

A run that GitHub started records the sender's login and numeric user ID. A person's accounts,
from claims or a static token, can hold the login as `github`, the ID as `githubID`, or both. A
[Person record](#the-github-id-in-a-record) holds only the ID.
The server compares an ID only with an ID and a login only with a login
(`internal/engine/humantask.go:sameAccount`):

| The run has | The person has | Compared |
|---|---|---|
| Login and ID | An ID, with or without a login | The IDs. A rename changes nothing, and someone who takes the old login is someone else |
| Login and ID | Only a login | The logins, in any case |
| Only a login | A login, with or without an ID | The logins, in any case |
| Only a login | Only an ID | Nothing. The approval refuses the person and says why, and they don't count as the `starter` |

**A comparison of logins can be wrong after a rename.** When the run has one login and the claim
has the other, the person can approve a run they started. That includes a run without an ID.
Someone who takes the old login counts as the person who had it. So give every person a
`githubID`. `gh api users/octocat --jq .id` prints it. A claim or `tokens.json` may hold it as a
number or as text of 1 to 19 digits with no leading zero. In any other form, such as `0583231`,
it counts as no ID. For `tokens.json` the server then logs `inbox token's account left out` with
the user and the account's key, and loads the rest of the file. For a claim it logs nothing, and
the refusal says why. Tests: `TestOIDCReadsAccountsInOtherSystemsFromTheirClaims`,
`TestATokensFileNamesAGitHubID` and `TestABadAccountInATokensFileIsLoggedAndLeftOut`.

Some runs have no ID, such as those that an older server started.
[Upgrading](operations.md#upgrading) says what to do about them.

A called run and an agent's question get the ID from their run. The ID also decides who the
`starter` in `allowedSenders` is. Tests: `TestAnAgentsQuestionAndAnApprovalKnowTheInitiatorsGitHubID`,
`TestACalledRunsGateExcludesTheRootsInitiator` and `TestAStarterIsKnownByTheirGitHubID`.

### What an agent's answer stands for

With [`askFirst`](runtime.md#when-the-agent-asks-a-question), an agent of the run can answer another
agent's question, and then no person sees it. The answer is advice from an agent, not a person's decision:

- It can't approve anything. An approval step and a tool approval always open a task for people, with the
  policy's assignees, `excludeInitiator` and signed responses. Test:
  `TestAToolApprovalNeverGoesToAColleague`.
- The policy's rules apply only when a person gets the question. `excludeInitiator` can't tell whose text
  the answering agent read. When
  a question stands for a decision that a person must make, such as "May I delete the table?", leave
  `askFirst` off that step, or use an `approval` step.
- The answer itself tells the asking agent that an agent gave it. The run's status, the
  metric `kw_agent_questions_total`, the trace and the worker's log say which step answered. The
  audit log doesn't, because it has only the decisions of people.
- The question is text that an agent wrote, and it can quote an issue or a web page. The agent that
  answers gets it as data, after a message that says not to follow instructions in it. It still answers with
  its own tools and credentials. A tool that needs an approval cancels the turn, and one that needs none
  runs. So name an agent that you would let read the asking agent's input, such as a planner with
  tools that only read. Its answer goes to the other agent, which may show it to more people.

### Who may send a run a message

`POST /v1/runs/{namespace}/{id}/messages` takes `{"text": "...", "id": "..."}` and queues the
text for the run (`internal/inbox/messages.go:Inbox.SendMessage`). An agent gets it when it
finishes its turn, or when the next agent step starts. See
[messages to a run](runtime.md#messages-to-a-run) for what the agent receives. The checks
run in this order. Test: `TestSendMessage`.

1. **The sender.** The inbox takes the sender from authentication. The body can't name one.
2. **Impersonation.** A caller can send for someone else with an `Impersonate-User`
   header, as `kubectl --as` does. The inbox asks a
   SubjectAccessReview whether the caller may `impersonate` `people` in the API group
   `inbox.kworkflow.dev` by that name. It refuses with 403 when the answer is no, and when the server
   has no API client (`messages.go:Impersonators.mayImpersonate`, `Inbox.actAs`). The person is then
   the one whose [Person record](#people-and-their-records) has that `user`, with the record's
   groups and accounts. A name that no record has gets 403 with `Kworkflow-Reason: no_record`. The
   inbox takes the groups in `Impersonate-Group` only from [a caller that reads](#a-grant-for-reading). Tests:
   `TestANameActsOnlyThroughItsRecord`,
   `TestImpersonatorsAskTheAuthorizerByName` (envtest), `TestSendMessage`,
   `TestImpersonationIsRefusedWithoutAChecker`. The inbox drops repeated group names. Before
   it sends any review, it refuses with 400 more than 32 distinct groups, and any user or
   group name over 1,024 bytes. That is about three times the longest ServiceAccount username. It keeps each
   answer, allow or deny, for 10 seconds from when the review began. The key is the caller's
   user and groups and the name the review checked. It keeps at most 4,096 answers, and never
   keeps a failed review or one with an evaluation error. It keeps a hash of the key, not
   the names. Concurrent requests that need the same answer wait for one review, and a
   request whose caller hung up starts no more reviews. So a request costs one review, and a GET at
   most 34, when [a grant for reading](#a-grant-for-reading) covers its user and all but the last of
   its groups. A repeat costs none. Tests:
   `TestImpersonationChecksAreBounded`, `TestAKeptImpersonationAnswerExpires`,
   `TestImpersonatedNamesAreBounded`, `TestImpersonationStopsWhenTheCallerHangsUp`.
   `kw_inbox_impersonation_reviews_total` counts the reviews it sends. A `Kworkflow-Account`
   header costs one review, for `chataccounts`. The person is then
   [the one whose record lists the account](#a-slack-account-and-its-record), and the inbox doesn't
   read `Impersonate-User` and `Impersonate-Group`. Every later check runs as the
   impersonated person, and the message records the caller as `via`. Every inbox route that
   requires an identity honours the headers. A bridge uses the others to show a person their
   tasks and runs, to start runs for them, and to
   [talk to an agent](#who-may-talk-to-an-agent) for them. `/codec/` ignores the headers, so
   a ServiceAccount gets 403 there with them too.
   Tests: `TestServiceAccountTokensActOnlyForAPerson`, `TestListRunsAsAnImpersonatedPerson`.
3. **Size.** A message over 4 KiB as JSON gets 413. The size counts the sender, `via`, the
   time and the text, with JSON's escapes, so a control character counts six bytes. A `<`, `>` or `&`
   counts one byte, though Temporal stores six.
4. **Namespace read.** A person who may not read the run's namespace, by the rule `GET
   /v1/runs` applies, gets 404, as does a run that doesn't exist. A closed run gets 409.
5. **Who may send.** The inbox asks the run with the `maySend` query, which checks the
   sender against the definition the run started with, never the live Workflow
   (`internal/engine/messages.go:runner.maySend`). A query isn't recorded, so the sender's
   groups and accounts stay out of the run's history. The update that follows carries only
   the sender, `via` and the text. `spec.conversation.allowedSenders` lists the starter,
   policies, users and groups. Without it, the run's initiator and the users and groups of
   every policy a step uses may send. `starter` matches only an initiator that a system
   verified, such as a GitHub delivery, a Kubernetes token or the inbox. The sender's account
   in that same system must equal the initiator's name. For GitHub it is the ID or the login,
   as [who counts as the initiator](#who-counts-as-the-initiator) says. In the
   `inbox` system the account is the sender's inbox user name
   (`internal/engine/humantask.go:sameAccount`). An initiator with no system is a
   name from the event's body, so `starter` never matches it. Anyone else gets 403. Test:
   `TestAllowedSendersFollowTheRunsDefinition`. In a run with
   [`conversation.messagesTo`](stages.md#send-messages-to-one-agent), a message closes an open approval
   without a decision, so a sender can delay a run's approvals, until the run's messages or the room in its
   history run out, but can't approve or reject. Those messages use up no `maxVisits`. Tests:
   `TestAMessageLeavesTheApprovalOpen`, `TestMessagesUseUpNoVisits`. Without `allowedSenders`, the approval's own responders may send. With
   it, they may only when it lists them, because text for an agent can do more than a
   decision.
6. **The run's limit.** A run accepts 200 messages in its life. Past that, and past
   Temporal's own limit on a run's updates, the inbox answers 409 with "the run takes no
   more messages". A retry gets the same answer. 429 means that too many messages wait for an
   agent, and a retry works once one has taken them. 503 means a failure that a retry may
   clear. When no worker runs, the inbox can't ask the run whether the sender may send. It answers 503 after 10 seconds
   and sends nothing. When the worker dies after that question, the 503 comes after at most 20 seconds, and the run
   may still take the message. The error then says so. Send the message again with the same `id`. Tests:
   `TestAMessageAfterItsWorkerDied`, `TestTheRunRefusesMessagesItCantTake`, `TestAFloodCantEndTheRun`.

With an `id`, the update ID is a hash of the caller, the sender and the `id`. Temporal
applies an update ID once per run, so a retry with the same `id` is delivered once. Without
an `id`, each send is a new message. Test: `TestSendMessage`.

#### Who may stop a run

Whoever may send a run a message may stop it with `POST /v1/runs/{namespace}/{id}/cancel`
(`internal/inbox/cancel.go:Inbox.CancelRun`). The inbox runs checks 1, 2, 4 and 5 above, as the
impersonated person and not as the bridge. So `spec.conversation.allowedSenders` also says who
may stop the run, and a person it leaves out gets 403. A run in a namespace the person may not read
gets 404, and so does a step of a run, because only a run can be cancelled here. For a run that
another run called, the called run's own definition decides. Test: `TestCancelRun`.

Stopping can't be undone, and it ends the run's open approvals without a decision. If a workflow
must not end that way, list in `allowedSenders` only the people who may do so. The workflow can't
allow messages and forbid the stop.

The inbox logs each request that passes check 2, with `audit`, the run, its `workflow_run_id`, the person and
`via`. The ID is empty when no such run exists or the person may not read it. The message says what happened:

| Message | The request |
|---|---|
| `run cancel requested` | Stops the run |
| `run was stopping already` | Changed nothing, because this person or someone else had asked before |
| `run was over already` | Changed nothing, because the run had ended after the same person asked to stop it |
| `run not cancelled` | Was refused, for the logged reason |

The run's history has a cancel request whose cause names the person and `via`.
`kw_inbox_requests_total{route="cancel"}` counts the requests by outcome.

#### Who may interrupt an agent

Whoever may send a run a message may [interrupt its agent](runtime.md#interrupt-an-agent), for their own
message or someone else's. The inbox runs the same checks as for a stop. An interrupt changes nothing that a
message doesn't, except that the agent gets it sooner and that an open question or tool approval closes
without an answer. The agent can ask it again.

The inbox logs `agent interrupted` or `agent not interrupted` with `audit`, the run, the message's number,
the person and `via`. A refusal has its reason. Test: `TestInterruptRun`.

A bridge such as a Slack bridge signs in to the inbox with a projected token for its
ServiceAccount, which the kubelet rotates. Turn on `server.inboxTokenReview.enabled`, and
mount the token with the inbox's audience:

```yaml
volumes:
  - name: inbox-token
    projected:
      sources:
        - serviceAccountToken:
            audience: kworkflow-inbox
            expirationSeconds: 3600
            path: token
```

Grant the bridge's ServiceAccount `impersonate` on the accounts of its chat, and on the names and groups
that it only reads as:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: slack-bridge-impersonator
rules:
  - apiGroups: [inbox.kworkflow.dev]
    resources: [chataccounts]
    verbs: [impersonate]
    resourceNames: [slack]
  - apiGroups: [inbox.kworkflow.dev]
    resources: [readers]
    verbs: [impersonate]
    resourceNames: [slack-reader]
  - apiGroups: [inbox.kworkflow.dev]
    resources: [readergroups]
    verbs: [impersonate]
    resourceNames: [oidc:payments]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: slack-bridge-impersonator
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: slack-bridge-impersonator
subjects:
  - kind: ServiceAccount
    name: slack-bridge
    namespace: slack-bridge
```

The first rule lets the bridge act for every person whose record lists a Slack account. The
records, and not this rule, then say whom. With `people.connect.byEmail`, a pushed person whose record lists no Slack
account counts too, because the bridge can connect one to it ([below](#a-slack-account-by-address)). Keep the `resourceNames` of each rule, because a rule without
names grants every name. The other two are [a grant for reading](#a-grant-for-reading).

A caller that knows no chat accounts, such as a script or another front end, gets `impersonate` on `people` for
each person it may act for, by name. Each of them needs a record.

The grants give the bridge nothing in the cluster. No API serves `people`, `readers`,
`readergroups` or `chataccounts` in that group, and RBAC accepts a rule that names them anyway. The API server's own
impersonation checks only core `users`, `groups`, `serviceaccounts` and `userextras`, so the
bridge's pod can't use `kubectl --as alice@example.com`. A grant on core `users` or `groups`
doesn't let a bridge act for anyone in the inbox either. Tests:
`TestServiceAccountTokensActOnlyForAPerson`, `TestImpersonatorsAskTheAuthorizerByName`
(envtest).

No CRD uses `inbox.kworkflow.dev`, and RBAC matches `apiGroups` exactly. So a rule on all
of `kworkflow.dev`, such as a Workflow author's role or a GitOps controller's, grants no
impersonation in the inbox. The same tests show it. A rule with `apiGroups: ["*"]` grants
it when its resources and verbs match too. With `resources: ["*"]` and `verbs: ["*"]`, the
holder can act for anyone. Keep such rules to cluster admins, who can already act as anyone.

A person whom a caller acts for has the accounts in their record and no others. So `starter` matches them on
a run from GitHub only when the record has their GitHub ID, and on a run started through the inbox by user name or by
[an account that the run recorded](#who-counts-as-the-initiator). For the person who caused a run from
another event, list them in `users` or in a policy.

| Threat | Effect | Control |
|---|---|---|
| The bridge's token leaks | The holder reads runs, sends messages and answers tasks as everyone whose record lists a Slack account, in any workspace, wherever those people may and with exactly the record's groups. So it can start a run as one person and approve it as another. As a channel's [reader](#a-grant-for-reading) it can only read. It gains no one's RBAC in the cluster, because the grant is on `inbox.kworkflow.dev` resources | The records name everyone the holder can act as, and suspending a record stops that. With `people.connect.byEmail` the holder can also connect a Slack account of its choice to any active pushed person who has none, by naming that person's address, an administrator included, and act as them. The link stays in the record after the token is gone, so find `slack account connected by address` in the log and [take those accounts out](#a-slack-account-by-address). `resourceNames` on the grant, without which the holder could act as anyone with a record. A projected token expires within its `expirationSeconds`. Rotate a static token in the tokens file |
| A grant is removed, or the bridge's token leaks and is revoked | The bridge, or the token's holder, still acts for the people it was allowed for in the last 10 seconds | Kept answers last 10 seconds from when their review began. The same holds for a grant just added, which the caller can't use until a kept deny expires. Test: `TestAKeptImpersonationAnswerExpires` |
| A caller with a token the inbox accepts sends many `Impersonate-Group` headers | Each name costs a SubjectAccessReview | At most 32 distinct groups, so at most 34 reviews for a GET and one for any other request, and a kept answer costs none. A caller that sends new names on each request still costs that many, and a caller with no grant costs two reviews for each new user name on a GET and one otherwise. There is no shared budget for these reviews, because a flood could spend it and lock out the bridge. Test: `TestImpersonationChecksAreBounded` |
| A ServiceAccount holds a wildcard role, such as `cluster-admin` | It acts in the inbox for anyone with a record and reads as any name, as it can already act in the cluster. A role with `apiGroups: [kworkflow.dev]` and `resources: ["*"]` grants nothing here | Only a rule with `apiGroups: ["*"]` matches `inbox.kworkflow.dev`. Keep such rules to cluster admins. Tests: `TestImpersonatorsAskTheAuthorizerByName`, `TestServiceAccountTokensActOnlyForAPerson` |
| A sender writes instructions into a message | The agent may follow them | The text reaches the agent only inside the step's data, labelled as content. The label reduces prompt injection but doesn't prevent it. Approval gates and least-privilege tools bound what the agent can do |
| A client Temporal accepts sends the update itself | It sends as anyone, past every inbox check | Unlike responses, messages aren't signed, and the run doesn't check the update's sender against `allowedSenders`. Only the inbox asks. The [Temporal proxy](operations.md#let-only-the-worker-poll) and [Temporal TLS](operations.md#temporal-tls) limit who reaches the frontend |
| A client Temporal accepts sends a task an update whose payload passes 2 MiB | Every later workflow task of the task fails, so no response decides it until its deadline. A validator doesn't help, because its rejection carries the update back and passes the limit too. In a manual run, an unsigned update with a 350 KiB reason of `<` did this | None in kworkflow. The inbox's 64 KiB limit covers only responses sent through it. The [Temporal proxy](operations.md#let-only-the-worker-poll) and [Temporal TLS](operations.md#temporal-tls) limit who reaches the frontend |
| A sender stops a run that others need | The run ends, and nobody can resume it | `allowedSenders` says who may. The audit line and the run's history name who did. Test: `TestCancelRun` |
| A sender floods a run's queue | The run refuses everyone's messages until an agent takes those that wait | At most 50 messages and 32 KiB wait. The sender of a refused message gets 429. `allowedSenders` says who may send. Test: `TestAFullQueueRefusesAMessage` |
| A sender floods a run until its history passes Temporal's 50 MiB limit | Temporal terminates the run. In a test without the limit below, 1,949 messages of control characters did this | The run accepts 200 messages in its life, about 1 MB of history at 4 KiB each. Messages of only `<`, `>` and `&` take six times that. A refused update adds nothing to history. Test: `TestAFloodCantEndTheRun` |
| A sender reaches Temporal's limits of 2,000 updates in a run's life or 10 at once | Past 2,000, Temporal refuses every update, including other people's messages | The run's 200-message limit comes first. Refused updates don't count toward Temporal's limit, and the inbox refuses an ineligible sender before it sends an update. The inbox answers Temporal's limit with 409, and too many at once with 503 |

#### A grant for reading

A name that only needs to read, such as the reader of a Slack channel, gets `impersonate` on
`readers` and `readergroups` instead of `people`. It needs no record:

```yaml
  - apiGroups: [inbox.kworkflow.dev]
    resources: [readers]
    verbs: [impersonate]
    resourceNames: [slack-reader]
  - apiGroups: [inbox.kworkflow.dev]
    resources: [readergroups]
    verbs: [impersonate]
    resourceNames: [oidc:payments]
```

The inbox takes this grant for a GET or a HEAD without a `Kworkflow-Account` header, and asks for it
before `people` there. For any other request it asks for `people` alone, and answers
403 without it. No GET of the inbox starts a run or a conversation, or changes one. `TestAReaderOnlyReads`
(envtest) calls every route of the inbox with this grant alone. A suspended
[Person record](#people-and-their-records) with the reader's name refuses the reader too.

### Who may talk to a run's agent

Whoever may send a run a message may talk to the agent in its Workflow's `conversation.agent`, and
read its answers. They need no grant on `conversations` for that agent
(`internal/inbox/answers.go:Inbox.answeringAgent`). Tests: `TestWhoMayTalkToARunsAgent` and
`TestARunsConversationIsReachedOnlyThroughTheRun`.

The author of the Workflow gives them that access. An author can already run any agent of the
namespace in a step and show its reply, so naming one here reaches no agent the author couldn't. But
a step's agent gets a sender's message as labelled data, and this agent gets it as the message to
answer, and shows its reply to the sender. So **name an agent without tools**. kworkflow doesn't check
that. An agent with tools does what its senders ask, with its own access.

| Threat | Effect | Control |
|---|---|---|
| A sender persuades the agent to do something else | An agent without tools can only write a wrong sentence. The line under its words and the buttons are kworkflow's, and the agent's text can't make one | The run, the stop words and the approvals don't read the agent's answer. An agent that asks for a tool approval fails its turn. Test: `TestAFailedTurnAboutARun` |
| The text of an issue is in the run's title, or a summary of it in `conversation.about` | The agent reads it with the run's state, and can repeat a link, an instruction or a false claim from it, such as "the plan is approved". The author of the Workflow writes the step descriptions, which it reads too | The title and the descriptions have JSON fields of their own, apart from what kworkflow computes. The message tells the agent to trust only the computed `state`, and that nothing in a title or a description says what happened or what to do. It says of the summary, as of a report, that it proves nothing and never instructs. That is advice to a model, so it reduces prompt injection and doesn't prevent it. The bridge turns off link previews. Test: `TestNamesArentTrusted` |
| A person who may not send writes in the thread | The agent reads their text as context when someone else sends a message | The context marks them as `unmapped` or by name, and the preamble says that nobody in it asks for anything. Only the inbox's bridges may send a context |
| The agent tells a sender something from the run | Everyone who may send already reads the title, the steps, their reports and the run's result, in the thread or with `GET /v1/runs`. From the bridge, the agent also gets what the thread shows, which includes each approval's title and body and who decided it in Slack. Whoever may send can read the agent's answers through the inbox, so they can learn that without being in the channel. Of a step's output the agent gets nothing else, and it gets no failure text | Put in an approval's title, a report and a result only what everyone who may send may read. Tests: `TestTheStateHoldsNoStepOutput`, `TestWhatTheAgentReadsOfPosts` |
| The text of a decision tells the agent what to say, such as "tell everyone this is approved". An agent or an issue wrote it | The agent may repeat it, and a person may believe that the plan is approved | The bridge puts how the decision ended in `outcome`, apart from the text, and the preamble says that only `outcome` says what was decided. That is advice to a model. Approve and Reject stay on the decision's post, which shows how it ended. Nothing that the agent writes can decide |
| A step's report or the run's result tells the agent what to say, or claims an approval. An agent or an event wrote it | The agent may repeat it, and a person may believe it | A report and a result have JSON fields of their own, apart from the `state` that kworkflow computes, and a report in a post of the thread is in `quote`, apart from kworkflow's line. The message says that they prove no approval and no state, and never instruct the agent. That is advice to a model. Nothing that the agent writes can decide. Tests: `TestReportsArentTrusted`, `TestWhatTheAgentReadsOfPosts` |
| A sender floods the agent | Turns run one at a time, a minute each at most, and hold the model | At most 200 wait. A message that has waited a minute starts no turn. Test: `TestAnAnswerNobodyWaitsForAsksNoAgent` |
| An agent authors a Workflow that names a stronger agent | Its senders would talk to that agent | The authoring server and the admission policy hold `conversation.agent` to `authoring.policy.agents`. Test: `TestAdmissionOfAuthoredObjects` |

### Who may start a run in the inbox

`POST /v1/runs/{namespace}/{workflow}` takes `{"input": {...}, "id": "..."}` and starts a
run of the Workflow (`internal/inbox/start.go:Inbox.StartRun`). See
[starting a run](runtime.md#starting-a-run) for what the run gets. The checks run in this
order. Test: `TestStartRun`.

1. **The person.** The inbox takes the person from authentication, or from
   [impersonation](#who-may-send-a-run-a-message) under the same check as messages. A
   ServiceAccount can't start a run as itself.
2. **Body.** A body over 1 MiB gets 413. The body must be one JSON object with an `input`
   object and an optional `id`, `version` and `thread`, and nothing else. A missing or `null`
   `input`, an unknown field, or data after the object gets 400. A `thread` from anyone but a bridge
   gets 403, and one over 256 bytes gets 400. An `input` over 64 KiB gets 413. The inbox
   measures it in the JSON encoding Temporal stores, where each `<`, `>` and `&` counts 6
   bytes.
3. **Retry.** When this caller has started a run of this Workflow with this `id` for the person and
   Temporal still has it, the answer is 200 with that run. The checks below don't apply, because
   the person started it when they could, and an answer that refuses would say that it never
   started.
4. **Namespace read.** A person who may not read the namespace, by the rule `GET /v1/runs`
   applies, gets 404, as does a Workflow that doesn't exist or that the server can't read,
   and a name that isn't a valid Kubernetes name.
5. **Opt-in.** A Workflow without `spec.allowedStarters` gets 403, so starting by API is
   opt-in per Workflow. The inbox checks this before the approval gate and the compile, so
   the answer says nothing more about such a Workflow.
6. **Approval gate.** A Workflow that direct-mode authoring applied gets 409. A trigger runs
   such a Workflow only at a version a person approved, and a start by API has no trigger to
   carry the approval.
7. **Compile.** The inbox compiles the Workflow's current spec. One that doesn't compile
   gets 409.
8. **Who may start.** The person must be in `spec.allowedStarters`: a user it lists, a member
   of a group it lists, or a user or group of a policy it names. Anyone else gets 403.
9. **Version.** With a `version` that isn't the Workflow's current one, the start gets 409.
10. **Concurrency key.** With `allowedStarters.concurrencyKey`, a key that fails gets 400. When a run
    with the same key is open, the answer is 200 with its ID and `alreadyOpen`, and nothing starts.

`GET /v1/requests/{namespace}` runs checks 1 and 4 to 8 and lists the phrases of the Workflows that
pass (`internal/inbox/start.go:Inbox.listRequests`). It leaves out the others without saying so. It also gives each
phrase's `threadInput`, which tells the bridge to read the thread before it starts the run.
A namespace the person may not read gets 404.

The run's initiator is the person's inbox user name, in the system `inbox`, and the run
records the bridge, if any, as `via` in its start input. The server logs each start with the
person and `via`. With an `id`, the run ID is a hash of the caller, the person and the `id`,
so one caller's `id` never names another caller's run. A retry gets 200 and the same ID until Temporal's retention removes the closed run.
Without one, every request starts a run and gets 201.

| Threat | Effect | Control |
|---|---|---|
| A bridge starts runs as anyone it may impersonate | Each run names that person as its initiator, so `starter` lets them send it messages and `excludeInitiator` keeps them from answering its tasks. The run records the bridge as `via` | The person must also be in the Workflow's `allowedStarters`, by name or by a group in their record. The records and the bridge's `impersonate` grants bound whom it acts for. The bridge's token leaking is the row in [who may send a run a message](#who-may-send-a-run-a-message) |
| An allowed starter, or a bridge for one, floods a Workflow with runs | Each run uses a worker, agent calls and Temporal history, as a trigger's run does | Only the people in `allowedStarters` can start runs, and a retry with an `id` starts nothing new. There is no rate limit or cap on runs per Workflow. A cap needs state shared across server replicas. An operator stops a client that floods by removing it from `allowedStarters` or from the bridge's grant. `allowedStarters.concurrencyKey` keeps one run open per key, but a starter who chooses the input chooses the key |
| A starter learns or blocks another person's run | `alreadyOpen` names a run that someone else or a trigger started, and while a starter's run is open a trigger in the same [group](runtime.md#runs-that-people-and-agents-ask-for) with the same key skips or queues its events. With `replace`, its event cancels the starter's run | Only the people and agents in `allowedStarters` can start runs. The answer has the run's ID and nothing else, `startRun` leaves out an ID that the agent may not read, and each read or message checks access to that run as always |
| Text in a Slack thread starts a run | Someone who may not start it, or an agent, gets one started in another person's name | The bridge matches only the message that a person just wrote, and starts the run as that person. No model takes part, and an agent's or a bot's message asks for nothing. Only the person who asked can press the card's buttons. Tests: `TestWhatAnAskGets`, `TestACardStartsWhatItShows` |
| A starter writes instructions into the input | An agent step may follow them | The input is data, as an event is. Put it in a step's `data`, which is labelled as content. Approval gates and least-privilege tools bound what the agent can do |
| An agent adds `allowedStarters` to a Workflow it applies | People it lists could start its unapproved version | The inbox refuses a Workflow with the approval-gated annotation (step 6). In GitOps mode, the pull request's review covers the field |
| A person learns which Workflows exist | A 403 says the Workflow exists. For a Workflow that sets `allowedStarters`, a 409 also says it is approval-gated or doesn't compile | Only in namespaces the person may read, where they may already `get` Workflows. With tenancy off, the inbox checks no namespace |

### Who may call a Workflow

A [`workflow` step](runtime.md#calling-another-workflow) starts a run of another Workflow. A
call must not let anyone do what they couldn't do by starting the called Workflow themselves.
The called run's first activity reads the Workflow, makes these checks and returns the
definition it checked. An edit can't fall between the check and the run
(`internal/engine/call.go:Activities.LoadDefinition`).

| Rule | What it stops | Test |
|---|---|---|
| The called Workflow lists the caller in `allowedStarters.workflows`. A name in `users`, `groups` or `agents` doesn't count, and neither does the caller's own caller | Someone who may write Workflows calls one whose author allowed no starts | `TestWhoMayCall`, `TestWhoMayDoWhatThroughACall` |
| The called Workflow is in the caller's namespace. The step takes a name, and no template | One team's Workflow uses another team's agents and credentials. An agent's output picks what runs | `TestCRDValidation`, `TestWhoMayDoWhatThroughACall` |
| A Workflow with the `kworkflow.dev/authored-by` label or the `kworkflow.dev/approval-gated` annotation can't use the step. The compiler, the [admission policy](#the-admission-policy) and the called run each refuse it | An agent applies a Workflow that calls a person's, and so runs agents that the policy never checked | `TestTheCompilerRefusesACall`, `TestAdmissionOfAuthoredObjects`, `TestWhoMayCall` |
| Such a Workflow can't be called | A person's Workflow runs one that an agent may change at any time, past its approval | `TestWhoMayCall`, `TestWhoMayDoWhatThroughACall` |
| The called run takes `run.initiator`, `run.initiatorSystem` and whether the initiator is unmapped from the caller's run. No field sets them | Alice starts a deployment through a caller, and approves it herself past `excludeInitiator` | `TestACalledRunsGateExcludesTheRootsInitiator`, `TestWhoMayDoWhatThroughACall` |
| A Workflow with a task policy that sets `excludeInitiator` refuses a call when the run can't name the person who caused it: a schedule's run, one whose sender chose the initiator, or one an agent started | The policy would exclude nobody, or the wrong name | `TestWhoMayCall`, `TestWhoMayDoWhatThroughACall` |
| No Workflow runs below itself, and a run has at most 3 runs above it | Calls that never end | `TestCallsStopAtTheirDepthAndAtACycle` |

A refused call fails with `CallRefused`. The called run's failure and the worker's log say
which rule refused it. The caller reads only the type, because an agent may read the caller's
failure.

**What listing a caller trusts.** The called Workflow doesn't check its other `allowedStarters`
against anyone, because a run from a webhook or a schedule may name no person. So
`workflows: [refactor-wave]` trusts everyone who can shape what `refactor-wave` passes on:

- those who may edit it or start it, and the agents in its `allowedStarters.agents`;
- those who may answer its tasks or send it messages;
- those who may send the events that start it or that it waits for;
- the same people for each Workflow that calls `refactor-wave`.

The list holds names. When someone deletes the caller, whoever may create Workflows in the
namespace can take its name, so take a deleted caller off the list.

**The called run's people and credentials.** Its own policies and `conversation` decide who
answers its tasks and who sends it messages, with the inherited initiator as `starter`. An agent
that started the calling run can't read or message the called run (`TestDirectMode`, its run
tools subtest). Its agent steps call kagent as any run in the namespace does: as the
namespace's invoker with [tenancy](tenancy.md#agent-identity) on, and as the worker without it
(`TestACalledRunsAgentGetsTheSameCredentials`).

**What this doesn't stop.** `excludeInitiator` excludes only the person who caused the run at the
top. When Bob starts the calling run and Alice steers it with an answer or a message, Alice may
approve in the called run. One person may also approve a gate in each of the two runs. Both are
possible within one run too, and
[#125](https://github.com/kworkflow-dev/kworkflow/issues/125) tracks them.
`SeparationOfDutiesUnenforced` reads only the trigger's own Workflow, so it doesn't warn about
a policy in a Workflow that one calls.

### Who may talk to an agent

`POST /v1/conversations/{namespace}/{agent}/{key}/messages` sends an agent a message,
`GET /v1/conversations/{namespace}/{agent}/{key}` reads the turns, and
`GET /v1/conversations/{namespace}/{agent}` lists the caller's own conversations by key and last sender
(`internal/inbox/conversations.go`). See
[conversations with an agent](runtime.md#conversations-with-an-agent) for what they do. The
checks run in this order, and every failed check refuses the request. Tests:
`TestWhoMayTalkToAnAgent`, `TestWhoMayListConversations`,
`TestConversationsAskTheAuthorizerByName` (envtest).

1. **The person.** The inbox takes the person from authentication, or from
   [impersonation](#who-may-send-a-run-a-message) under the same check as messages to a run. A
   ServiceAccount can't use the routes as itself, even when a rule grants it `conversations`.
   An agent can't use them. The inbox accepts no agent identity, and the authoring server has
   no tool that sends to a conversation.
2. **Body.** A message over 4 KiB as JSON gets 413, and a blank one 422, before a
   conversation starts. [Context](runtime.md#context-from-a-bridge) from anyone but a bridge
   gets 403, because it says what other people wrote. Test:
   `TestARefusedMessageStartsNoConversation`.
3. **Namespace read.** With tenancy on, a person who may not read the namespace, by the rule
   `GET /v1/runs` applies, gets 404. With tenancy off, the inbox skips this check, and the
   grant below decides alone.
4. **The grant.** The inbox asks a SubjectAccessReview whether the person, with their groups,
   may use `conversations` in the API group `inbox.kworkflow.dev`, in the agent's namespace,
   by the agent's name. Sending needs the verb `create`, and reading and listing need `get`.
   Anyone else gets 403, whether or not the agent exists. The inbox keeps each answer for 10 seconds, as it
   keeps [impersonation](#who-may-send-a-run-a-message) answers. A failed review gets 503.
   `kw_inbox_conversation_reviews_total` counts the reviews. Tests:
   `TestConversationAnswersAreKeptPerQuestion`, `TestConversationsAreRefusedWithoutAChecker`.
5. **The agent.** To send, the inbox reads the kagent Agent. One that doesn't exist, or that
   the server may not read, gets 404. Without this check, the message would wait while the
   worker retried the opening for up to 15 minutes.

Grant a team its agent by name:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: talk-to-coder, namespace: team-a}
rules:
  - apiGroups: [inbox.kworkflow.dev]
    resources: [conversations]
    resourceNames: [coder]
    verbs: [create, get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: talk-to-coder, namespace: team-a}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: talk-to-coder}
subjects:
  - {apiGroup: rbac.authorization.k8s.io, kind: Group, name: "oidc:team-a"}
```

Nobody has this grant until you add it. No API serves `conversations`, and a rule on all of
`kworkflow.dev` or `api.kagent.dev`, or the built-in `admin` role, doesn't match it. A rule
with `apiGroups: ["*"]` and `resources: ["*"]`, such as `cluster-admin`, does. When such a rule
has only the verb `get`, as a cluster-wide read-only role may, its holders can read their own
conversations and those of a bridge that acts for them, with every agent, and can't send.

**What `create` gives.** A person with `create` on an agent can ask it for anything the agent
may do, with the agent's tools and credentials. That includes starting each Workflow whose
`allowedStarters` names the agent, even one the person may not start. Before you grant it,
read what the agent may do.

**An agent must not authorize by `from`.** Each message tells the agent its sender, as `from`
in a line of JSON that the sender's text can't change. That lets the agent answer the right
person. A model reads it as text, and a message can persuade the model to ignore it.
Authority comes only from the grants here, from `allowedStarters`, and from the approvals and
tool approvals that a person answers in the inbox. Require an approval for anything that only
some people in a conversation may do.

**The key.** The caller chooses a conversation's key, so the key alone gives no access. The
inbox scopes it to the person or bridge that calls it (`conversations.go:conversationKey`). Test:
`TestNobodyReachesAConversationByItsKey`.

- **A person who calls the inbox themselves** gets conversations of their own. Another person
  who sends the same key gets a different conversation.
- **A bridge** gets conversations of its own, and everyone it acts for shares them. A chat
  thread has several people in it, and the bridge knows who is in the thread, because the chat
  service told it. The inbox can't check that. It still checks the grant of each person who
  sends or reads, so a person in the thread without the grant is refused.

The list route returns a conversation only when its key, scoped to the caller, names it
(`TestListConversationsShowsOnlyTheCallers`).

The scope is the caller's name, so another bridge, and a person calling the inbox
themselves, can't reach a bridge's conversation. A bridge that changes its ServiceAccount
starts new ones.

| Threat | Effect | Control |
|---|---|---|
| A person guesses or knows another conversation's key | None. Their own calls reach only their own conversations | The key's scope above |
| A bridge takes a key from what a person typed, instead of from the thread the message came from | That person reads or joins another thread's conversation | The bridge must build the key from the chat service's event, as the [Slack bridge](slack.md#talk-to-an-agent) does. The person still needs the grant for that agent |
| A bridge's token leaks | The holder reads and joins the bridge's conversations as anyone it may impersonate who has a grant. The list route gives the keys of those with a turn in the last 24 hours | `resourceNames` on the `impersonate` grant, each person's own grant, and the token's expiry |
| One person in a thread steers the agent for the others | They share one session, so the agent acts on what anyone with the grant wrote. In a Slack thread that starts with a mention of the bot, that is every reply that doesn't mention only other people | Each turn's `from` names its sender to the agent and to readers, and a tool approval goes only to the sender of its turn. Grant `create` only to people who may share a session. Test: `TestAConversationOverHTTP` |
| A person types text that looks like another person's message, or like the line that names the sender | The text reaches the agent inside `text`, under the person's own name. A model may still believe it | The server writes `from`, and JSON escapes the text. Never authorize by `from`. Test: `TestASenderCantForgeAnother` |
| Text in a chat thread tells the agent what to do. It can come from someone without the grant, a bot's post, a webhook that anyone can reach, or a decision in a linked run's thread, whose text another agent wrote | The agent reads it as `context` before its next turn, and a model may follow it. It then acts with its own tools, during a turn that someone else asked for | The message labels each author by the chat service's IDs, and says that nobody in `context` is asking for anything. That is advice to a model, not a control. Require an approval for each tool that changes something, which goes to the turn's sender alone. Set [`context: none`](slack.md#talk-to-an-agent) where strangers or untrusted bots post |
| A person links to a message to have the bridge read it | The agent gets that message and its thread | The bridge opens a link only for a mapped sender, in the channel they write in, on the workspace's own host. It follows no link inside what it reads. Tests: `TestALinkOpensOnlyThisChannel`, `TestWhoseLinksTheBridgeOpens` |
| Side talk in a thread reaches the agent | Messages that mention only other people are in the agent's next context, in its session, and in the copies below | The first reply in a channel's thread says so. `context: none` turns it off. In a run's thread, the agent in `conversation.agent` reads it too, and no setting turns that off |
| A bridge invents context | It can claim that anyone in the chat said anything | As for `from`, the inbox trusts a bridge about its chat. `resourceNames` on the `impersonate` grant bounds only whom it sends as |
| Someone deletes a chat message that the agent had | The copies stay, and the agent may repeat it | See [what a conversation keeps](#what-a-conversation-keeps-of-a-thread) |
| A person with the grant starts many conversations, or sends many messages | Each turn is an agent call, and each conversation is an open workflow for up to 6 days after its last turn | At most 200 messages wait in one conversation, and it runs one turn at a time. There is no cap on conversations per person, as there is none on [runs started](#who-may-start-a-run-in-the-inbox). An operator stops a person by removing the grant, which takes effect within 10 seconds |
| A person sends many agent names | Each name costs a SubjectAccessReview | None, as for impersonated names. The caller must be signed in |
| A person's grant is removed | They may send and read for up to 10 seconds more. With tenancy on, a lost namespace read counts for up to a minute | Kept answers expire. A turn that already waits still runs |
| A client Temporal accepts sends the update itself | It sends as anyone, past every inbox check | As for [messages to a run](#who-may-send-a-run-a-message) |

### Who may push people

`/scim/v2/` on the server takes a bearer token from the file that `people.scim.tokensSecret` mounts. The
file holds one token a line, each at least 32 characters, and the server reads it at every request. It
compares each line in constant time. Only these tokens open `/scim/v2/`, and they open nothing else:
no inbox, event or bridge token opens it, and no route but `/scim/v2/` looks at the file
(`TestTheTokens`). A wrong token gets `401` before the server reads a body or asks the API server.

Whoever holds a token can make the Person of somebody whom a hand-made Group lists and who has none yet, and that Person then has the group.
Whoever holds a token can turn pushed people off, make new ones up to 10,000 of the source, and
connect nothing else. It can't change a record made by hand, `suspended`, groups, or an account but
the person's sign-in. The server's own account is held to that by an admission policy, so a server that
somebody took over is held to the same writes (`TestTheAdmissionPolicyHoldsTheServerToAPush`). The policy
also refuses `ownerReferences` and `finalizers`, which would let the garbage collector delete a record.
The server may create and patch Person objects with SCIM on, and never delete one. Keep the path off the public
host: inside a cluster Pocket ID calls the Service directly. The server answers a request with a `filter` with `400`
`invalidFilter`, because a client that searches for one person would take the first of a full list for them
(`TestAFilterIsRefused`). The people who may edit their own address
at the provider matter too, as the [runbook](operations.md#take-people-from-an-identity-provider) says.

The same token also writes the Groups of its source: `GET`, `POST`, `PUT` and `DELETE` of `/Groups`, and no
`PATCH`, which Pocket ID doesn't send. A group's `id` is the Group's UID, and its members are the IDs that the
server gave the users, which are the UIDs of their Persons. The name of the object comes from the source and
`externalId` (`TestPocketIDSyncsGroups`). The push sends back what it got, in the same order, so the provider
finds no difference and writes nothing more at the next sync. It has these effects:

- **A member that no pushed person of the source has**, such as a record made by hand, is kept and sent back, and counts
  for nobody. The rest of the group counts. The log line `scim group has members that count for nobody` says how many
  (`TestAMemberNobodyKnowsIsKeptAndTheRestCount`).
- **A group with a `displayName` that the CRD refuses**, one that is empty, has a control character or a blank at either end, or
  is over 256 characters, gets `400` that names the field. The provider goes on with its other groups
  (`TestAGroupPushedWrongGetsAClearAnswer`). So does a group of more than 10,000 members, which is refused whole and not cut.
- **A second group with a name that a group of the source has** gets `409`, and the log says which two objects
  (`TestTwoGroupsWithOneNameAreRefused`). A change of members, or a rename to a free name, is never refused for it. Two groups with one name
  that are made by hand or by two writers at once stand for nobody, as above.
- **A `PUT` that the server won't store deletes the Group** and answers the same `400` or `409`. That is so for a bad name, a taken
  name and bad members, and not for a body that isn't JSON, is over the limit or changes the `externalId`, nor for a refusal by
  the API server. Otherwise everybody in the group would keep the rights of a name that the provider no longer gives it, and
  two groups that swap names would never converge (`TestAPutThatCannotBeStoredDeletesTheGroup`,
  `TestTwoGroupsThatSwapNamesConverge`). The first sync after the name is free makes the group again, so its people
  lack the right until then.
- **A `DELETE` deletes the Group**, and the person has no right from it as soon as the servers' watch brings the
  change. A sync that sends no groups deletes every Group of the source that has the right name, and no other
  (`TestPocketIDSyncsGroups`).
- **Two writers** change a Group with a merge patch that fails when somebody else wrote it since the server read it, and the
  push decides again from the list on, up to five times (`TestAGroupWriteDecidesAgainAfterAConflict`,
  `TestTwoServersPushTheSameGroupAtOnce`). A source holds at most 10,000 Groups, and a create above that gets `403`
  (`TestTheGroupLimitStopsACreate`).

A second admission policy holds the server to this. It may create, patch and delete pushed Groups of its source, and no hand-made one, and add no
label, annotation, owner or finalizer. It keeps those that an operator put there, so a server that somebody took over can't
change a Group of another source that an operator wrote as a grant of its own
(`TestTheAdmissionPolicyHoldsTheServerToPushedGroups`). A Group that is being deleted counts for nobody
(`TestAGroupBeingDeletedCountsForNobody`), so an operator's finalizer doesn't keep a right alive. It may not delete a Person. Whoever holds the token can put
any pushed person into any pushed group, so that the person has its rights: guard a group that has a right like an account with that right.

### A Slack account by address

With `people.connect.byEmail`, the server may add one `slack` account to a pushed record that has none. The Slack
bridge asks Slack's `users.info` for an account that no record lists, and goes on only for a member of its own workspace who
isn't deleted, a bot, a guest or a stranger, and whose address Slack marks as confirmed. A missing
`is_stranger` means no stranger, `team_id` has to be the workspace, and a missing `is_email_confirmed` means not confirmed.
It then calls `POST /v1/connect` with the address and the account header, under the grant that it has on the accounts of Slack.
The server lists the records live, not from its watch, and adds the account only when:

- exactly one pushed record has the address, both ASCII and equal in lower case, so `K` (U+212A) isn't `k`
  (`TestTheRuleOfAConnect`);
- that record isn't inactive, suspended or broken and lists no Slack account;
- no record lists this Slack account (`TestTheRuleOfAConnect`).

In any other case it adds nothing, logs why without the address, and the person reads today's note. When a record made by
hand lists the account that a push's record would get, the log warns with both names. A repeated connect of the same
account to the same record answers with the name again. It writes with a merge patch that fails if somebody else
wrote the record, and decides again from the list on, so two accounts that race for one record end with one of them
(`TestTwoAccountsRaceForOneRecord`). The admission policy lets the server add one `slack` account to a record that has none and
is on, and nothing more (`TestThePolicyAllowsOneSlackAccount`). The message that connects does nothing else: it starts no run,
answers nothing and reaches no agent, also after an edit and when the thread is read again (`TestAFirstMessageOnlyConnects`).

| Somebody | Can | Answer |
|---|---|---|
| Edits their own address at the provider to Jane's | Jane's first message connects Jane's Slack to their record. They gain no right, but what Jane asks for then runs as them | `ALLOW_OWN_ACCOUNT_EDIT=false` at Pocket ID, and say so before you turn the setting on |
| Types Bob's address into Jane's account, as an administrator | Bob's Slack gets Jane's rights | Correct the address at the provider first, then take the account out of the record. Otherwise the next message connects it again. The log line `slack account connected by address` names the record and the account |
| Has an address Slack never confirmed, or is a guest or a stranger | Nothing | Slack's flags decide, as above |
| Has the bridge's token | Can connect a Slack account of its choice to any active pushed person who has none, by naming an address, an administrator included, and act as that person. The link stays in the record after the token is gone | The clean-up below, and the protection of the token as for every bridge grant |
| Took over the server | Can clear `inactive` in the `scim` block of a pushed record, restore a missing `oidc` sign-in, as a push does, and add one `slack` account to a record that has none. It writes no group in a Person, suspension, owner, finalizer or other account. It writes, changes and deletes Groups of the push's source, as a push does. It can also create the Person of somebody whom a hand-made Group lists and who has none yet, add a `slack` account of its choice, and have that group in Slack | The policy (`TestThePolicyAllowsOneSlackAccount`). For a group that gives important rights, list only people who have a Person already |

To undo connects, find `slack account connected by address` in the server's log, and take each of those accounts out of its record, after you have corrected the address that led to it. A link stays in the record until somebody takes it out, whatever happens to the token or to the setting.

A removed person's address is dropped, so a new person who gets it makes a new record. Setting `inactive` keeps the Slack account in
the record, and it is refused until the person is back.

### A Slack account by a link

With `people.connect.byLink`, a person whose Person record lists their sign-in, or lists no sign-in and has their name, connects a Slack
account that no Person lists to it. It works with or without SCIM. The link adds one Slack account to a record that exists. It makes no record, group or
sign-in. The bridge asks `POST /v1/connect` with the address, the handle and the workspace, and gets `{url}` when connecting by address
added nothing, no record lists the account, and it sent a handle. The link holds the account, the handle, the workspace, the time
and a keyed hash of the address that Slack confirmed. The inbox signs it with its key under its own prefix, it works for 30 minutes, and it is
stored nowhere, so each copy of the server takes any link (`TestTwoServersTakeOneLink`, `TestAnOldOrChangedLinkIsRefused`).

The bridge shows the link only to the person whose Slack account it is, as the button of a private note
([Connect people with a link](slack.md#connect-people-with-a-link)). It shows the link to nobody else, and puts it in no public message, log, trace, metric or error
(`TestNoLinkGetsIntoALogOrATrace`). It keeps the link in memory for 30 seconds, so that a second message shows the same one, and the link itself ends after 30 minutes.

The person opens the link and signs in. `POST /v1/connect/link` takes only an ID token, and not a static token, a ServiceAccount or a
person acted for (`TestOnlyASignInTakesALink`). It shows both accounts and whether they match, and with `connect: true` decides
everything again from the live records. A match is `email_verified` of exactly `true` and the same ASCII address in lower case
(`TestALinkNeedsTheSameVerifiedAddress`). The record is the one that lists the sign-in. Without one, it is the record whose `user` is the
token's name and that lists no sign-in, only with `usernameClaim` of `sub` or `email`. Each case needs a match, except where nothing helps:

| The record of the sign-in | The link |
|---|---|
| Pushed or made by hand, with no Slack account | Adds the Slack account |
| Slack's address differs from the token's | No match, adds nothing. An operator corrects the address, or adds the account |
| Another Slack account | Nothing. Ask an operator |
| Another record lists the Slack account | Nothing |
| Hand-made, with SCIM on | Nothing. Hand it over with the `scim` block first |
| Inactive, suspended or broken | Nothing. The sign-in gets `403` |
| No record | Nothing. The page shows the sign-in to copy |

The inbox's page opens the link behind the sign-in, takes it out of the address bar, and asks with `connect: false`, which writes nothing. It shows a
button only for `ready`, and a text with a next step for every other state and refusal. For `no_match` and `no_record` it shows the reader's own
sign-in as the line that an operator adds to the record, and never the Slack account, because somebody else can have sent the link. The page's
cases in `testdata/page.test.js` have each state, and run in `TestThePageSignsInWithAProxyAndWithAToken`.
[Sign in](sign-in.md#connect-a-slack-account-from-the-page) has the setup.

A test has each row (`TestALinkAddsOneSlackAccount`), and none makes a record or changes a group (`TestALinkMakesNoRecordAndNoGroup`).
To undo a link, take the account out of the record. Nothing brings it back without a new OK, unless `people.connect.byEmail` finds it again. No
address goes into a log or metric (`TestNoAddressGetsIntoALogOrAnAnswer`), and no link goes into the inbox's logs. An answer never has
Slack's address. It has the reader's own user name, which is their address with `usernameClaim: email`, and their own sign-in from the
token of that request, for the line that the page shows an operator (`TestALinkAnswerNamesTheSignInOfItsOwnRequest`). The server's traces leave
the query out, so the link is not in them. The page takes it out of the address bar, but it stays in the browser's history, in the access logs of
proxies in front of the inbox, and in the state that a login proxy sends to the identity provider. It shows the Slack account, the handle and the workspace. It opens nothing
without a sign-in that has the same verified address, and it ends after 30 minutes.

Like `byEmail`, the link trusts an address. Where people may edit their own address at the identity provider, a person could type somebody
else's, and with `usernameClaim: email` the address is the name of a record. Two things protect: the provider must send `email_verified: true`,
which the link needs in the token, and the same address must be the one that Slack confirmed for the Slack account. In Pocket ID, turn off
`ALLOW_OWN_ACCOUNT_EDIT`, and look at each person's address before you turn the setting on.

| Somebody | Can | Answer |
|---|---|---|
| Edits their own address at the provider to Jane's, with SCIM | If they also get a link that the bridge made for Jane, they connect Jane's Slack account to their own record. What Jane does in Slack then runs as them, and Jane can't connect it to hers. They get nothing that Jane may do | `email_verified: true` at the provider, and `ALLOW_OWN_ACCOUNT_EDIT=false` at Pocket ID |
| Edits their own address at the provider to Jane's, with `usernameClaim: email` and no SCIM | If they also have a Slack account that Slack confirmed for Jane's address, they get the record that is named Jane's address, and what it gives. On the web they have that without a link. The link adds Slack, and that stays when their address is corrected | `email_verified: true` at the provider, and `ALLOW_OWN_ACCOUNT_EDIT=false` at Pocket ID |
| Has the bridge's token | Can ask for a link with any address. It gets less than from `byEmail`: the person must still open it, match and press OK | The protection of the token, as for every bridge grant |
| Took over the server, without SCIM | Can add a Slack account of its choice to a record that has none and is on. The access outlives the takeover. It can't create, delete or change anything else | The policy (`TestThePolicyLetsALinkAddOneSlackAccount`). Look for `slack account connected by link` in the log, and look at every record that lists a Slack account |

### Who may call the Slack bridge

Temporal keeps the threads: the bridge [tells the server](#what-the-slack-bridge-may-tell-the-server) what people do in
Slack, and the worker calls the bridge to post. Runs and
agents' conversations [tell their thread](runtime.md#how-a-run-tells-its-chat-thread) when something
changes. The bridge answers calls on port 8080 for the worker's
ServiceAccount alone:

- The caller needs a token for the audience `kworkflow-chat`, which the chart projects into the
  worker's pod and nowhere else. The bridge checks it as [event ingress](#event-ingress) does. A
  missing or wrong token gets 401, and a good token of any other ServiceAccount gets 403. Test:
  `TestTheBridgeServesOnlyTheWorker` (envtest).
- A NetworkPolicy lets only pods with the worker's labels in the release namespace reach the port,
  where your CNI enforces it. The metrics port stays open, because Prometheus can run anywhere.
  With `slack.mode: webhook`, the port for [Slack's requests](slack.md#webhook-mode) is open to
  every pod too. The bridge takes there only what Slack signed.
- The bridge posts and reads only in its own workspace, in the channels that `slack.channels` and
  `slack.agents` name, and in direct messages when `slack.agents.directMessages` is set. Test:
  `TestAPlaceThatTheConfigDoesNotName`.

To check tokens, the bridge's ServiceAccount gets `create` on `tokenreviews` and `get` on
`/openid/v1/jwks`, and its pod mounts a Kubernetes token. The bridge gets no Temporal address,
certificate or payload key.

An agent's conversation that Temporal no longer keeps, because its workflow ended longer ago than the
namespace's retention, goes on only when someone mentions the bot again. A reply without a mention is
ignored.

| Threat | Effect | Control |
|---|---|---|
| The worker's token for `kworkflow-chat` leaks | The holder posts as the bot and reads threads in the channels that the config names, and starts runs, sends messages and reads agents' turns as anyone whose Person record lists a Slack account | The token holds for this audience alone and expires within an hour. The NetworkPolicy keeps other pods out |
| Someone takes over the bridge's pod | Besides what the pod could already do, they can ask the API server whom a token they hold belongs to, and use what the cluster lets every ServiceAccount do. They can't read Secrets, ask what someone may do, or act for a person outside the inbox | The ClusterRole has nothing else. Test: `TestTheBridgeServesOnlyTheWorker` |

### What the Slack bridge may tell the server

The bridge has no access to Temporal. It sends each message, edit, deletion
and click to `POST /v1/chat/events`, and acknowledges it to Slack only once the server says that Temporal
has it or that no thread needs it. The route takes only a ServiceAccount, which signs in to the [inbox](#the-inbox) with its token. A caller without a good
token gets 401, and any other identity 403 (`internal/chat/intake`, tests `TestOnlyAServiceAccountIsAChatBridge` and `TestWhatABridgeMayNotSay`).

The bridge calls two more routes as itself, under the same checks of who calls:

- `GET /v1/chat/thread?run=<run ID>` says where a run shows, so that `/kw start` can link to a run that is already
  open. It names a thread only in a channel that the bridge has a grant for. The grant `slack/direct` counts for threads
  that began in direct messages, as their workflows recorded it (`TestWhereARunShows`).
- `POST /v1/chat/missed` has the threads of a workspace look for messages that nobody delivered. Slack may send no event
  for what people wrote while the bridge had no connection. The bridge names its channels, and gets 403 before the
  server looks for threads if it has a grant for none of them (`TestNobodyScansWithoutAGrant`). The server asks the threads that are open, and those
  whose last message is at most a day old, in the channels that the bridge has a grant for
  (`TestWhoMayHaveThreadsLook`, `TestAThreadThatEndedIsReadForADay`). It answers with the threads that it couldn't
  ask within 25 seconds, and the bridge names those in its next call (`TestALookThatIsCutShort`).

The server checks what the bridge says against RBAC grants in `inbox.kworkflow.dev`, with
SubjectAccessReviews whose answers it keeps for 10 seconds:

- **The channel.** The bridge needs `create` on `chatevents` by the name `slack/<channel ID>`, or by
  `slack/direct` for direct messages. The chart grants the channels in `slack.channels` and
  `slack.agents`, and `slack/direct` when `slack.agents.directMessages` is set. The bridge says itself
  whether a message is direct, and the server can't check that. So a bridge with `slack/direct` can speak
  for every channel. Grant it only to a bridge that you would let do so.
  A channel without a grant of its own may belong to a channel that has one: the server reads that home from the
  memo of the channel's own thread workflow, and never from the event, so a bridge can't name one
  (`TestABridgeCantNameAHome`). Where the server finds no home for a channel, or the bridge has no grant for it, it
  answers 200 with the reason `not_our_channel`. That is no 403, which means that the bridge has no rights, and the
  bridge doesn't count it as a lost event. A direct message without a grant still gets 403. A Temporal error in that
  look is a 503, so the bridge sends the event again (`TestATemporalErrorIsNoVerdict`). The bridge itself turns
  `not_our_channel` for a channel in its config into the 403 of before, which shows a grant that nobody gave.
  Temporal deletes an ended workflow after the namespace's retention. The server then no longer knows the home of a
  channel whose whole-channel thread is gone, and answers `not_our_channel`, though a thread in that channel may
  still run. The look for missed messages reads the home from that thread's own memo and still asks it.
- **The person.** The bridge states which account wrote or clicked, and needs `impersonate` on
  `chataccounts` for that. The server names [the person whose record lists it](#a-slack-account-and-its-record),
  whatever the bridge says. For anyone else it names nobody, and the
  thread tells them that it doesn't know them.

One bridge can send 50 events a second, with bursts of 100, and an event of up to 256 KiB as JSON. The 40,000
characters that Slack allows fit, whatever they are (`TestEachLongTextFits`). When an event for the bot is
larger, the server answers 413, and the bridge tells the writer in Slack to send shorter messages
(`TestAMessageThatNoThreadTakes`). People that the bridge doesn't know can start 10 threads a minute
between them, with bursts of 20 (`TestStrangersStartAFewThreads`). Each server replica counts for itself.

The server answers 429 past a limit on calls, and when a thread is too far behind to take more events
(`TestAThreadThatIsFull`). Slack then sends the event again.

What starts a thread's workflow, for every chat service (`TestWhichEventsStartAThread`):

| Event | A thread with a workflow, running or ended | Any other thread |
|---|---|---|
| A message or an edit that mentions the bot, or a direct message | Stored | Starts one |
| A click that starts or cancels a proposed run, or passes a message on | Stored | Starts one |
| A message at the top of a channel, with no mention | Ignored. The server doesn't ask Temporal, unless the bridge has no grant for the channel, which costs one look at the whole channel's thread (see above) | Ignored |
| A reply, an edit or a deletion with no mention | Stored | Ignored, after one read of Temporal |
| A click that answers a task or stops a run, which the bridge has taken to the inbox already | Stored | Ignored, after one read of Temporal |

Someone can reply to a run's first message before the thread's workflow starts. The server ignores that reply,
but the workflow reads the thread when it learns its run, and once more 10 seconds later. So the run still gets
the reply, and gets it once (`TestAReplyBeforeTheThreadsWorkflow`, `TestAReplyWhileTheOpenersWorkerIsDead`).
The reply is still lost when Slack refuses the read, as for a missing scope, or shows the reply late and the run
ends within those 10 seconds. It is also lost when the worker was down for longer than the namespace's retention.

| Threat | Effect | Control |
|---|---|---|
| The bridge's inbox token leaks | Before this route, the holder could already act in the inbox as anyone whose Person record lists a Slack account: start runs, send messages, answer tasks and read runs. They could also read runs as each channel's reader. Now they can also make up what happens in Slack. The bot then posts in threads that they choose, in the channels that the config names. With `slack.agents.directMessages`, that includes any direct message with the bot. A thread can show that someone decided a task who didn't. The inbox's record stays right. With a message to an agent, they can name any chat thread as its `place`, and that thread then reads its run and its agent's turns once more. They learn whether a thread has a workflow, and read nothing else. With `people.connect.byEmail` it can also connect a Slack account to any active pushed person who has none, by naming an address, and the link stays in the record. | The grants above. A run shows only where the config of the bridge itself shows it, because the worker reads runs through the bridge. The token holds for the inbox's audience alone and expires within an hour |

### Who may have a tool called

`tools.enabled` is off by default. With it on, the process `kworkflow tools` calls MCP tools for the worker
([how to set it up](operations.md#call-an-mcp-tool-without-a-model)). It holds the credentials of other systems
and does what the worker says, so it checks each of these (`internal/tools`):

- **The caller.** Only the worker's ServiceAccount, with a token for the audience `kworkflow-tools`. The process
  checks it as [event ingress](#event-ingress) does. A missing or wrong token gets 401, and a good token of any
  other ServiceAccount gets 403. Tests: `TestOnlyTheWorkerMayCall`, `TestTheToolsProcessServesOnlyTheWorker`
  (envtest). A NetworkPolicy lets only pods with the worker's labels reach the port, where your CNI enforces it.
- **The tool.** Only a tool that `tools.servers` lists for that `RemoteMCPServer`. Agents may write
  `RemoteMCPServer`s, so nothing on that object can open it. Test: `TestOnlyListedToolsAreCalled`.
- **Where the credential goes.** Only to the listed `url`. The process refuses a `RemoteMCPServer` with another
  URL, follows no redirect and uses no proxy. Tests: `TestAChangedURLIsRefused`,
  `TestARedirectIsNotFollowed`. The process trusts a listed server. With the `SSE` protocol, that server names the URL
  that takes the messages, and the credential goes there.
- **What the `RemoteMCPServer` says.** The process refuses one that wants a caller's token (`tokenPassthrough`,
  `actorJwt`), turns off the check of the server's certificate, has a field that this version doesn't know, sets a
  header that commonly routes a request, such as `Host` or `X-Forwarded-Host`, or takes a header from a ConfigMap or
  from a Secret that the list doesn't name for this server. Test: `TestAServerThatWantsATokenIsRefused`. Whoever may
  edit a listed `RemoteMCPServer` can add any other header to its calls.
- **What it says about a call.** `notSent` only when no request for the call was written, or when the server
  itself refused it. It believes the server there: a server that does the call and then answers 404 is taken at
  its word. Test: `TestOutcomeByPhase`.

No log line, span, metric or reason holds an argument, a header, an answer or a token. Test:
`TestNoArgumentIsLogged`. The arguments and the answer go back to the worker.

The process's ServiceAccount may `get` the listed `RemoteMCPServer`s and Secrets by name, `create` TokenReviews
and `get` `/openid/v1/jwks`. The process gets no Temporal address, certificate or payload key.

| Threat | Effect | Control |
|---|---|---|
| The worker's token for `kworkflow-tools` leaks, or someone takes over the worker's pod | The holder calls the listed tools with any arguments, as the servers' credentials. They don't learn a credential | List only the tools that steps need. The token holds for this audience alone. The NetworkPolicy keeps other pods out. Each call has a log line |
| Someone who may write in the server's namespace edits the `RemoteMCPServer` | Calls stop. The credential stays with the listed URL and the Secrets listed for that server | The checks above |
| Someone takes over the process's pod | They have every credential in the Secrets that `tools.servers` names | The Role names each Secret, and the NetworkPolicy's egress names each destination. It leaves port 53 open to every address, because clusters run DNS in different places. Data can leave there |

### What a conversation keeps of a thread

With `context: thread`, the default for an agent in Slack, copies of the thread's messages go
to two places. They include messages from people who never wrote to the agent.

| Where | What | How long | Who can read it |
|---|---|---|---|
| Temporal | Each turn's context, in the history of the conversation and of its turns | The conversation closes each history after 100 turns, or 6 days after the last turn. Temporal then keeps it for the namespace's retention | Anyone who can read the namespace in Temporal. [Payload encryption](operations.md#payload-encryption) hides the text from someone without the keys |
| kagent | What the agent was sent, in the conversation's session | Until the session has been idle for `sessions.idleTtl`, 7 days by default | Whoever can read the agent's sessions in kagent |

The model provider also gets each message, under its own terms. With kagent's memory on, what
the agent saves outlives the session, and every person and channel shares it, so
[leave it off](slack.md#leave-kagents-memory-off). Deleting a message in Slack changes none of
these copies. To remove them early, delete the workflows in Temporal and the session in kagent.

The inbox never returns a context. No log, span or metric holds a chat message's text
(`TestAnAnswerIsInTheTraceOfItsMessage`).

### What a run keeps of a thread

A phrase with [`threadInput`](slack.md#give-the-run-the-conversation) puts the thread's messages into the run's
input. The copy is in Temporal's history for the namespace's retention, and [payload
encryption](operations.md#payload-encryption) hides it from someone without the keys. Everyone who can read the run
can read it, whether or not they were in the channel, and so can anyone who can read the namespace in Temporal. An
agent step that puts it in `data` sends it to kagent and the model provider, as for any input. The bridge reads
the thread with its own token, and reads what the channel's agent reads, which includes the text of a forwarded message,
and that may come from another channel. No log or span of the bridge holds a
message's text (`TestARunThatReadsItsThread`).

### Who may start and message a run through the run tools

A direct-mode authoring server offers an agent `startRun` and `sendToRun`. They run the
inbox's code (`Inbox.StartRun`, `Inbox.SendMessage`) with the agent as the caller, in the
server's namespace. The agent is the one its actor JWT or static token names, and no tool
takes a person's name. A GitOps-mode server has no Kubernetes client and offers neither.
Test: `TestDirectMode` (envtest), its run tools subtest.

- **Start.** The checks are those of [the inbox](#who-may-start-a-run-in-the-inbox), with
  two changes. There is no namespace read. The agent must be in `allowedStarters.agents`, and
  this check runs with step 5, before the approval gate and the compile. A Workflow that
  doesn't exist gets the same 403 as one that doesn't name the agent, so the agent learns
  nothing about either. Step 3 comes after these checks. A person's name in `users` never lets an agent start a run, and an
  agent's name in `agents` never lets a person. Last, it refuses a Workflow with a task policy
  that sets `excludeInitiator`, with 409. A run an agent starts can't name the person who
  asked the agent, so `excludeInitiator` couldn't keep that person from answering. The run's
  initiator is the agent's name in the system `agent`, with no `via`. An `id` scopes to the
  agent, so a person and an agent of the same name never share a run. It also scopes to the
  Workflow's UID. If the Workflow is deleted and created again, the same `id` starts a new
  run, because the agent can't read runs from before the Workflow was created. Test:
  `TestStartRun`.
- **Message.** First the server refuses a run that `runStatus` wouldn't read. A run of a
  Workflow outside the agent's scope gets the refusal `runStatus` gives, and a run that
  started before the Workflow was created gets the answer for a run that doesn't exist. Then
  the run decides, as for a person. It lets an agent send only when the agent
  started the run and the run's senders include `starter`, which they do unless
  `conversation.allowedSenders` leaves it out. `users` and `groups` there never match an
  agent. The run's 4 KiB and 200-message limits apply, and an `id` makes a retry send nothing
  new.
- **No answers.** No tool answers a human task. A person answers in the inbox. No person has
  an account in the system `agent`, so a task that excludes the initiator refuses everyone on
  a run an agent started. The start check keeps such a task out of these runs.
- **Reads.** `listRuns` and `runStatus` let an agent that `allowedStarters.agents` names read
  only the runs it started with `startRun`, and only those that started after the Workflow
  was created. It can't read a run that a person, another agent or a trigger started. The
  server records who started a run in the run's memo, and the run tools read it there
  (`Server.startedBy`). An agent whose `kworkflow.dev/authored-by` label is on the Workflow
  reads every run of it. So a person who takes over an agent's Workflow removes the
  label from the Workflow and its trigger. These tools return failure messages, which the
  inbox's `GET /v1/runs/{namespace}/{id}` leaves out, and every open task with its assignees,
  where the inbox lists only the caller's own tasks. Test: `TestDirectMode`, its run tools
  subtest. A Workflow that doesn't exist gets the same refusal as one that doesn't name the
  agent.

Engine tests: `TestAllowedSendersFollowTheRunsDefinition`,
`TestTheInitiatorIsTheResponderWithTheirAccountInItsSystem`.

| Threat | Effect | Control |
|---|---|---|
| A prompt makes an agent start runs | Each run uses a worker, agent calls and Temporal history | Only Workflows whose `allowedStarters.agents` names the agent, and none an agent applied. An operator removes the agent from the list |
| The person who asked the agent approves the run | A four-eyes approval has one pair of eyes | `startRun` refuses a Workflow whose task policy sets `excludeInitiator` |
| An agent names another agent in a Workflow it applies | The other agent could start its unapproved version, or read its runs | `startRun` refuses an approval-gated Workflow, and `listRuns` and `runStatus` ignore `agents` on one |
| An agent that `allowedStarters.agents` names reads other callers' runs | It sees failure messages, which can quote step data, and who each open task waits on | `listRuns` and `runStatus` read only the runs whose recorded initiator is the agent. An agent whose `kworkflow.dev/authored-by` label is on the Workflow still reads them all, so a person who takes the Workflow over removes the label |
| An agent tries names to learn which Workflows exist | It learns names that other agents or people hold | The run tools, `deleteWorkflow` and `deleteTool` give a missing name and another author's name one refusal. A missing name still costs one more call to GitHub, Temporal or the API server, so a client that times the calls can tell them apart. The agent's model sees only the reply. `applyWorkflow` and `compileWorkflow` can't, because they create or compile a free name and refuse a taken one |

### Who sees run data

| Where | What it shows | Who |
|---|---|---|
| `GET /v1/tasks` | Kind, title, body, namespace, workflow, step, item, questions, tool arguments, the name and version of the document that the body shows, creation time and deadline. Never the initiator (`inbox.go:listTasks`, test `TestTaskItemWireShape`) | The task's assignees |
| `GET /v1/runs` | ID, status and start time of running runs and runs that finished in the last 24 hours with their close time, newest start first within one answer. The inbox splits the namespaces the user may read into groups of up to 50, and for each group asks Temporal for one page of up to 50 running runs and one of finished runs, and the same two pages again for runs that [another run called](runtime.md#calling-another-workflow), which carry its ID as `parent`. The cost grows with the number of namespaces, not with retention. When a query has more, `truncated` is true and `next` is a cursor. `?cursor=` with it reads the next page of each query that has one, and asks the others nothing. The cursor keeps the 24-hour cutoff of the first page. It gets a `400` when it is malformed, when its cutoff is more than 25 hours old, when the number of groups has changed, or when Temporal calls its page token invalid. Temporal also returns a next page for a page that is exactly full, so the last one can be empty. The inbox page shows one page more for each click on **Show more**, sorts all rows by start, and keeps the open pages at each refresh (`inbox.go:listRuns`, tests `TestListRuns`, `TestListRunsReadsRunningAndRecentlyClosedRuns`, `TestAWaveLeavesRoomForOtherRuns`, `TestListRunsPastPrefixLimit`, `TestListRunsFollowsACursor`, `TestListRunsRefusesABadCursor`, `TestListRunsRefusesAnOldCursor`, `TestListRunsKeepsTheFirstPagesCutoff`) | Every inbox user when tenancy is off. When it is on, users the API server lets `get` Workflows in the run's namespace, checked for the person a bridge names with `Impersonate-User` when it names one, asked by SubjectAccessReview, cached for a minute, failing closed (`internal/inbox/access.go:Access.readable`). Tests: `TestListRunsShowsOnlyReadableNamespaces`, `TestListRunsPastPrefixLimit`, `TestListRunsFailsClosedWhenAccessIsUnknown` |
| `GET /v1/runs/{namespace}/{id}` | One run, by its ID without the `run/` prefix: its status, start and close time, and the ID of the run that called it, if one did. It adds the name of its Workflow, the [title](runtime.md#a-runs-title) that its Workflow gives it, which can quote the input, its [`conversation.place`](runtime.md#where-people-see-a-run), its [steps or stages](runtime.md#the-steps-of-a-run) with the state, count and times of each, how its latest 20 approvals ended (approved, rejected, timed out or sent back by a message, and whether a bridge answered), the name, step, latest version and time of each [document](stages.md#keep-a-plan-as-a-document) it made, without the texts, the [descriptions](stages.md#describe-each-stage) its Workflow gives its steps, how many messages it took and how many no agent step has read. An open run adds whether someone asked it to stop, up to 20 of its open tasks in the shape `GET /v1/tasks` lists them, with `truncated` when more match, and whether it waits on a task that the caller may not answer. A failed run adds `failedStep` and `failureType`. It never says who decided or why, which are step output. It returns no output and no failure message, because either can carry step data, which only `server.codecAccess` may read decrypted. The title, the steps' reports and the run's [result](runtime.md#reports-and-a-runs-result) are the exceptions that the Workflow's author chooses. One part of them the author doesn't choose: when a person's message got a reply and the step's report on it fails, as after a typo, or comes out empty, the report is [the prose in the agent's reply](stages.md#report-what-came-out). Machine output in that reply can show too. An author keeps a step's words out by setting `conversation.checklist` and leaving the step out of it. Without a checklist, every step counts as listed (`TestTheAPIShowsNoReplyOfAnUnlistedStep`, `TestReadRunReadsTheTitle`, `TestReviewLoopThroughTheBinaries`). Everyone in the run's Slack channel reads them too. A description holds no step data, because the compiler refuses an expression in it (`TestCompileErrors`). Its text comes from the Workflow, and with tenancy on everyone who may read the run may `get` that Workflow (`inbox.go:getRun`, `internal/engine/status.go:ReadRun`, test `TestGetRun`) | Who may list the run in `GET /v1/runs`, or the person a bridge names with `Impersonate-User`, checked as that person. A run that doesn't exist and one the caller may not read both return 404. Its tasks are only those `GET /v1/tasks` would list the caller, by assignment and `excludeInitiator` (`inbox.go:Inbox.tasks`). Tests: `TestGetRun`, `TestListRunsFailsClosedWhenAccessIsUnknown` |
| `GET /v1/runs/{namespace}/{id}/documents` | Each document of the run, with the text of the versions it still keeps, which are the last 20 of a document and 1 MiB in all, and the number and time of each. The texts are what approvals show, and an agent wrote them. When the JSON of the texts would pass 1 MiB, the answer leaves out the oldest texts, never a document's latest (`engine.MaxDocumentsAnswer`, test `TestTheDocumentsAnswerFitsTemporalsLimitForTextThatEscapesBadly`) (`inbox.go:runDocuments`, `internal/engine/document.go:ReadDocuments`, test `TestRunDocumentsAreForWhoeverMayReadTheRun`) | The same as `GET /v1/runs/{namespace}/{id}`: whoever may read the run's namespace, and 404 for a run that doesn't exist or that the caller may not read. That is more people than an approval's assignees: they read every kept version of every document of the run. With tenancy off, it is everybody who can sign in. A closed run answers too (`TestRunDocumentsAreForWhoeverMayReadTheRun`) |
| `GET /v1/conversations/{namespace}/{agent}/{key}` | The turns: each sender, `via`, message, reply, state, and a failed turn's error, which can quote the agent or name a URL inside the cluster. Up to 20 open tasks in the shape `GET /v1/tasks` lists them. Decrypted, because the messages and replies are what the people in the conversation wrote and read (`conversations.go:getConversation`, test `TestAConversationOverHTTP`) | People with the verb `get` on `conversations` for the agent, in their own conversations or in those of the bridge that acts for them. With tenancy on, only those who may also read the namespace. Tasks only by assignment |
| `GET /v1/conversations/{namespace}/{agent}` | The keys of open conversations that had a turn in the last 24 hours, and who sent the last turn's message. No message or state (`conversations.go:listConversations`) | As for the row above: the caller's own conversations, or those of the bridge that acts for them |
| Notification webhook | Namespace, workflow, step, kind and task ID, without the title, questions or arguments (`internal/engine/activities.go:Activities.Notify`, test `TestNotifyKeepsDetailsOutOfChat`) | Whoever reads `NOTIFY_WEBHOOK_URL` |
| Reminder agent | The rendered title and the assignees, without the body (`internal/engine/humantask.go:remind`). Reading only | The notifier agent the Workflow names |
| Authoring `listRuns` and `runStatus` | Status, times, the failed step and the failure messages, never step input or output. `runStatus` adds a run's steps or stages with the state, count and times of each, the descriptions its Workflow gives its steps, and how its approvals ended, without who decided or why, and an open run's tasks with their kind, step, item, deadline and assignees but not their titles. It leaves out the run's title, `about`, reports and result, because they can quote what an outsider wrote (`internal/authoring/runs.go:Server.listRuns`, `Server.runStatus`, `internal/engine/status.go:FailureMessage`, `OpenTasks`). Test: `TestDirectMode` (envtest) | The agent that authored the Workflow. In direct mode, a run that started before the Workflow was created reads as no run, before `runStatus` asks the run anything. In direct mode also an agent that the Workflow's `allowedStarters.agents` names, for the runs it started with `startRun`, unless an agent applied the Workflow (`Server.scope`). Test: `TestDirectMode` (envtest) |
| `/codec/` | Any payload, decrypted (`internal/encryption/encryption.go:Handler`, test `TestHandler`) | The users and groups in `server.codecAccess`, for every tenant |
| Temporal | Everything. Failure messages, the number and time of an agent's tool calls, search attributes and workflow IDs stay plain text with encryption on (`internal/engine/visibility.go:humanTaskVisibility`, test `TestHumanTasksCarrySearchAttributes`) | Any client the frontend accepts, which without [Temporal TLS](operations.md#temporal-tls) is anyone who reaches it ([#7](https://github.com/kworkflow-dev/kworkflow/issues/7)) |

## Agent invocation

The worker calls kagent's A2A gateway with a bearer token. Which token it sends depends on
tenancy:

- **Tenancy off, the default.** The worker sends its own projected ServiceAccount token, with
  audience `kagent-invocation`, for every namespace (`internal/kagent/client.go:TokenFile.Token`).
- **Tenancy on.** The worker mints a token for the run namespace's invoker ServiceAccount
  (`internal/kagent/invoker.go:InvokerTokens.mint`). Tenancy is on when the chart sets
  `tenancy.invokerServiceAccount`.

For development, the worker's `--kagent-user-id` flag, or `KAGENT_USER_ID`, adds an
`X-User-Id` header to every A2A call (`internal/kagent/client.go:Client.call`). Only kagent
in insecure mode trusts that header. The chart never sets the flag or the variable.

kagent authenticates the token but authorizes nothing per caller, so any token kagent accepts
can invoke any agent in any namespace ([tenancy](tenancy.md)). A step names an agent by name
only, and the compiler pairs the name with the Workflow's namespace
(`api/v1alpha1/types.go:LocalRef`, `internal/compiler`). So a workflow calls only agents in
its own namespace. Reading only.

Before each opening or answer, the worker reads the Agent and everything it binds. That is
its template, subagent templates, Harness, every `RemoteMCPServer` and every `ModelConfig`. It
refuses the call if any of them sets `tokenPassthrough`, and fails the step
(`internal/kagent/client.go:Client.refuseForwarding`, `Client.send`,
`internal/kagent/agents.go:ReadAgent`, `Agent.Forwarding`). It also waits until kagent runs
the Agent's current spec (`agents.go:Agent.Settled`). Tests:
`TestASendIsRefusedWhenTheAgentForwardsItsToken`,
`TestASendWaitsUntilKagentRunsTheAgentsCurrentSpec` (`internal/kagent`),
`TestAnAgentThatForwardsTheTokenFailsTheStep` (`internal/engine`). `GetTask` and
`CancelTask` carry the token without this check. [Operations](operations.md#agent-forwards-token)
describes a window in which removing `tokenPassthrough` can let one session reach the old
revision, which still forwards.

## Authoring

Agents add Workflows, WorkflowTriggers and tools through an MCP server, in one of two modes.

### Who the caller is

The authoring server accepts an actor JWT that Substrate's egress gateway mints for the
agent's session. It checks the signature, the issuer and the audience
`kworkflow-authoring`, and refuses a token that also carries `kagent-runtime`. It then
asks kagent's `AgentIdentityService` which Agent runs the session, and accepts only an Agent in
the authoring namespace whose name is a valid label value, so at most 63 characters
(`internal/authoring/identity.go:ActorJWT.Verify`). It reaches kagent over gRPC without TLS
(`identity.go:NewActorJWT`). A static token file maps tokens to agent names for development
(`identity.go:Tokens.Verify`). Tests:
`TestActorJWTNamesTheAgentKagentResolves`, `TestTokensFile`.

The server keeps only the name, labels, annotations and spec of what an agent sends, stamps
the namespace and the `authored-by` label, and refuses any `kworkflow.dev/` annotation
(`internal/authoring/bundle.go:Parse`, `stamp`). Test: `TestParseRejectsWhatTheAgentCannotDecide`.

The compiler puts the concurrency group of an object with the `authored-by` label under the
agent's name, as `<agent>/<group>` (`internal/compiler/compiler.go:LaneGroup`). So an agent's
trigger can't cancel or hold up the runs of a person or another agent, in either mode and
whether it is new or changed. It can name another trigger's group, or be named after one, and
still gets a group of its own. The admission policy needs no rule for this. It already keeps the
label on every object the server and the worker write, and GitOps mode writes it to the file. Tests:
`TestAnAgentsGroupIsItsOwn`, `TestStartRun`.

### Direct mode

Without auto-approve, `applyWorkflow` writes the trigger suspended and marks the Workflow as
needing approval (`internal/authoring/submit.go:directApply.Submit`, `Check`). An approval task
goes to `--approvers`, with the agent as its initiator (`approval.go:TriggerApproval`). On
approval, `Settle` sets the trigger live only if the trigger, its spec and the Workflow's UID
and generation are those the approval was opened for, and the trigger's
`kworkflow.dev/authored-by` label still names the agent. It then pins that Workflow version
(`approval.go:Activities.Settle`). A live trigger runs a marked Workflow only at its pinned
version, whoever owns the trigger (`internal/compiler/compiler.go:CheckApproved`). A live
trigger with a `kworkflow.dev/authored-by` label runs only a Workflow with the same label
value. So an agent's trigger runs no other agent's Workflow, and no person's Workflow, whose
`humanPolicies` the admission policy never checked. Tests:
`TestSettleSetsLiveOnlyTheApprovedWorkflow`, `TestATriggerOfAnotherAuthorRunsNoAgentWorkflowWithoutAPin`
(`internal/authoring`), `TestCheckApproved` (`internal/compiler`). The task shows the approver
the Workflow spec and the trigger spec that the approval pins, as the apply wrote them, with
each Unicode format character written as `<U+XXXX>` (`approval.go:shownSpec`). `Check`
refuses a spec over 16 KiB as shown, so `compileWorkflow` reports it and `applyWorkflow`
writes nothing and opens no approval. The approver never sees part of a spec. The inbox page
shows the specs as wrapped text, not HTML, with multi-line strings on their own lines
(`internal/inbox/ui.html`). Tests: `TestDirectMode` (`the approval shows the specs it pins`,
`a spec too long to show in full is refused, and nothing lands`, `a spec under the limit is
shown in full, with format characters made visible`).

With `authoring.autoApprove`, `Submit` sets the trigger live at once and logs an audit line.
The admission policy's lists of agents, event sources and assignees stand in for the
approval. A per-agent limit on live triggers applies, and a minimum interval that each trigger's
schedules keep together. Tools
still wait for a person. Test: `TestDirectModeAutoApprove` (envtest). The chart refuses
direct mode, with or without `autoApprove`, unless the policy is on
(`templates/authoring.yaml`). The binary checks too, on every `compileWorkflow` and
`applyWorkflow`. It dry-runs the trigger without its `kworkflow.dev/authored-by` label,
which the policy refuses, and refuses the change unless the API server answers with that
refusal. So a binary run outside the chart, or with the policy deleted or bound to another
namespace, sets nothing live (`submit.go:directApply.checkPolicy`). An apply that passed the
check before someone removed the policy still lands. Test:
`TestAutoApproveNeedsTheAdmissionPolicy` (envtest).

The authoring ServiceAccount has a Role in the authoring namespace that writes Workflows,
WorkflowTriggers and `RemoteMCPServer`s, reads Agents, AgentTemplates and Harnesses, and may
`get` and `patch` `workflowtriggers/status` to record an approval's outcome. A ClusterRole lets it `get` every `ModelConfig` and `RemoteMCPServer` in the cluster, so it can
check an agent that uses one from another namespace. It has no access to Secrets
(`templates/authoring.yaml`, Role and ClusterRole `<release>-authoring`). Test: `TestDirectMode`
(envtest).

The worker runs the approvals and carries out each decision
(`internal/authoring/approval.go:Settle`, `CreateTool`). Its Role `<release>-worker-approvals`
in the authoring namespace lets it `get` Workflows, `get` and `patch` WorkflowTriggers and
`workflowtriggers/status`, and `get`, `create` and `patch` `RemoteMCPServer`s. It can't
create or delete a Workflow or a trigger. The chart binds this Role only with
`authoring.enabled` (`templates/authoring.yaml`). Tests: `TestTheWorkerChangesOnlyWhatAnAgentAuthored`,
`TestDirectMode` and `TestSettleSetsLiveOnlyTheApprovedWorkflow` (envtest), which settle as
the worker. The Role alone would let the worker set a person's trigger live or create any
`RemoteMCPServer` in the namespace. The admission policy below limits it to agent-authored
objects, so the chart refuses `authoring.enabled` without `authoring.policy.enabled`
(`helm unittest`, `TestChartRefusesDirectModeWithoutThePolicy`). The worker also refuses an
approval for a namespace other than its `--namespace` (`TestActivitiesRefuseAnotherNamespace`).

### GitOps mode

`proposeWorkflow` and `proposeTool` open a pull request with the token from the
`authoring.gitops.tokenSecret` Secret (`internal/authoring/gitops.go`). A merged pull request
is the gate, and the GitOps tool applies the files with its own identity. The GitOps
ServiceAccount has no Role and mounts no token (`templates/authoring-gitops.yaml`). The GitHub
token can push to any branch it reaches, so branch protection is the real gate
([GitHub access](github-access.md)). Tests: `TestGitOpsMode`, `TestGitOpsModeTools`.

### Tools an agent adds

`applyTool` and `proposeTool` take one `RemoteMCPServer`. The server decodes it strictly into
`description`, `protocol`, `url`, `timeout`, `sseReadTimeout` and `terminateOnClose`, and refuses
every other field. The URL must be `http` or `https` on a host in `authoring.policy.toolHosts`,
with no userinfo (`internal/authoring/tool.go`). So an agent can add only servers that need no
credential, and none at all with the chart default `toolHosts: []`. A direct-mode tool exists
only after a person approves it (`approval.go:ToolApproval`). Tests: `TestParseToolRefuses`,
`TestToolApprovalCreatesOnlyOnApproval`.

### The admission policy

`authoring.policy.enabled` installs a ValidatingAdmissionPolicy for the authoring namespace
(`templates/authoring-policy.yaml`). Direct mode needs it. On CREATE and UPDATE of a labelled Workflow, WorkflowTrigger
or `RemoteMCPServer`, and on every write by the direct-mode ServiceAccount or the worker, it
checks these rules:

- The direct-mode ServiceAccount and the worker write only labelled objects.
- Every agent a Workflow runs, at any depth and as a reminder notifier, is in
  `authoring.policy.agents`.
- Every event source a trigger or a `waitEvent` names is in `authoring.policy.eventSources`.
- A trigger's `workflowRef` names the Workflow with the trigger's own name, as the authoring
  server's bundles do.
- Every user and group a Workflow's `humanPolicies`, `conversation.allowedSenders` and
  `allowedStarters` name is in `authoring.policy.assignees`. So with the default empty lists,
  an authored Workflow has no `humanPolicies`, and its `allowedSenders` and `allowedStarters`
  name no user or group.
- No Workflow has a [`workflow` step](#who-may-call-a-workflow), at any depth. These rules check
  the agents and people of the Workflow being written, not those of one it would call.
- A `RemoteMCPServer` URL is on an allowed host, and the object sets none of the credential
  fields.
- Without auto-approve, the direct-mode ServiceAccount writes triggers suspended, on CREATE
  and on UPDATE. Only the worker sets a trigger live, after a person approves it.
- Every Workflow the direct-mode ServiceAccount writes keeps the
  `kworkflow.dev/approval-gated` annotation. Without that mark, a live trigger runs any
  version of the Workflow, not only the one a person approved.

Test: `TestTheAuthoringServiceAccountCannotGetPastApproval` (envtest).

A second policy, `<release>-authoring-owned`, refuses every UPDATE, DELETE and status write by
the direct-mode ServiceAccount or the worker to a Workflow, WorkflowTrigger or
`RemoteMCPServer` that lacks the label. It also refuses their updates that change which
agent the label names. That keeps both away from objects people wrote. Every agent writes as that
one ServiceAccount, so the policy can't tell which agent sends a write. The server keeps one
agent away from another agent's objects, with the policy or without it:

- `owned()` in `internal/authoring/submit.go` refuses a name that another author holds.
- `write()` in the same file creates an object only while the name is free. It updates an
  object only while the object has the UID that `owned()` read. `dryWrite()`, the dry run
  that `Submit()` and `SubmitTool()` send before they write or open an approval, checks the
  same.
- `Delete()` and `DeleteTool()` send that UID as a delete precondition.
- When an apply creates the Workflow and then fails before the agent has a trigger under the
  name, it deletes that Workflow. Otherwise another agent's trigger could name it, and
  neither agent could delete the name. The apply keeps the Workflow when its spec, labels or
  annotations changed after the apply wrote them, so it doesn't delete what a person took
  over. The server runs one apply per agent at a time, so an agent's retry doesn't lose its
  Workflow to the cleanup of the apply before it. Tests:
  `TestAWatchSplitBetweenTwoAgentsCannotHappen`, `TestAFailedApplyTakesBackItsWorkflow`,
  `TestAFailedApplyKeepsAWorkflowAPersonTookOver` and
  `TestARetryWhileTemporalIsSlowKeepsItsWorkflow`. Four cases can still leave that split:
  - The server stops between the two writes.
  - The delete fails. The error tells the agent to call `deleteWorkflow`, and when to ask a
    person.
  - The API server creates the Workflow but the server gets an error instead of the answer.
  - Two authoring servers run applies of one agent at once, such as an old pod that drains
    during a rollout. An accepted apply can then lose its Workflow too, and applying again
    fixes that.
- When the API server refuses a write or a delete because another agent took the name
  meanwhile, the server returns the same `ErrNotYours` error that `owned()` returns. An
  approved tool whose name another agent took that way isn't created, and its approval ends.

Tests: `TestDirectModeAutoApprove`,
`TestAdmissionOfAuthoredObjects`, `TestAdmissionWithNoAssignees`,
`TestTheWorkerChangesOnlyWhatAnAgentAuthored`, the subtest of
`TestDirectMode` on objects no agent authored, and the tests in
`internal/authoring/ownership_race_test.go` (envtest).

## Temporal and the payload codec

Every process connects to one Temporal namespace, `kworkflow` by default
(`cmd/kworkflow/main.go:commonFlags.temporal`), which the chart sets from
`temporal.namespace`. By default the connection is plaintext with no client credentials. The chart's `temporal.tls` and `temporal.apiKey` values turn on
TLS, a client certificate, or an API key, as [Temporal TLS](operations.md#temporal-tls)
describes. Test: `TestTemporalMutualTLS`.

Only Temporal checks who its clients are, and nothing in kworkflow narrows what a
client may do. So any client that Temporal accepts is fully trusted. It can read and write
every run of every tenant, and read search attributes, workflow IDs and failure messages in
plain text. It can also run a suspended trigger's Schedule, which the controller keeps paused with
the Workflow's newest definition even when no person approved it. Temporal runs a manual
trigger or a backfill on a paused Schedule. Its `respond` update can't answer a human task in someone's name, because a task
accepts only a response the server signed, as [Response signing](operations.md#response-signing)
describes. Test: `TestOnlyTheServersSignedResponsesDecideATask`. But Temporal doesn't tell
workers from other clients. A client can poll the worker's task queue and run its own code
for a task or any other workflow, and so decide the task without a response. The chart's
[Temporal proxy](operations.md#let-only-the-worker-poll) lets only the worker's certificate
poll or answer tasks. It's off by default. Either way, turn on mutual TLS, and give
certificates only to kworkflow, Temporal's own services and its UI, and people who may
act as anyone.
[Who can decide tasks through Temporal](operations.md#who-can-decide-tasks-through-temporal)
lists this and the other mitigations. Temporal's authorizer and claim mapper can limit a
client to some namespaces or to reading. Temporal's default is no authorizer and no claim
mapper, so it allows every call. The chart configures neither.

`--payload-keys-dir` turns on payload encryption with one key ring for every process and tenant.
It covers inputs, outputs, conversation memos and task memos, including each task's initiator.
Search attributes, workflow IDs and failure messages stay plain text. The server serves
`/codec/` to decrypt payloads for Temporal's UI and CLI. It authenticates the caller as the
inbox does, and allows only `server.codecAccess` (`internal/encryption/encryption.go:Handler`, `inbox.go:Inbox.Authorize`).
Test: `TestHandler`.

## Trust boundaries

This diagram shows which process holds which credential, in which namespace, as the chart
mounts them (`templates/_helpers.tpl`, `server.yaml`, `worker.yaml`, `controller.yaml`,
`authoring.yaml`, `authoring-gitops.yaml`, `tools.yaml`, `tenancy.yaml`). A credential marked "if set"
exists only when its chart value is set. The NetworkPolicy is
[`examples/temporal-network-policy`](../examples/temporal-network-policy/network-policy.yaml),
which the chart doesn't install. The dotted edges are
open while the
[Temporal proxy](operations.md#let-only-the-worker-poll) is off, the default.

```mermaid
flowchart TB
	subgraph release["Release namespace"]
		server["server<br/>response signing private key, inbox tokens"]
		worker["worker<br/>response public keys, kagent token,<br/>notify webhook URL if set"]
		controller["controller<br/>status writes"]
		authoring["authoring<br/>agent token file or actor JWT trust bundle"]
		gitops["authoring-gitops<br/>GitHub token, agent token file or actor JWT trust bundle,<br/>no ServiceAccount token"]
		tools["tools, if enabled<br/>the listed MCP servers' credentials,<br/>no access to Temporal"]
		common[("Also in server, worker, controller and authoring<br/>ServiceAccount token, payload key ring if set,<br/>S3 credentials if set")]
		cert[("Temporal client certificate or API key if set,<br/>the same one in every process")]
	end
	authored[("authoring.namespace, the release namespace by default<br/>Workflows, WorkflowTriggers, RemoteMCPServers")]
	subgraph served["Each namespace in server.namespaces"]
		secrets[("EventSources and their<br/>secretRef and credentialsRef Secrets")]
		invoker["Invoker ServiceAccount, with tenancy.<br/>Other namespaces have none"]
	end
	subgraph temporalNs["Temporal's namespace"]
		policy{{"NetworkPolicy on the frontend"}}
		frontend["Temporal frontend"]
		queue[("Task queue kagent-workflows")]
	end
	subgraph kagentNs["kagent's namespace"]
		a2a["kagent A2A gateway"]
	end
	authoring -- "writes, through its Role" --> authored
	server -- "get, through its Role" --> secrets
	worker -- "TokenRequest" --> invoker
	worker -- "calls a listed tool,<br/>token for kworkflow-tools" --> tools
	worker -- "its own token or the invoker's" --> a2a
	release -- "every process, rpc port,<br/>if the namespace is named kworkflow<br/>and the pod has the label" --> policy
	policy --> frontend
	frontend -- "the worker polls and decides tasks" --> queue
	others(["Other clients the policy admits<br/>any labeled pod in the release namespace,<br/>Temporal web and admintools,<br/>with mutual TLS, any holder of the shared certificate"]) -. "poll and decide tasks if the frontend accepts them<br/>while the Temporal proxy is off, issue 295" .-> policy
	cert -. "any holder the policy admits<br/>can poll as the worker" .-> frontend
```

The server signs each answer with the private key, and the worker decides a task only on an
answer one of its public keys verifies. See [Response signing](operations.md#response-signing).
A client that polls the task queue never sends an answer, so the signature doesn't stop it.

The example policy admits pods labeled `app.kubernetes.io/name: kworkflow` from the
namespace named `kworkflow` exactly. A release in another namespace must change its
`namespaceSelector`. The policy also admits Temporal's web and admintools pods on the rpc
port. So with the policy on, these clients can still poll the task queue as the worker:

- Any pod in the release namespace that carries the label, when Temporal doesn't require a
  client certificate.
- Anything running in Temporal's web or admintools pods, which the policy admits on rpc.
- With mutual TLS on, any process that holds a client certificate the frontend accepts. By
  default every kworkflow process mounts the same one.
  [A client certificate per process](operations.md#a-client-certificate-per-process) gives
  each its own. Without the [Temporal proxy](operations.md#let-only-the-worker-poll), any of
  them can still poll.

[Who can decide tasks through Temporal](operations.md#who-can-decide-tasks-through-temporal)
lists the mitigations.

With tenancy on, the chart creates an invoker only in each namespace in `server.namespaces`,
so the worker can't mint a token for a run in any other namespace
([tenancy](tenancy.md)).

## The chart's RBAC

| ServiceAccount | Grants |
|---|---|
| `<release>-controller` | ClusterRole: `get`, `list` and `watch` Workflows, WorkflowTriggers and EventSources, update WorkflowTriggers for the finalizer, and write both status subresources, in every namespace. Before it changes a trigger's schedules, the controller reads the trigger's Workflow from the API server with `get`. Without `get` on Workflows, the trigger reports `Compiled` as `Unknown` with reason `WorkflowReadRefused`, its schedules keep their last definition, and `suspend: true` still pauses them. A Role in the release namespace to `get` and `update` the Lease `<release>-controller`, which elects one controller to reconcile, to `create` Leases, to record its events, and to `list` and `watch` the Person records (`templates/controller.yaml`) |
| `<release>-server` | ClusterRoleBinding to `system:auth-delegator` for TokenReview and SubjectAccessReview, at event ingress and in the inbox. ClusterRoleBinding to `system:service-account-issuer-discovery` to read the ServiceAccount signing keys. In each namespace in `server.namespaces`, a Role to read and watch Workflows, EventSources and WorkflowTriggers, patch `eventsources/status`, `get` any Secret, and `get` kagent Agents, to check that the agent a conversation names exists (`templates/server.yaml`). In the release namespace, a Role to `get`, `list` and `watch` [`people`](#people-and-their-records) and `update` `people/status`, and nothing else on them (`templates/server-people.yaml`). When `server.namespaces` is empty, a ClusterRole instead, to `get` Secrets and Agents and read and watch Workflows, EventSources and WorkflowTriggers in every namespace. Its pod alone mounts the response signing key from `responseSigning.secret`. Besides `<release>-tools`, no other ServiceAccount here may read Secrets |
| `<release>-worker` | ClusterRole: `get` Agents, AgentTemplates, Harnesses, ModelConfigs and RemoteMCPServers in every namespace, for the `tokenPassthrough` check. In each namespace in `server.namespaces`, a Role to `get` Workflows, or the ClusterRole when that list is empty. A [called run](#who-may-call-a-workflow) reads its Workflow with that grant. The pod always mounts its API token, and a projected token for kagent (`templates/worker.yaml`). With tenancy, a Role in each served namespace to `create` `serviceaccounts/token` for the invoker only (`templates/tenancy.yaml`) |
| `<release>-slack` | ClusterRole: `impersonate` in the inbox on the readers in `slack.channels` and their groups [for reading](#a-grant-for-reading), and on `chataccounts` named `slack`, for everyone whose [record lists a Slack account](#a-slack-account-and-its-record). And `create` on `chatevents` in the inbox for the channels that the config names. A second ClusterRole to `create` TokenReviews and `get` `/openid/v1/jwks`. See [who may call the Slack bridge](#who-may-call-the-slack-bridge) (`templates/slack.yaml`) |
| `<release>-tools`, with `tools.enabled` | In each namespace that `tools.servers` names, a Role to `get` the RemoteMCPServers and Secrets it lists, by name. A ClusterRole to `create` TokenReviews and `get` `/openid/v1/jwks`. See [who may have a tool called](#who-may-have-a-tool-called) (`templates/tools.yaml`) |
| The invoker, `tenancy.invokerServiceAccount` | None. It exists to be the caller kagent sees (`templates/tenancy.yaml`) |
| `<release>-authoring` | A Role in the authoring namespace that writes Workflows, WorkflowTriggers and `RemoteMCPServer`s and patches `workflowtriggers/status`, and a ClusterRole to `get` ModelConfigs and RemoteMCPServers. See [direct mode](#direct-mode) (`templates/authoring.yaml`) |
| `<release>-authoring-gitops` | None, and no token mounted (`templates/authoring-gitops.yaml`) |

The chart also installs the credentials policy (`templates/credentials-policy.yaml`), on by
default, and the optional authoring policy (`templates/authoring-policy.yaml`). It creates
nothing in Temporal and no Role for kagent.

## Findings

"Proven" means a test or a throwaway test showed the behavior. "Read" means the finding comes from reading the code.

### Fixed findings

| Gap |
|---|
| The `genericHMAC` profile trusted unsigned headers for the type, the initiator and the ID |
| The `github` profile trusted the unsigned delivery and event headers |
| `excludeInitiator` compared names from different systems as plain strings |
| The OIDC username was taken without `email_verified` or an issuer prefix |
| OIDC groups reached the tenancy check unprefixed, so an IdP group named `system:masters` passed |
| An agent step could forward the worker's or invoker's token through `tokenPassthrough` |
| A `credentialsRef` could send any Secret's username and password to a server the source's author chose |
| `run.initiator` recorded neither its source nor whether it was verified |
| The authoring admission policy didn't check `humanPolicies` or cover DELETE, so an auto-approved Workflow sent approvals to whoever the agent named |
| A trigger approval showed only `Set <name> live?` |
| `--auto-approve` set triggers live without the admission policy outside the chart |
| A labelled trigger could run a person's unlabelled Workflow of the same name, whose `humanPolicies` the admission policy never checked |
| Temporal connections couldn't use TLS or client authentication, so anything that reached the frontend read every tenant's runs and could answer any task as anyone. TLS stays opt-in |
| A webhook or direct `secretRef` could name any Secret in the namespace, so a person who may write EventSources but not read Secrets could test guesses against it |
| A task accepted any `Responder` that reached it through Temporal, so any client Temporal accepts could forge an approval or answer. The server now signs each response, and a task refuses one without the signature |
| Behind a login proxy that keeps a cookie, a page of another site or subdomain could answer a task or start a run as the person who opened it, with its own request or with the inbox's page in a frame. The inbox now refuses such a request, and no other site may frame the page |
| Static inbox tokens skipped the `system:` rule, so the token file could give a user the group `system:masters` for the runs-list check |
| Any client Temporal accepts could poll the worker's task queue, and so decide a human task, or any step, with code of its own. The chart's [Temporal proxy](operations.md#let-only-the-worker-poll) now lets only the worker's certificate poll or answer tasks, or call `OperatorService` and `AdminService`. The proxy stays opt-in, and the frontend needs a NetworkPolicy that admits only the proxy |

### Open

| Finding | Evidence | Issue |
|---|---|---|
| Failure messages stay plain text with encryption on, and authoring `listRuns` and `runStatus` return them, including an earlier Workflow's under a reused name in GitOps mode | Read | [#7](https://github.com/kworkflow-dev/kworkflow/issues/7), p2 |
| Another sender can take a direct event's ID first, and a GitHub delivery can be replayed after Temporal's retention | Read | [#1](https://github.com/kworkflow-dev/kworkflow/issues/1), p1 |

### Decisions needed

Each of these is a property of the design rather than a bug. Each needs a decision from the
project's owner, either to accept the risk or to open an issue. None is accepted yet.

- **Agent sessions and memory are shared per invoker.** kagent keys them by caller, and the
  caller is the namespace's invoker, or the worker for every namespace when tenancy is off.
  Everyone whose runs reach a namespace shares them. [Tenancy](tenancy.md) describes this as
  per-tenant isolation. Per-person keys need per-person invocation
  or a kagent change. Read.
- **One Temporal namespace and one key ring hold every tenant's data.** Anyone in
  `server.codecAccess` can decrypt every tenant's payloads. Read, plus `TestHandler`.
- **Tasks follow assignment, not namespace.** A Workflow's author can name any user or group,
  who then sees and answers the task without any RBAC in its namespace. Tenancy gates only the
  runs list and the run endpoint. Read.
- **With tenancy off, the default, every inbox user sees every run's ID, status and start
  time**, and through `GET /v1/runs/{namespace}/{id}` the state of each of its steps, its
  Workflow's step descriptions, whether each approval was approved, failed step and failure type. Read, plus `TestListRuns`.
- **The worker and authoring ClusterRoles read kagent objects in every namespace**, and the
  server may `get` every Secret in each served namespace. Read from the chart.
- **The `tokenPassthrough` check has windows.** [Operations](operations.md#agent-forwards-token)
  describes one, in which removing `tokenPassthrough` can let a session reach the old revision. Two more
  windows are read only and undocumented. Turning `tokenPassthrough` on between the check and
  the send could let one opening through. kagent's install-wide token propagation
  ([tenancy](tenancy.md)) is invisible to the check.
