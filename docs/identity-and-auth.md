# Hardening identity and auth for MCP calls

Status: design, proposed 2026-11-25. The fixes it first asked for are built. The three
modes are not built. Tool steps are not built either, and this design assumes they land.
Work items are at the end.

Every MCP call a workflow makes, from an agent step or from a tool step, should use one of
three auth modes:

- **App identity.** The workflow or its namespace acts as itself. The server's audit log
  names the app.
- **On behalf of a person.** The person consents once, and kworkflow stores and
  refreshes their token. The server's audit log names the person.
- **IdP-issued.** The person's identity provider decides by policy which servers the person
  may use. The client trades an identity assertion for an access token through ID-JAG,
  which MCP calls Enterprise-Managed Authorization.

This page sets the rules all three modes share, then describes each mode. It also covers
how an agent adds an authenticated MCP server without handling a credential, where
per-person tokens are stored, and how a person connects an account from the inbox or from
an MCP client such as Claude Code.

[Authentication and authorization](auth.md) describes the code as it is, and this page
doesn't repeat it. Its [findings](auth.md#findings) are the starting point.
[#37](https://github.com/kworkflow-dev/kworkflow/issues/37) tracks a decision on each design
risk in its [Decisions needed](auth.md#decisions-needed) list.

Versions read: kagent v1.0.1 (`558e3d76`) and kagent main (`68b2d197`, 2026-11-24), the MCP
specification 2025-11-25 and 2026-07-28, the Go MCP SDK v1.8.0, the version in `go.mod`
on 2026-12-07, and Coder v2.38. The claims about kworkflow describe the code on
2026-12-07. kworkflow is tested against kagent 1.1.0, and 1.0.x is supported. A check of
v1.1.0 (`52af2d3`) on 2026-12-18 found two changes to what this page cites: `kagent install`
has Substrate sign actor JWTs with ES384 instead of ES256, which kworkflow accepts, and
kagent relays MCP URL elicitation, described below. That check did not re-verify the
kagent line numbers on this page.

## Summary of the proposal

- **A run records who its initiator is and which system verified the name.** `run.initiator`
  and `run.initiatorSystem` already do this. Modes that act for a person run only for
  a verified principal.
- **Each `RemoteMCPServer` declares its mode,** and each step says which mode it expects.
  The compiler checks the two against each other. At run time no call falls back to another
  mode.
- **App identity is the default for both step kinds.** It covers static headers, OAuth
  client credentials, a GitHub App installation token, and kagent's actor JWT. Token
  passthrough is refused, because in a workflow the token it forwards is the worker's or
  the invoker's.
- **Acting for a person uses delegated OAuth now**, with a "connect your account"
  inbox task for consent. A server's own "on behalf of" argument, such as Coder's `user`,
  is a weaker form of app identity, not of this mode.
- **ID-JAG replaces per-server consent where both the IdP and the server support it.**
  Today neither Pocket ID nor Coder does.
- **Per-person tokens live in a token vault, never in Temporal.** OpenBao or Vault is the
  target, behind a small `TokenStore` interface.
- **An agent can propose an authenticated server without seeing a credential.** For the two
  person modes, each person connects their own account. For app identity, a person binds
  the credential during approval.
- **Our own MCP server can start a connection.** A `connectAccount` tool and the person's
  open `connect` tasks reach the person through MCP URL elicitation, with the URL in the
  tool result as a fallback.

## How kagent authenticates an agent's MCP servers

auth.md stops at our boundary. This section is kagent's side, which every mode has to work
with for agent steps.

kagent v1.0.1 and v1.1.0 run agents as Substrate Actors. Outbound traffic goes through
Substrate's egress gateway, which intercepts HTTPS and injects credentials, so the agent
runtime sees only a placeholder value (kagent `go/core/internal/translator/credentials.go:22`,
`docs/architecture/credential-injection.md`). Substrate v1.0.0's chart runs that gateway
as agentgateway v1.7.0 (`charts/substrate/values.yaml:250`), but configures only
credential injection, not agentgateway's own OAuth or ID-JAG features. A `RemoteMCPServer`
(`go/api/v1alpha3/remotemcpserver_types.go`) has these auth fields:

| Field | What happens at run time |
|---|---|
| `headersFrom` | Literal and ConfigMap values go into the agent's config. The egress gateway injects Secret values on requests to that exact origin, so the runtime never sees them. Secrets resolve in the `RemoteMCPServer`'s namespace |
| `tokenPassthrough` | The runtime sets `Authorization: Bearer <the A2A caller's own verified token>` on every request to the server (`go/core/pkg/auth/credential.go:48-65`, `go/adk/pkg/mcp/registry.go:363-369`). Go ADK only |
| `actorJwt` | The egress gateway mints a JWT for the executing Actor, the agent, not the caller, and injects it |
| `allowedNamespaces` | Which namespaces' Agents may reference the server. The default is the same namespace only |

A controller-wide setting, `runtimeDefaults.tokenPropagation`, forwards the caller's
`Authorization` and `X-User-Id` to every MCP server, and with an STS URL set does an RFC
8693 token exchange per request (`go/adk/pkg/mcp/registry.go:329-344`).

kagent has no MCP OAuth client. It does no Protected Resource Metadata discovery and no
PKCE, and it has no per-user token store. In v1.0.1 its MCP client declares no elicitation
support, and no kagent code sets the A2A `auth-required` state. v1.1.0 relays an MCP
server's URL elicitation, such as a sign-in link, from the Harness runtimes
([#3500](https://github.com/kagent-dev/kagent/pull/3500),
[#3884](https://github.com/kagent-dev/kagent/pull/3884)). The task pauses as `auth-required`,
or as a tool approval whose tool carries `url_elicitation`. kworkflow can't show the URL,
so either pause fails the step with `UnanswerablePause`. kagent closed
[#2326](https://github.com/kagent-dev/kagent/issues/2326), a request for per-user OAuth to MCP
servers, as not planned on 2026-12-07, so an agent step can use app identity only. A workflow
that needs to act as the person would need a tool step for that call.

## Rules every mode shares

### A verified principal

The gateway already records who the initiator is and which system verified the name.
A workflow reads them as
`run.initiator` and `run.initiatorSystem` (`internal/gateway/gateway.go:Gateway.target`,
`internal/engine/run.go:interpret`). [`run.initiator`](auth.md#runinitiator) lists the
value for each source. This design keeps that shape and adds one system, for runs that a
signed-in person starts.

| Source | `run.initiatorSystem` | `run.initiator` | Built |
|---|---|---|---|
| GitHub profile | `github` | `sender.login` | Yes |
| Direct source, Kubernetes token | `kubernetes` | The TokenReview username | Yes |
| A run started by a person through the inbox, or by a bridge for them | `inbox` | The inbox user name | Yes, through `POST /v1/runs/{namespace}/{workflow}`. The earlier plan named the OIDC issuer and `sub` here |
| A run started by a person through our MCP server | The OIDC issuer | `sub` | No. No such run exists yet |
| `genericHMAC` profile, shared-token direct source, JetStream, Kafka | Empty | What the sender wrote, or empty | Yes |
| `alertmanager` profile | Empty | Empty | Yes |
| Schedule | Empty | Empty | Yes |

An empty system with a non-empty initiator means the name is unverified. The `genericHMAC`
signature covers the initiator,
but it proves only that the key holder wrote it. In Go, the person modes key a grant by a
`Principal`, built from the two fields:

```go
type Principal struct {
	System  string // run.initiatorSystem
	Subject string // run.initiator
}
```

### One identity map

A GitHub login, a Kubernetes username, an OIDC subject, a Coder username and a Slack user
ID differ for one person. The person modes and separation of duties both need to know when
two of them are the same person.

The simplest map uses one IdP everywhere. People sign in to the inbox, our MCP server,
Coder and the Slack bridge through it.

The inbox already maps one way, from a signed-in person to their accounts in other systems.
`server.oidc.accountClaims` names the ID token claim that holds the person's GitHub login, their GitHub user ID or their
Kubernetes username, and a static token can list `accounts` (`internal/inbox/oidc.go`,
`internal/inbox/inbox.go:LoadTokens`). A [Person record](auth.md#people-and-their-records) ties a
sign-in, Slack accounts and a GitHub user ID to one person. `excludeInitiator` compares the run's initiator with
the responder's account in the initiator's system, and fails closed when the inbox can't
tell them apart
(`internal/engine/humantask.go:InitiatorRefusal`).

The person modes need the other direction. A run caused by GitHub has a GitHub login, and
the step has to find the IdP subject whose grants the vault holds, when that person is not
signed in. The `connect` flow can record the link from the same claim when the person
connects an account. A principal that maps to no IdP subject gets no person credentials.

### A declared mode, checked by the compiler

kagent's `RemoteMCPServer` schema is not ours to extend, so the server's owner declares the
mode with an annotation:

```yaml
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata:
  name: coder
  annotations:
    kworkflow.dev/auth: delegated    # none, app, delegated or idp
```

Once tool steps exist, a tool step names the kind of credential it expects:

```yaml
- name: workspace
  tool:
    serverRef: { name: coder }
    name: coder_create_workspace
    credentials: person               # app, the default, or person
```

`credentials: person` accepts a `delegated` or an `idp` server. Which of the two a server
uses is the server's business, so a workflow doesn't change when its server moves from
delegated OAuth to ID-JAG.

| Step asks for | Server declares | Server spec | Result |
|---|---|---|---|
| `app` | `app` | Has `headersFrom`, or the namespace holds an app grant for the server's authorization server | Compiles |
| `app` | `app` | Neither | Refused. The server declares a credential it doesn't have |
| `app` | `none` | No `headersFrom` | Compiles |
| `person` | `delegated` | The namespace holds an OAuth client registration for the server's authorization server | Compiles |
| `person` | `idp` | The namespace holds an IdP client registration that may request ID-JAGs | Compiles |
| `person` | `app` or `none` | Any | Refused. The server is not set up for a person |
| Any | Not declared | Any | Compiles as today, with a warning in the `Compiled` condition |
| Any | Any | `tokenPassthrough` or `actorJwt` | Refused for tool steps |

An agent step's mode comes from its Agent's MCP bindings. Two checks already read the
Agent and everything it binds, and refuse an Agent that would forward the worker's or the
invoker's token through `tokenPassthrough`. The
worker checks before each send that carries a token
(`internal/kagent/client.go:Client.refuseForwarding`). In direct mode, the authoring server
checks when an agent compiles or applies a Workflow (`internal/authoring/gated.go:checkAgents`).
Both checks should also refuse an Agent that binds a `delegated` or `idp` server, because
kagent can't act for a person. In GitOps mode, `gitOps.Check` doesn't call `checkAgents`,
so the authoring server doesn't check the Agents of a Workflow that an agent proposes.
`internal/compiler` doesn't read Agents either. For a Workflow that a person applies or a
GitOps merge applies, only the worker checks, at run time.

Both checks read only the `RemoteMCPServer` and `ModelConfig` specs an Agent binds
(`internal/kagent/agents.go:Agent.Forwarding`). They can't see kagent's `tokenPropagation`,
which also forwards a token. How a workflow should treat an Agent that sets
`tokenPropagation` is an open gap in this design.

The compiler checks the annotation against the step and never takes a credential from it.
The credential always comes from the spec, a Secret, or the token vault.

### No fallback at run time

The tools Deployment checks what the server actually does:

- An `app` or `none` call that gets 401 with a `WWW-Authenticate` `resource_metadata`
  fails with "the server asks for OAuth, but declares `app`". It tries no other credential.
- A `person` call reads the server's Protected Resource Metadata and checks that its
  authorization server matches the one the stored grant came from. The MCP spec requires
  this, because a token must be issued for the server it goes to.
- A `person` call fails before any token is read when `run.initiatorSystem` is empty, so
  the principal is unverified or there is none.
- A `person` call never falls back to the app credential, and an `app` call never borrows a
  person's token.

### Leakage rules

| Rule | Today | Checked |
|---|---|---|
| A workflow references agents, sources and policies in its own namespace only | Built. A step names an agent or a source by name only (`api/v1alpha1/types.go:LocalRef`), and the compiler pairs the name with the Workflow's namespace (`internal/compiler/compiler.go:Compile`) | Compile |
| A tool step references a `RemoteMCPServer` in its own namespace only, and refuses one whose `allowedNamespaces` reaches other namespaces | New, with tool steps | Compile |
| The tools Deployment reads a namespace's servers, Secrets and vault entries with that namespace's identity | New, with tool steps | Run |
| An agent step whose Agent, or a subagent of it, binds a `tokenPassthrough` server or `ModelConfig` fails | Built | Run, at each send that carries a token. Also at compile and apply, for a Workflow an agent submits in direct mode |
| `credentials: person` refuses a run whose `run.initiatorSystem` is empty | New | Run |
| A person's token is looked up by the run's principal and the server's authorization server, never by a name in the workflow's input | New | Run |
| A `connect` task is assigned to the principal only, not to the step's policy | New | Run |
| A step that used a person's credential marks its output as that person's. Such output may appear only in tasks assigned to that person, and may not go to an agent step, whose memory the whole namespace shares | New | Compile, for steps that read the output, and run, for tasks |
| `excludeInitiator` compares the initiator with the responder's account in the initiator's system, not raw strings, and fails closed when it can't | Built | Run. The controller also marks a trigger whose sources can't name an inbox user with `SeparationOfDutiesUnenforced` |
| An agent-authored workflow may not use `credentials: person` until a person approves the trigger with that shown | New | Admission |
| Tokens and secrets never enter a workflow payload or history | New. See [the token vault](#the-token-vault) | Code review, and a test that scans history |

The output rule is the one that keeps a shared workflow from leaking. Without it, a step
that reads one person's private repository could feed an agent whose memory the next
person's run searches. The compiler can trace `steps.<name>.output` through expressions,
because every reference is a CEL identifier it already parses.

### Which rules apply to which mode

| Rule | App identity | On behalf of a person | IdP-issued |
|---|---|---|---|
| Verified principal | Not needed for the call. `excludeInitiator` still needs it | Required | Required |
| Declared mode, checked by the compiler | Yes | Yes | Yes |
| No fallback | Yes | Yes | Yes |
| Output rule | No. The output belongs to the namespace | Yes | Yes |
| `connect` task | Never. A person binds the credential at setup | When the person has no grant for the server's authorization server, or the grant stops working | Once, for the IdP grant. Never per server |
| Token vault | Optional, as a backend for the Secret | One refresh token per person and authorization server | One IdP refresh token per person |

## Mode 1: app identity

The workflow or its namespace acts as itself. Every run in the namespace, and every person
who triggers a shared workflow, gets the same access. The server's audit log names the
app. This is the default for both step kinds.

| Variant | Agent steps | Tool steps | Where the secret lives |
|---|---|---|---|
| Static header, `headersFrom` | Yes. The egress gateway injects it | Yes. The tools Deployment reads the Secret with the namespace's identity | A Secret in the server's namespace |
| OAuth client credentials | No. kagent has no OAuth client | Yes. The tools Deployment gets an access token from the authorization server and caches it in memory | The client secret, in a Secret or the vault |
| GitHub App installation token | Only as a static header someone refreshes | Yes. The tools Deployment signs a JWT with the App's key and exchanges it for an installation token that lasts an hour | The App's private key. See open question 6 |
| kagent actor JWT | Yes. Names the agent, not a person | No. A tool step has no actor | Nowhere. The egress gateway mints it |
| Token passthrough | Refused. It forwards the invoker's or the worker's token | Refused. A tool step has no caller token | Not applicable |

A server's own "on behalf of" argument belongs here. `coder_create_workspace` takes `user`,
so one Coder token can create a workspace that `run.initiator` owns. The call is still the
app's, and Coder's audit log names the token. The server trusts whatever name the caller
passes. Use it only with a verified principal, and only where the app credential is already
allowed to act for everyone. It is the weakest way to act for a person, and the compiler
can't check it, because the person is a tool argument like any other.

## Mode 2: on behalf of a person, through delegated OAuth

The person consents once per authorization server. kworkflow stores their refresh
token and calls the server as them. The server's audit log names the person, and the
server applies the person's own permissions.

The flow is the MCP authorization flow (MCP 2026-07-28, `basic/authorization`):

1. The tools Deployment calls the server and gets 401 with `resource_metadata`, or it
   already knows the authorization server from an earlier call.
2. If the vault holds no grant for this principal and authorization server, the step opens a
   `connect` task for the principal and waits. See
   [connecting an account](#connecting-an-account).
3. The inbox or our MCP server runs the authorization-code flow with PKCE and the
   `resource` parameter, and stores the refresh token.
4. The step retries. The tools Deployment refreshes an access token from the vault's grant
   and calls the server.

Coder v2.38 supports this flow today. Its metadata advertises `authorization_code` and
`refresh_token` (`coderd/oauth2provider/metadata.go:36`) and a revocation endpoint
(`metadata.go:34`).

The namespace needs an OAuth client registration for each authorization server. A person
sets it up once, as a Secret or a vault entry. Where an authorization server accepts Client
ID Metadata Documents, which MCP 2025-11-25 added, the registration can be a URL we publish,
with no client secret.

Two variants sit next to this mode:

- **The server's "on behalf of" argument** is app identity. See mode 1.
- **RFC 8693 token exchange** against the server's own authorization server would act for
  the person without a stored token. It needs a subject token for the person, and a workflow
  has none once the person's session ends. Coder doesn't offer the grant. kagent's fork
  branch `feat/mcp-token-exchange` stays relevant for servers that do.

## Mode 3: IdP-issued, through ID-JAG

MCP's Enterprise-Managed Authorization extension
(`io.modelcontextprotocol/enterprise-managed-authorization`, SEP-990, a stable revision
dated 2026-07-28) lets an IdP decide which MCP servers a person may use, with no consent
screen per server. It builds on the IETF draft for the Identity Assertion JWT
Authorization Grant (ID-JAG, `draft-ietf-oauth-identity-assertion-authz-grant-06`). The
flow has two legs:

1. The client sends a token exchange request (RFC 8693) to the IdP. The subject token is
   the person's ID token, and `requested_token_type` is
   `urn:ietf:params:oauth:token-type:id-jag`. The `audience` is the issuer of the MCP
   server's authorization server. The IdP applies its policy and returns an ID-JAG.
2. The client presents the ID-JAG to the MCP server's authorization server with the
   JWT-bearer grant (RFC 7523) and gets an access token for that server.

### What a workflow step presents

A step runs long after the person's browser session ends, so the question is which subject
token the tools Deployment holds then.

- **A fresh ID token from a stored IdP refresh token.** The extension allows this: "If the
  ID Token is expired, the Client MAY use the Refresh Token obtained from the IdP during
  SSO to obtain a new ID Token". Every IdP that issues refresh tokens supports this leg.
- **The IdP refresh token itself as the subject.** The draft allows it, but as optional
  for the IdP.
- **A trusted service that names a subject.** Not defined. The draft leaves `actor_token`
  processing to future profiles, and the IdP must check that the ID token's audience is the
  client that asks. So the tools Deployment must be the same OAuth client that signed the
  person in, and it must hold that person's IdP refresh token.

So ID-JAG does not remove the stored token. It replaces one refresh token per person and
authorization server with one refresh token per person at the IdP. The IdP, not each
server, decides what that token can reach, and revoking the person at the IdP revokes
everything. Access tokens are still cached in memory by person and server, never shared.

### Who supports it, 2026-11

| Party | Role in the flow | Support |
|---|---|---|
| Pocket ID v2.19.3 | IdP, issues ID-JAGs | No. Discovery advertises `authorization_code`, `refresh_token`, `device_code` and `client_credentials` only (`backend/internal/controller/well_known_controller.go:109`). Token exchange is an open request, pocket-id/pocket-id#1904 |
| Coder v2.38 | MCP server's authorization server, accepts ID-JAGs | No. It advertises and handles `authorization_code` and `refresh_token` only (`coderd/oauth2provider/metadata.go:36`, `coderd/oauth2provider/tokens.go:179-181`). Its API accepts only Coder session or API tokens and tokens from its own OAuth2 provider, so a Pocket ID token can't call it even when Coder signs people in through Pocket ID |
| Keycloak 26.7 to 26.8.2 | Accepts ID-JAGs (experimental, `identity-assertion-jwt` feature flag, draft-01). Issuing is an open pull request | Partial |
| agentgateway v1.4.0 and later | Client. Reads the subject from the inbound bearer token | Yes, but not wired in kagent |
| Go SDK v1.8.0 | Client. `auth/extauth.EnterpriseHandler`, with the ID token from an `IDTokenFetcher` callback | Yes, with the subject type fixed to ID token. The SDK's roadmap still lists the feature as in progress |
| Atlassian, PostHog, Supabase | Accept ID-JAGs, per the community list at oauth.net/cross-app-access | Not checked in vendor docs |

### Options for Coder with an IdP that lacks ID-JAG

These options assume that Coder signs people in through the same IdP, such as Pocket ID.

- **Delegated OAuth, with Coder as the authorization server.** The consent in the `connect`
  task is one click behind single sign-on. The vault holds one Coder refresh token per
  person. Coder supports this flow today.
- **A broker in front of Coder's MCP server.** It checks the person's IdP identity,
  maps the OIDC subject to the Coder user, and mints a short-lived Coder token for that user
  with an owner token. It needs no consent step, but it puts an owner credential, which can
  act as anyone, in a new component.
- **A different IdP, such as Keycloak.** It doesn't help until Coder accepts the JWT-bearer
  grant, and Keycloak doesn't issue ID-JAGs yet either.

### Recommendation for IdP-issued tokens

Build delegated OAuth now, and key the vault so ID-JAG fits later. When a server's
authorization server accepts ID-JAGs and the IdP issues them, the owner changes the server's
annotation from `delegated` to `idp`. The tools Deployment then uses the person's IdP grant
through `EnterpriseHandler`, and the person never sees a `connect` task for that server.
Choose `idp` over `delegated` only when both sides support it, because then revocation and
policy live in one place. Don't build the broker, because an owner token in a reachable
component outweighs saving one consent click.

## The token vault

Nothing stores a person's token today. This section decides where the two person modes keep
them.

### Use OpenBao or Vault, behind a small interface

The target is OpenBao or HashiCorp Vault:

- KV v2 holds the entries, with versions for compare-and-swap.
- Kubernetes auth binds each namespace's ServiceAccount to a policy that reaches only that
  namespace's path, so the tools Deployment reads with the namespace's identity.
- Transit, or a cloud KMS behind it, holds the encryption keys, so the keys never sit next to
  the data.

All code reaches it through one interface, so the backend can change:

```go
type TokenStore interface {
	Get(ctx context.Context, key GrantKey) (Grant, Version, error)
	// Put writes only if the entry is still at version, so two refreshes can't both win.
	Put(ctx context.Context, key GrantKey, g Grant, version Version) error
	Delete(ctx context.Context, key GrantKey) error
}
```

The fallback is one Kubernetes Secret per person and authorization server, envelope-encrypted
with a key ring kept only for tokens. It needs no new infrastructure. It costs three things.
A namespace admin can read the Secrets, so encryption is the only thing between the admin and
the tokens. The Secret names and labels show who has connected which account. The data sits in
etcd, with whatever etcd encryption the cluster has. Use the fallback only where no vault runs.

### What an entry holds

Each entry is keyed by:

```go
type GrantKey struct {
	Namespace string    // the tenant
	Principal Principal // the person, as system and subject
	Issuer    string    // the authorization server's issuer, or the IdP's for an idp grant
	Resource  string    // the resource the grant was issued for
	ClientID  string    // our client registration at that issuer
}
```

The entry holds the refresh token and its metadata. That is the scopes, the expiry, when the
person consented, and when the grant was last used. It holds no access token. Access tokens live only in
the tools Deployment's memory, for their short lifetime.

Keying by namespace answers part of open question 3. A grant made for one namespace's
workflows is not visible to another's. Whether every workflow in the namespace may use it is
still open.

### Never in Temporal

Tokens and secrets never enter a workflow payload, a memo or history. A run carries only a
reference, the principal and the authorization server's issuer. The tools Deployment reads
the grant inside the activity, refreshes an access token, makes the call, and returns only the
tool's result. The vault does not reuse the Temporal codec's key ring, because anyone in
`codecAccess` can decrypt every tenant's payloads.

### Who may do what

| Actor | Access |
|---|---|
| The OAuth callback in the inbox or our MCP server | Write and delete only. It writes the grant it just received, for the principal who completed the flow |
| The tools Deployment | Read and compare-and-swap, for one namespace at a time, with that namespace's identity |
| A person | Never reads a token back. The inbox lists which accounts they have connected and lets them disconnect |
| An audit log | Records each use: who, which run, which server and when. Never the token |

### Refresh-token rotation

Many authorization servers rotate the refresh token on each use and invalidate the old one.
Two steps that refresh at once would then log the person out. Refreshes for one key go one at
a time. The tools Deployment reads the entry and its version, refreshes, and writes the new
token with compare-and-swap. A step that loses the race reads the new token and retries
instead of refreshing again. A lease per key in the vault does the same job where
compare-and-swap is not available.

### Lifecycle

- **Disconnect.** A person disconnects an account from the inbox or our MCP server. The
  callback deletes the entry and revokes the token at the authorization server, with RFC 7009
  where the server advertises a revocation endpoint. Coder does (`metadata.go:34`).
- **Expiry or revocation found at use.** The refresh fails with `invalid_grant`. The step
  deletes the entry and opens a new `connect` task.
- **Offboarding.** Removing a person removes their entries. Pocket ID v3.5.0 and later push users
  to a SCIM endpoint. kworkflow serves one, and a person that Pocket ID disables or removes gets
  `inactive` on their `Person` record ([auth](auth.md#people-and-their-records)). Nothing here reads
  that field yet, so offboarding still needs a hook from the IdP or a periodic sweep that finds
  principals the IdP no longer knows. A hook can read `Person.spec.scim.inactive`.
- **Key rotation.** Transit rotates its key and rewraps entries in place. The fallback's key
  ring rotates the way the payload key ring does. A new key becomes current, and old keys stay
  to decrypt. The payload ring has no rewrap job, because an old key can go once the
  payloads it wrote age out. Vault entries don't age out, so the fallback would need a job
  that rewraps them before an old key can go.

### By mode

| Mode | What the vault holds |
|---|---|
| App identity | Nothing new. Secrets and the `headersFrom` path stay, optionally backed by the vault through a secret operator |
| On behalf of a person | One refresh token per person, namespace and authorization server |
| IdP-issued | One IdP refresh token per person and namespace |

## Agents that add authenticated servers

Today an agent can add only a server that needs no credential, and with the chart default
`authoring.policy.toolHosts: []` it can add none ([auth.md](auth.md#tools-an-agent-adds)).
An agent should be able to propose a server that declares its mode, without ever handling a
credential.

### What the agent proposes

`applyTool` and `proposeTool` accept one more field, the `kworkflow.dev/auth` annotation,
with a value of `none`, `app`, `delegated` or `idp`. Today `ParseTool` drops every
annotation on a tool (`internal/authoring/tool.go:ParseTool`), and `Parse` refuses any
`kworkflow.dev/` annotation on a Workflow or a trigger
(`internal/authoring/bundle.go:Parse`). The server would keep this one annotation on a tool
and drop the rest. Every field that carries or points at a credential stays refused. The
approver sees the URL, the description and the declared mode.

### What a person adds

- **Delegated and IdP-issued.** Nothing at approval beyond what exists. If the namespace has
  no client registration for the server's authorization server, the approval says so, and a
  person adds one. After approval, each person who uses the server connects their own account
  through a `connect` task. The agent never sees a token.
- **App identity.** The approver binds the credential. The approval task asks for the name of
  a Secret, which a person creates out of band. The authoring server has no access to
  Secrets and stays that way. On approval, the worker writes `headersFrom` with a
  `valueFrom` reference to that Secret, from the approver's answer and never from the agent's
  YAML.

### Approval and the Agent binding

These stay two separate gates. Approval creates the `RemoteMCPServer`. Binding it to an
Agent's `tools` is a person's edit, which agents can't make. Each binding has its own limit:

- An Agent may bind an `app` or `none` server.
- An Agent may not bind a `delegated` or `idp` server, because kagent can't act for a
  person. The compiler refuses an agent step whose Agent does. A workflow uses such a server
  through a tool step.
- A tool step in an agent-authored workflow may name an authored server, with
  `credentials: person` only after a person approves the trigger with that shown.

### What admission checks

The admission policy gains these rules for an authored `RemoteMCPServer`:

- `kworkflow.dev/auth` is present and is one of the four values.
- The URL is on an allowed host, as today.
- With `none`, `delegated` or `idp`, the server sets no `headersFrom`.
- With `app`, `headersFrom` has only `valueFrom` Secret references, no literal values and no
  `Host` header.
- No agent-set field points at someone else's credential. With `app`, each Secret name must
  be `kw-tool-<authored-by>-<name>`, built from the agent's label and the server's name. The
  authoring ServiceAccount can't create Secrets, so only a person can create a Secret with
  that name, knowing whose tool it serves. A Secret named for another purpose can't match.
- `tokenPassthrough`, `actorJwt`, `allowedNamespaces` and `tls` stay refused.

## Connecting an account

A person connects an account when they choose to, or when a run needs it. Both use the same flow and the same callback. Only the start differs.

### The inbox `connect` task

When a step needs a grant the vault doesn't hold, it opens a human task of a new kind,
`connect`, assigned to the principal only. The task shows the server and a link. The task
reuses the durable wait, the deadline, the reminder and the notification that an approval
already has. When the vault holds the grant, the task completes and the step retries.

The Go SDK's `auth.AuthorizationCodeHandler` takes an `AuthorizationCodeFetcher` that blocks
until the code arrives, which doesn't fit a durable wait. So the inbox runs the browser leg
itself and hands the stored grant to the tools Deployment.

A step whose `timeout` is too short to wait fails with a link instead, and so does a schedule
run, which has no principal to ask.

### MCP URL elicitation from the servers we call

The consent a server needs can also be for a third-party API behind it, such as the person's
GitHub account. The MCP tool for that is URL-mode elicitation, added in MCP 2025-11-25. The
server asks the client to show the person a URL, and the server keeps the third-party token.
In 2025-11-25 the server returns error `-32042`. In 2026-07-28 it returns an `input_required`
result with a `mode: "url"` elicitation, and the client retries the call with the
`requestState` the server sent.

A tool step turns off the Go SDK's automatic retry (`MultiRoundTripOptions{Disabled: true}`).
On a result where `NeedsInput()` is true with a URL elicitation, or on `-32042`, the step opens
a `connect` task that shows the URL, waits, and retries with the saved `requestState`. The
server binds the elicitation to the authenticated user, so this works only for `person`
calls.

### Our MCP server: `connectAccount` and open tasks

People add kworkflow' own MCP server to clients such as Claude Code. It should let a
person connect an account and finish their `connect` tasks without leaving the client. It
gets three tools:

| Tool | What it does |
|---|---|
| `connectAccount(server)` | Starts the connection for a named `RemoteMCPServer` in a namespace the caller may read. For a `delegated` server, the authorization-code flow with PKCE and `resource`. For an `idp` server, the IdP sign-in that yields the person's IdP grant, if the vault doesn't hold one. For an `app` or `none` server, it refuses, and says that a person binds the credential at setup |
| `listMyTasks` | Lists the caller's open tasks, `connect` tasks included, next to the run status tools |
| `disconnectAccount(server)` | Deletes the caller's grant and revokes it at the authorization server |

Each one that starts a flow does the same thing:

1. It creates a pending connection in the server, bound to the caller's principal, the
   authorization server, a PKCE verifier and, for a task, the task ID. The pending connection
   expires after ten minutes.
2. It gives the person a URL on our own inbox, `/connect/<id>`, not the authorization
   server's URL. The URL carries no secret.
3. It sends the URL by URL elicitation where the client supports it. On a 2026-07-28 session
   that is an `InputRequests` entry in the tool result. On a 2025-11-25 session it is
   `ServerSession.Elicit` with `mode: "url"`. When the flow completes, the server sends
   `notifications/elicitation/complete`.
4. Where the client doesn't support URL elicitation, the tool result holds the URL as text,
   and the person opens it in any browser.

Tokens never pass through the client or the model. The authorization server sends the code
to our callback, and our server redeems it and writes the vault.

#### What go-sdk v1.8.0 supports for the server side

- `ServerSession.Elicit` sends a URL-mode elicitation, and refuses when the client didn't
  declare `elicitation.url` (`mcp/server.go:1729-1757`).
- On a 2026-07-28 session it refuses to send a server-initiated elicitation, and the handler
  must return `InputRequests` in its result instead (`mcp/server.go:1613-1628`). For an older
  client, the SDK's middleware turns `InputRequests` into direct elicitation requests and
  calls the handler again (`mcp/mrtr.go:118-165`).
- `URLElicitationRequiredError` builds the 2025-11-25 `-32042` error
  (`mcp/shared.go:431-456`).
- `ServerSession.NotifyElicitationComplete` sends the completion notice
  (`mcp/server.go:1794-1803`).

#### Which clients support URL elicitation

| Client | Support | Source |
|---|---|---|
| Claude Code | Elicitation, form or URL, since 2.1.76. URL mode on 2026-07-28 sessions since 2.1.281. URL mode on 2025-11-25 sessions since 2.1.287 | Claude Code `CHANGELOG.md` |
| VS Code | URL-mode elicitation, with MCP 2025-11-25, in 1.107 (November 2025) | code.visualstudio.com/updates/v1_107 |
| Cursor and others | Not checked | |

These are changelog claims, not tests. A client may declare form elicitation only, so the
text fallback stays.

#### Who the caller is

The authoring server today verifies agents only, with an actor JWT or a static token
([auth.md](auth.md#who-the-caller-is)). A person in Claude Code needs a third way in. Our MCP
server becomes an OAuth protected resource, as the MCP authorization spec describes. It
publishes Protected Resource Metadata that names the inbox's IdP, the client signs the person
in, and the server verifies the access token's issuer, audience and expiry. The principal is
the token's issuer and `sub`, mapped through the identity map. An actor JWT names an agent,
not a person, so `connectAccount`, `listMyTasks` and `disconnectAccount` refuse it.

The rules that keep a person to their own account:

- `connectAccount` binds the pending connection to the caller's principal. A person can't
  start a flow for anyone else.
- `listMyTasks` lists only tasks assigned to the caller's principal. A `connect` task is
  assigned to its principal only, so no one else sees it.
- The `/connect/<id>` page requires the person to sign in to the inbox, and refuses unless the
  signed-in principal equals the pending connection's principal. So a link that leaks to the
  model, a log or another person is useless without that person's sign-in.

#### State and CSRF on the callback

- The `state` parameter is 32 random bytes, single use, and names one pending connection. The
  callback refuses an unknown, used or expired `state`.
- The callback also requires the inbox sign-in, and refuses when the signed-in principal
  differs from the pending connection's. This blocks login CSRF in both directions. An
  attacker can't make a victim complete the attacker's flow, and can't bind the attacker's
  account to the victim.
- PKCE with S256 binds the code to the verifier we kept, so an intercepted code is useless.
- The redirect URI is registered exactly, with no wildcards.
- Where the authorization server sends `iss` in the response (RFC 9207), the callback checks
  it against the pending connection's issuer, so a mix-up between authorization servers fails.
- The callback stores the grant, completes the `connect` task if there is one, and sends the
  completion notice. It shows the person a page that names the account, never the token.

#### When the client can't open URLs

- The tool result holds the `/connect/<id>` URL as text. The person can open it on any
  device, because it requires their inbox sign-in.
- The same `connect` task shows in the inbox web UI and in the notification, so the person can
  finish there.
- A headless client, or an agent calling with an actor JWT, gets a refusal that names the
  inbox. It never gets a URL it can't hand to a person.

#### By mode

| Mode | `connectAccount` | A run that needs credentials |
|---|---|---|
| App identity | Refuses. A person binds the credential at setup | Never opens a `connect` task. A missing or rejected credential fails the step |
| On behalf of a person | The authorization-code flow against the server's authorization server | Opens a `connect` task for the principal. `listMyTasks` shows it, and the person finishes it from the client or the inbox. The step retries |
| IdP-issued | The IdP sign-in with `offline_access`, once per person and namespace. A server needs no flow of its own | Opens a `connect` task only when the IdP grant is missing or stops working. A per-server consent never happens |

## Considered and not chosen

- **Calling the person's MCP servers with a token the person handed to kagent.** That is
  token passthrough. The MCP spec says a server "MUST NOT accept or transit any other
  tokens", and in a workflow the token would be the worker's or the invoker's, not the
  person's.
- **Trusting an identity header from the event.** The generic HMAC profile did this until
  a fix moved the initiator under the Standard Webhooks signature. Every hop should verify a
  signed token or a signed body instead, as [Slack identity](slack-identity.md) decided for
  the bridge.
- **One invoker ServiceAccount per person** to split kagent memory. kagent would then see
  people, but the worker would need to mint tokens for any person's account, which makes it
  a token mint for everyone. The output rule and app identity keep shared state harmless at
  lower cost.
- **Failing the step with a link and asking the person to rerun.** It's simpler, but it
  loses the run's place, and in a shared workflow the person who caused the run may not be
  watching. It stays only for steps too short to wait and for schedule runs.
- **Returning the authorization server's URL straight to the client.** It works without the
  inbox page, but a leaked URL could then be completed by whoever opens it. The
  `/connect/<id>` page ties completion to the person's sign-in.
- **Storing tokens in Temporal, encrypted by the payload codec.** Anyone in `codecAccess`
  could read every tenant's tokens, and history keeps them after revocation.

## Open questions

1. Should `credentials: person` on a step with no connected account open a `connect` task by
   default, or fail unless the step opts in to waiting?
2. Should the `connect` flow record the link from a GitHub login to an IdP subject, from
   the claim that `server.oidc.accountClaims` names, or should a table in the chart hold it?
3. The vault keys a grant by namespace. Should every workflow in that namespace be able to use
   it, or only workflows the person approved by name when they connected?
4. Is the destructive-tool gate for tool steps a compiler rule over tool annotations, or a
   per-server annotation like `kworkflow.dev/auth`?
5. Is one step value, `person`, enough for both person modes, or does a workflow ever need to
   insist on `delegated` or `idp`?
6. Where does a GitHub App's private key live? In each namespace that uses the App, or in one
   component that mints installation tokens for namespaces it is told to serve?
7. For authored `app` servers, is a Secret naming rule enough, or should a person bind the
   credential with a separate object that admission can read?
8. Should agents and people reach the same authoring MCP endpoint, told apart by their token,
   or two endpoints?
9. Where does each namespace's OAuth client registration live, and may we rely on Client ID
   Metadata Documents where an authorization server supports them?

## Work items

| Item | Part of |
|---|---|
| An OIDC issuer as `run.initiatorSystem` for runs a signed-in person starts | Delegated OAuth |
| Refuse agent steps whose Agent binds a `delegated` or `idp` server, in the worker and in direct-mode authoring | Delegated OAuth |
| `kworkflow.dev/auth` annotation, `credentials:` on tool steps, and the compile and run checks | Tool steps, part 2 |
| Same-namespace and `allowedNamespaces` checks for tool steps | Tool steps, part 2 |
| App identity variants in the tools Deployment: client credentials and GitHub App tokens | New, after tool steps part 2 |
| `TokenStore`, with an OpenBao backend and the Secret fallback | Delegated OAuth |
| Refresh with compare-and-swap, disconnect with revocation, offboarding sweep, key rotation | Delegated OAuth |
| `credentials: person` and the delegated OAuth flow | Delegated OAuth |
| `connect` task kind, the `/connect/<id>` page and the OAuth callback | Delegated OAuth |
| URL elicitation in the tool step | Delegated OAuth, after tool steps part 2 |
| The output rule for a person's data | Delegated OAuth |
| `applyTool` and `proposeTool` accept the auth annotation. The tool approval binds an `app` Secret | New |
| Admission rules for authored servers by mode | New |
| OAuth protected resource mode for our MCP server, for people | New |
| `connectAccount`, `listMyTasks` and `disconnectAccount` on our MCP server, with URL elicitation and the text fallback | New |
| ID-JAG through `EnterpriseHandler` for `idp` servers | Later, once an IdP and a server support it |
| A person's identity through the Slack bridge and the inbox issuers | The Slack bridge and more than one OIDC issuer, in the [roadmap](../ROADMAP.md) |
