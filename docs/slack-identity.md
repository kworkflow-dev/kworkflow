# Carrying a Slack user's identity to kagent and the inbox

Status: design, decided 2026-11-13. The [Slack bridge](slack.md) that kworkflow ships uses a
simpler design for the inbox: it signs in with its ServiceAccount token and acts for the person of the
Slack account, as [auth.md](auth.md#a-slack-account-and-its-record) describes, rather than
issuing its own tokens. It doesn't call kagent, so the kagent half of this design isn't
built. Work items are at the end.

## The problem

A person who messages an agent in Slack should reach kagent as themselves, and a person who
taps Approve in Slack should answer the inbox task as themselves. Today neither happens.

Slack knows who sent each message. kagent's Slack bridge
([`kagent-dev/a2a-slack-template`](https://github.com/kagent-dev/a2a-slack-template)) reads
the Slack user ID but calls kagent with no credential, so kagent cannot tell who asked. Under
the `insecure` mode it records every call as `admin@kagent.dev`. The identity stops at the
bridge.

Because of that, three things break for any agent that serves more than one person:

- kagent keys agent memory by the session's creator, so every Slack user shares one memory.
- MCP servers cannot act as the person who asked.
- An approval in Slack cannot count as the person who tapped it, so approvals stay in the
  inbox's web page.

A workflow `tool` step, which doesn't exist yet, would have the same gap if it called an MCP
server with the namespace's service credential. Such calls should run as the person who
caused the run.

## What exists

| Piece | What it does today |
|---|---|
| `a2a-slack-template` | 231 lines of Python on Bolt. One slash command, no threads, no buttons, no handling of `input-required`, no credential on the A2A call. Socket Mode, so it has no inbound HTTP endpoint. No license file, and no commit since 2025-08-11 |
| kagent `trusted-proxy` auth | Takes the principal from a bearer JWT: authority `trusted-proxy:<iss>`, subject `sub`. kagent stores the pair as `base64url(authority).base64url(subject)`. It does not verify the signature or require an audience. It relies on oauth2-proxy having verified the token first |
| kagent ServiceAccount auth | Verifies Kubernetes tokens with TokenReview. It runs alongside `trusted-proxy`, and a Kubernetes token never falls back to the proxy path |
| oauth2-proxy (kagent's chart) | `skip-jwt-bearer-tokens: true` passes API callers that present a verified JWT. `--extra-jwt-issuers` adds `issuer=audience` pairs, found through each issuer's `.well-known` discovery or JWKS |
| kworkflow inbox | Verifies OIDC ID tokens from one issuer (`server.oidc`) and checks the responder against the task's policy in the Update validator |

## Decision

The bridge is the one component that validates a Slack user. It turns that into a short
signed token for each target, and every later hop verifies the token instead of trusting a
header.

```
Slack (Socket Mode, user ID from Slack)
  └─► bridge: Slack user → person, signs a 5-minute JWT
        sub=<person>, act={sub: slack-bridge}, aud=<target>, jti, exp
        ├─► oauth2-proxy (extra-jwt-issuers: bridge=kagent) ─► kagent, principal = person
        └─► kworkflow inbox (issuer = bridge, aud = inbox) ─► policy check
```

1. **A new bridge, ours.** It replaces the template rather than forking it. The template is
   small, unlicensed and unmaintained, and the work is almost all new: DMs and threads,
   Approve and Reject buttons, routing a person to their agent, and token signing. It runs
   as its own Deployment with its own Slack app token and signing key, the way the
   authoring server does.
2. **The bridge is a minimal OIDC issuer.** It serves a discovery document and a JWKS, and
   signs tokens with a key only it holds. A token carries the person (`sub`, `email`,
   `groups`), the bridge as actor (`act`), one audience, a `jti`, and a five-minute expiry.
3. **People are configured, not linked.** A Person record lists a Slack user ID and
   workspace (`team_id`) and gives the person and their groups. The bridge drops events from any other
   workspace, from guests and from Slack Connect users.
4. **kagent accepts the bridge as an issuer.** kagent runs in `trusted-proxy` mode behind
   oauth2-proxy, with the bridge listed in `extra-jwt-issuers`. The worker keeps calling
   kagent with ServiceAccount tokens.
5. **The inbox accepts the bridge as an issuer.** A tap on Approve sends the person's token
   to the inbox API, and the Update validator checks it against the policy as it does for
   a browser. In a cluster with no other OIDC provider, `server.oidc.issuer` can point at
   the bridge. A cluster that already signs people in through an IdP needs the inbox to
   accept a second issuer.
6. **Sessions are per thread and person.** A reply from a second person in a thread starts
   that person's own session, so one person's identity never runs another's turn.

This uses no IdP and stores no user tokens. The trust rests on Slack, on the bridge's app
token and signing key, and on the network rule in the next section.

## The network rule that makes it safe

In `trusted-proxy` mode kagent trusts any JWT that reaches it, signed or not. A pod that can
reach the controller directly can send an unsigned token with `sub` set to anyone. That
includes an agent's sandbox, which runs code the model chooses, so a prompt injection could
become an impersonation.

kagent's documentation makes this the operator's job, and its chart installs no
NetworkPolicy. Before `trusted-proxy` is on, a NetworkPolicy must allow the controller's HTTP
and A2A ports only from oauth2-proxy, the UI's nginx and the kworkflow worker. The
worker presents ServiceAccount tokens, which kagent verifies itself.

The proper fix is upstream. kagent should verify the JWT's signature and audience against
the issuer's JWKS in `trusted-proxy` mode, so the network rule becomes defense in depth
instead of the only control. As of 2026-11-19 we found no kagent issue that asks for it, and
v1.0.1 does not check the signature. [kagent #3506](https://github.com/kagent-dev/kagent/issues/3506),
open, notes the gap in passing, and [#1890](https://github.com/kagent-dev/kagent/issues/1890),
closed as not planned, declined an external authorization hook.

## What the trusted-proxy test found

A test ran kagent 1.0.1
in `trusted-proxy` mode behind its bundled oauth2-proxy 7.15.6, with Dex 2.46.0 as the
issuer, in a disposable cluster. It found four things that affect this design:

- **Dex's `sub` is not the user ID.** It is a base64-encoded protobuf that holds the user
  ID and the name of the Dex connector the person signed in through. If the connector
  changes, the same person gets a new kagent principal. Compare principals in their encoded
  form, and treat the connector as part of a person's identity.
- **oauth2-proxy answers 401 only to JSON clients.** It refused an unsigned token with 401
  when the request sent `Accept: application/json`, and with 403 and its sign-in page
  otherwise. A bridge that calls kagent through oauth2-proxy should send that header.
- **The chart's `kagent-api` RemoteMCPServer fails in `trusted-proxy` mode.** The
  controller called its own `/mcp` with no credentials and logged `Unauthorized` on every
  retry. No agent ran, so the test didn't check whether kagent's built-in tools still work.
- **`trustedIssuers` changes the controller's TLS trust and key timing.** A second phase
  replaced the controller with a patched 1.0.1 build that adds `trustedIssuers`, which
  verifies the JWT against the issuer. It rejected unsigned and altered tokens itself. The
  issuer has to serve HTTPS, and a private CA goes into the controller's trust store through
  `SSL_CERT_FILE`, which replaces that store for every other TLS call the controller makes.
  The controller refreshed the issuer's keys once a minute and didn't fetch on an unknown
  key ID. After Dex restarted with a new key, one of two trials refused new tokens for 45 to
  60 seconds. An issuer should publish a new key at least a minute before it signs with it.

## Threats

The bridge is trusted in every design, including the IdP designs below, where it holds each
linked user's refresh token. So the question is which attacks a design leaves open.

| Attack | Likelihood | Effect | Control |
|---|---|---|---|
| A pod reaches kagent directly with a forged JWT | High | Acts as anyone in kagent | The network rule above, and the upstream signature check |
| A caller sends a raw identity header such as `X-User-Id` | High | Acts as anyone | Not used. Every hop verifies a signed token. kagent's nginx strips these headers in `trusted-proxy` mode |
| The bridge's signing key or Slack app token leaks | Moderate | Mints any mapped person until rotated | Own namespace and Secret, rotation, the Person records cap who can be minted, inbox policies still apply |
| A compromised, guest or Slack Connect account | Real | Acts as that person | `team_id` check, guests and external users refused, the Person records |
| A second person replies in someone's thread | Moderate | A turn runs as the wrong person | Sessions per thread and person |
| A minted token is replayed | Low | Short misuse | Five-minute expiry, one audience per token, `jti` |
| kagent forwards the person's token to an MCP server, which replays it at kagent | Moderate | That server acts as the person in kagent | Token audience is kagent only, so the inbox rejects it. The real fix is upstream, below |
| Prompt injection with the right identity | Most likely | The agent misuses the person's real access | Approval gates and least-privilege tools. No identity design changes this |

## Alternatives

**Account linking through an IdP.** The bridge now has a small form of this: with `people.connect.byLink` a person who has no record for their Slack account opens a private link, signs in, and the server
adds the Slack account to their record. It stores no token and gives the bridge no way to act as the person later ([Connect people with a link](slack.md#connect-people-with-a-link)). What follows is the larger design. Each person signs in once through an IdP from Slack, and
the bridge stores their refresh token and calls as them. It adds MFA at link time, revocation
and offboarding at the IdP, and IdP audit, and the bridge cannot act for someone who never
linked. It does not protect against a compromised Slack account, because after linking the
bridge uses whoever Slack says is talking, and a compromised bridge leaks every refresh
token. Slack offers an app no per-event user token, so the link step cannot be skipped.
This is the right shape for a company with offboarding and compliance needs.

| Product | Fits this design | Status, 2026-11 |
|---|---|---|
| Keycloak 26.x | Standard token exchange restricted to one audience, CIBA for async approval, audit events | Exchange V2 supported. Delegation with `act` is preview. Impersonation exists only in the deprecated V1 |
| Dex | RFC 8693 exchange through its OIDC connector | No `act` or audience parameter documented. Federating Sign in with Slack is untested |
| Okta Agent SSO, Cross App Access | Delegation with an `act` chain, tokens per MCP server, CIBA | Agent SSO GA 2026-08. The MCP token exchange guide is beta and needs the AI agents subscription |
| Auth0 for AI Agents | Token Vault for third-party tokens, on-behalf-of exchange, CIBA | GA 2025-11 |
| Entra Agent ID | On-behalf-of through the jwt-bearer grant, Conditional Access | GA, parts in preview |

For a company already on Okta, Cross App Access and its ID-JAG flow match MCP's
Enterprise-Managed Authorization extension. For a self-hosted cluster that outgrows one
person, Keycloak is the closest fit once delegation leaves preview.

**Trusting a header from the bridge.** The bridge sends the Slack user in a header and kagent
believes it because the call came from the bridge. This is the `insecure` mode's flaw with
one extra hop, and anything that can reach kagent can set the header.

## What stays open upstream

As of 2026-11-19 we found no kagent issue that asks for the first two, and v1.0.1, the latest
release, has neither. On token forwarding, [#2108](https://github.com/kagent-dev/kagent/issues/2108)
was closed as not planned, [#2326](https://github.com/kagent-dev/kagent/issues/2326) (open)
asks for per-user OAuth to MCP servers instead, and
[#3018](https://github.com/kagent-dev/kagent/pull/3018) (open) extends forwarding to the
Claude and Codex harnesses.

- **MCP token forwarding.** kagent forwards the caller's token to passthrough MCP servers.
  The MCP authorization spec (2026-07-28) says MCP servers "MUST NOT accept or transit any
  other tokens" and must check that a token was issued for them. kagent should exchange the
  token for one per MCP server, using the token exchange it already has for its own calls.
  Until it does, give an agent only MCP servers you would trust with the person's kagent
  access.
- **Signature checks in `trusted-proxy` mode.** As above.
- **Runs started from chat.** A run that an agent starts on someone's behalf runs as the
  namespace's invoker, not as the person. Carrying the person into a run needs the
  authoring server to read who the session belongs to. The actor JWT it verifies today
  names the agent, and whether it also names the session's person is unchecked.

## Work items

1. Partly done. [The Slack bridge](slack.md) has Socket Mode, a thread per run, people from
   their Person records, Approve and Reject buttons that call the inbox, and conversations with an agent
   in channels and DMs. Not built: the OIDC issuer, and routing a person to their agent.
2. The inbox accepts more than one OIDC issuer.
3. Done. A spike in a disposable cluster ran oauth2-proxy in front of kagent with Dex as the
   issuer and the network rule. kagent took people's identities from Dex and still
   accepted a stand-in worker's ServiceAccount token.
4. Upstream kagent issues for JWT verification in `trusted-proxy` mode and for MCP token
   exchange.
