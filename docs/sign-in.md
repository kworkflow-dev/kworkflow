# Sign in to the web inbox

This page sets up a sign-in for the inbox page with an identity provider. It uses
[Pocket ID](https://pocket-id.org) and [oauth2-proxy](https://oauth2-proxy.github.io/oauth2-proxy/)
as the example. Any provider with OpenID Connect works the same way.
[The inbox](auth.md#the-inbox) has the rules that the inbox applies to a token.

The oauth2-proxy and Traefik settings here ran with oauth2-proxy v7.15.6 and Traefik
v3.8.3 against a stand-in for Pocket ID, on one machine. Nobody has run them against a real
Pocket ID or in a cluster yet.

Without an identity provider nothing changes. The page asks for a token, and a person
pastes a static token from `inbox-tokens`.

## How it works

1. A login proxy in front of the inbox signs the person in at the provider and keeps a
   cookie in the browser.
2. The proxy adds the provider's ID token to each request, as `Authorization: Bearer`.
3. The inbox verifies the token itself: signature, issuer, audience and expiry. It trusts
   no header that names a user.
4. The page first asks the inbox with no token of its own. Behind the proxy that works, and
   the page shows no token box.

The inbox has no sign-in of its own, and [decision 6](decisions.md#6-a-login-proxy-signs-the-browser-in)
says why.

## When the provider is down

The server reads the provider's discovery document when it starts.

- **It can't read the document.** The provider is down or slow, its certificate isn't trusted,
  or the document has no `jwks_uri`. The server starts and tries again every 10 seconds, so you
  don't have to restart it. Until a read works, a request with an ID token gets a 503 and not a
  401, because the token may be fine. Static tokens and webhooks keep working. The log says
  `oidc issuer not reachable` once, and `oidc issuer reachable` when it's over. A typo in
  `issuer` can look the same, so read the log when the 503 doesn't end.
- **The first read names another issuer.** The setting is wrong, so the server doesn't start.
  Correct `issuer`. Often only a trailing slash is missing or too much.
- **A later read names another issuer.** The server keeps running and trying, and ID tokens
  keep getting a 503. The log says `oidc issuer names another issuer` with both names, once
  until the answer changes.

## What you need

- The inbox on `https`, under one host name, such as `https://inbox.example.com`.
- A proxy that passes `Host` on as the browser sent it. A browser that sends no
  `Sec-Fetch-Site` header otherwise gets 403 on the page's own clicks, as
  [the inbox](auth.md#the-inbox) describes.
- An identity provider whose certificate a public CA signed. The server reads the
  provider's discovery document when it starts, and the chart has no setting for a CA of
  your own. [When the provider is down](#when-the-provider-is-down) says what
  happens when it can't.
- An oauth2-proxy for the inbox alone, with its own client at the provider. The token's
  audience is that client, so the inbox accepts only tokens that this proxy got, and those of
  the clients in `otherClientIDs`. The provider's list of who may use the client is then the list of who may open the inbox.

## Which paths go behind the sign-in

The server has other routes on the same port, and their callers can't sign in at a
provider. Behind the sign-in they would get a redirect, and their request would be lost. So
put the sign-in on the page and the inbox's API only.

| Path | Caller | Behind the sign-in |
|---|---|---|
| `/` | The page | Yes |
| `/v1/tasks`, `/v1/admitted`, `/v1/runs`, `/v1/requests/`, `/v1/conversations/` | The page, for the person | Yes |
| `/oauth2/callback`, `/oauth2/start`, `/oauth2/sign_in`, `/oauth2/sign_out`, `/oauth2/static/` | The browser, to oauth2-proxy itself | No. They are the sign-in |
| `/hooks/<namespace>/<source>` | GitHub and other webhook senders | No. The server checks the signature or the token |
| `/v1/events/<namespace>/<source>` | Programs that send direct events with a token | No |
| `/scim/v2/` | Pocket ID, to push people, with a token of its own | No. The server checks the token |
| `/v1/connect/link` | The page, for the person who opens a link from Slack | Yes. Without the sign-in the page can't tell who opened the link |
| `/v1/connect` | The Slack bridge, inside the cluster | No. Leave it off the public host |
| `/v1/chat/` | The Slack bridge, inside the cluster | No. Leave it off the public host |
| `/codec/` | Temporal's UI, from the browser, with the person's token | No. The server checks the token |
| `/healthz` | The kubelet | No |

A program that calls the inbox's API with a token of its own, such as the Slack bridge or
an agent, calls the server's Service inside the cluster and not the public host.
`/mcp` and `/slack/events` belong to the authoring server and the Slack bridge, which have
Services of their own. Don't put this sign-in in front of them.

## The client in Pocket ID

In Pocket ID, open Administration, then Clients, and add a client with these values. The
[client guide](https://pocket-id.org/docs/guides/clients) and the
[OIDC reference](https://pocket-id.org/docs/reference/oidc) describe them.

| Field | Value |
|---|---|
| Callback URL | `https://inbox.example.com/oauth2/callback` |
| Client type | Confidential. oauth2-proxy holds the secret |
| PKCE | On. A request without it then fails |
| Who can sign in | The groups that may use kworkflow |

The client's page shows the client ID under "Connection details". Pocket ID shows the
client secret once, when it creates the client, so copy it then. Choose who can sign in on
the client's Access tab. A new client lets nobody in until you do.

Pocket ID's issuer is its own address, such as `https://id.example.com`. Its ID token
lasts one hour.

## The chart

```yaml
server:
  oidc:
    issuer: https://id.example.com
    clientID: <the client's ID>
    usernameClaim: sub
```

`usernameClaim: sub` is the choice for Pocket ID. A person's name is then
`https://id.example.com#<subject>`.

- `email`, the default, doesn't work with a Pocket ID that verifies no address. The inbox
  refuses a token whose `email_verified` is not true.
- `preferred_username` is a name that a person can change, and a name that one person gives
  up another can take. A policy that lists the name would then let the second person in.
- `sub` never changes and never passes to another person. Nobody can read it, and nobody
  has to. It is the string that goes into the person's record, and the record gives the
  person their name.

Write the issuer exactly as the provider's discovery document has it, a trailing slash
included.

Groups come from the `groups` claim, with the prefix `oidc:`. Look at the names that the
token carries before you write a policy. A Pocket ID install has sent `team_a` for a group
named `team-a`.

Upgrade the release with these values before you change the route. A static token goes on
working until then. Once the sign-in is on the route, a static token no longer works on
this host, because the proxy puts the person's ID token in its place.

## oauth2-proxy

These are the settings that matter for the inbox, as a complete list for the setup
[with Traefik](#with-traefik). The setup
[with oauth2-proxy as the reverse proxy](#with-oauth2-proxy-as-the-reverse-proxy) has a
list of its own. The
[options page](https://oauth2-proxy.github.io/oauth2-proxy/configuration/overview)
has the rest.

```shell
oauth2-proxy \
  --http-address=0.0.0.0:4180 \
  --provider=oidc \
  --oidc-issuer-url=https://id.example.com \
  --client-id=<the client's ID> \
  --client-secret=<the client's secret> \
  --cookie-secret=<a cookie secret> \
  --cookie-name=_inbox_oauth2_proxy \
  --redirect-url=https://inbox.example.com/oauth2/callback \
  --scope="openid profile email groups" \
  --code-challenge-method=S256 \
  --email-domain="*" \
  --oidc-email-claim=sub \
  --cookie-samesite=lax \
  --cookie-refresh=55m \
  --cookie-csrf-per-request=true \
  --cookie-csrf-per-request-limit=5 \
  --skip-provider-button=true \
  --whitelist-domain=id.example.com \
  --set-authorization-header=true \
  --reverse-proxy=true \
  --trusted-proxy-ip=<the addresses of Traefik's pods> \
  --upstream=static://202
```

- Keep the two secrets out of the command line. oauth2-proxy reads every flag from an
  environment variable too, so take `OAUTH2_PROXY_CLIENT_SECRET` and
  `OAUTH2_PROXY_COOKIE_SECRET` from a Kubernetes Secret.
  `openssl rand -base64 32 | tr -- '+/' '-_'` makes a cookie secret.
- `--http-address` is the address it listens on. The default is `127.0.0.1:4180`, which
  nothing outside the pod reaches. Give its Service port 80 with `targetPort: 4180`, and
  put 80 for `<port>` in the route below.
- `--cookie-name` keeps this cookie apart from the one of another oauth2-proxy. An
  oauth2-proxy for other apps with `--cookie-domain=.example.com` sends its cookie to the
  inbox too. With one name for both, a person who signed in at another app first can't sign
  in here.
- `--skip-provider-button` sends a signed-out person to the provider. Without it they get
  a page with the button "Sign in with OpenID Connect".
- `--cookie-csrf-per-request` lets a person sign in from two tabs at once. Each redirect to
  the provider then leaves a cookie in the browser, and `--cookie-csrf-per-request-limit`
  caps how many it keeps.
- `--trusted-proxy-ip` names who may send `X-Forwarded-*` headers. With `--reverse-proxy`
  and without it, any pod that reaches oauth2-proxy can send them.
- `--set-authorization-header` puts the ID token on the proxy's answer, for a proxy such as
  Traefik to copy onto the request.
- `--cookie-refresh=55m` gets a new ID token before the old one ends after an hour.
- `--cookie-samesite=lax` keeps the cookie off requests that another site makes.
- `--oidc-email-claim=sub` makes oauth2-proxy take the person's subject where it wants an
  email address. Without it oauth2-proxy refuses a person whose address isn't verified, as
  at a Pocket ID with no mail server, and a person who has no address. The inbox reads the
  ID token itself, so the flag changes nothing there.
- `--whitelist-domain` lets [the sign-out](#sign-out) redirect to Pocket ID.
- Run two copies with the same cookie secret. The cookie holds the session, so either copy
  reads it.

### With Traefik

A ForwardAuth middleware asks oauth2-proxy about each request and copies the token onto it.
Use this middleware on the inbox's route only, so that no other app gets the token.

```yaml
apiVersion: traefik.io/v1alpha1
kind: Middleware
metadata:
  name: inbox-sign-in
spec:
  forwardAuth:
    address: http://oauth2-proxy.<namespace>.svc/
    authResponseHeaders: [Authorization]
    addAuthCookiesToResponse: [_inbox_oauth2_proxy, _inbox_oauth2_proxy_0, _inbox_oauth2_proxy_1, _inbox_oauth2_proxy_2, _inbox_oauth2_proxy_3]
```

- `addAuthCookiesToResponse` passes oauth2-proxy's refreshed cookie on to the browser.
  Without it Traefik drops the cookie from an answer that lets the request through, so the
  browser keeps the old refresh token. The session then breaks a minute after the first
  refresh, which is after about an hour. `_inbox_oauth2_proxy` is the cookie's name, and
  oauth2-proxy splits a large one into `_inbox_oauth2_proxy_0`, `_inbox_oauth2_proxy_1` and
  so on.
- The list ends at `_inbox_oauth2_proxy_3`. A person in many groups can have a cookie in
  more parts. Add names to the list then.

With the address `/`, the proxy redirects a signed-out person to the provider.

The routes put the middleware on the page and the inbox's API, and on nothing else:

```yaml
apiVersion: traefik.io/v1alpha1
kind: IngressRoute
metadata:
  name: inbox
spec:
  entryPoints: [websecure]
  routes:
    - match: Host(`inbox.example.com`) && (Path(`/`) || PathPrefix(`/v1/`)) && !PathPrefix(`/v1/events/`) && !PathPrefix(`/v1/chat/`) && !Path(`/v1/connect`)
      kind: Rule
      middlewares: [{name: inbox-sign-in}]
      services: [{name: <release>-server, port: 8080}]
    - match: Host(`inbox.example.com`) && (PathPrefix(`/hooks/`) || PathPrefix(`/v1/events/`))
      kind: Rule
      services: [{name: <release>-server, port: 8080}]
    - match: Host(`inbox.example.com`) && (Path(`/oauth2/callback`) || Path(`/oauth2/start`) || Path(`/oauth2/sign_in`) || Path(`/oauth2/sign_out`) || PathPrefix(`/oauth2/static/`))
      kind: Rule
      services: [{name: oauth2-proxy, port: <port>}]
```

The third route leaves out `/oauth2/auth`. With `--set-authorization-header` that path
answers with the person's ID token, and a script on the page could read it.

`<release>-server` is the chart's Service for the server, on port 8080, and `<namespace>` is
the release's namespace. Run oauth2-proxy there and put the Middleware and the IngressRoute
there too, because Traefik doesn't by default let a route use a Service of another
namespace. Add `/codec/` to the second route if Temporal's UI uses the server's codec.

Delete the route or Ingress that the inbox had before. Otherwise it still serves the paths
that these routes leave out, such as `/v1/chat/`.

oauth2-proxy's [Traefik page](https://oauth2-proxy.github.io/oauth2-proxy/configuration/integrations/traefik)
has both ways to set this up.

### With oauth2-proxy as the reverse proxy

Put oauth2-proxy in front of the server, with this complete list. It differs from the list
above in three flags. `--pass-authorization-header` sends the ID token on to the server.
`--set-authorization-header` is gone, because here it would send the ID token back to the
browser. `--upstream` is the server.

```shell
oauth2-proxy \
  --http-address=0.0.0.0:4180 \
  --provider=oidc \
  --oidc-issuer-url=https://id.example.com \
  --client-id=<the client's ID> \
  --client-secret=<the client's secret> \
  --cookie-secret=<a cookie secret> \
  --cookie-name=_inbox_oauth2_proxy \
  --redirect-url=https://inbox.example.com/oauth2/callback \
  --scope="openid profile email groups" \
  --code-challenge-method=S256 \
  --email-domain="*" \
  --oidc-email-claim=sub \
  --cookie-samesite=lax \
  --cookie-refresh=55m \
  --cookie-csrf-per-request=true \
  --cookie-csrf-per-request-limit=5 \
  --skip-provider-button=true \
  --whitelist-domain=id.example.com \
  --pass-authorization-header=true \
  --reverse-proxy=true \
  --trusted-proxy-ip=<the addresses of the proxy in front of oauth2-proxy> \
  --upstream=http://<release>-server.<namespace>.svc:8080
```

Give webhooks and direct events a second host name that goes to the server and not through
oauth2-proxy, and route only `/hooks/` and `/v1/events/` on it. Add `/codec/` if Temporal's
UI uses the server's codec. oauth2-proxy's `--skip-auth-route` can let those paths through
on the one host. By default it then removes the caller's own `Authorization` header when it
passes one of its own on (`--skip-auth-strip-headers`), and a direct event carries its token
in that header. A second host name has no such setting to get wrong.

## Sign in from a terminal

[`kw`](terminal.md) can't use the browser's session. It signs a person in with a code that they
enter in a browser, which OAuth calls the device authorization grant. For that it needs a client of
its own at the provider:

| Field | Value |
|---|---|
| Client type | Public. `kw` runs on people's machines and can't keep a secret |
| Grants | Device code and refresh token |
| Callback URL | None |
| Who can sign in | The groups that may use kworkflow |

In Pocket ID, turn on "Public Client". The device code needs no setting there.

Add the client's ID next to the proxy's:

```yaml
server:
  oidc:
    otherClientIDs: [<the ID of kw's client>]
```

The inbox then accepts ID tokens for either client, and reads the same claims from both. So a person
has the same name and groups in `kw` as in the browser. The [codec endpoints](operations.md#temporals-ui-and-cli)
accept them too. List only clients that people sign in to for kworkflow, because whoever runs a listed
client can act as each person who signs in to it.

`kw` asks for the scopes `openid`, `profile`, `email`, `groups` and `offline_access`, without those
that the provider's discovery document doesn't list. The provider must send a refresh token, or `kw`
refuses the sign-in.

We tried this with Pocket ID 3.5.0.

### The address for `kw`

`kw` can't pass the login proxy, which puts `/v1/tasks` and `/v1/runs` behind the browser's session.
Give it an address that leads to the server's Service without the proxy:

- Inside the cluster, that is the Service. It has no TLS, so `kw` needs `-allow-http` there.
- From outside, that is a second host name with `https` that sends only `/v1/tasks` and `/v1/runs` to
  the Service. The server checks the ID token on each request itself.

### End somebody's sign-in

Anybody can ask a public client for a code. If they get a person to enter it, they get that person's
refresh token. They then stay signed in as the person for as long as the provider renews it, which can
be months. Tell people to enter only a code that their own `kw` shows.

To end such a sign-in, or one on a lost device:

1. Remove the access of `kw`'s client for that person at the provider. In Pocket ID, the person does
   this in their own list of apps. No refresh token of that sign-in works after that.
2. An ID token that was already issued works until it expires, which is an hour with Pocket ID. To
   stop it at once, [suspend the record that lists the person's sign-in](auth.md#a-sign-in-and-its-record).
   That keeps the person out everywhere, so take it back after the hour.

## Be the person of your record

Check that the sign-in works, with steps 1 and 2 of [Check it](#check-it), before you write
a record. A person who signs in is at first whoever the token's claims name. With
`usernameClaim: sub` that is `https://id.example.com#<subject>`, and in a new install no
policy lists that name. An operator makes them the person of their
[Person record](auth.md#people-and-their-records), the same person as in Slack:

1. The person opens `https://inbox.example.com` and signs in. The page says that no
   record lists them yet, and shows one line to send to the person who runs kworkflow. That
   line is the sign-in.
2. The operator adds the string to the person's record as an `oidc` account, with `kubectl`
   or in the chart's `people.records`:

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
       - {system: oidc, id: "https://id.example.com#<subject>"}
   ```

3. The person loads the page again. It says "Signed in as carol", and they have the
   record's groups and accounts.

If the page still says that no record lists you, the string in the record has a mistake.
Compare it with the one on the page. A suspended record, or two records with the same
sign-in, refuse the person. The page then shows "this person may not use kworkflow", and
the server's log has the reason in the line `person refused`.

Copy the string as the page shows it. The token's groups count only on the web, so a group
that the person needs in Slack goes into the record. In an install whose policies list
email addresses, the record changes the person's name to its `user`.
[A sign-in and its record](auth.md#a-sign-in-and-its-record) has the rules.

## Let Pocket ID push people

Signing in needs no record, and a record that an operator makes by hand has to be kept in step with
Pocket ID. Pocket ID can push its people into `Person` records over SCIM instead, so that a person who
is added, disabled or deleted there is added, refused or removed here with no operator. Each pushed record has the
`user` `https://id.example.com#<subject>` and the one sign-in that the token gives, so the person is
the person of their record from the first sign-in. This is why the chart needs `usernameClaim: sub`.
[Take people from an identity provider](operations.md#take-people-from-an-identity-provider) has the steps,
and the setting `ALLOW_OWN_ACCOUNT_EDIT=false` that Pocket ID needs before you turn it on. With
`people.connect.byEmail`, a pushed person's Slack account also connects by the address that Pocket ID pushed, when Slack has confirmed
that address for the account. That person then writes to kworkflow in Slack with no operator. [Connect Slack by address](operations.md#connect-slack-by-address) has the steps, and why that setting must be off for editing one's own account.

## Connect a Slack account from the page

With [`people.connect.byLink`](operations.md#connect-slack-with-a-link), the inbox can hand a person a private link, which the Slack bridge shows them as a button in a
[note that only they see](slack.md#connect-people-with-a-link). The page
opens it behind the sign-in and takes it out of the address bar at once, so it isn't there to copy by accident. The browser's history
still holds it, and the login proxy carries the path to the identity provider in its state. The link shows the Slack account, the handle and the workspace.
It opens nothing for anybody whose verified address differs, and it ends after 30 minutes.

The page shows the Slack account beside the sign-in, and asks nothing of the server that changes a record until the person presses "Yes, connect them". That
button shows only when the two addresses match and the record can take the account. Otherwise the page says why, and what to do. The card works
even when the task list doesn't load, and when a request fails it says so and offers "Try again".

A person who opened the link with the wrong account opens it in a private window and signs in with the other account. The page has no sign-out link of its own, and
signing out at the identity provider doesn't help: the login proxy's cookie still names the first account, and `/oauth2/sign_out` alone would sign the person in again at once.
A shared token can't connect an account, but a person's own ID token can. Where no proxy adds the token, the first visit shows the token box and the card says "Sign in below, and I'll check the link."
It asks again once the person pastes a token.

When the addresses don't match, or no record lists the sign-in, the page shows one line for an operator to put under `accounts` in the
person's record, such as `- {system: oidc, id: "https://id.example.com#a1b2"}`, with a Copy button. It shows only the sign-in's line and never the Slack
account's, because somebody else can have sent the link. The line comes from the answer to the request for that link, so it is the sign-in of the person who is
on the page now, even after another person signed in earlier in the same browser. The operator gets the Slack line from the person, who types `/kw whoami` in Slack, and checks that
it came from that account. [A Slack account by a link](auth.md#a-slack-account-by-a-link) has the rule.

## Sign in with Slack

The link matches the address in the ID token with the address that Slack confirmed for the Slack account, so a person who signs in with Slack and writes
from the same account matches. Slack's ID token has `email` and `email_verified`, and its claims `https://slack.com/user_id` and
`https://slack.com/team_id` name the account
([Sign in with Slack](https://docs.slack.dev/authentication/sign-in-with-slack/)). The inbox doesn't use those two claims.

- Slack's discovery document names the issuer `https://slack.com` and RS256 keys ([document](https://slack.com/.well-known/openid-configuration)),
  and the app asks for the scopes `openid`, `email` and `profile`. So `server.oidc.issuer` can be `https://slack.com`, or oauth2-proxy's `oidc`
  provider can stand in front with it. Nobody has tried either against a real workspace yet.
- Keep the Slack app that signs people in undistributed. Slack says that a user ID [is unique only to its workspace](https://docs.slack.dev/reference/objects/user-object),
  and its docs don't say what `sub` is for people of another workspace. If people of other workspaces could sign in, two of them could be one sign-in.
- Slack's example ID token lives 300 seconds, and its docs give no lifetime. They say that [token rotation](https://docs.slack.dev/authentication/sign-in-with-slack/)
  gets a new token from a refresh token. Nobody has checked that the proxy's refresh (`--cookie-refresh=55m`) gets a new ID token. Try it before you rely on Slack without Dex.

## Dex with GitHub

GitHub's sign-in for OAuth apps gives an [access token](https://docs.github.com/en/apps/oauth-apps/building-oauth-apps/authorizing-oauth-apps)
and shows no ID token, and the inbox needs one. [Dex](https://dexidp.io/docs/connectors/github/) stands between: it signs people in at GitHub and
issues the ID token.

- Dex's code marks every address `email_verified: true`, and takes the public address of the GitHub profile first. GitHub's docs don't say that this address is verified.
  So with GitHub the address proves little, and the link's match is only as good as what each person typed at GitHub.
- Set `preferredEmailDomain` in Dex's GitHub connector to your company's domain, such as `example.com`. Dex then reads all of a person's addresses and returns
  the first one of that domain that GitHub verified (its [code](https://github.com/dexidp/dex/blob/master/connector/github/github.go) checks this, and its docs don't say so),
  or the primary address if none fits. A person needs the work address on their GitHub account, as one of
  [several](https://docs.github.com/en/rest/users/emails), to match.
- Dex's docs say that the setting has no effect for a person with a public address. Its code looks at all addresses first, and nobody has tried which is right. Check with a person who has a public address.

A person whose addresses still differ gets the page's "no match" text and the line for an operator.

## Sign out

To sign out, open
`https://inbox.example.com/oauth2/sign_out?rd=https://id.example.com/api/oidc/end-session`.
It clears the proxy's cookie and goes to Pocket ID, which asks the person to confirm the
sign-out and then ends its session. `--whitelist-domain` lets oauth2-proxy redirect to that
host. Without the flag, or without `rd`, only the cookie goes. Pocket ID still knows the
person, so the next page signs them in again and asks nothing.

## When the session ends

The page asks the inbox every few seconds. When the proxy's session has ended, the proxy
answers with a redirect, a 401 or its sign-in page. The page then says "Your sign-in ended"
and shows a "Sign in again" link, which opens in another tab. The page doesn't load itself
again, so a half-written answer stays where it is. It stops asking the inbox until the tab
comes back to the front. Then it notices the new sign-in and hides the line. The inbox
doesn't get an answer that the person sent after the session ended, and the page says so.

Pocket ID ends the proxy's refresh token with the person's own Pocket ID session, which
lasts a day by default. So a person signs in again about once a day. `offline_access` in
`--scope` keeps the inbox signed in past that, even after the person signs out of Pocket
ID.

## Check it

1. Open `https://inbox.example.com` in a private window. The provider asks you to sign in.
2. The page shows no token box. It says that no record lists you yet, or "Signed in as"
   and a name. After [your record lists the sign-in](#be-the-person-of-your-record), the
   name is the record's `user`.
3. With your record in place, answer a task. It is accepted.
4. Wait past an hour with the page open. It still lists tasks.

| You see | Cause |
|---|---|
| The token box, after the provider signed you in | The inbox refused the proxy's token, or got none. The server's log has `caller not identified` with the reason. For `no bearer token`, check `--set-authorization-header` and `authResponseHeaders`, or `--pass-authorization-header` when oauth2-proxy is the reverse proxy. For `expected audience`, check `clientID` |
| The server doesn't start, and its log has `oidc issuer` | `issuer` isn't what the provider's discovery document says, often by a trailing slash |
| ID tokens get 503, and the log has `oidc issuer not reachable` | The server can't read the provider's discovery document. See [When the provider is down](#when-the-provider-is-down) |
| ID tokens get 503, and the log has `oidc issuer names another issuer` | The provider was down when the server started, and now its discovery document names another issuer. Correct `issuer` |
| An error above the token box | The inbox read the token and refuses the person. The message says why |
| 403 on a click, with `Kworkflow-Reason: cross_site` | Another site or subdomain sent the request, or the browser sends no `Sec-Fetch-Site` and the proxy changes `Host`. See [operations](operations.md#the-page-answers-403-behind-a-proxy) |
| oauth2-proxy's page with "403 Forbidden" after you signed in | oauth2-proxy's log has the reason. `email not verified` means `--oidc-email-claim=sub` is missing. `invalid_request` means `--code-challenge-method` is missing. It also happens when you open the inbox on `http` |
| oauth2-proxy's page with "500 Internal Server Error" after you signed in | oauth2-proxy's log has the reason. `invalid_client` means the client secret is wrong. `neither the id_token nor the profileURL set an email` means `--oidc-email-claim=sub` is missing |
| The provider says that the callback URL isn't registered | `--redirect-url` and the client's Callback URL differ |
| Webhooks or direct events stopped, and the sender got a redirect or a sign-in page | The sign-in is on their path. Put it only on [the page and the inbox's API](#which-paths-go-behind-the-sign-in) |
| "Your sign-in ended" after about an hour | The browser didn't get the refreshed cookie. Check `--cookie-refresh` and `addAuthCookiesToResponse` |
| "Your sign-in ended" after about a day | The person's Pocket ID session ended. See [When the session ends](#when-the-session-ends) |
| A page with the button "Sign in with OpenID Connect" | `--skip-provider-button` is missing |
