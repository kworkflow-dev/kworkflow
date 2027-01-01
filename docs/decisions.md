# Decision log

This page says why kworkflow is built the way it is, and what we turned down. The other docs
say how it works.

Add a decision here when it is hard to undo, or when people will ask about it again. Put the
newest one last. Don't rewrite an old decision. When we change our mind, add a new one, and
write under the old one which decision replaces it.

## 1. Temporal keeps the state, and kworkflow has no database

2026-11-09. In use.

A run waits days for a person, a CI result or an agent, and goes on after a crash or an
upgrade. Temporal does that with workflows it replays, timers, signals and schedules. So
Temporal holds every run, open question and answer. Workflows, triggers and settings are
Kubernetes objects. kworkflow stores nothing anywhere else.

The price is that you run Temporal and back up its database.

We turned down [River](other-engines.md), a job queue on Postgres. It would need only a
database, but we would have to write the part that Temporal already does: run state, waits
and one answer that wins.

We would look again if running Temporal turns out to be what stops people from using kworkflow.
[If this comes back](other-engines.md#if-this-comes-back) names what to try first.

## 2. Each Slack thread is a workflow in Temporal

2026-12-25. In use.

The Slack bridge used to keep in memory which run belongs to which thread and what it still
had to post. When it restarted, it could lose messages or post them twice. Now one Temporal
workflow keeps each thread, and the bridge only carries messages between Slack and the
server.

This is also what lets two bridges work side by side, and what another chat system could
use.

We turned down fixing the losses one at a time in the bridge, because each fix added state
that a second bridge would not have.

We would look again if threads made up most of Temporal's load.

## 3. Rights come from Kubernetes and from the Workflow

2026-12-28. In use.

A Workflow names who may start its runs and who may answer. For the other questions, such as
who may act for a person or talk to an agent, kworkflow asks Kubernetes RBAC. Admins know
RBAC, and it comes with every cluster.

We turned these down:

- OpenFGA and SpiceDB are services with a database of their own.
- Casbin needs a model file and a policy store, for what RBAC does already.
- Cedar runs inside our process and needs no database. It is the one to try first if RBAC is
  no longer enough.

RBAC can only allow. We would look again when an admin needs a rule for the whole install
that forbids something, such as "nobody approves outside office hours".

## 4. Person records are Kubernetes objects

2026-12-28. In use. [#350](https://github.com/kworkflow-dev/kworkflow/issues/350) tracks what is left to build.

A [`Person` record](auth.md#people-and-their-records) says which groups, sign-ins, Slack accounts and
GitHub ID belong to one person, and whether that person is suspended. The identity provider stays the place where an
organization manages its people. kworkflow needs a small copy, and Kubernetes can hold it,
control who reads it and tell every server about a change.

A person acts in Slack only through their record. Up to 0.39.0-alpha.12 the bridge's
settings could name people too. The server then had to compare two names for one person, and a stolen bridge
token could give anyone in the settings any granted group.

We turned down Postgres. It would be one more service to run in two copies and to back up.
If it held people beside Kubernetes, the two could disagree about who is suspended.

We tested 10,000 records. We would look again at tens of thousands of people, if an identity
provider writes changes all the time, or for a history of who did what that people can
search. Postgres would then replace the records in Kubernetes.

## 5. Two copies by default, and one Slack bridge in Socket Mode

2026-12-28. Two copies by default ([#385](https://github.com/kworkflow-dev/kworkflow/pull/385)), a
worker that finishes its calls when it stops ([#391](https://github.com/kworkflow-dev/kworkflow/pull/391))
and webhook mode for Slack ([#392](https://github.com/kworkflow-dev/kworkflow/pull/392),
[#398](https://github.com/kworkflow-dev/kworkflow/pull/398)) are merged. A test kills a server and
a worker during a run, and a controller while a Workflow changes
(`TestRunsSurviveTheDeathOfAServerAndAWorker`). The bridge's old polling mode is gone too, so the
bridge keeps no thread of its own.

One pod that dies must not stop kworkflow. GitHub doesn't send a webhook again, so with one
server, events are lost while it is down. The server, the worker and the controller run
as two copies by default, and every new process must be able to.

The Slack bridge stays at one copy in Socket Mode, where it opens a connection to Slack and
needs no public address. Slack allows up to 10 such connections, but it
[recommends HTTP for production](https://docs.slack.dev/apis/events-api/comparing-http-socket-mode).
So installs that need two bridges use [webhook mode](slack.md#webhook-mode), where Slack sends
HTTP requests and the chart runs two bridges by default
([#127](https://github.com/kworkflow-dev/kworkflow/issues/127)).

We turned down a message broker in front of the server. It would keep events while both
servers are down, but it is one more service that must not fail. GitHub's own script
[gets lost webhooks back](operations.md#get-lost-webhooks-back) instead.

We would look again if installs that can't have a public address need two bridges.

## 6. A login proxy signs the browser in

2026-12-29. In use.

A person signs in to the inbox page with an identity provider. A login proxy in front of the
inbox, such as oauth2-proxy, does the browser's part: the redirect to the provider, the
cookie, the refresh and the sign-out. It passes the provider's ID token on, and the inbox
verifies that token itself. The inbox trusts no header that names a user, because anything
in the cluster could set one. Any provider with OpenID Connect works, and
[sign-in](sign-in.md) sets up Pocket ID.

It costs one more process to run, and two settings that must agree with the server: the
client's ID, and a proxy that passes `Host` and the token on.

We turned down a sign-in inside the inbox. It is about 400 lines for the redirect, the
callback, the cookie, the refresh and the sign-out, and two servers would share a cookie
key. We also turned down shipping Dex with kworkflow. An install that has a provider needs
no second one, and an install without one keeps static tokens.

We would look again if the inbox has to accept more than one issuer, or if machines need a
token exchange that a proxy can't do.

## 7. The server takes people over SCIM, with its own routes

2026-12-31. In use.

An identity provider pushes its people into `Person` records at `/scim/v2/` of the server. The
routes are our own and serve only what Pocket ID sends: `GET`, `POST`, `PUT` and
`DELETE` of users and groups. The push writes the `scim` block of a record, with a merge patch that fails when somebody else wrote the
record meanwhile, and one account, the sign-in. It doesn't use server-side apply, because that can't clear a
field that somebody else also owns. A push that takes access away never checks the sign-in or a clash. An admission policy holds the server's account to that,
and the chart refuses any `usernameClaim` but `sub`, so a new person's name never depends on an address
that somebody typed. One source and one Secret of tokens serve the push.

We turned down the library elimity-com/scim. For Pocket ID it adds about 5,700 lines and two
dependencies, has no release past v0.1, and warns that a minor version can break its users, for
`PATCH` and filters that Pocket ID never sends. We also turned down a guard against a push that
removes everybody. In Pocket ID that state means that nobody may use the app, and a guard would let people act
whom the provider just removed. The next sync undoes it.

We would look again when authentik, Entra or Okta come, which send `PATCH` and filters, or when the
push needs more than one source.

## 8. A terminal signs in with a code

2026-12-31. In use.

`kw` shows a code, and the person enters it in a browser on any device. `kw` often runs in a
container or on a small device, without a browser of its own. The inbox accepts ID tokens for
`kw`'s client next to the login proxy's, and still has no sign-in endpoints itself.

We turned down a redirect to a port on the machine that `kw` runs on, because the browser is often
on another one. We also turned down sharing the proxy's client, because that one has a secret.

The price is that somebody can send a person a code and be signed in as them if they enter it. The
[docs](sign-in.md#sign-in-from-a-terminal) warn about it.

## 9. A pushed address connects a Slack account, with no code

2026-12-31. In use.

With `people.connect.byEmail`, the Slack bridge connects a Slack account that no record lists to the pushed record whose address is the
address that Slack has confirmed for the account. The first message only connects: the person reads whom the bridge
connected, and asks again. We chose it over a link to the web page or a code in Slack, because the provider already says who owns
the address, and a person who has an account there has nothing else to do. The server decides from a live list of the
records, compares ASCII addresses only, and adds nothing when two records have the address or a record already lists the account.
An admission policy limits the server to one `slack` account on a pushed record that has none and is on.

The cost is that an address is a right: whoever may edit one at the provider can take over the Slack account of the person whose
address they type. So the setting is off by default, the docs name `ALLOW_OWN_ACCOUNT_EDIT=false` first, and the log names the record and
the account of each connect. We did not add `status.connected` or a time window, which the link plan had for records without a
push, because the provider drops a removed person's address.

We would look again when people without a provider want the same, which needs an address written by an operator.

## 10. A signed link connects a Slack account to a record that exists

2027-01-01. Decided. The server, the page and the Slack button are in.

With `people.connect.byLink`, a person who signs in with OIDC connects their Slack account to their own Person record by a private link,
with or without SCIM. The link holds the Slack account and a keyed hash of the address that Slack confirmed. The inbox signs it with its own key and
stores nothing, so any copy of the server takes it, and it works for 30 minutes. The person signs in, sees both accounts, and the
server connects them only when the token's verified address is the same ASCII address. It adds one account to a record that exists, and makes no
record, group or sign-in.

The Slack bridge gives the link as a button in a note that only the person sees, and puts it in no public message, log, trace or metric. The bridge asks only when the chart sets `connect` (for `byEmail` or `byLink`), and the server's answer says
whether the person is connected or gets a link. It keeps a link for 30 seconds, so a second message shows the same one. When Slack refuses the note, nothing takes its place, and a failed try reads "try again in a minute", not a request for a record.

We chose it over a code to type in Slack, because a forwarded link fails at the address and a forwarded code would not. We also left out
making a record for a new person. Whoever gives records, an operator or the provider, still decides who has rights, and the server
needs no `create` on `people` without SCIM.

The cost is that a server that somebody took over, without SCIM, can add a Slack account of its choice to a record that has none. The admission
policy allows nothing else, and [auth](auth.md#a-slack-account-by-a-link) says what to look at after such a takeover.

We would look again when people ask for a record to be made for them.

## 11. A Group can list people by name

2027-01-01. In use.

A person in Slack has no token, so the groups of a token can't reach them. A Group now lists people by `spec.user`, and
its object name is the group's name, so an install with OIDC and no SCIM keeps its groups in Git. The push keeps
its own Groups, in a `scim` block, and a Group has one kind or the other.

We turned down two ways. One is having the record remember the token's groups: it would go stale until the next sign-in,
and somebody who left would keep the groups for good. The other is writing Groups at sign-in, which would give the server
the right to write Groups even with SCIM off, and lets two sign-ins collide on one object. The cost is that a group lost at
the provider counts in Slack until an operator edits the Group. On the web a Group by name reaches only a person whose record lists the `oidc` sign-in.
