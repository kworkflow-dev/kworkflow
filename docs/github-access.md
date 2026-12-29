# GitHub access and webhook delivery

kworkflow and its agents reach GitHub in both directions. Agents call GitHub's API to
read pull requests, post reviews and propose workflows. GitHub posts webhooks to the
kworkflow server, and those deliveries start runs. This page covers the credential
for each job and how to get webhooks into the cluster.

## What needs GitHub

| Need | Direction | Credential |
|---|---|---|
| An agent reads a pull request, as in [`examples/pr-review`](../examples/pr-review/README.md) | Cluster to GitHub | Pull requests and Contents, read-only, on the repositories it reviews |
| GitHub tells the cluster that a pull request opened or CI finished | GitHub to cluster | The webhook secret, which the `github` profile checks against each key in the EventSource's `secretRef` |
| An agent posts a review or a comment | Cluster to GitHub | Pull requests and issues, write, on the repositories it reviews |
| An agent proposes a workflow as a pull request (`authoring-gitops`) | Cluster to GitHub | Contents and pull requests, read and write, on the GitOps repository |
| An agent clones and pushes over git | Cluster to GitHub | Contents, write, on the repositories it pushes to. The egress gateway adds the token, as [Git push through the egress gateway](git-egress.md) shows |

An agent can read pull requests and files through GitHub's hosted MCP server, which
authenticates each request with a GitHub token. The `pr-review` example uses
`api.githubcopilot.com/mcp/readonly` with the header
`X-MCP-Tools: pull_request_read,get_file_contents`, so the server offers only those two
read-only tools. kagent's egress gateway adds the token from a Secret. The same gateway
adds the token when an agent in a kagent sandbox clones or pushes over HTTPS.
[Git push through the egress gateway](git-egress.md) tests this and lists its limits.

## Use a GitHub App

A fine-grained personal access token is enough for a test. For anything that writes, use a
GitHub App instead:

- You install it on only the repositories it needs, with only the permissions it needs.
- Its installation tokens expire after an hour.
- The App, not a person, authors its pull requests, so a person can approve them.

External Secrets Operator's `GithubAccessToken` generator mints installation tokens. The
ExternalSecret's `refreshInterval` replaces each token before it expires. The cluster stores
only the App's private key. Each generator names its own repositories and permissions,
which can be narrower than the App's, so give each consumer its own generator.
[The GitOps authoring credential](#the-gitops-authoring-credential) shows a generator and
the ExternalSecret that uses it.

### One App per role

A generator narrows one token, not the App. Whoever holds an App's private key can mint a
token with all of the App's permissions on every repository the App is installed on, and
the key works until someone deletes it. Give each role its own App, so that each key can do
one job:

| App | Installed on | Repository permissions | Private key in the cluster |
|---|---|---|---|
| Events | Every repository whose events start runs | Read-only, one per event it subscribes to: Pull requests for `pull_request`, Issues for `issue_comment`, Checks for `check_suite` | No. Sending webhooks needs only the webhook secret. |
| Reviewer | The repositories it reviews | Contents read, Pull requests and Issues write | Yes |
| Authoring | The GitOps repository only | Contents and Pull requests write | Yes |

Install each App on selected repositories, not on all of them. An App sends the events of
every repository it is installed on to its one webhook URL. A repository or organization
webhook with the same secret works instead of the events App.

### Separation of duties

No identity should both write a change and approve it, or both approve a change and merge
it:

| Duty | Held by | What stops it doing more |
|---|---|---|
| Write a change | The authoring App, or a person | GitHub doesn't let a pull request's author approve it |
| Approve a change | A person. The reviewer App's review is advice. | The target branch requires a review from a code owner, and `CODEOWNERS` lists only people |
| Merge a change | A person, or the authoring App once a person approved | The reviewer App has no Contents write, which merging needs. Branch protection keeps the authoring App from merging before approval. |

Pull requests write is enough to submit an approving review on a pull request someone else
opened, and both the reviewer App and the authoring App have it. GitHub doesn't say whether
an App's approval counts toward "Require approvals", so assume it may. A rule that asks for
a code owner's review doesn't accept it, as long as no App is a code owner.
[Protect the target branch](#protect-the-target-branch) sets that rule up. If a job merges
some pull requests on its own, such as low-risk ones the reviewer approved, give the job
its own credential. Don't give it the reviewer's or the authoring App's.

These controls need branch protection. On a private repository without it, see
[Limit what a merge can apply](#limit-what-a-merge-can-apply).

## The GitOps authoring credential

The `authoring-gitops` process creates a branch, commits one file, and opens, retitles,
lists and closes pull requests on one repository. It needs these repository permissions,
on that repository only:

| Permission | Access | Used for |
|---|---|---|
| Contents | Read and write | Reading the workflows directory, creating and moving the branch, committing the file |
| Pull requests | Read and write | Opening, retitling, listing and closing pull requests |
| Metadata | Read-only | Required by GitHub for every token |

On every request, it reads the token from the file `token` in a mounted Secret, so a
rotated Secret takes effect without a restart. Set the Secret's name in
`authoring.gitops.tokenSecret`.

### Protect the target branch

Contents write lets the token push to any branch it can reach. The server also moves the
agent's branch on every proposal, so a pull request someone approved can get new content
before it merges. GitHub's own rules close both gaps. On the target branch
(`authoring.gitops.branch`), add a branch protection rule (Settings, Branches) or a ruleset
(Settings, Rules, Rulesets) with these settings on:

| Setting | Why |
|---|---|
| Require a pull request before merging | The token can't push to the target branch directly |
| Require approvals, at least 1 | A change needs a review |
| Require review from Code Owners | The review has to come from a person in `CODEOWNERS`, not from an App with Pull requests write |
| Dismiss stale pull request approvals when new commits are pushed | A new proposal to the same name drops the approval it had |
| Require approval of the most recent reviewable push | The last push needs approval from someone other than its pusher |
| Do not allow bypassing the above settings (a branch protection rule), or an empty bypass list (a ruleset) | Holds even when the token belongs to a repository admin |

The code-owner rule applies only to files that have an owner. Put `CODEOWNERS` in
`.github/` on the target branch, with a catch-all line that names people or a team with
write access. A catch-all also stops the authoring App from changing `CODEOWNERS` itself
without a code owner's review. List at least two people, because nobody can approve their
own pull request:

```text
* @alice @bob
```

GitHub doesn't let a pull request's author approve it. With a personal access token, the
pull requests are yours, so someone else has to approve them. With a GitHub App, the App
is the author and you can approve.

The server doesn't check these settings at startup. Reading a branch protection rule needs
the Administration permission, which the token should not have. The rules endpoint the
token can read shows neither branch protection rules nor who may bypass a ruleset.

### Limit what a merge can apply

Branch protection and rulesets on a private repository need GitHub Pro, Team or
Enterprise. On GitHub Free, they're available only for public repositories. Without them,
the authoring token can push straight to the target branch with no pull request, and a
pull request can change after its approval. Your GitOps tool applies whatever reaches that
branch. Make the repository public, upgrade, or accept that risk. In every case, two
changes limit what a push or a merge can apply:

- Keep authored workflows in a repository of their own. The authoring App is installed
  only there, so its token can't change anything else your GitOps tool applies.
- Apply that repository as a service account that can only manage Workflows,
  WorkflowTriggers and kagent RemoteMCPServers in `authoring.namespace`. These are the
  kinds that `proposeWorkflow` and `proposeTool` write. In Flux, set
  `spec.serviceAccountName` on the Kustomization, which impersonates a ServiceAccount in
  the Kustomization's own namespace. Without it, Flux applies as cluster admin. Keep the
  Kustomization itself out of the authored repository, so a change there can't swap the
  service account. A manifest of any other kind then fails the Kustomization's apply,
  whoever pushed or merged it.

### Mint the token

**For a test**, create a fine-grained personal access token with access to only the GitOps
repository and the permissions above, and store it as the Secret's `token` key.

**For the long term**, install a GitHub App with those permissions on that one repository,
and let External Secrets Operator mint its installation tokens. The cluster stores only the
App's private key. The tokens expire after an hour, and the generator replaces them first:

```yaml
apiVersion: generators.external-secrets.io/v1alpha1
kind: GithubAccessToken
metadata:
  name: authoring-gitops
  namespace: kworkflow
spec:
  appID: "<app id>"
  installID: "<installation id>"
  repositories: [<gitops-repo>]
  permissions:
    contents: write
    pull_requests: write
  auth:
    privateKey:
      secretRef:
        name: authoring-gitops-app   # the App's private key
        key: private-key.pem
---
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: github-authoring
  namespace: kworkflow
spec:
  refreshInterval: 30m   # under the token's one-hour lifetime
  target:
    name: github-authoring   # authoring.gitops.tokenSecret
  dataFrom:
    - sourceRef:
        generatorRef:
          apiVersion: generators.external-secrets.io/v1alpha1
          kind: GithubAccessToken
          name: authoring-gitops
```

The generator writes the token under the key `token`, which is the key the process reads.

## Getting webhooks in

GitHub needs a public HTTPS URL for `POST /hooks/<namespace>/<source>` on the
kworkflow server. Expose only the `/hooks/` path. Keep the inbox API and the direct
event API off the public route. Each webhook profile authenticates every delivery, with an
HMAC signature or a bearer token, before it starts anything.

Set the GitHub webhook's content type to `application/json`, because the gateway reads no
form-encoded body. The Secret that holds the webhook key must list the source in its
`kworkflow.dev/event-sources` annotation, or the server refuses to use it.
[The pull request review example](../examples/pr-review/README.md#fill-in) shows both.

GitHub does not redeliver a failed delivery on its own. The route has to be up when events
happen, or a person redelivers from the webhook's settings, in the repository or the App.
[A script of GitHub's](operations.md#get-lost-webhooks-back) can do that on a schedule.
To test a workflow without a public route, `test/e2e/send-github-pr.sh` replays a real pull
request as a signed delivery, posted straight to the server.

| Option | How it works | Needs | Good for | Watch out for |
|---|---|---|---|---|
| Your existing ingress | An Ingress or Gateway route for `/hooks/` on a public hostname | A public IP or load balancer, and a TLS certificate | A cluster that already serves public traffic | Route only `/hooks/`, not the whole server |
| Relay (smee.io with the gosmee client) | GitHub posts to a relay channel, and a client in the cluster pulls and forwards each event | Nothing but the client | Testing | Anyone with the channel URL can read the payloads. The HMAC check still rejects forged events. Self-hosting the gosmee server fixes the privacy |
| Cloudflare Tunnel | `cloudflared` in the cluster keeps an outbound connection to Cloudflare, which serves a public hostname | A domain on Cloudflare DNS | A durable route with no open ports | Cloudflare terminates TLS and sees the payloads. Restrict the tunnel to `/hooks/` |
| Tailscale Funnel | The Tailscale operator gives a Service a public `*.ts.net` name | A Tailscale account | A durable route without a domain | Funnel serves only a few ports. Payloads pass through Tailscale's relays, encrypted end to end |
| A small VPS as the front door | A reverse proxy such as Caddy on the VPS forwards over WireGuard or Tailscale to the cluster | A VPS and its upkeep | Full control of the public edge for a cluster with no public IP | One more machine to patch and monitor |
