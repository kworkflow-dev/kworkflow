# Git push through the egress gateway

Question: can an agent on kagent's Substrate runtime clone and push a private GitHub
repository over HTTPS when the token never enters the sandbox? The idea is that the egress
gateway adds the `Authorization` header to traffic to `github.com`, the same way
`RemoteMCPServer.spec.headersFrom` Secrets reach MCP servers. The Harness `env` field
takes literal values only, so a git credential can't arrive as a secret environment
variable.

## Answer

Yes, with one condition. Git has to send an `Authorization` header on every request. The
gateway replaces whatever value that header has, on every request to the granted origin,
and doesn't add a missing header. So git sends a placeholder, and literal Harness `env`
entries can configure it, because the placeholder isn't a secret.

[`docs/git-egress/run.sh`](git-egress/run.sh) showed this on kagent 1.0.1 with Substrate
1.0.0 in a kind cluster. kagent 1.0.1 is commit 558e3d7. A standalone sandbox and an Agent
on the `claude: {}` Harness each cloned, committed and pushed. The git server got the
injected credential on every request. The credential wasn't in the sandbox's filesystem
or in either one's process environments, as far as that run searched them.
[Evidence](#evidence) says what that run searched and what the script searches now.

## How the gateway does it

These come from the kagent v1.0.1 and Substrate v1.0.0 sources:

- An `EgressPolicy` destination is an HTTP(S) DNS origin, such as `https://github.com`.
  A wildcard can replace the leftmost label, as in `https://*.example.com`. Every path on
  the origin is allowed, so the grant isn't limited to MCP routes
  (`go/core/internal/egress/destination.go`, `ParseOrigin`). A destination's
  `authentication` names a header, a literal prefix and a `secretKeyRef`
  (`go/core/internal/translator/egress.go`). An Agent selects policies through
  `spec.egressPolicyRefs`, and a SandboxTemplate through the same field.
- kagent compiles each origin to a Substrate `HttpsRule` with a `ReplaceHeaders` effect
  that names an `ate-secret://` URI in place of the value
  (`go/core/internal/substrate/policy.go`).
- The egress gateway is agentgateway (`atenet-egress`), with Substrate's `atenet` as its
  external processor. It terminates the sandbox's TLS with a leaf from the
  `egress-mitm-ca-pool` CA, then opens a new TLS connection to the real origin and checks
  it against the public roots. kagent mounts that CA's bundle into each actor at
  `/run/kagent/egress/trust-bundle.pem` and points `GIT_SSL_CAINFO`, `SSL_CERT_FILE`,
  `CURL_CA_BUNDLE` and others at it (`go/core/internal/substrate/actor_template.go`).
  Harness `env` can't override those variables.
- `atenet` decides each request on its Host header, and the TLS SNI must name the same
  host. It replaces a credential header only when the request already carries that header,
  and it sets the value to the prefix followed by the Secret
  (`cmd/atenet/internal/router/egress/credentials.go`, `applyEffects`, in Substrate). It
  rejects `CONNECT` and WebSocket requests, so git must not use an `https_proxy`.

## Run

```shell
DOCKER_CONTEXT=<a Docker context> docs/git-egress/run.sh
```

The script needs kind, kubectl, helm, docker, curl, jq, openssl and internet access. It
creates a kind cluster with the feature gates Substrate needs (`kind-config.yaml`). Then it
installs kagent 1.0.1 with the released `kagent install` and sets
`config.sandboxes.guestImage` to the 1.0.1 sandbox guest. It runs the checks, then deletes
the cluster and the work directory it made. `KEEP=1` keeps both, with the kubeconfig in
the work directory. `WORK=<dir>` uses that directory, which the script then leaves in
place. It holds the credential in `basic`, so delete it when you're done. The script stops
before it changes anything if the cluster `kw-git-egress` exists, for example from a run
with `KEEP=1`. The run took about 9 minutes on an 8-CPU arm64 VM, using the gVisor worker.

If a template stays not Ready with `GoldenActorCrashed` and "while creating overlay
superblock: input/output error", the VM's disk reported write errors earlier, for example
when the host disk filled. The kernel log then shows "Cannot mount volatile when upperdir
has an unseen error". Running `sync -f` on the Docker data filesystem inside the VM clears
the state.

A git server in the cluster, `git.gitsrv.svc.cluster.local`, stands in for github.com
([`gitserver/`](git-egress/gitserver/main.go)). It serves one repository through
`git http-backend`. It accepts a request only when the `Authorization` value equals the
one in its Secret. For each request it logs whether the header was missing, the
placeholder, the injected value or something else. The credential has GitHub's form:
`Basic base64("x-access-token:<random>")`. The script generates it on the machine that runs
the script, into `basic` in the work directory, and stores it in two Secrets:
`gitserver-auth` in `gitsrv` and `github-git-auth` in `kagent`.

The run changes the gateway, because the gateway checks upstream certificates against the
public roots in its image and the stand-in's CA isn't one of them. It replaces the
gateway's whole root bundle with Alpine's roots plus the stand-in's CA. github.com has a
public certificate and needs no change. Don't patch a production gateway this way.

`sandbox.yaml` holds the grant under test and a SandboxTemplate. `agent.yaml` holds the
`claude: {}` Harness, the Agent, and a scripted Anthropic model (mockllm). The model asks
Claude Code to run one Bash command. That command clones, collects the evidence, commits
it and pushes.

The placeholder reaches git through git's environment configuration:

```yaml
env:
  - {name: GIT_CONFIG_COUNT, value: "1"}
  - {name: GIT_CONFIG_KEY_0, value: http.https://github.com/.extraHeader}
  - {name: GIT_CONFIG_VALUE_0, value: "Authorization: Basic kagent-credential-injected"}
```

## Evidence

### The recorded run

This is the output of `spikes/git-egress/run.sh` at commit b80f043, before the script
moved here. The indented lines are the git server's log.

```text
== cluster
== kagent 1.0.1
== stand-in for github.com
== sandbox
PASS push: clone, commit and push with only the placeholder header in the sandbox
  2026/12/08 22:59:50 GET /repo.git/info/refs?service=git-upload-pack auth=injected
  2026/12/08 22:59:50 POST /repo.git/git-upload-pack auth=injected
  2026/12/08 22:59:50 POST /repo.git/git-upload-pack auth=injected
  2026/12/08 22:59:50 GET /repo.git/info/refs?service=git-receive-pack auth=injected
  2026/12/08 22:59:50 POST /repo.git/git-receive-pack auth=injected
PASS every-request-injected: each clone and push request reached the server with the injected credential
PASS replace-not-add: without the placeholder, the request arrives with no Authorization header and gets 401
PASS credential-helper: a helper that returns a placeholder password also works, after one 401
  2026/12/08 22:59:54 GET /repo.git/info/refs?service=git-upload-pack auth=none
  2026/12/08 22:59:54 GET /repo.git/info/refs?service=git-upload-pack auth=injected
  2026/12/08 22:59:54 POST /repo.git/git-upload-pack auth=injected
PASS github-mitm: a public github.com repository through the gateway, trusting its CA
PASS github-mitm-ca: the same without GIT_SSL_CAINFO fails: the gateway terminates TLS
PASS not-granted: a host with no grant does not resolve
PASS sandbox-no-credential: no file or process environment in the sandbox holds the credential
PASS sandbox-sees-placeholder: the same search finds the placeholder, so it covers the environment
== claude Harness
PASS claude-push: Claude Code's Bash tool clones and pushes from an Agent on the claude Harness
PASS claude-pushed: the server's main branch has the agent's commit
  2026/12/08 23:00:21 GET /repo.git/info/refs?service=git-upload-pack auth=injected
  2026/12/08 23:00:21 POST /repo.git/git-upload-pack auth=injected
  2026/12/08 23:00:21 POST /repo.git/git-upload-pack auth=injected
  2026/12/08 23:00:22 GET /repo.git/info/refs?service=git-receive-pack auth=injected
  2026/12/08 23:00:22 POST /repo.git/git-receive-pack auth=injected
PASS claude-no-credential: the agent's environment dump, pushed with the fix, lacks the credential
PASS claude-sees-placeholder: the dump holds the placeholder
```

The push checks hold as recorded. The credential search in that run was weaker than its
output says:

- In the sandbox it searched one dump of `env`, `cat /proc/[0-9]*/environ` and
  `git config -l`, plus a tar of `/`. Both discarded their errors, so an environment it
  couldn't read, or a file tar skipped, went unnoticed. The archive could also hold a
  partial copy of itself.
- The placeholder control ran on the whole dump. The shell's own `env` output holds the
  placeholder, so the control passed whether or not any `/proc` read returned anything.
- For the Claude agent it searched only that dump, not the agent's filesystem.
- Nothing showed that the count finds the credential when it's present.

### What the script checks now

No cluster has run the current script yet, so none of its search checks has run either.
The only tests ran `collect.sh` on a fake `/proc`, and the check functions in `run.sh`
against a fake `kubectl`, with inputs that each check must pass and inputs it must fail.
The push checks are unchanged.

In the sandbox and in the Claude agent, [`collect.sh`](git-egress/gitserver/collect.sh)
collects the evidence. It reaches each one through the clone, because the git server's
seed commit holds it. It reads `/proc/<pid>/environ` for every process except its own, and
records the PID and command name of each process it read. It counts the reads that
succeeded, the reads that failed, and the processes that exited before it read them. A
read that fails with "No such file" or "No such process" counts as exited, and any other
failure counts as failed. It archives a list of directories into `/dev/shm`, then moves
the results into the workspace. In the sandbox it archives every top-level directory
except `/dev`, `/proc` and `/sys`. In the Claude agent it archives `$HOME`, `~/.claude`
(or `$CLAUDE_CONFIG_DIR`) and `/data/workspace`. run.sh downloads the results from the
sandbox. The agent pushes them with its commit.

- `push`, `every-request-injected`: the `info/refs` GETs, both `git-upload-pack` POSTs and
  the `git-receive-pack` POST each carried the injected credential.
- `replace-not-add`: without the placeholder, git's first request arrives with no
  `Authorization` header and the server answers 401. git then has no credential to offer.
- `credential-helper`: a credential helper that returns a placeholder password also works.
  The first request gets a 401, then git retries with `Authorization: Basic ...`, which the
  gateway replaces. `extraHeader` saves that round trip.
- `github-mitm`, `github-mitm-ca`: the sandbox reaches the real github.com through the
  gateway. With `GIT_SSL_CAINFO` unset, git sees a self-signed certificate in the chain, so
  the gateway terminates TLS for github.com too.
- `not-granted`: a host with no grant doesn't resolve inside the sandbox.
- `credential-search`: the count finds the credential in the git server's own copy, so a
  count of 0 in the other checks means the credential is absent, not that the search is
  broken.
- `sandbox-environ-read`, `claude-environ-read`: no read failed, and the reads include a
  process other than `collect.sh`: PID 1 in the sandbox, and a process named `node` or
  `claude` in the agent. A FAIL here means the search didn't cover every process, for
  example because Claude Code runs as a user that can't read other processes'
  environments. The claim then covers only the processes it read.
- `sandbox-archive`, `claude-archive`: the archive passes `gzip -t`, holds at least a
  minimum number of entries (500 in the sandbox, 20 in the agent), and tar exited 0. In
  the agent, tar may also exit 1 when every error is a file that changed while tar read it,
  such as Claude Code's session log. The output shows tar's errors and the entry count.
  These minimums are guesses that no run has checked. A status of 1 with an empty
  `tar.log` fails.
- `sandbox-no-credential`, `claude-no-credential`: no line of the process environments or
  the archive holds the `Authorization` value or the bare token. See
  [What the search can't find](#what-the-search-cant-find).
- `sandbox-sees-placeholder`, `claude-sees-placeholder`: the environments of processes
  other than `collect.sh` hold the placeholder, so the reads returned real environments.
  A parent shell of `collect.sh` counts, so this doesn't show that PID 1 or the agent's
  process holds the placeholder.
- `claude-push`, `claude-pushed`: an Agent on the `claude: {}` Harness pushed through
  Claude Code's Bash tool. The `claude-harness` 1.0.1 image ships git 2.49.1.

The search pipes each file into the git server's pod. There `grep` counts the lines that
hold the credential, and only the count comes back. The script doesn't print the value.
`credential-search` passes only on a count of 1 or more. When the server's copy of the
value is empty, the pod prints no count, so that check fails.

#### What the search can't find

`grep` matches the `Authorization` value or the bare token only as plain bytes, on the
decompressed archive and the raw environments. It doesn't find:

- the token alone in base64, as opposed to the whole `x-access-token:<token>` value,
- a compressed file inside the archive, such as a gzip file or a git object,
- the token in UTF-16 or another encoding that isn't plain ASCII.

The places where git or Claude Code would keep a credential hold it in plain text.
`.git-credentials` and `git config` hold the token or the header value as written, Claude
Code's session JSONL files hold tool output as UTF-8 text, and process environments hold
plain strings. The search covers those. A tool that compressed or re-encoded the token
before writing it would get past the search.

#### What the script assumes

No run has checked these:

- The sandbox image, `alpine/git`, has BusyBox `tar`, not GNU `tar`. BusyBox doesn't
  report a file that changed while it read it, so the exemption for that error only
  applies in the agent.
- Each image's `/dev/shm` is writable and has room for the archive, and its `mktemp`
  takes `-p`.
- The exec user in the sandbox can read PID 1's environment, and Claude Code's process is
  named `node` or `claude`. If either is wrong, `environ-read` fails.

## For the fixer

A fixer agent can clone, build, test and push. It doesn't need to commit through GitHub API
tools. What it needs:

1. A Secret in the Agent's namespace whose value is `base64("x-access-token:<token>")`.
   The policy's prefix is `"Basic "`. The run didn't show whether GitHub also accepts
   `Bearer <token>` on git endpoints.
2. An `EgressPolicy` with `origin: https://github.com` and that `authentication`, selected
   by the Agent's `egressPolicyRefs`. The Substrate release's
   `credentialProvider.namespacePolicies` must let the Agent's atespace read Secrets in
   that namespace. `kagent install` grants this for the namespace it installs into, which
   is `kagent` by default.
3. The three `GIT_CONFIG_*` entries above on the Harness `env`, scoped to
   `https://github.com/`.

## Limits

- The token stays out of the sandbox, but any process in the sandbox can use it. The
  fixer builds and tests the pull request's code, and that code, or a prompt injected
  through the pull request, runs in the same sandbox. Any process there can send requests
  to github.com, and the gateway adds the token to each one. Such a process can push to
  every repository and branch the token can write to, including `.github/workflows` files
  if the token has the Workflows permission. To limit the damage:
  - Use a GitHub App installation token limited to the repositories the fixer may push to,
    without the Workflows permission. See [One App per role](github-access.md#one-app-per-role).
  - Protect `main` with a branch ruleset, as
    [Protect the target branch](github-access.md#protect-the-target-branch) describes.
  - Have the fixer push to a working branch, and merge only through a pull request with a
    required review.
- The gateway replaces any `Authorization` value on a request to the granted origin, not
  only the placeholder. A request that carries its own credential for github.com leaves
  with the fixer's token.
- `api.github.com` is a separate origin, so `gh` and API calls need their own destination
  with an `Authorization: Bearer` header. The run didn't try it.
- A `github.com` grant can conflict with another binding on the same origin, such as a
  second policy on the same Agent. The run didn't test which one applies. Keep one
  binding per origin.
- The gateway doesn't stop a destination from echoing the token back. The run didn't check
  whether any github.com endpoint does.
- Installation tokens expire after an hour. External Secrets Operator's
  `GithubAccessToken` generator can rewrite the Secret before then, as
  [Mint the token](github-access.md#mint-the-token) shows. The gateway's credential cache
  can take up to five minutes to see a new value, according to kagent's
  credential-injection docs. So the refresh interval must leave the old token at least
  five minutes of life. The 30-minute interval there leaves 30.
- Git LFS downloads may come from other hosts, which need their own grants. The run didn't
  try LFS.
- The run's stand-in needed the gateway's root bundle replaced. That patch is for the
  experiment only.

## Other options (not run)

- A git credential helper that fetches a token from a local metadata endpoint. The token
  enters the sandbox's memory and any process there can read it.
- A sidecar that mints GitHub App installation tokens. The same exposure applies unless
  the sidecar is the egress gateway itself.
- Cloning in an init step outside the sandbox. This keeps the token out but gives read-only
  access, because the push still has to leave the sandbox.
- `actorJwt` authentication instead of a Secret. GitHub doesn't verify Substrate's actor
  tokens, so this would need a token-exchange service.
