# Web research with a headless browser

A research request, posted as a CloudEvent, starts a run. The `web-researcher` agent opens
web pages through [Playwright MCP](https://github.com/microsoft/playwright-mcp), which
drives a Chromium that [browserless](https://github.com/browserless/browserless) runs in the
cluster. [agentgateway](https://agentgateway.dev) sits between the agent and Playwright MCP.
The agent replies with a short summary and the pages it cites. The run's output is that
summary and the list of citations.

The run has no approval step. The agent opens and reads public pages, and the reply goes
back to whoever sent the request.

## Files

1. `browser.yaml`. The browserless Chrome policy `ConfigMap`, `Deployment`, `Service` and
   NetworkPolicy.
2. `playwright-mcp.yaml`. The Playwright MCP `ConfigMap`, `Deployment`, `Service` and
   NetworkPolicy.
3. `agentgateway.yaml`. The agentgateway `ConfigMap`, `Deployment`, `Service` and
   NetworkPolicy, and the `RemoteMCPServer` that points at agentgateway.
4. `agent.yaml`. The `Harness` and the `Agent`, bound to the browser's reading and
   navigation tools.
5. `workflow.yaml`. The `direct` `EventSource`, the `Workflow` and the `WorkflowTrigger`.

The images are `ghcr.io/browserless/chromium:v2.64.3`,
`mcr.microsoft.com/playwright/mcp:v0.0.86` and `cr.agentgateway.dev/agentgateway:v1.7.0`.

## License

Playwright MCP and agentgateway are Apache-2.0. The browserless image is under SSPL-1.0 or a
Browserless commercial license. Browserless says commercial use, or use in closed-source CI,
needs the commercial license. See the licensing section of
[browserless's README](https://github.com/browserless/browserless).

## Who may call the browser

Playwright MCP has no caller authentication, so agentgateway does it:

- **Caller.** agentgateway admits a request only with the bearer token from the
  `playwright-mcp-auth` Secret. The `RemoteMCPServer` names that Secret in `headersFrom`,
  and Substrate's egress gateway adds the header outside the agent's runtime. The token
  names no agent. Any `Agent` in the `kagent` namespace that binds the `playwright` server
  sends it.
- **Tools.** agentgateway lists and runs only the ten tools in `agent.yaml`. It refuses
  `browser_run_code_unsafe`, `browser_evaluate`, `browser_file_upload` and every other
  tool, whatever the agent binds.
- **URLs.** agentgateway opens a `browser_navigate` or `browser_tabs` URL only when it is
  `http` or `https` and its host is an ASCII domain name: letters, digits, hyphens and
  dots, with a last label that starts with a letter, and an optional port. It refuses
  `localhost` and names under it. Chrome reads some characters in a host differently from
  the check, so the check refuses them all instead: IP addresses in any form, percent
  escapes, backslashes, tabs and newlines, and non-ASCII characters such as `。` or
  fullwidth digits. So it refuses a host in Unicode, such as `bücher.ch`, and accepts its
  punycode form, `xn--bcher-kva.ch`. It refuses a URL with a user name or password, such
  as `https://user@example.com/`, `data:`, `javascript:`, `blob:` and `file:` URLs, and
  schemeless ones such as `127.0.0.1:3000`. A call whose `url` isn't a string fails with
  `guardrail check failed`. The check sees only the URL the agent asks
  for. Only Chrome's policy and the NetworkPolicies limit the other navigations: a
  redirect, a link the agent clicks, a form it submits, and `browser_navigate_back`.
- **Network.** agentgateway accepts connections only from kagent's egress gateway, and
  Playwright MCP accepts them only from agentgateway.

kagent's `actorJwt` would send a short-lived token that Substrate signs. This example
doesn't use it, for two reasons. The token names an actor session, not an agent, and only
kagent's identity service can say which agent runs a session. agentgateway can check the
signature, but it can't call that service. The `actorJwt` path is also untested here.

The `RemoteMCPServer` has the label `kagent.dev/discovery: disabled`. Without it, kagent's
controller lists the server's tools from its own pod. The NetworkPolicy keeps that pod out,
so the server would stay `Accepted=False` with reason `DiscoveryFailed`. With the label,
kagent's controller marks it `Accepted` with reason `DiscoveryDisabled`. An agent on the
`kagent` (ADK) runtime lists the tools when it runs and keeps the ones it binds. An agent on
a Claude harness can't keep a subset. Without discovery it gets every tool the server lists.
That list is still the ten that agentgateway allows. To turn discovery on, add the kagent
controller's pods to agentgateway's ingress, and give the controller the token.

## The SSRF guard

A research request names any URL it likes, and a page can redirect anywhere, so the browser
must not reach the cluster. The NetworkPolicies are the guard:

- browserless accepts connections only from Playwright MCP pods. Its egress allows DNS to
  `kube-dns`, and TCP 80 and 443 to every IPv4 address outside these ranges: 10.0.0.0/8,
  172.16.0.0/12, 192.168.0.0/16, 169.254.0.0/16 (link-local, with the cloud metadata
  endpoint), 100.64.0.0/10 and 127.0.0.0/8. It has no IPv6 egress.
- Playwright MCP connects only to browserless and DNS. agentgateway connects only to
  Playwright MCP and DNS.

A NetworkPolicy doesn't cover what stays inside a pod. In the browserless pod, a page can
reach Chrome's DevTools port on loopback and browserless's own port on the pod IP. These
settings narrow that:

- browserless listens on the pod IP, not on loopback. `127.0.0.1:3000` refuses connections.
  Its API answers 401 without the browserless token.
- Chrome blocks loopback addresses and `localhost`. `browser.yaml` mounts a managed policy
  with a `URLBlocklist` of `localhost`, `localhost.`, `127.0.0.1`, `0.0.0.0`, `[::1]`,
  `[::]`, `[::ffff:7f00:1]` and `[::ffff:0:0]`, on any port. Chrome applies it to every
  navigation, to each redirect, and to links the agent clicks, after it parses the URL. So
  `127.1`, `2130706433`, `0x7f.1` and `[::ffff:127.0.0.1]` are blocked too, and so are
  names under `localhost`. A blocked page fails with `ERR_BLOCKED_BY_ADMINISTRATOR`.
- Playwright MCP blocks requests to `localhost`, `127.0.0.1`, `0.0.0.0` and `[::1]`, with or
  without a port, with `--blocked-origins`. Playwright's docs say this list is not a
  security boundary and skips redirects.
- The policy and Playwright MCP's list match host names, not the addresses they resolve to.
  A public DNS name that resolves to loopback, such as `127.0.0.1.nip.io`, `localtest.me` or
  `lvh.me`, passes the gateway, the policy and Playwright MCP's list, and reaches the
  DevTools port. Only the DevTools port's own check then withholds its data: it answers a
  request whose `Host` is a DNS name with HTTP 500, `Host header is specified and is not an
  IP address or localhost`.

A test in a k3d cluster used a page, standing in for a public site, that answers HTTP 302
to `http://127.0.0.1:<DevTools port>/json/list` and `/json/close/<tab ID>`. Without the
policy, a second MCP session read the first session's tab list and closed its tab, through
`browser_navigate` and `browser_click`. With it, each attempt, and one through
`browser_tabs`, ended on Chrome's "This page is blocked" page, and the first session's tab
stayed open. An `<img>` or `fetch()` from that page to those DevTools URLs failed with or
without the policy, and the tab stayed open. Requests from a service worker are untested.

The policy directory, `/etc/opt/chrome_for_testing/policies/managed`, belongs to the Chrome
for Testing build in `ghcr.io/browserless/chromium:v2.64.3`. `browser.yaml` also mounts the
policy at `/etc/chromium/policies/managed` and `/etc/opt/chrome/policies/managed`, where
Chromium and Google Chrome read it on Linux. Another image may read another directory. After
you change the image, check two things. A redirect to loopback still fails with
`ERR_BLOCKED_BY_ADMINISTRATOR`. A request to
`http://127.0.0.1.nip.io:<DevTools port>/json/list` still gets HTTP 500.

A pod with `hostNetwork: true` skips NetworkPolicy. Pod Security Admission's `baseline`
level forbids it, so enforce `baseline` or `restricted` on the `kagent` namespace.

Your cluster's network plugin must enforce NetworkPolicy. k3s and Calico do. Flannel alone
doesn't.

## One run at a time

Playwright MCP opens one connection to browserless and gives each MCP session its own
browser context, all in one Chrome. The Chrome policy and the DevTools port's `Host` check
keep a page from using the DevTools port, which lists and closes every context's tabs.
Contexts still share one Chrome process and its memory, so the trigger puts every request in one concurrency lane, which starts one run
at a time. browserless also runs one Chrome at a time (`CONCURRENT=1`).

A lane keeps one waiting request, the newest. A request that arrives while a run is going
and another request is waiting replaces the waiting one. The gateway still answers 202 for
both, with a run ID in `targets`. The replaced request's ID never becomes a run, so
`temporal workflow result` finds nothing for it. The lane counts each one under
`kw_lane_events_total{outcome="superseded"}`. Anyone who holds the shared event token can
send a request, so any sender can replace another sender's waiting request. Send requests
one at a time, and check each run's result.

An MCP session's tabs close when the client ends the session with an HTTP `DELETE`. When
kagent's runtime ends its session is untested here. Until then the tabs stay open, and a
page in them still runs. Playwright MCP closes the whole browser after two minutes with no
tool call (`--idle-timeout`). browserless closes a connection and its Chrome after 20
minutes (`TIMEOUT`). A run that starts before either shares Chrome with the old tabs, and if
kagent reuses one MCP session across runs, it also shares that session's context. After
either close, Playwright MCP reconnects at the next tool call, on a blank page.

## What the agent can do

The agent can click and type, so it can fill in and submit forms on public sites. It does so
logged out. Each MCP session gets a fresh browser context in memory, with no cookies or
storage from other sessions. Playwright MCP's config sets `acceptDownloads: false`, so
Chrome cancels every download.

The step has no `retry`. A second attempt would submit again any form the first one did. A
run that fails or times out ends failed. Send the request again with a new `id`.

The step has no `policy`, so a question from the agent fails the step with
`HumanInputNotConfigured`. The system prompt tells the agent not to ask.

## Fill in

- In `browser.yaml`, the NetworkPolicy's `except` list. Add any pod, Service or node range
  outside the listed private ranges. To find the pod CIDRs, run
  `kubectl get nodes -o jsonpath='{.items[*].spec.podCIDRs}'`. Your installer's settings
  name the Service CIDR.
- In `agentgateway.yaml`, the NetworkPolicy's ingress names the pods that call agentgateway.
  kagent v1.0.1 runs each agent as a Substrate actor, and the actor's traffic leaves
  through Substrate's egress gateway. The policy admits pods labelled `app: atenet-egress`
  in the gateway's namespace, `ate-system` in a default install. Check both with
  `kubectl get pods -A -l app=atenet-egress`. This path is tested only with a stand-in pod
  that carries those labels, not with a real kagent.
- The browserless token. Playwright MCP sends it in the CDP URL:

  ```sh
  kubectl -n kagent create secret generic browserless \
    --from-literal=token="$(openssl rand -hex 32)"
  ```

- The agentgateway token and session key. agentgateway reads `token` bare and kagent sends
  `authorization` as the header, so the Secret holds both forms. `session-key` encrypts
  agentgateway's MCP session IDs:

  ```sh
  MCP_TOKEN="$(openssl rand -hex 32)"
  kubectl -n kagent create secret generic playwright-mcp-auth \
    --from-literal=token="$MCP_TOKEN" \
    --from-literal=authorization="Bearer $MCP_TOKEN" \
    --from-literal=session-key="$(openssl rand -hex 32)"
  ```

- The bearer token that senders use:

  ```sh
  kubectl -n kagent create secret generic research-token \
    --from-literal=current="$(openssl rand -hex 32)"
  kubectl -n kagent annotate secret research-token kworkflow.dev/event-sources=research
  ```

  To rotate it, copy `current` to `previous`, then write a new `current`. The source
  accepts both until you remove `previous`.

- In `agent.yaml`, the Harness's `workerPoolRef` and `snapshotPolicy.location`.

## Try it

Apply the files in order:

```sh
kubectl apply -f browser.yaml -f playwright-mcp.yaml -f agentgateway.yaml \
  -f agent.yaml -f workflow.yaml
kubectl -n kagent get workflows,workflowtriggers
```

Post a CloudEvent to `POST /v1/events/kagent/research` on the kagent-workflows server
Service. The gateway requires `id`, `source` and `type`, and dedupes on `source` plus `id`,
so give each request a new `id`. `question` must be a non-empty string, and `urls`, when
present, a list. The trigger ignores any other event.

```sh
kubectl -n kagent-workflows port-forward svc/kagent-workflows-server 8080:8080 &
TOKEN="$(kubectl -n kagent get secret research-token -o jsonpath='{.data.current}' | base64 -d)"
curl -sS -X POST "http://localhost:8080/v1/events/kagent/research" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "specversion": "1.0",
    "id": "research-'"$(date +%s)"'",
    "source": "team-a/cli",
    "type": "research.requested",
    "data": {
      "question": "What does RFC 2606 reserve example.com for?",
      "urls": ["https://www.rfc-editor.org/rfc/rfc2606"]
    }
  }'
```

The gateway answers 202 with `"outcome": "accepted"` and the run's ID in `targets`. The run
starts when the lane is free and ends with the agent's reply. Read its output with the
Temporal CLI. Port-forward Temporal's frontend, and use the namespace the kagent-workflows
binary's `--temporal-namespace` flag names, `kagent-workflows` by default:

```sh
kubectl -n temporal port-forward svc/temporal-frontend 7233:7233 &
temporal workflow result --address localhost:7233 --namespace kagent-workflows \
  --workflow-id "<ID from targets>"
```

The result's `output` has two keys: `summary`, and `citations`, a list of objects with
`url`, `title` and `quote`. If the agent didn't reply with only a JSON object, `summary`
holds its reply text and `citations` is empty. With payload encryption on, the CLI needs the
server's codec endpoint, as [Payload
encryption](../../docs/operations.md#payload-encryption) shows.