# Operating kworkflow

Reference for deploying, running without a single point of failure, Temporal TLS, response signing, who can decide tasks through
Temporal, sizing the worker, releases, compiling in CI, upgrading, metrics, logs, traces,
diagnosing a failed run, large payloads, payload encryption and locked sessions.

## Deploying

The chart `oci://ghcr.io/kworkflow-dev/charts/kworkflow` lists every setting in
[`values.yaml`](../charts/kworkflow/values.yaml): the Temporal address and namespace, the
kagent URL and token audience, the audience of senders' tokens, an OTLP endpoint, image
pull secrets, a node selector, resources, and the namespaces where the server may read
Secrets. `podMonitor`, `prometheusRule`, `dashboards`, `otlpEndpoint` and `externalStorage` are off by default. The PodMonitor sets the job label from
the pods' `app.kubernetes.io/name`, so the alerts and dashboards select
`job="kworkflow"` whatever the release or namespace is named.

- **Kubernetes version.** The chart needs Kubernetes 1.30 or later, and Helm refuses an older
  one. [What the chart does](#what-the-chart-does) says why.
- **kagent auth.** The worker authenticates to kagent with a projected ServiceAccount token.
  Set `config.server.auth.serviceAccount.authority: kubernetes` in kagent's Helm values.
- **Release name.** Name the release `kworkflow` and keep that name. The chart names
  objects after the release, and kagent binds a session to the worker ServiceAccount's UID,
  so a new release name orphans the sessions of open runs.
- **Response signing key.** Create the inbox's key and list its public half before you
  install. See [Response signing](#response-signing).
- **CRDs.** Helm installs the CRDs in `crds/` but never upgrades them. With Flux, set
  `install.crds: CreateReplace` and `upgrade.crds: CreateReplace` on the HelmRelease.
  Without Flux, apply them yourself before each upgrade, as [Upgrading](#upgrading) shows.
  The chart doesn't check that they are there. The server and the controller do: when the
  API server doesn't serve the `Person` kind, they log "apply the new CRDs" and exit.
- **People.** The server and the controller read the
  [`Person` records](auth.md#people-and-their-records) in the release namespace. `/readyz`
  of each fails until it has listed them, and until then the inbox answers 503. So the server
  needs the Kubernetes API server once after it starts, even with static tokens only. No
  record is needed, and `people.records` in the values creates some.
- **Session budget.** Keep `kagent.sessionIdleBudget` under kagent's `sessions.idleTtl`.
  kagent deletes a session that waits longer than `idleTtl`, and then an answer to its
  question can't be delivered. The budget caps every human wait in an agent step, and the
  compiler rejects an agent step whose policy `deadline` is longer. The default is `144h`,
  under kagent's 7-day default. Each run keeps the budget it started with.
- **Runtime suspend.** On kagent 1.1.0 an agent's runtime suspends as soon as the agent
  pauses for a person, and the answer resumes it. `config.runtimeDefaults.idleTimeout`
  suspends a runtime that wakes and gets no work, so it doesn't end or shorten a wait. In a
  check with `idleTimeout: 60s`, kagent took an answer sent 150 seconds after the pause on
  the first send and resumed the runtime, and the run finished.

## Run without a single point of failure

With its default values, the chart keeps working when one pod or one node goes away. That needs at
least two worker nodes, and the parts that kworkflow depends on must survive a failure too.

### What the chart does

| Process | Pods | When one pod is gone |
|---|---|---|
| `server` | `server.replicas`, 2 by default | The others take webhooks, messages and the inbox. A request that the pod had in hand can fail |
| `worker` | `worker.replicas`, 2 by default | The others go on with its runs. A run that waited for an agent's answer to a call can stand still for 3 minutes, until that call times out |
| `controller` | `controller.replicas`, 2 by default | One works at a time. Another takes over within seconds after a clean stop, and after about 15 seconds when the pod dies |
| `authoring-gitops` | `authoring.gitops.replicas`, 1 by default | With one pod, an agent's call fails until the pod is back, and the agent can call again. GitHub holds the state, so more pods work |
| `tools` | `tools.replicas`, 1 by default | With one pod, calls fail until it is back. Each pod allows 16 calls at once to a server, so two allow 32 |
| `temporal-proxy` | `temporal.proxy.replicas`, 2 by default | The others take new connections |
| `authoring`, direct mode | Always 1 | An agent's call fails until the pod is back, and the agent can call again. The pod keeps each agent's applies in line in memory, so two pods could together pass `authoring.maxTriggersPerAgent` |
| `slack` with `slack.mode: webhook` | `slack.webhook.replicas`, 2 by default | The others take Slack's requests and the worker's posts. Slack sends an event again that the pod had in hand. A click can fail, and the person sees Slack's error |
| `slack` with `slack.mode: socket`, the default | Always 1 | Slack gets no news and no answers until the pod is back. Use [webhook mode](slack.md#webhook-mode) to run more |

`TestRunsSurviveTheDeathOfAServerAndAWorker` runs the binaries without a cluster's pods or Services. It
kills a server, a worker and a controller with `SIGKILL`, and checks that the others go on with
their work.

A process with one pod is away for seconds when it crashes. When its node dies, it is away for over 5
minutes, because Kubernetes waits
[300 seconds](https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/#taint-based-evictions)
before it evicts the pod.

For each process with a `replicas` value, the chart also does this
(`TestEveryDeploymentCanRunMoreThanOnce`):

- It prefers another node for each pod. It doesn't require one, so a cluster with one node still runs
  every pod, and all of them stop with that node.
- With more than one pod, it adds a PodDisruptionBudget that keeps one up while you drain nodes. With one
  pod it adds none, because the budget would block the drain. Pods that aren't ready don't
  block a drain, such as every worker while Temporal is away.

When Kubernetes stops the pod of a process that serves requests, the process goes on serving for 5
seconds. Meanwhile Kubernetes takes the pod out of its Service, so that new requests go to another pod.
The chart uses the `sleep` action of Kubernetes for this, because the image has no `sleep` command. The
gate of that action, `PodLifecycleSleepAction`, is on by default
[since Kubernetes 1.30](https://kubernetes.io/docs/reference/command-line-tools-reference/feature-gates/).

To go back to one pod of each, set `server.replicas`, `worker.replicas` and `controller.replicas` to 1.
Do that on a cluster with one node. The second pods can't outlive the node, and a drain of it waits
forever, because the budget keeps the last pod until another one runs elsewhere.

### What you do for the rest

| Part | So that one failure stops nothing | Docs |
|---|---|---|
| Kubernetes | Three control plane nodes, and at least two worker nodes with room for all pods when one is gone | [Highly available clusters](https://kubernetes.io/docs/setup/production-environment/tools/kubeadm/high-availability/) |
| Temporal's services | At least two pods each of frontend, history and matching, on different nodes. Without Temporal, every run stands still and the server answers events with a 503 | [Temporal Server](https://docs.temporal.io/temporal-service/temporal-server) |
| Temporal's database | A standby with automatic failover, and backups that you have restored once. It holds every run, so losing its data loses the runs. For PostgreSQL in the cluster, run three instances on three nodes | [CloudNativePG](https://cloudnative-pg.io/docs/1.31/architecture/) |
| NATS | Three servers, and three replicas of each stream. A stream has one replica unless you ask for more, and it is away while the server that holds it is | [JetStream clustering](https://docs.nats.io/running-a-nats-service/configuration/clustering/jetstream_clustering) |
| Kafka | Three brokers. Each topic with a replication factor of 3 and `min.insync.replicas` 2, and producers with `acks=all` | [`min.insync.replicas`](https://kafka.apache.org/42/configuration/topic-configs/) |
| kagent | `controller.replicas` of 2 or more in kagent's chart, and an external PostgreSQL with a standby. kagent's development database is one pod, and more controllers don't help when it is gone | [Operational considerations](https://kagent.dev/docs/kagent/latest/operations/run-and-maintain/operational-considerations/) |
| The way in | Two pods of your ingress controller, behind the address that GitHub and people use | Your ingress controller |
| GitHub's webhooks | GitHub sends each one once. While nothing answers, they fail, so run GitHub's script that asks for them again. Two servers don't cover a Temporal outage | [Get lost webhooks back](#get-lost-webhooks-back) |

An alert says when a whole process is gone. While another pod still answers,
[`KworkflowTargetDown`](#alerts) fires only for a pod that Prometheus finds and can't scrape. A pod that
can't start, such as one that is `Pending`, needs an alert on the Deployment from
`kube-state-metrics`.

### Get lost webhooks back

No event starts a run while no server runs, or while the servers can't reach Temporal or the Kubernetes
API. While your ingress is down, the events that come through it fail too. The sender decides what
happens to such an event:

| Sender | An event from that time |
|---|---|
| GitHub | Is lost until someone asks GitHub to send it again |
| NATS or Kafka | Waits in the broker while no server runs, for as long as the broker keeps it. Servers that run but can't reach Temporal or Kubernetes give a message up after about an hour, or [earlier](runtime.md#jetstream-sources) when a stream has a `MaxAge`. Then they dead-letter it, or drop it when the source has no place for dead letters |
| Slack | Comes again for about 6 minutes. [Webhook mode](slack.md#webhook-mode) says what is lost after that |
| Any other sender | Is lost unless the sender tries again. With the same event ID, that is safe |

GitHub [doesn't send a failed delivery again by itself](https://docs.github.com/en/webhooks/using-webhooks/handling-failed-webhook-deliveries).
You can ask it to
[for 3 days](https://docs.github.com/en/webhooks/testing-and-troubleshooting-webhooks/redelivering-webhooks).
GitHub publishes a script for this that runs in GitHub Actions, so it doesn't stop with your cluster.
To set it up:

1. Pick a private repository that few people can write to, because its Actions secrets hold the
   credentials below. In a public repository, GitHub
   [turns a schedule off](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule)
   after 60 days without activity.
2. Follow GitHub's page for the kind of webhook you have. Each script needs a token. The table names the
   [permissions of a fine-grained token](https://docs.github.com/en/rest/authentication/permissions-required-for-fine-grained-personal-access-tokens):

   | Webhook | What the script needs |
   |---|---|
   | [GitHub App](https://docs.github.com/en/webhooks/using-webhooks/automatically-redelivering-failed-deliveries-for-a-github-app-webhook) | The App's ID and private key, which redeliver. A token with write access to the repository permission "Variables", for the repository that runs the script |
   | [Repository](https://docs.github.com/en/webhooks/using-webhooks/automatically-redelivering-failed-deliveries-for-a-repository-webhook) | A token with write access to the repository permissions "Webhooks" and "Variables", for the repository of the webhook and the one that runs the script |
   | [Organization](https://docs.github.com/en/webhooks/using-webhooks/automatically-redelivering-failed-deliveries-for-an-organization-webhook) | A token of the organization with write access to the organization permission "Webhooks", and to the repository permission "Variables" for the repository that runs the script |

3. Start the workflow by hand once, and check its log.
4. Keep closed workflows in Temporal for more than 3 days, such as with
   `temporal operator namespace update --namespace <namespace> --retention 96h`. With less, **Redeliver**
   can start a second run, as described below.

The script runs every 6 hours. It looks at the deliveries since its last run, and asks GitHub to send
again each one that never succeeded. Its first run looks back 24 hours. After an outage, start it by hand
to get the events sooner. For older events, use **Redeliver** in the webhook's settings.

**Redeliver** also works on an event that did arrive. The gateway answers such an event as a `duplicate`,
and it starts no second run (`TestGitHubWebhookStartsARunThroughTheBinaries`). But the gateway knows the
event only while Temporal keeps its dispatch or its run. When the retention is shorter than GitHub's 3
days, **Redeliver** can start a second run. The script can do so only for an event whose answer
got lost, because GitHub then lists the delivery as failed.

A redelivery can come hours after the event, and nothing in kworkflow looks at an event's age. For a
trigger with a [concurrency key](runtime.md#concurrency-keys), a late event counts as the newest one.
While a run with the same key is open, this happens:

| Policy | What the late event does |
|---|---|
| `queue`, the default | It takes the place of a newer event that waits, which the lane drops (`TestLaneRunsEventsOneAtATime`) |
| `skip` | The lane drops it, so it is lost again. The gateway answered 202 before that, so GitHub lists it as delivered (`TestLaneSkipsAnEventWhileItsRunIsRunning`) |
| `replace` | It cancels the open run, also one that a newer event started (`TestLaneReplacesTheRunningRun`) |

A delivery that keeps failing comes again after each run of the script. `event refused` in the server's
log says why it fails.

## Quickstart

`quickstart.enabled` is for trying kworkflow on a test cluster, as
[the README](../README.md#quickstart) shows. It is off by default. With it on, the chart:

- Runs a Temporal dev server, `temporal server start-dev` from `quickstart.temporalImage`,
  as the Deployment and Service `<release>-temporal`, and points every process at it in place
  of `temporal.address`. The dev server keeps its state in memory, so a restart of its pod
  loses every run, open or finished, and every schedule and open task. It registers
  kworkflow's search attributes at start, so after it restarts, new runs and the inbox work
  without a restart of the worker.
- Runs one pod of each process, whatever the `replicas` values say, so that it fits a small kind
  cluster. A second pod would add nothing, because the dev server is one pod and keeps every run in memory.
- Runs a NetworkPolicy `<release>-temporal` that admits only pods labeled
  `app.kubernetes.io/name: kworkflow` with one of the chart's components to the dev
  server's port 7233. The dev server listens in plaintext with no auth, so any pod that
  reaches it can read every payload and decide any task. Your cluster's CNI must enforce
  the policy; Flannel alone doesn't, as [Limit who reaches the frontend](#limit-who-reaches-the-frontend)
  says.
- Writes a new Ed25519 key to the Secret `responseSigning.secret`, and gives the worker its
  public key along with any in `responseSigning.publicKeys`. A new key restarts the server
  and the worker, because both read the key only at start.
- Writes the Secret `server.inboxTokensSecret` with a random token in key `token`, and
  `tokens.json`, which maps that token to the user `admin` in the group `admins`.
- Adds the Workflow `<release>-quickstart` in `quickstart.namespace`, `kagent` by default,
  which must be in `server.namespaces`. `admin` may start it through the inbox. It asks
  kagent's `platform-agent` to list the namespaces, then waits for `admin` to approve. Input
  `{"skipAgent": true}` skips the agent step. Any other value of `skipAgent` runs it.

`helm upgrade` keeps the key and the token, because the chart reads them back from the
Secrets with `lookup`. So install and upgrade the quickstart only with `helm install` and
`helm upgrade`, or Flux's helm-controller, as a user who may `get` Secrets in the release
namespace. A render that can't read the cluster makes a new key and token each time: `helm
template`, `helm template | kubectl apply`, a client-side dry run, Argo CD, and Helm run by
a user without `get` on Secrets, where `lookup` returns nothing and Helm doesn't say so.
Each new key restarts the server and the worker, and each new token replaces `admin`'s. The
quickstart has no way to keep them in those flows, so don't use it with them. Helm owns both Secrets and writes `tokens.json` again from
`token` on every upgrade, so an edit to `tokens.json` is lost. Install into a namespace that
doesn't have Secrets with these names, or Helm refuses to take them over. The chart refuses
`quickstart.enabled` with `temporal.address`, `temporal.proxy`, `temporal.tls` or
`temporal.apiKey` set, because the dev server takes only plaintext. The chart also refuses
`quickstart.enabled` with `worker.versioning.enabled`, because the dev server's NetworkPolicy
keeps the Temporal Worker Controller out and runs would hang.

The quickstart needs Helm 3.8.0 or later. The README installs the chart from an OCI
registry, which Helm supports without an experimental flag from 3.8.0. The chart also needs
sprig 3.2.0, from Helm 3.5.0, which added Ed25519 to `genPrivateKey` and
`genSelfSignedCertWithKey`.

When the agent step can't reach kagent, the run fails in that step within 5 minutes of the
step's `timeout`. A step whose `timeout` is longer than 15 minutes fails 15 to 20 minutes
after it starts. The step retries its first message until its `timeout`, for at most 15
minutes. It then tries for up to 5 minutes more to find the task to cancel. A step whose
`timeout` ends the retries fails with `StepTimedOut`, and the failure ends with the last
error, such as `gateway returned HTTP 502`. The engine stops when the next retry wouldn't
fit, so a step can fail this way a little before its `timeout`.

For production, install a new release with `quickstart.enabled` off, and:

- Run a Temporal with durable storage, and set `temporal.address`. Set up TLS as
  [Temporal TLS](#temporal-tls) describes.
- [Run without a single point of failure](#run-without-a-single-point-of-failure) lists what else
  needs a second copy.
- Create the response signing key yourself and list its public key, as
  [Response signing](#response-signing) describes.
- Sign people in to the inbox with OIDC, `server.oidc`, rather than a static token, or
  manage the tokens Secret yourself.

Turning `quickstart.enabled` off on an existing release deletes the dev server with every
run in it, the demo Workflow and both Secrets.

## Temporal TLS

Every process connects to Temporal in plaintext unless you set one of the values below.
Anything that reaches a plaintext frontend can read every tenant's runs and decide any task. See
[Temporal and the payload codec](auth.md#temporal-and-the-payload-codec) and
[Who can decide tasks through Temporal](#who-can-decide-tasks-through-temporal).

| Value under `temporal` | Variable | Flag | Effect |
|---|---|---|---|
| `tls.enabled` | `TEMPORAL_TLS` | `--temporal-tls` | TLS that trusts the system roots |
| `tls.serverName` | `TEMPORAL_TLS_SERVER_NAME` | `--temporal-tls-server-name` | The name the frontend's certificate must carry. Empty means the host in `temporal.address` |
| `tls.caSecret` | `TEMPORAL_TLS_SERVER_CA_CERT_PATH` | `--temporal-tls-ca-path` | Trusts the Secret's `ca.crt` in place of the system roots |
| `tls.clientSecret` | `TEMPORAL_TLS_CLIENT_CERT_PATH`, `TEMPORAL_TLS_CLIENT_KEY_PATH` | `--temporal-tls-cert-path`, `--temporal-tls-key-path` | Presents the Secret's `tls.crt` and `tls.key` as a client certificate |
| `tls.clientSecrets.<process>`, `tls.certManager` | The same | The same | Gives each process its own client certificate. See [A client certificate per process](#a-client-certificate-per-process) |
| `apiKey.secret`, `apiKey.key` | `TEMPORAL_API_KEY` | None | Sends the key as a bearer token, as Temporal Cloud expects |

Any of these settings turns TLS on. The variables have the same names and meanings as in
Temporal's CLI, its SDKs' environment configuration and its Worker Controller. Each process
logs a `temporal connection` line at startup with `tls`, `client_certificate` and `api_key`.

**Renewal.** A process reads the client certificate and key from disk each time it opens a
connection to Temporal. So when cert-manager renews the certificate in the Secret, the next
connection uses the new one without a restart. Test: `TestTemporalClientCertificateRotates`.
An open connection keeps the certificate it started with, because TLS checks the
certificate only when the connection opens. A new CA or a new API key takes effect only
after `kubectl rollout restart`.

**Versioned worker.** With `worker.versioning.enabled`, the chart copies these settings into
the Worker Controller's `Connection`. The controller uses them to connect to Temporal, and adds
its own `TEMPORAL_TLS_*` variables to the worker pods. Those variables name the same
Secrets. A `Connection` takes a client certificate or an API key, but not both, and the chart
picks the certificate. With a client certificate, a `Connection` takes the CA only from that
Secret's `ca.crt`, so put the CA there and set `tls.caSecret` to the same Secret as
`tls.clientSecret`. cert-manager writes `ca.crt` for a CA issuer. The chart refuses to
render with two different Secrets, because the controller would ignore `tls.caSecret`.
Without credentials, a `Connection` uses TLS only when it names a server name or a CA. So
with `tls.enabled` and no `tls.serverName`, the chart sets the `Connection`'s server name to
the host in `temporal.address`, which is what the processes verify too.

### A client certificate per process

By default every process presents the same certificate, the one in `tls.clientSecret`, so
Temporal can't tell the worker from the other processes.
[The Temporal proxy](#let-only-the-worker-poll) lets only the worker's certificate poll and
answer tasks. It needs each process to present its own certificate, named as the table below
shows. Per-process certificates alone don't stop a process from polling. Without the proxy,
each certificate can still do anything the shared one could.

`tls.clientSecret` keeps working. For a process without its own Secret, the chart falls back
to it.

Give each process its own Secret in one of two ways:

- **Bring your own.** Name a Secret per process under `tls.clientSecrets`, with keys
  `worker`, `server`, `controller`, `authoring` and `authoringGitops`. Each Secret holds
  `tls.crt` and `tls.key`. With the proxy on, it also holds `ca.crt`, as does
  `tls.clientSecret` when a process falls back to it. That is the CA that signed the proxy's
  certificate, which the process uses to verify the proxy. Name a different Secret
  for each process. The chart refuses two processes that share one while the proxy is on.
- **cert-manager.** Set `tls.certManager.issuerRef.name` to an `Issuer` in the release
  namespace, or set `kind: ClusterIssuer` as well. The chart creates a cert-manager
  `Certificate` for each enabled process that has no Secret in `tls.clientSecrets`. It
  writes to the Secret `<release>-<process>-temporal-client`. The certificate's only name is
  the process's URI SAN, and its usages are `client auth` and `digital signature`. It has a
  new ECDSA P-256 key at each renewal, lasts `tls.certManager.duration` (24 hours by default)
  and renews `tls.certManager.renewBefore` (8 hours) before it expires. A process reads its
  pair again on each new connection, so a renewal needs no restart. With cert-manager on,
  the chart refuses `tls.clientSecret`, because no process would use it.

The chart names each process by its ServiceAccount, as a SPIFFE ID in a URI SAN. The trust
domain is `tls.trustDomain`, `cluster.local` by default. The chart refuses to render with an
empty trust domain when `tls.clientSecrets` or cert-manager is in use. The proxy matches the
worker's name, so a certificate you issue yourself must carry the name in this table:

| Process | Key in `tls.clientSecrets` | URI SAN |
|---|---|---|
| Worker | `worker` | `spiffe://<trust domain>/ns/<release namespace>/sa/<release>-worker` |
| Server | `server` | `spiffe://<trust domain>/ns/<release namespace>/sa/<release>-server` |
| Controller | `controller` | `spiffe://<trust domain>/ns/<release namespace>/sa/<release>-controller` |
| Direct-mode authoring | `authoring` | `spiffe://<trust domain>/ns/<release namespace>/sa/<release>-authoring` |
| GitOps authoring | `authoringGitops` | `spiffe://<trust domain>/ns/<release namespace>/sa/<release>-authoring-gitops` |

The frontend must trust the CA that signs the new certificates before you upgrade. Until it
does, the processes can't connect.

To issue one without cert-manager, sign a key with the CA that the frontend trusts for
clients. This issues the worker's certificate for release `kworkflow` in namespace
`kworkflow` and stores it:

```sh
release=kworkflow namespace=kworkflow process=worker trust_domain=cluster.local
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout tls.key -out client.csr -subj "/CN=$release-$process"
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 30 -out tls.crt \
  -extfile <(printf 'subjectAltName=URI:spiffe://%s/ns/%s/sa/%s-%s\nextendedKeyUsage=clientAuth\nkeyUsage=digitalSignature\n' \
    "$trust_domain" "$namespace" "$release" "$process")
kubectl -n "$namespace" create secret generic "$release-$process-temporal-client" \
  --from-file=tls.crt --from-file=tls.key --from-file=ca.crt
```

Repeat it for each process, then name each Secret under `tls.clientSecrets`. Renew each
certificate before it expires by replacing the Secret's data.

**Versioned worker.** The Worker Controller's `Connection` gets the worker's Secret, so
`tls.caSecret` must name that Secret, such as `<release>-worker-temporal-client` with
cert-manager. With cert-manager, the issuer writes that Secret's `ca.crt`, so a versioned
worker can't trust a separate CA for the frontend. The issuer's CA must also sign the
frontend's certificate. To keep a separate frontend CA, bring the worker's Secret yourself
and put that CA in its `ca.crt`. The Worker Controller holds the worker's certificate, so it
can poll as the worker too.

**Who can read the worker's key.** No other process mounts the worker's Secret. Each process
mounts only `ca.crt` from `tls.caSecret`. But the server's ServiceAccount can read Secrets in
every namespace it serves, to read an EventSource's `credentialsRef`. When the release
namespace is one of them, the server can read every client Secret, the worker's included. This
holds with `server.namespaces` unset, with a list that names the release namespace, and with
the default list, `[kagent]`, when the release is in `kagent`. The Temporal proxy's design treats a compromised server as out of
scope, because the server holds the response-signing key and can forge decisions anyway. To
keep the server from reading the client Secrets, install the release in a namespace that
`server.namespaces` doesn't list.

**Renewal of the worker's certificate.** It's an open question whether Temporal's Worker
Controller reads a renewed worker Secret without a restart. That matters with the default
24-hour lifetime. Until someone tests it, check that versioned workers still connect after the
first renewal.

### Require mutual TLS in Temporal

This example uses cert-manager and Temporal's Helm chart 1.8.0 or later, which has the
`server.tls` and `web.tls` values. Every certificate comes from one CA that the frontend
trusts. With no authorizer configured, which is Temporal's default, a client with any
certificate from that CA can do anything in every namespace. Use a CA that signs only
Temporal's certificates and its clients'.

1. Create the CA as a `ClusterIssuer`, so that Certificates in both the `temporal` and
   the release namespaces can use it:

   ```yaml
   apiVersion: cert-manager.io/v1
   kind: ClusterIssuer
   metadata:
     name: selfsigned
   spec:
     selfSigned: {}
   ---
   apiVersion: cert-manager.io/v1
   kind: Certificate
   metadata:
     name: temporal-ca
     namespace: cert-manager
   spec:
     isCA: true
     commonName: temporal-ca
     secretName: temporal-ca
     issuerRef: {kind: ClusterIssuer, name: selfsigned}
   ---
   apiVersion: cert-manager.io/v1
   kind: ClusterIssuer
   metadata:
     name: temporal-ca
   spec:
     ca:
       secretName: temporal-ca
   ```

2. Issue a certificate for the frontend, one for traffic between Temporal's services, one
   for the UI, and one for kworkflow. Each Secret then holds `tls.crt`, `tls.key`
   and `ca.crt`:

   ```yaml
   apiVersion: cert-manager.io/v1
   kind: Certificate
   metadata:
     name: temporal-frontend
     namespace: temporal
   spec:
     secretName: temporal-frontend-tls
     dnsNames: [temporal-frontend, temporal-frontend.temporal.svc]
     usages: [server auth, client auth]
     issuerRef: {kind: ClusterIssuer, name: temporal-ca}
   ---
   apiVersion: cert-manager.io/v1
   kind: Certificate
   metadata:
     name: temporal-internode
     namespace: temporal
   spec:
     secretName: temporal-internode-tls
     dnsNames: [temporal-internode]
     usages: [server auth, client auth]
     issuerRef: {kind: ClusterIssuer, name: temporal-ca}
   ---
   apiVersion: cert-manager.io/v1
   kind: Certificate
   metadata:
     name: temporal-web
     namespace: temporal
   spec:
     secretName: temporal-web-tls
     commonName: temporal-web
     usages: [client auth]
     issuerRef: {kind: ClusterIssuer, name: temporal-ca}
   ---
   apiVersion: cert-manager.io/v1
   kind: Certificate
   metadata:
     name: temporal-client
     namespace: kworkflow
   spec:
     secretName: temporal-client-tls
     commonName: kworkflow
     usages: [client auth]
     issuerRef: {kind: ClusterIssuer, name: temporal-ca}
   ```

3. Turn on TLS in Temporal's Helm values, and require client certificates at the frontend:

   ```yaml
   server:
     tls:
       internode:
         enabled: true
         secretName: temporal-internode-tls
         serverName: temporal-internode
       frontend:
         enabled: true
         secretName: temporal-frontend-tls
         serverName: temporal-frontend.temporal.svc
         requireClientAuth: true
   web:
     tls:
       enabled: true
       secretName: temporal-web-tls
       serverName: temporal-frontend.temporal.svc
       enableHostVerification: true
   ```

4. In this chart's values, point every process at the client Secret, which holds the CA as
   well. To give each process its own certificate, see
   [A client certificate per process](#a-client-certificate-per-process). The chart refuses
   `clientSecret` with cert-manager there.

   ```yaml
   temporal:
     tls:
       serverName: temporal-frontend.temporal.svc
       caSecret: temporal-client-tls
       clientSecret: temporal-client-tls
   ```

Between the two upgrades, kworkflow can't reach Temporal. The worker and the direct
authoring server report not ready, and event ingress answers 503. Runs stay in Temporal and
continue when the worker reconnects. Upgrade both releases together to keep the gap short.

To check that the frontend refuses a client without a certificate, run the Temporal CLI from
a pod that can reach it. The first command fails with a TLS error. The second, with the
client Secret's files, prints `SERVING`:

```sh
temporal operator cluster health --address temporal-frontend.temporal.svc:7233 \
  --tls-ca-path ca.crt
temporal operator cluster health --address temporal-frontend.temporal.svc:7233 \
  --tls-ca-path ca.crt --tls-cert-path tls.crt --tls-key-path tls.key
```

## Response signing

The inbox signs each answer to a human task with an Ed25519 key that only the server holds.
The worker decides a task only on an answer that one of its public keys verifies. So a client
that Temporal accepts can't answer a task in someone's name, whether or not
[Temporal TLS](#temporal-tls) is on. It can still decide a task by polling the worker's task
queue, as [Who can decide tasks through Temporal](#who-can-decide-tasks-through-temporal)
describes. The signature covers the task's workflow ID and run ID, the responder, the
bridge that answered for them, their groups and accounts, the decision, the answers, the
reason and the time the inbox received the answer. Tests: `TestAnUnsignedResponseIsRefused`,
`TestAChangedSignedResponseIsRefused`, `TestASignatureForAnotherTaskIsRefused` and, through
the binaries, `TestOnlyTheServersSignedResponsesDecideATask`.

| Value under `responseSigning` | Variable | Flag | Process |
|---|---|---|---|
| `secret` | `RESPONSE_SIGNING_KEY_FILE` | `--response-signing-key` | The server signs with the Secret's `key.pem`, a PKCS #8 PEM private key. The default Secret name is `response-signing` |
| `publicKeys` | `RESPONSE_KEYS_DIR` | `--response-keys-dir` | The worker trusts each PEM public key in the list. The chart puts them in the ConfigMap `<release>-response-keys` |

Both are required. The chart refuses to render without a public key, the server refuses to
start without its private key, and the worker refuses to start without a public key or with
a list entry that isn't one. Test: `TestResponseKeysRefuseTextThatIsNotAKey`. Only
the server pod mounts the Secret. The worker, controller and authoring ServiceAccounts can't
read Secrets. See [the chart's RBAC](auth.md#the-charts-rbac). Anyone who may read Secrets in
the release namespace, or create pods there, can still read the key.

### Create the key

```sh
openssl genpkey -algorithm ed25519 -out key.pem
openssl pkey -in key.pem -pubout -out public.pem
kubectl -n kworkflow create secret generic response-signing --from-file=key.pem
```

Put the contents of `public.pem` in `responseSigning.publicKeys`, or pass it with
`--set-file 'responseSigning.publicKeys[0]=public.pem'`. The public key isn't secret, so it
can go in the values file in git. In a values file, write each key as a `|` block, so YAML
keeps its line breaks:

```yaml
responseSigning:
  publicKeys:
    - |
      -----BEGIN PUBLIC KEY-----
      MCowBQYDK2VwAyEA...
      -----END PUBLIC KEY-----
```

The chart doesn't generate the key. Helm's `lookup` finds an existing Secret only during a
real install or upgrade. Under `helm template`, and so under Argo CD, it finds nothing. A
generated key would then change on every render, and the server and the worker would hold
different keys after their next restart. Every answer would be refused until both restarted.
A key you create once stays the same through every upgrade and every Flux reconcile.

### Rotate the key

Each process reads its keys when it starts. The worker accepts an answer signed with any
listed key, so this order refuses no answer, as long as each step finishes before the next
starts:

1. Add the new public key to `responseSigning.publicKeys` and upgrade. The worker's pod
   template carries a checksum of the list, so the worker restarts. Wait until no worker
   without the new key takes tasks:
   - For the unversioned worker, wait until
     `kubectl -n kworkflow rollout status deployment/kworkflow-worker` returns.
   - With `worker.versioning.enabled`, the change is a new worker version, and the old
     version keeps taking tasks until the new one is current. Wait until
     `temporal worker deployment describe --name kworkflow/kworkflow-worker`
     shows the new version's build ID as current and no version ramping. With a
     `Progressive` rollout, that is after the last step reaches 100%. With `Manual`, make
     the new version current yourself, as [Upgrading](#upgrading) describes.
2. Put the new private key in the Secret's `key.pem` and restart the server. Wait until no
   server signs with the old key:

   ```sh
   kubectl -n kworkflow rollout restart deployment/kworkflow-server
   kubectl -n kworkflow rollout status deployment/kworkflow-server
   ```

3. Remove the old public key and upgrade.

A key change never changes a decided task. Temporal doesn't check an answer again when it
replays a task's history. Test: `TestReplayRecordedHistories`, which replays the recorded
human tasks with no key trusted.

## Who can decide tasks through Temporal

Temporal can't tell the worker apart from any other client it accepts. A client can poll the
worker's task queue, run its own code for a human task, and finish the task with any
decision. It never sends a `respond` update, so the signature check in
[Response signing](#response-signing) never runs. In a test, a second worker on the same
task queue decided 5 of 10 tasks while the real worker ran.

Without [the Temporal proxy](#let-only-the-worker-poll), these clients can do it:

- With Temporal TLS off, the default, any pod that can reach the frontend.
- With [mutual TLS](#require-mutual-tls-in-temporal), any process that holds a client
  certificate the frontend accepts. By default every kworkflow process presents the
  same one. [A client certificate per process](#a-client-certificate-per-process) gives each
  its own, but without the proxy each can still poll.
- Anyone with write access to the namespace through Temporal's CLI, because the same
  credentials and network path can run a worker. The UI can't poll, but it can probably
  forge a step's result. This comes from reading `go.temporal.io/api` v1.64.0, not from a
  test. See [Restrict the UI and CLI](#restrict-the-ui-and-cli).

Response signing still matters. It stops a client that can only send updates from answering
in someone's name. It doesn't stop a client that polls.

Temporal's own authorizer can't separate the two. It requires the namespace Writer role for
polling (`PollWorkflowTaskQueue`, `PollActivityTaskQueue`, `RespondWorkflowTaskCompleted`).
It requires the same role for updates, signals and starts, and no role grants one without
the other. So the chart ships a proxy in front of the frontend that lets only the worker poll
and answer tasks. Turn it on, then [limit who reaches the frontend](#limit-who-reaches-the-frontend)
so that the proxy is the only way in. The sections after that narrow who can reach Temporal
at all.

### Let only the worker poll

`temporal.proxy.enabled` runs Envoy in front of the frontend, and every process dials Envoy
in place of `temporal.address`. Each process presents its own certificate, as
[A client certificate per process](#a-client-certificate-per-process) describes. Envoy refuses
the TLS handshake without a client certificate from the CA in its Secret's `ca.crt`. It then
allows each certificate these calls, and answers any other call with `PermissionDenied`:

| Client certificate | Calls it may make |
|---|---|
| The worker's: a URI SAN equal to the worker's name in [the table above](#a-client-certificate-per-process) | Any |
| Any other from the CA | `WorkflowService` except the 19 methods in [`files/temporal-worker-methods.txt`](../charts/kworkflow/files/temporal-worker-methods.txt), and `grpc.health.v1.Health/Check` |

The 19 methods poll for a task, answer one, heartbeat one, or complete an activity by ID.
`OperatorService`, `AdminService` and every service Envoy doesn't know are the worker's
alone. Server v1.32.2's code shows that in a global namespace `AdminService/ReapplyEvents` can
add a forged child result to a run's history, and `OperatorService` can delete the namespace. Envoy compares the worker's name only
with URI SANs, so a certificate that carries it as a DNS SAN gets no more than the others.
Envoy matches the method path and doesn't read the request, so it works with the SDK's gzip
compression. Test: `TestOnlyTheWorkerPollsThroughTheProxy`, which runs Envoy with the
config the chart renders. `TestProxyWorkerMethodsMatchTheAPI` fails when `go.temporal.io/api`
adds a method that polls, answers or heartbeats a task and the list lacks it.

The other values under `temporal.proxy` are in the
[chart's README](../charts/kworkflow/README.md). The proxy runs 2 replicas by default,
with a PodDisruptionBudget that keeps one up and a preference for separate nodes. Its own
certificate comes from `tls.certManager` or from `temporal.proxy.certificateSecret`. Envoy
rereads a renewed certificate without a restart. The proxy dials `temporal.address` over TLS
when `tls.enabled`, `tls.caSecret`, `tls.serverName` or `apiKey.secret` is set. It then
presents its own certificate and checks the frontend's against `tls.serverName`, or else the
host in `temporal.address`, as a DNS name or an IP address.

To roll it out:

1. Give each process its own certificate, as
   [A client certificate per process](#a-client-certificate-per-process) describes. If the
   frontend requires mutual TLS, it must trust the CA of the proxy's certificate too.
2. Upgrade with `temporal.proxy.enabled: true` and `temporal.proxy.enforce: false`. Each
   Deployment rolls over to dial the proxy. Envoy refuses nothing yet. It logs each call it
   would refuse and counts it in `http.temporal.rbac.shadow_denied`.
3. Run normal traffic for a day, with a schedule, an approval and a codec request. Envoy
   should log no shadow denial.
4. Set `temporal.proxy.enforce: true`.
5. [Limit who reaches the frontend](#limit-who-reaches-the-frontend) to the proxy and
   Temporal's own pods.

To check it, read Envoy's log. It prints each refused call with the client's URI SAN and the
method. Its counters are on its admin port, which listens only inside the pod:

```sh
kubectl -n kworkflow port-forward deploy/kworkflow-temporal-proxy 9901 &
curl -s localhost:9901/stats | grep rbac
```

`http.temporal.rbac.denied` stays at zero in normal use. A count above zero means a client
tried a call it may not make.

When no proxy pod is ready, every process loses Temporal, as if the frontend were down. The
worker stops polling and reconnects by itself. Temporal keeps firing schedules and timers,
and their workflow tasks wait in the task queue until the worker is back.

What the proxy doesn't cover:

- **The CA decides who the worker is.** Anyone who gets a certificate with the worker's URI
  SAN from the CA in the proxy's Secret acts as the worker. So limit who may create
  cert-manager `Certificate`s and `CertificateRequest`s against that issuer. A
  `ClusterIssuer` signs for every namespace, so anyone who may create a `Certificate` in any
  namespace can get the worker's name. Prefer an `Issuer` in the release namespace.
- **A certificate with more than one URI SAN.** Envoy accepts a certificate whose URI SANs
  include the worker's name among others. Only the CA can issue one, and a CA can issue the
  worker's name alone anyway.
- **The frontend itself.** Anything that reaches the frontend directly skips the proxy.
  Until a NetworkPolicy admits only the proxy and Temporal's own pods, the proxy stops only
  clients that use it.
- **The Worker Controller.** With `worker.versioning.enabled`, it holds the worker's
  certificate, so it can poll as the worker. Its `Connection` points at the proxy.
- **The worker's Secret.** The server may read it in some setups. See
  [Who can read the worker's key](#a-client-certificate-per-process).
- **Other calls.** The other certificates can still reset or terminate runs and change
  versioning rules and task queue settings. None of these decides a task.

### Limit who reaches the frontend

A NetworkPolicy on Temporal's frontend admits only kworkflow and Temporal's own
services. This example is
[`examples/temporal-network-policy/network-policy.yaml`](../examples/temporal-network-policy/network-policy.yaml).
It assumes Temporal's official Helm chart, installed as release `temporal` in namespace
`temporal` with no `nameOverride`, and kworkflow in namespace `kworkflow`.
Change the names to match your installs.

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: temporal-frontend
  namespace: temporal
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: temporal
      app.kubernetes.io/instance: temporal
      app.kubernetes.io/component: frontend
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: temporal
              app.kubernetes.io/instance: temporal
            matchExpressions:
              - key: app.kubernetes.io/component
                operator: In
                values: [frontend, internal-frontend, history, matching, worker, database, test]
    - from:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: temporal
              app.kubernetes.io/instance: temporal
            matchExpressions:
              - key: app.kubernetes.io/component
                operator: In
                values: [web, admintools]
      ports:
        - port: rpc
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kworkflow
          podSelector:
            matchLabels:
              app.kubernetes.io/name: kworkflow
      ports:
        - port: rpc
    - ports:
        - port: metrics
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: temporal-internal-frontend
  namespace: temporal
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: temporal
      app.kubernetes.io/instance: temporal
      app.kubernetes.io/component: internal-frontend
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: temporal
              app.kubernetes.io/instance: temporal
            matchExpressions:
              - key: app.kubernetes.io/component
                operator: In
                values: [frontend, internal-frontend, history, matching, worker, database, test]
    - from:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: temporal
              app.kubernetes.io/instance: temporal
            matchExpressions:
              - key: app.kubernetes.io/component
                operator: In
                values: [admintools]
      ports:
        - port: rpc
    - ports:
        - port: metrics
```

**With the proxy on**, admit only its pods to the frontend. Add
`app.kubernetes.io/component: temporal-proxy` to the kworkflow rule's
`podSelector.matchLabels`:

```yaml
    - from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kworkflow
          podSelector:
            matchLabels:
              app.kubernetes.io/name: kworkflow
              app.kubernetes.io/component: temporal-proxy
      ports:
        - port: rpc
```

The policy admits no client but Temporal's own pods on the frontend's HTTP API port, 7243.

Each rule admits one group of clients:

- Temporal's servers reach the frontend on every port, including the membership port they
  use to find each other. The chart labels its namespace-setup Job `database` and its
  `helm test` pod `test`. Keep `database` in the list, or the Job can't register
  namespaces. If Temporal's chart sets `server.frontend.ingress.enabled` and the
  internal-frontend is off, the Job dials the ingress host instead. The policy doesn't admit
  the ingress controller, so the Job fails, and the frontend's Ingress stops working too.
  Add a rule for the ingress controller's namespace.
- The web UI and admin-tools reach only the gRPC port. Remove them from the list to keep
  them out. Read [Restrict the UI and CLI](#restrict-the-ui-and-cli) before you keep them.
- kworkflow pods in their own namespace reach only the gRPC port. Every pod the chart
  runs carries `app.kubernetes.io/name: kworkflow`. A pod with that label in another
  namespace gets nothing.
- Anything may scrape the metrics port. Narrow it to your Prometheus namespace if you like.

The second policy covers the internal-frontend, which the chart runs when
`server.internal-frontend.enabled` is set. The internal-frontend gives admin access to
anything that reaches it, so the policy admits only Temporal's servers and admin-tools.
kworkflow never needs the internal-frontend.
With the internal-frontend off, the policy selects no pods.

With `worker.versioning.enabled` and the proxy off, the Temporal Worker Controller connects
to the frontend as well. Add a rule for its namespace. A second kworkflow release in another namespace,
such as GitOps authoring in
[Running both modes](agent-authored-workflows.md#running-both-modes), connects too, to read
runs for `listRuns`. Add a rule for each namespace that runs a kworkflow release.

**Your CNI must enforce NetworkPolicy.** Flannel alone doesn't. k3s does, with its built-in
policy controller, unless the server runs with `--disable-network-policy`.

**New pods.** On k3s, the policy controller admits a new pod's address a moment after the
pod starts. Until then the frontend refuses it. The worker and the direct-mode authoring
server connect once at start and exit if that fails, so each may restart once after it is
created. A test worker that connects the same way restarted once. The chart's `helm test`,
which connects once, fails under the policy for the same reason.

**What this was checked against.** A k3d cluster running k3s v1.35.5 with flannel, and
Temporal's chart 1.8.0 (server 1.32.2) with the internal-frontend on. Before the policy,
every test pod reached both frontends. After it:

- A pod labelled `app.kubernetes.io/name: kworkflow` in namespace
  `kworkflow` ran `temporal operator namespace list` against the frontend, and ran a
  worker that completed a workflow with one activity. It couldn't reach the
  internal-frontend.
- An unlabelled pod in `kworkflow`, an unlabelled pod in another namespace, and a pod
  in another namespace with the kworkflow label all got `connection refused` from
  both frontends. A worker in that other namespace couldn't connect.
- Every Temporal pod stayed ready, admin-tools reported `SERVING` through the
  internal-frontend, a schedule ran its actions through Temporal's own worker service, and
  `helm upgrade` ran the namespace-setup Job.

The policy narrows who can reach the frontend. Anything inside an admitted pod can still
poll. Three more ways get past it:

- `kubectl port-forward` to the frontend's pod or Service skips the policy. In a test, a
  worker outside the cluster decided a workflow task through it. Port-forward to the
  internal-frontend, which gives admin access, works the same way, but wasn't tested.
  Restrict `pods/portforward` and `services/portforward` in Temporal's namespace, along with
  `pods/exec`.
- The policy admits traffic from the frontend's own node. A hostNetwork pod on that node
  reached the frontend, and one on another node was refused. So anyone who can schedule a
  hostNetwork pod, or has a shell on that node, reaches it. Restrict hostNetwork, for
  example with Pod Security Admission `baseline` or `restricted` on namespaces that don't
  need it.
- A pod's labels are what the policy trusts. Anyone who can create pods in
  `kworkflow` can add the `app.kubernetes.io/name: kworkflow` label and be
  admitted. A test confirmed this. The policy admits a pod in Temporal's namespace with a
  server component label the same way. That comes from reading the policy, not from a test.
  So the right to create pods in either namespace is access to the frontend.

### Require mutual TLS

Make the frontend require client certificates, as
[Require mutual TLS in Temporal](#require-mutual-tls-in-temporal) describes. Then a pod
needs a certificate as well as a network path.

Keep the client certificate's Secret readable only by kworkflow. A pod that mounts a
Secret needs no RBAC to read it, so the limit is who may `get` Secrets, create pods, or
`exec` into pods in the release namespace. Grant those to no one who shouldn't act as
kworkflow. Anyone who may create a cert-manager `Certificate` that the CA's issuer
signs can get a certificate of their own, so limit that too. A `ClusterIssuer` signs for
every namespace.

### Restrict the UI and CLI

Temporal's web UI has no sign-in unless you configure one. It calls the frontend with its
own access, so the NetworkPolicy above admits it. Anyone who reaches the UI can then act
through it. In the check above, a POST to the UI's API with no credentials signalled a
workflow. The UI's server forwards Temporal's HTTP API. That API maps no polling method,
but it maps the calls that complete an open activity by ID with any result, such as the
activity that waits for an agent's reply. This comes from reading `go.temporal.io/api`
v1.64.0, not from a test. So:

- Set `TEMPORAL_DISABLE_WRITE_ACTIONS=true` in Temporal's chart under `web.additionalEnv`.
  With it set, the UI server (2.56.4) answered the same POST with `405 Method Not Allowed`.
- Or put the UI behind sign-in and limit who reaches it.

The admin-tools pod has the `temporal` CLI and a network path to the frontend, and to the
internal-frontend with admin access when that is on. With mutual TLS on, the chart mounts a
client certificate in it. Anyone who may `exec` into it can run a worker from it. Limit
`pods/exec` in Temporal's namespace, or set `admintools.enabled: false`. Give a client
certificate for the CLI only to people who may act as anyone.

### Turn on Temporal's authorizer

Temporal's stock authorizer and JWT claim mapper narrow the clients that can poll to holders
of a Writer credential. They don't separate polling from updates. The
findings below come from
Temporal's server source:

- The authorizer maps every call to the Reader, Writer or Admin role. Polling, completing a
  workflow task, starting, signalling and updating all need Writer.
- The `worker` role parses, but no call checks it. A client with only `worker` can't even
  poll.
- The server, controller and authoring processes need Writer, so each of them could still
  poll and decide tasks.
- The claim mapper reads a `permissions` claim of `namespace:role` strings. Kubernetes
  ServiceAccount tokens have none, so you need an issuer that adds it or your own claim
  mapper.
- Calls from Temporal's own services to the frontend carry no token, so with the authorizer
  on they need the internal-frontend. This holds for history's
  Nexus calls. Keep the internal-frontend's NetworkPolicy, because the internal-frontend
  gives admin access to anything that reaches it.

### What remains

With the proxy enforcing and the NetworkPolicy admitting only the proxy, only a holder of the
worker's certificate can poll or answer tasks. That is the worker, the Worker Controller under
versioning, and anyone who can read the worker's Secret or get a certificate with its name
from the CA. A compromised server, controller or authoring pod can still start, signal, reset
and terminate runs, but can't decide a task. The server already holds the response signing
key, so it could forge an answer through `respond` anyway.

The proxy matches the gRPC method alone. Matching the task queue wouldn't help, because a
task token isn't signed, and any client allowed to answer tasks can answer any task in the
namespace.

## Sizing the worker

The worker's memory follows the open workflows in its sticky cache, not the open runs. The
Temporal SDK keeps each workflow it has run in memory until the cache is full, so that its
next workflow task continues from memory instead of replaying the history. An open human
task is two workflows: the `HumanTask_v1` child and the run, or the direct-mode approval
(`TriggerApproval_v1` or `ToolApproval_v1`), that waits on it. `worker.stickyCacheSize`
(`STICKY_CACHE_SIZE`) sets the cache's size, and the SDK's default is 10,000 workflows, so
the default cache fills at about 5,000 open human tasks.

Each process sets `GOMEMLIMIT` to 90% of its container's memory limit with
[automemlimit](https://github.com/KimMachineGun/automemlimit), and logs `GOMEMLIMIT set` at
startup. Near that limit the Go garbage collector runs more often, instead of letting the
heap grow until the kernel kills the pod. In the chart, `worker.resources.limits.memory` is
the setting, and `GOMEMLIMIT` follows it. To run the binary outside the chart with another
value, set `GOMEMLIMIT` yourself, or set `AUTOMEMLIMIT=off` to turn it off.

These figures come from parking approvals on one worker in a 512 MiB cgroup, as [Worker
memory](load.md#worker-memory) in docs/load.md describes:

- An idle worker uses about 25 MiB of anonymous memory.
- Each cached workflow adds about 56 KiB, so each open human task adds about 110 KiB. About
  42 KiB of it stays in use while the workflow is cached, including a 12 KiB goroutine
  stack. `GOMEMLIMIT` makes the collector free the rest sooner.
- In both runs with the default cache and no `GOMEMLIMIT`, the kernel killed the worker at
  its 512 MiB limit with about 9,000 workflows cached, which is 4,500 open tasks.
- With `GOMEMLIMIT`, the worker held a full cache of 9,999 workflows in at most 442 MiB,
  with no OOM kill. Past about 5,000 open tasks its memory stopped growing. One run parked
  and then finished 7,500 open tasks, and the other 7,493.
- The cost of the full cache was CPU. Each collection marked about 300 MiB of heap and
  scanned about 120 MiB of goroutine stacks. The worker's busiest 30 s used 0.84 and 0.70
  cores in the two runs, against at most 0.47 cores in the others.
- With `stickyCacheSize: 2000`, the worker stayed near 165 MiB from 1,000 to 7,500 open
  tasks.

These figures are anonymous memory. A pod's working set, which `kubectl top` shows, also
counts about 55 MiB of the binary's pages, so a full default cache reads near 495 MiB there.
These workflows are one approval step each. A run with agent steps, loops or large payloads
keeps more in memory per workflow, so treat 56 KiB as a lower bound.

**Runs with large outputs.** The cache counts workflows and not their bytes, and an open run
keeps every step's output in memory. A run whose 200 agents each replied with 200 KB, 39 MiB of
history, kept 43 MiB of heap while it waited for an approval. Replaying its history took a
peak of 134 MiB more. So about 10 such runs, or 3 that replay at once after a restart, fill the
default 512 MiB. These are the heap of a test process without `GOMEMLIMIT`. If you expect such
runs, raise the limit by 45 MiB for each one open on a worker pod, or ask agents for short
replies. External storage doesn't help here, because the worker loads the replies from the bucket.

**When to raise the limit.** For runs with small outputs, the sticky cache bounds the worker's
memory, not the number of open tasks. With the default cache, memory stops growing past about
5,000 open human tasks per worker pod, and the default 512 MiB limit holds that full cache under `GOMEMLIMIT`. A
full cache at 512 MiB costs GC CPU and leaves little headroom. The runs peaked at 442 MiB,
and workflows with agent steps keep more per workflow than these did. For headroom, raise
`worker.resources.limits.memory` to 768Mi, or lower `worker.stickyCacheSize`. With 1,000
open tasks the worker used about 130 MiB.

The 768Mi comes from this formula. It gives the smallest limit whose `GOMEMLIMIT` holds a
full cache of N workflows at the rate the worker grew before the collector had to work
harder. 768Mi leaves room above it. For the default cache:

```text
limit = (25 MiB + 56 KiB * N) / 0.9
N = 10,000: (25 MiB + 547 MiB) / 0.9 = 636 MiB
```

**What a smaller cache costs.** A workflow that leaves the cache replays its history at its
next workflow task. For a parked human task that is when someone answers it, when its
deadline fires, or when a reminder is due. Each replay reads the workflow's history from
Temporal and runs it again on the worker. Answering about 7,500 parked approvals took 102 s
and 82 s in the two runs with a cache of 2,000, and 82 s and 80 s in the two with the
default cache, so at that scale the replays made no difference the runs could separate.
Keep the cache larger than the number of runs that are busy at once, such as runs in an
agent step, so that only parked runs replay.

`temporal_sticky_cache_size` on the worker's `/metrics` is the number of cached workflows.
Once it reaches one less than `stickyCacheSize`, the cache is full, and each workflow it
pushes out replays at its next task. The SDK's `temporal_sticky_cache_forced_eviction_total`
also counts every workflow that finishes and leaves the cache, such as each event's dispatch
workflow, so it is not a count of replays.

**When to add replicas.** The chart runs 2 worker pods, so that runs go on when one stops.
`worker.replicas` sets the number. Each pod has its own
cache, and Temporal sends a cached workflow's tasks to the pod that holds it, so N pods hold
up to N times `stickyCacheSize` workflows and split the memory between them. Add replicas
when one pod's memory or CPU is the limit. More replicas also add pollers, and more pollers
help only while Temporal's persistence has headroom. In [the load
runs](load.md#four-node-cluster-postgres-on-longhorn) Temporal's storage limited run starts,
and poller autoscaling made the gateway's accepts slower. Check Temporal's persistence
latency before you add workers for throughput.

Nothing else in the worker assumes one pod. Each pod polls the same task queue, runs any
activity, posts to the notify webhook once per new task as one pod does, and mints its own
invoker tokens per namespace from the same ServiceAccount. kagent sees one identity, because
every pod runs as the worker ServiceAccount. The PodMonitor scrapes each pod, and the alerts
sum across pods. Two pods that start at once on a new Temporal namespace both register the
search attributes. When Temporal refuses the second registration, the pod lists the
attributes again and starts if they are all there.

**When a worker pod stops.** At `SIGTERM`, a worker asks for no new task and waits for the
calls that it has out, such as one to an agent, for up to 190 seconds. Each call's answer goes
into the run, and another worker goes on with the run at once. Test:
`TestAStoppingWorkerEndsItsCall`. A pod with no call out stops as soon as Temporal answers it,
and after 10 seconds when Temporal doesn't. An operator sees this:

- An old worker pod can stay in `Terminating` for up to 190 seconds, at a rollout or when the
  Temporal Worker Controller deletes an old version. Its `terminationGracePeriodSeconds` is
  210.
- A new pod doesn't wait for the old one. With the plain Deployment, `kubectl rollout status`
  returns when the new pods are ready, which can be before the old ones are gone. With
  `worker.versioning.enabled`, each version has its own Deployment, as [Upgrading](#upgrading)
  says.
- The old pod answers its probes and `/metrics` until it is gone.
- `kubectl drain` waits for the pod that long too.
- The worker logs `stopping: waiting for the calls that are out` with `"at_most":"3m10s"` at the
  signal. A second signal ends the process at once.

Temporal can still hand a task to a worker at the moment it stops. The worker drops that task,
and the run waits out the task's time. That is 10 seconds for a workflow task and up to 3
minutes for a call to an agent. A post to Slack comes about 90 seconds late, neither lost nor
doubled. The thread can't tell a dropped post from one that is late, so it waits that long, and looks
for the post before it sends it again. Tests: `TestTwoWorkersOfOneTalk`, `TestALostAnswerToAPost`.

In one load run of 40 stops and about 2,700 runs on Temporal
1.32.3, the workers lost 2 calls this way. The Temporal server can cancel a stopping worker's
polls, and one such load of about 2,900 runs lost none. To turn that on, set this in the
dynamic config file of the Temporal server, not in this chart:

```yaml
frontend.enableCancelWorkerPollsOnShutdown:
  - value: true
```

Temporal 1.31.5 and later have the setting. It is off by default in 1.32.3 and on by default in
the source of 1.33.

To have a pod gone sooner, give the time yourself, such as `kubectl delete pod <pod>
--grace-period=30` or `kubectl drain <node> --grace-period=30`. Kubernetes then kills the
worker with its calls out, as it does a worker that crashes. Temporal counts each such call
as timed out once the call's own time is over, which is 3 minutes for a call to an agent. The
run goes on from there as after any timeout, so it is late.

## Releases and versions

[release-please](https://github.com/googleapis/release-please) cuts releases from the
Conventional Commits on `main`. It keeps a release PR open with the next version, a
`CHANGELOG.md` entry, and the chart's `version` and `appVersion`. Every release is an alpha for
now, such as `0.39.0-alpha.1`, and may break an API, a CRD field or open runs. Helm installs an
alpha only when you name its version or pass `--devel`.
[CONTRIBUTING.md](../CONTRIBUTING.md#versions) has the version rules. Merging the
release PR publishes the image `ghcr.io/kworkflow-dev/kworkflow:<version>` and the chart
at `<version>`, which installs that image, then tags `v<version>` and creates a GitHub
Release. It does so only after the README's Quickstart passed twice for that commit: in CI,
and against the `sha-<short>` chart and image built from it, as
[CONTRIBUTING.md](../CONTRIBUTING.md#releases) describes. The
[agentevals regression example](../examples/agentevals-regression/README.md)'s scorer has
its own repository and releases,
[kworkflow-dev/agentevals-scorer](https://github.com/kworkflow-dev/agentevals-scorer).

Every push to `main` also publishes the image tags `sha-<commit>` and `main`, and
the chart `0.1.0-sha-<commit>`. Pin a release version instead. Sha versions don't sort by
time, so Renovate can't tell which is newer.

## Compile in CI

`kworkflow compile` checks YAML offline, with no cluster, Temporal or network. It prints a
verdict for each object, and each verdict is a claim about that object alone.

- `ok` means the API server, with kworkflow's CRDs installed, creates the object as
  written. For a Workflow with a name, the printed digest is the one the controller
  computes.
- `skip` means compile didn't check the object, because it isn't in `kworkflow.dev`. A
  skipped object can still make `kubectl` refuse the whole file, and then `kubectl`
  creates none of the file's objects, including those compile passed.
- `fail` means the API server refuses the object, the controller can't compile it, or
  compile refuses its form.

compile doesn't promise what `kubectl create -f` does with the whole file. For each
`kworkflow.dev` object it runs the steps the API server runs on a create, and the
controller's compiler:

1. It splits the file into documents as `kubectl` does. A duplicate key keeps its last
   value, because `kubectl` and Flux parse the YAML and send the API server JSON.
2. It refuses an unknown field. Helm by default only warns about one.
3. It drops each null the CRD schema doesn't allow, such as `timeout:` with an empty value,
   and applies the CRD defaults.
4. It fills in a name for `generateName`, and drops `status`, `managedFields` and
   `generation`, which the API server sets itself.
5. It compiles each Workflow and WorkflowTrigger with the controller's compiler, and
   refuses an object the controller can't read, such as a `timeout` of `""`.
6. It checks the metadata, the schema, each list that the CRD says holds no duplicates,
   and the CRD validation rules.
7. It refuses an object over 1.5 MiB as JSON, etcd's default limit. The API server stores
   `managedFields` too, and `kubectl apply` adds its own annotation, so an object a little
   under the limit can still fail. It also refuses an object that `kubectl` would send as
   more than 3 MiB, the most the API server reads of a request. That counts `status` and
   `managedFields`, which step 4 drops, and `kubectl` sends JSON even for a YAML file. It
   doesn't count a `resourceVersion`. `kubectl create` clears it before it sends the
   object, and so does compile.
8. It refuses a second object with the group, kind, namespace and name of one the API
   server stores before it, in the same file or another `-f` file, because the API server
   refuses to create it again. The first object counts even when compile fails it, such
   as one the controller can't compile or an item of a List. An item with no `kind` and no
   `apiVersion` counts as its List's kind without `List`, in the List's `apiVersion`, as
   `kubectl` reads it.

`TestCompileAgreesWithTheAPIServer` creates each of a few thousand cases on a real API
server. For an object posted alone, it checks that compile passes exactly what the server
stores and the controller compiles. The cases include mutations of each example. It also
runs `kubectl create` on each file in `cmd/kworkflow/testdata/kubectl`, such as ones with
duplicate keys, a byte order mark or the same object twice. It also creates Workflows
that `kubectl` sends as exactly 3 MiB, and as one byte more. Each `kworkflow.dev` object
`kubectl` creates from the file must have an `ok` line, unless compile refused a List in
the file. Then the test creates each document alone, in order, and each `ok` line must
name an object `kubectl` creates from that line's document, with the printed digest.

The command reports at most 20 schema errors for an object, and doesn't look for the rest,
so an object with an error in each of thousands of list items stays fast. It cuts each
object's error at 8 KiB, and an object's ID or apiVersion at 512 bytes. Each cut ends with
the number of bytes it left out. It prints one line for each object on standard output, and escapes each
character that isn't printable, such as a newline or a terminal escape, as Go does in a
string. Logs go to standard error.

```text
ok eventsource/kagent/github
ok workflow/kagent/review-loop digest=sha256:686c8cdfa208f2aa824c0d96f10794701aaf296f39fc0c01c11b2531165b16bd
ok workflowtrigger/kagent/issue-labelled
skip v1 configmap/settings
fail workflow/kagent/triage: step "assess": message: ...
```

It exits with status 1 when any object fails, and when the input holds no `kworkflow.dev`
object, so a pipeline that renders nothing doesn't pass. It also exits with status 1 on
SIGTERM or SIGINT, even while it waits for standard input. Each `ok` line it printed before
then is for an object it finished checking.

`-f` names a file, or `-` for standard input, and can repeat. An object in another API
group, or in the core group with a kind kworkflow doesn't define, prints `skip`, and an
empty document is ignored, so you can pipe in the output of `helm template`. compile
stops at the first document that isn't YAML or JSON, as `kubectl` does. Each of these
fails:

- A document that is a YAML sequence or a scalar.
- An object with no `kind` or `apiVersion`, or an `apiVersion` that doesn't parse.
- A `kind`, `apiVersion`, `metadata.name`, `metadata.generateName` or `metadata.namespace`
  that isn't a string, such as `namespace: 5`. A null counts as absent, as it does for
  the API server.
- A group that isn't a DNS subdomain, such as `KWorkflow.dev` or ` kworkflow.dev` with a
  leading space, or a version that isn't a DNS label.
- A `Workflow`, `WorkflowTrigger` or `EventSource` in the core group, such as
  `apiVersion: v1`.
- A List. compile doesn't read Lists. That covers a `v1` `List`, a kind that ends in
  `List` in the core group or `kworkflow.dev`, and an object in any group with an `items`
  field, which `kubectl` reads as a List and whose items it creates. `kubectl` checks the
  items of a List against the OpenAPI schema on the client, which compile doesn't model.
- An object that names a namespace other than the one `-n` names, as `kubectl create -n`
  refuses it.
- The same object twice, as step 8 says.
- An object that compile doesn't finish checking in 10 seconds. The API server gives a
  create at most 34 seconds.

The output of `kubectl get -o yaml` for more than one object is a `v1` `List`, so it
fails. Split it into documents first, for example with `yq`:

```shell
kubectl get workflows -n kagent -o yaml | yq '.items[] | split_doc' | kworkflow compile -n kagent -f -
```

`-n` sets the namespace of each object that names none, as `kubectl` and `helm` do. Without
`-n` it is `default`. With `-n`, an object that names another namespace fails, though
`helm` and Flux would create it there. Leave `-n` out for such a file. Without `-n`, an
object that names no namespace compiles in `default`, so its digest matches the
controller's only if it lands there. To compile with the cluster's compiler, run the image
of the release the cluster runs:

```shell
helm template blueprint ./chart --namespace kagent |
  docker run -i --rm ghcr.io/kworkflow-dev/kworkflow:<version> compile -n kagent -f -
```

The digest covers the name and the namespace. It equals the controller's when the
object's namespace is the one it lands in and `--session-idle-budget` equals the chart's
`kagent.sessionIdleBudget`. An object with only `generateName` prints its prefix and no
digest, because the API server picks its name.

An `ok` doesn't cover these:

- What needs the cluster: that the namespace exists, that each `agentRef` names an Agent,
  that a trigger's Workflow and EventSources exist, that an approval pins the trigger to
  its Workflow's version, and the cluster's admission policies.
- A `waitEvent` whose EventSource doesn't exist, or doesn't define the correlation key, or
  whose key doesn't compile. compile prints a digest, and the controller sets
  `Compiled` to `False` and publishes no revision.
- An object that already exists in the cluster. `kubectl create` refuses it, and
  `kubectl apply` updates it.
- A `resourceVersion` that another client sends. compile drops it, as `kubectl create`
  does. The API server refuses one on a create, and `kubectl apply` sends it on an update,
  where the API server compares it with the stored one.
- An object near etcd's size limit, as step 7 says.

## Call an MCP tool without a model

`kworkflow tools` is a process that calls a tool of an MCP server for the worker. It holds the server's
credential, so the worker doesn't need it. It is off by default, and no step uses it yet. You can have it make a
call by hand. [Who may have a tool called](auth.md#who-may-have-a-tool-called) says what it refuses.

It calls only what you list in the chart's values. Each server is a kagent `RemoteMCPServer`:

```yaml
tools:
  enabled: true
  servers:
    - namespace: ci
      server: github-merge
      url: https://mcp.example.com/github   # equal to the RemoteMCPServer's spec.url
      tools: [merge_pull_request, get_pull_request]
      secrets: [github-app]                 # the Secrets its headersFrom reads
  egress:
    - to: [{ipBlock: {cidr: 10.0.0.1/32}}]  # the Kubernetes API server
      ports: [{port: 6443}]
    - to: [{ipBlock: {cidr: 192.0.2.10/32}}] # the MCP server
      ports: [{port: 443}]
```

The namespaces of the servers must exist, because the chart makes a Role in each. The chart refuses an entry with an
unknown field, a bad `url` or no tools. If a broken entry still reaches the process, it closes only that server, and the
process logs what is wrong when it starts and on each call of that server.

`egress` is required, because the process's NetworkPolicy lets it reach only DNS and what is there. Kubernetes
has no selector for the API server, so name its address. Most CNIs compare the address behind the Service, which
`kubectl get endpointslices -n default -l kubernetes.io/service-name=kubernetes` shows. Without that rule, every
call gets 503. Add `otlpEndpoint` when it is set.

To check that it works, call a tool that only reads. Forward the port and send a token of the worker's ServiceAccount.
Here the Helm release and its namespace are both `kworkflow`. With another release name, change the names that start
with `kworkflow-`, but not the audience `kworkflow-tools`:

```shell
kubectl -n kworkflow port-forward deploy/kworkflow-tools 8080 &
token=$(kubectl -n kworkflow create token kworkflow-worker --audience kworkflow-tools)
jq -n '{namespace: "ci", server: "github-merge", tool: "get_pull_request",
        arguments: {owner: "example", repo: "app", pullNumber: 7},
        deadline: (now + 60 | todate), id: "by-hand"}' |
  curl -sS -H "Authorization: Bearer $token" --data @- http://localhost:8080/v1/call
```

It works when the answer has `"outcome":"answered"`:

| `outcome` | Means |
|---|---|
| `answered` | The server answered. `isError` says whether the tool said no. `result` is its structured content, and `text` its text |
| `notSent` | The tool didn't run, as far as anyone can tell. Either no request for the call was written, or the server itself refused it: with HTTP 400, 401, 403, 404, 405 or 429, or with the JSON-RPC error for an unknown tool or invalid parameters |
| `unsure` | The tool may have run. The request was written, and then the connection broke, the deadline passed, or the answer was any other status, over 1 MiB, or not one that MCP knows |

`type` says why there is no answer:

- `ToolUnreachable`: the same call can work later.
- `ToolNotOpen`: the list, the process's Role or the `RemoteMCPServer` has to change. Right after an upgrade that adds a
  server, the Role can be a moment behind the list. Then make the call again. This is rare, because Helm applies both at
  once and the kubelet brings the list to the pod later.
- `ToolRefused`: the request or the credential has to change, or the deadline had passed when the request arrived.
- `ToolCallUnsure`: goes with `unsure`.

`reason` says it in words, and never quotes the server (`TestNoArgumentIsLogged`). The log line of the call has the HTTP
status, the cause when no connection opened, and the name of a header or Secret that isn't open.

A caller that isn't the worker gets 401 or 403. The process answers 503 when it can't check the token. Every
answer of its own carries the header `Kworkflow-Tools`. Treat an answer without it as `unsure`, because a proxy
in between wrote it.

- The `deadline` is required. The process sends nothing after it, and holds a call for at most 10 minutes.
- Arguments can be up to 256 KiB. The process makes 16 calls at once to each server and answers `notSent` to more.
- A name in the request can be up to 512 bytes.
- With streamable HTTP, the process opens the stream for the server's own messages, such as pings, before it makes the
  call. If the stream doesn't open within a second, or ends five times, the call goes on without it. A server that needs an answer to its pings can then end the session, and a long call is `unsure`.
- It reads the list on every call. The kubelet takes about a minute to bring an edit to the pod.
- A process that restarts forgets its calls. A call that was out then gets no answer, and may have run.

## Give an agent a skill

CI publishes each skill in `skills/` as an OCI image, `ghcr.io/kworkflow-dev/skills/<skill>`.
An agent that writes Workflows in the cluster can load the `kworkflow` skill from it.
kagent accepts only an image pinned by digest. Find the digest in the summary of the
latest [Skill images](../.github/workflows/skills.yaml) run on `main`, or build the
images locally as [CONTRIBUTING.md](../CONTRIBUTING.md#skill-images) shows. Each image
holds one skill with `SKILL.md` at its root, so the source needs no `path`:

```yaml
apiVersion: api.kagent.dev/v1alpha3
kind: AgentTemplate
metadata:
  name: workflow-author
  namespace: kagent
spec:
  skills:
    - name: kworkflow
      source:
        oci: ghcr.io/kworkflow-dev/skills/kworkflow@sha256:<digest>
```

A skill change publishes a new digest. The agent keeps the old skill until you update the
digest in its AgentTemplate, and only new sessions use the new one. Serving the skill from
the authoring server instead, so its version always matches the compiler, is on the
[roadmap](../ROADMAP.md).

## Take people from an identity provider

With `people.scim.tokensSecret` set, an identity provider pushes people into `Person` records, and its groups into `Group` records, over SCIM.
A person that the provider disables or deletes is refused in the inbox, in Slack and for every
other way in, and a new person signs in with no operator. [Who may push people](auth.md#who-may-push-people)
says what a token reaches. This runbook uses Pocket ID, which sends `GET`, `POST`, `PUT` and `DELETE`
of users and groups and nothing else. The server answers anything else with a SCIM error.

**What you need.** The chart needs `server.oidc.issuer`, `server.oidc.clientID` and
`server.oidc.usernameClaim: sub`, as [sign-in](sign-in.md#the-chart) sets up, and refuses SCIM with
any other claim. Kubernetes 1.30 or later, for the admission policy. The server runs with two copies,
and either one answers a push.

**In Pocket ID, before anybody else has an account:** set `ALLOW_OWN_ACCOUNT_EDIT=false`. Pocket ID
pushes an address that nobody verified as active unless `EMAIL_VERIFICATION=required`, so the address in a
record is as good as whoever may type it. With `people.connect.byEmail`, whoever may type an address can
take over the Slack account of the person whose address they type, as
[Connect Slack by address](#connect-slack-by-address) says.

**Switch it on, in this order:**

1. Roll out the release that has SCIM, with SCIM still off, and wait until every server is new. An older
   server doesn't know `inactive` and would let a disabled person in. Apply the CRDs first, because Helm
   doesn't upgrade them.
2. Hand over each record made by hand. A push never lists, changes or removes one, so a person whose record
   you leave alone isn't removed here when you remove them at the provider. For each person, find their
   ID at the provider. It is the part after `#` of their `oidc` account, or the user ID that Pocket ID shows.
   Add it to the record, in `people.records` or with `kubectl`:

   ```yaml
   people:
     records:
       - user: carol
         groups: [dev]
         accounts:
           - {system: slack, id: T0123/U0456}
         scim: {source: pocket-id, externalID: <Pocket ID's ID of carol>}
   ```

   Do this before the first push. A push for somebody whose record lists their sign-in, or that has the
   user that a push would give, gets `409`, and the log says which two records collide. Delete the
   duplicate that a push made if one exists. Helm's client-side apply replaces `accounts` as a list and
   drops the sign-in. For an active person the list then gives an address that isn't primary, so the next
   sync writes them again and puts the sign-in back.
3. Make the Secret, with one token a line, and set the values:

   ```shell
   kubectl -n kworkflow create secret generic scim-tokens --from-literal=tokens="$(openssl rand -hex 32)"
   ```

   ```yaml
   people:
     scim:
       tokensSecret: scim-tokens
       source: pocket-id
   ```

   To rotate, add a second line to the Secret, change the token at the provider, then take the first line
   out. The server picks the change up at the next request.
4. In Pocket ID, open the client, then SCIM. Enter the endpoint
   `http://<release>-server.<namespace>.svc.cluster.local:8080/scim/v2` and the token, turn on
   provisioning and press "Sync now". Inside a cluster Pocket ID reaches the Service directly and needs no
   Ingress. For a provider outside the cluster, route `/scim/v2/` to the server and past the sign-in proxy.
   Check the client's "Who can sign in" first: only those people are pushed, and a client limited to groups
   with none ticked pushes nobody, which removes everybody here.
5. Look: `kubectl get people` shows each person with their source.

**What a push does.** Pocket ID syncs five minutes after a change, every hour, and when you press "Sync
now". A person who is disabled, deleted or no longer allowed on the client gets `inactive: Disabled` or
`Removed`. They come back with the next push that has them active. An empty push that removes everybody is
obeyed. Each call of a sync is one request log line, and `kw_scim_requests_total` counts them. The
Operations dashboard has "Time since the last list of users" and "SCIM requests", which shows each call by its outcome.

**When the push stops.** A person who was disabled at the provider may still act until the next push, so
`KworkflowPeoplePushStopped` fires when no list of users has reached the servers of a release for 3 hours. It counts
lists, not finished syncs. Pocket ID lists `/Users`, then `/Groups`, and stops at a failed list before it writes, so the
alert stays silent when the groups list fails, when a later page of users fails, and when the server refuses every write.
Look at "Synced" on the client's SCIM tab in Pocket ID, which moves only after a whole sync, and at `outcome` in
`kw_scim_requests_total`. With the client or provisioning disabled, Pocket ID lists nothing and the alert fires. A server
that starts resets the clock, also one of two, so the alert comes 3 hours after the last list or the last start of a server, whichever is later. When every
server is down, `KworkflowTargetDown` fires.

**Groups.** With "Sync groups" on, Pocket ID pushes each group of the client as a `Group`, and a person in it has
`<source>:<friendly name>`, such as `pocket-id:Site Team`, in every Workflow, policy and Slack. Name that in `allowedStarters` or a
policy and give it a right once. Pocket ID syncs the users first, then the groups. Renaming a group at the provider takes
the right of its old name away, because a policy names the group by its old name. Friendly names are not unique in Pocket ID, and the server refuses a
second group with a name that another has (`409`, the log line `scim push refused: another group has this name`). A
sync with no groups deletes each pushed group. A `PUT` that the server refuses for its name, its members or a name that
another group has deletes that Group, so the right of the old name goes at once (log line `scim group refused and
deleted`). The first sync after its name and members are right at the provider makes the group again. Two groups that swap names at the provider meet that rule: the first
is deleted, the second takes the free name, and the next sync makes the first again, so it takes two syncs.

**Turning group sync off takes no right away.** With "Sync groups" off, or the client disabled, Pocket ID never asks for
`/Groups` again, so each `Group` of the source stays as it was, and a person keeps its rights. After you turn it off,
delete the Groups of that source. `kubectl get groups` shows each with its source. With only "Sync groups" off, no
alert fires, because the server can't tell whether you want groups.

**Many memberships stop the sync.** Pocket ID reads at most 64 MiB of one listing, and it lists groups before it writes
any user. A listing of about 1.3 million memberships (1,000 groups of 2,000 members are 93 MiB) fails that limit, and then
the user sync fails too, without `KworkflowPeoplePushStopped`, because the users were listed. Keep the memberships of
one client below that.

**Groups by hand.** Write a `Group` by hand only for a source that no push uses, as
[auth](auth.md#groups-of-people) shows. `kubectl get groups` shows the pushed ones. The server
needs the Group CRD and the right to list and watch `groups`, which the chart's Role gives. The controller reads no Groups. Apply the new CRDs before the
upgrade. Without the Group CRD the server stops with "apply the new CRDs". With the CRD and a Role that lacks `list` and `watch` on `groups`,
it keeps running but isn't ready: `/readyz` answers 503 with "the Person records are not listed yet", it refuses everyone with 503, the log
has client-go's "Failed to watch" lines for `groups` with `forbidden`, and `kw_kube_watch_errors_total{watch="people"}` rises. Upgrade the chart so its Role has `groups`.
`kubectl get groups` shows each one. Two with one source and display name
show up as a person who lacks that group.

Each server keeps every Group in memory. Measured with envtest, 1,000 Groups of 200 members took 46 MiB, and
1,000 Groups of 2,000 members took 355 MiB with a peak of 550 MiB. The default limit of the server is 512Mi. Raise `server.resources.limits.memory`
before you push groups of that size.

**How an administrator gets back in.** An administrator that a push removed signs in again after you clear
`inactive` on their record, until the next push puts it back:

```shell
kubectl -n kworkflow patch person <name> --type merge -p '{"spec":{"scim":{"inactive":null}}}'
```

To keep somebody in through a push, give them a record made by hand that the push doesn't own, with a
static token or a Slack account. To hold somebody out for good, set `suspended: true`, which no push lifts.

**What goes wrong.**

| You see | Why |
|---|---|
| `401` in Pocket ID | The token isn't a line of the Secret, or a line is under 32 characters |
| The pod doesn't start | The Secret has no `tokens` key. The volume mounts only that key |
| `503` in Pocket ID | The server can't read the tokens file. The log line is `read the scim tokens file` |
| `400` for one active person at each sync | Their record lists another issuer's `oidc` account. Correct the record. Turning them off still works |
| `409` for one person | A record made by hand has their sign-in, their user or their ID. Hand it over, step 2 |
| `403` "at most 10000 people" | The source holds 10,000 people. Delete records of people who left |
| `400` for a name | A name is over 256 characters, or an address over 320. Pocket ID writes the detail into its server log |
| `409` for one group | Another group of the source has its name. A `PUT` deletes the group that asked, and the first sync after the name is free makes it again. The log line names both Groups |
| `400` for one group | Its name is empty, has a control character or a blank at either end, or is over 256 characters, it has more than 10,000 members, lists a member twice, or has a member value that is empty or over 64 characters. A `PUT` deletes that Group and a `POST` makes none. Pocket ID goes on with its other groups and writes the detail into its server log |
| `403` "at most 10000 groups" | The source holds 10,000 groups. Delete Groups that are no longer pushed |
| A person lacks a group of the provider | Their record was made by hand and not handed over, so the push never lists it. The log line `scim group has members that count for nobody` counts such members |
| A person lacks a group that a Group lists | The UID is of another record, or of a person of another source, or two Groups have the name, or the record is refused. See [Groups of people](auth.md#groups-of-people) |
| A person lacks a pushed group, and its Group has a `deletionTimestamp` | A finalizer that an operator put there holds the Group, and it counts for nobody. Take the finalizer off. The next sync makes the Group again |
| A person is removed at the provider and can still act | Their record was made by hand, or the push stopped, which may fire `KworkflowPeoplePushStopped` |
| A server logs `the API server refused a pushed record` | The policy or the CRD refused a write, and the record stays as it was. The log line says why, and `kind` says if it is a person or a group. The answer is `400` for a push that lets somebody in with a second `oidc` account. A person's push that takes access away is never refused for it |

A record of a person who left stays, with `inactive: Removed` and no address, so the audit log keeps
its name. Delete it to free the name. The next push of that person then makes it again.

### Connect Slack by address

With `people.connect.byEmail: true`, a person whom Pocket ID pushed and who writes to the bot in Slack needs
no operator: the first message connects their Slack account to their record when Slack's confirmed address
for the account is the address that Pocket ID pushed. The bridge then says "I've connected your Slack account.
In kworkflow you are *Name*. If that's you, ask me again. If not, tell an operator, and don't use me until
then." The message does nothing else, and the person asks again. [Connect people by their address](slack.md#connect-people-by-their-address)
has the rule, and [auth](auth.md#a-slack-account-by-address) what it risks.

**Turn it on, in this order:**

1. Set `ALLOW_OWN_ACCOUNT_EDIT=false` at Pocket ID, and look at each address there. A person who can type
   any address takes over the Slack account of the person whose address it is.
2. Add the scopes `users:read` and `users:read.email` to the Slack app, and reinstall it, as
   [Update an app you already have](slack.md#update-an-app-you-already-have) says. Slack gives an app a scope
   only at a reinstall. Without them the bridge logs `slack refuses users.info` and everybody reads
   today's note.
3. Roll out the release, then set `people.connect.byEmail: true`. The chart refuses it without
   `people.scim.tokensSecret`. It gives the server `CONNECT_BY_EMAIL`, the bridge `connect` in its config,
   and the admission policy the right to add one `slack` account to a pushed record that has none and is on.

**What a person's note says, and why.** Somebody whose account the bridge doesn't connect reads today's
"I don't know you" note. The log says why, never with the address:

| Log line | Meaning |
|---|---|
| `slack account connected by address` from the server, and `connected a Slack account by address` from the bridge (`"audit":true`) | `record`, `system` and `account`. Check that the Slack account is the person's |
| `slack account not connected by address` | `account` and `reason`: no pushed record has the address, more than one has, or the record is suspended, inactive or broken, or lists another Slack account |
| `slack account not connected by address: another record lists it` (WARN) | `account`, `record` and `other`. A record made by hand lists the account that a push's record would get. Nothing connects. Hand the record over, or take the account out of one of them |
| `slack refuses users.info, so nobody connects by address or with a link` (ERROR) or `slack gave no address for a member` (WARN), from the bridge | Add the scopes and reinstall the app |
| `couldn't ask Slack who a user is`, `couldn't connect a Slack account by address` (WARN, the bridge) | `account` and `cause`. Slack or the server didn't answer. The bridge tries that account again after 30 seconds, and at once after a try that ran out of time |

A person who was deleted at the provider and made again stays unconnected: the old record, which is `inactive: Removed`, keeps the Slack
account, and a record that lists it blocks the new one. Delete the old record. An account that an operator took out of a record is added again with the next message while the address
matches. Correct the address at the provider, or set `suspended`, to keep somebody out. The metric
`kw_people_connected_total` counts what the server decided, and `kw_slack_connect_total` what the bridge tried,
both by outcome and with no address, name or account in a label.

### Connect Slack with a link

With `people.connect.byLink: true`, a person whose Slack account no Person lists gets a private link, and connects the account to
the record that their sign-in finds. It works with or without SCIM, and it makes no record. [auth](auth.md#a-slack-account-by-a-link) has the rule
and what it risks. The page is in the inbox, and [the sign-in page](sign-in.md#connect-a-slack-account-from-the-page) describes it. The bridge sends a person there with a private button
in Slack, as [Connect people with a link](slack.md#connect-people-with-a-link) says.

**Turn it on:**

1. Set `server.oidc.issuer` and `worker.inboxURL`, which is where the link opens. The chart refuses `byLink` without them.
2. Make sure that the provider sends `email_verified: true`, and that the route `/v1/connect/link` is behind the sign-in.
   Where people may edit their own address at the provider, a person could take somebody else's: in Pocket ID, set `ALLOW_OWN_ACCOUNT_EDIT=false`
   and look at each address first, as for `byEmail`.
3. Add the scopes `users:read` and `users:read.email` to the Slack app, and reinstall it, as
   [Update an app you already have](slack.md#update-an-app-you-already-have) says. Without them the bridge logs `slack refuses users.info`, nobody gets a button, and everybody reads today's note, which asks for a Person record. The chart gives the bridge `connect` in its config
   when `byLink` or `byEmail` is on, and the server decides for each person whether they are connected or get a link.
4. Without SCIM, write a record with `user` and `groups` for each person. The link gives a person no record. The server gets `patch`
   on `people` only, and the admission policy holds it to one `slack` account on a record that has none and is on.

| Log line | Meaning |
|---|---|
| `slack account offered a link` | `account`. The bridge asked for a link for an account that no record lists |
| `slack account connected by link` (`"audit":true`) | `record` and `account`. Check that the Slack account is the person's |
| `slack account not connected by link` | `account` and `reason`: `no_match`, `taken`, `has_account`, `refused`, `none` (no record lists the sign-in), `several` (two records fit) or `operator` (the policy keeps the server from writing that record) |
| `the API server refused the write of a link` | `account` and `error`, the API server's reason. The server writes this line also when the page only asks whether the accounts match |

`kw_people_connected_total` has the label `by`, which is `address` or `link`. `kw_slack_connect_total` has the outcome `link` for each time that the server gave the bridge a link, and
`kw_slack_gave_up_total` with the kind `private_note` counts a note to a click or a command that Slack refused, with a button or not. It doesn't count the note to a message, so a stranger can't set off the alert: a log line and a failed span show it, with Slack's error code.
The link is in none of them. The server takes the messages of strangers, up to 20 in a burst and then one every 6 seconds for each bridge. The rest get no note.

## Upgrading

A new worker replays an open run's history before it continues the run. When a release changes
the commands a workflow issues, the worker can't replay a run that the old code recorded. The
run stays open, and each of its workflow tasks fails with `[TMPRL1100]`. The worker then logs `Workflow panic` at
ERROR with the run's `WorkflowID`, and [`KworkflowRunsStuck`](#alerts) fires after 30 minutes of failures.

**Open runs.** Before 1.0, a release may change those commands. Its notes then say so under
`BREAKING CHANGES`. Before you upgrade to such a release, or roll back from one, stop the
events that start runs, and let the open runs and approvals finish or cancel them. This
lists them:

```shell
temporal workflow list --namespace <namespace> \
  --query "WorkflowType IN ('WorkflowRun_v1','TriggerApproval_v1','ToolApproval_v1') AND ExecutionStatus = 'Running'"
```

Repeat it until it lists nothing, because a concurrency lane starts the run that waits once
the run before it closes. Cancelling a run also cancels its agent steps and human tasks. After
you cancel an approval, the agent must apply again. Let a conversation's running turn finish
too.

Do this too when you upgrade to the release where an agent step [asks the agent to
finish](runtime.md#when-the-last-reply-is-lost) after a lost reply, or roll back from it. While
old and new workers run together, a new one can record a lost reply and an old one can then fail
the step. The new code can't replay that step. After a rollback, the old code can't replay a
step that has asked the agent to finish. Steps that lose no reply replay on both.

Leave the mailboxes (`EventMailbox_v1`) and lanes (`RunLane_v1`) open, unless a release below says otherwise. A mailbox holds events
for later runs, and a lane remembers which events it has handled. Each one closes by itself
about a day after its last event, once no run uses it.

A run that [calls other Workflows](runtime.md#calling-another-workflow) can be open for weeks,
and an upgrade like that means cancelling it. So give a long one an input that says where to
start, such as the waves that are left, and start it again after the upgrade.

The first release after 0.28.0 is such a release. Runs that 0.28.0 started survive the
upgrade to it. A run that an older release started can get stuck. After a rollback to 0.28.0
or older, runs that the newer release started can get stuck too.

The first release after 0.29.1 changes what a `parallel` or `forEach` with `onFailure: continue`
does when it times out. The old code failed the run, and the new code goes on. If you upgrade
in the few milliseconds in which an old worker closes such a run, the run stays `Running` with
`[TMPRL1100]` until you terminate it or roll the worker back.

The release that gives a chat place a home makes the Slack bridge send the server the events of channels that its
config doesn't name. Upgrade the server before the bridge. An old server answers 403 to each of those events, and the
bridge logs an ERROR line for each.

The first release after 0.31.0 adds `discussWith`. An older worker ignores the field. If it
opens such an approval while the upgrade is under way, and a message then reaches the run, the
run can stay `Running` with `[TMPRL1100]` until you terminate it or roll the worker back. So
set `discussWith` in a Workflow only once every worker runs the new release.

The same release adds the `workflow` step. Upgrade every worker before you apply a
Workflow that uses it, because an older worker fails the run. Before you roll back to 0.31.0 or
older, cancel each run that calls other Workflows, and wait until it and the runs it called have
closed. An older worker can't replay them, so they stay open with `[TMPRL1100]`.

The same release sends an agent in Slack what its thread says. Upgrade the worker
before the bridge and the inbox, or together with them, as the chart does. An older worker
drops the thread of each message it takes, and the agent doesn't get that part later. After a
rollback to 0.31.0 or older, a conversation whose agent lost its session under the newer
release is stuck with `[TMPRL1100]` until you terminate it.

The first release after 0.36.0 gives an agent the messages sent while it works. Most open runs
replay on both releases. These don't:

- On the new release, an open run in which a message waited when an agent step outside a `parallel`
  or `forEach` ended. It stays `Running` with `[TMPRL1100]` until you terminate it.
- After a rollback, a run that gave an agent a turn for messages. The older release can't replay it,
  so it stays `Running` with `[TMPRL1100]` too.

An open run can also lose a message without an error. This happens when a message arrived while an
attempt of an agent step failed, `retry` had already started the next attempt, and you upgrade before
the next agent step starts. The run then counts the message as read, but no agent got it. Send it
again.

The first release after 0.38.1 changes what a run does with a message that no agent answered. An open
run that took a message before the upgrade can stay `Running` with `[TMPRL1100]`. Let such runs finish or
cancel them first. Runs that took no message replay. `output.replies` now ends with a blank entry when
messages to an agent step got no answer. A Workflow that reads a key of the last reply without `.?`, such as
`steps.review.output.replies.last().value().data.verdict`, fails the run then. Read it as
`steps.review.output.replies.last().?data.?verdict.orValue('')`.

The same release adds `askFirst`. An older worker ignores the field, so people get the questions. Set
it in a Workflow only once every worker runs the new release. Before you roll back, let the runs whose agent
asked another agent finish or cancel them. The older release can't replay the open step, so it stays `Running`
with `[TMPRL1100]`. The same goes for an open step that waited for [a busy session](runtime.md#stages), also
in a Workflow without `askFirst`.

The first release after 0.39.0-alpha.4 makes a step [wait before it tries again](runtime.md#when-the-step-tries-again).
An open run in which a step already started a second attempt can't replay, so it stays `Running` with
`[TMPRL1100]`. Let such runs finish or cancel them first. The same goes for a rollback.

In the same release, a step with attempts left tries again after a failure
[without a listed type](runtime.md#when-the-step-tries-again), such as a connection to kagent that failed. An open run in
which an older worker ended such a step at once, as in a `parallel` with `onFailure: continue`, can't
replay either. Two more kinds of open runs can't replay:

- An older worker tried a step again after it had tried for 30 minutes to deliver a person's answer, and kagent or a
  proxy had answered with an HTTP error such as 502 or 503.
- Somebody terminated the `AgentStep_v1` workflow of an attempt or of a turn for messages, and the run went on.

Let all these runs finish or cancel them before the upgrade. Upgrade every worker before a step tries again. An older one waits for the old task's agent
to finish instead of [ending it](runtime.md#the-old-task-ends-first).

The same release sends one more private note in threads that Temporal keeps. Let each open
`ChatThread_v1` workflow end, or terminate it, before the upgrade.

The first release after 0.39.0-alpha.5 sends a reply at an approval with `discussWith` straight to the agent
named there, also when the Workflow sets `conversation.agent`. Open runs replay. The button "Send my message
to the agent" under an older answer does nothing any more, and the run never got the message above it. Send
that message again. What the agent says to such a message now adds to its step's result, so a title with
`output.text` shows the plan and then each reply. Over 3,000 characters, Slack shows no buttons for it. For a
planner that returns the whole plan as text each time, use
`${{ steps.plan.output.replies.filter(r, r.text != '').last().value().text }}` in the title. An empty string in a later reply no longer
changes a key of `output.data`. `POST /v1/runs/{namespace}/{id}/messages` no longer
returns `held` and ignores `approval`, so a message that a client sends with it closes whichever approval
is open. Upgrade the bridge together with the inbox, as the chart does. Let
each open `ChatThread_v1` workflow end, or terminate it, before the upgrade.

The first release after 0.39.0-alpha.7 also reads a reply as JSON when prose comes before an object that has no
code fence. `output.data` was empty for such a reply. A Workflow that took such a reply for one without a
result can go another way now: a `next` or an `if` on `data.verdict` or `data.risk` sees the value, also in an open
run. Check those that rely on empty `data`, such as a transition to a person. An open agent step whose question [another agent](stages.md#ask-another-agent-first)
answered in that form can't replay, so it stays `Running` with `[TMPRL1100]`. Let such runs finish or cancel them
first. The same release adds `body` to an approval. An older worker ignores the field, so set it in a Workflow
only once every worker runs the new release.

The same release adds `conversation.about`. An older worker ignores the field, and a new one can't
replay what that worker did, so the run stays `Running` with `[TMPRL1100]`. Set the field in a Workflow only once
every worker runs the new release. Remove it, and let those runs finish or cancel them, before you roll back. If you
ran a build of `main` from between the two releases, its open runs whose `about` reads two or more steps can't replay
either. Let them finish or cancel them before the upgrade.

The same release adds `waitEvent.asks`, to which all of this applies too. It also changes what a run's thread says, so
let each open `ChatThread_v1` workflow end, or terminate it, before the upgrade.

In the same release, a null value prints nothing in a template, where it printed `<nil>`. A `waitEvent` whose
`correlation.value` is null now fails the run, as an empty one does.

The first release with `conversation.messagesTo` removes `approval.discussWith`. Let every open run whose Workflow
sets `discussWith` finish, or cancel it, before the upgrade, because it stays `Running` with
`[TMPRL1100]` or no longer takes messages at its approval. Then replace the field with
[`conversation.messagesTo`](stages.md#send-messages-to-one-agent) and list each agent stage that should take
messages. A listed stage needs a path from `start` through `next`. In the run's status, `discussWith` of a
step is now `messagesTo`, and `steps.<stage>.visits` leaves out the visits that a message caused. The API server drops a `discussWith` that an old manifest still sets, and says so only
in a warning. Upgrade the bridge together with the inbox, as the chart does.

The first release in which a `waitEvent` step returns `output.events` changes how a mailbox sends events to a
run. Let every open run with a `waitEvent` step finish, or cancel it, before the upgrade. Then end the open
mailboxes, which this release can't all replay. That drops the events that they hold, at most 24 hours old:

```shell
temporal workflow terminate --yes --namespace <namespace> --reason upgrade \
  --query "WorkflowType = 'EventMailbox_v1' AND ExecutionStatus = 'Running'"
```

Do the same before a rollback. In each stage that a run comes back to, read `output.events` where you read
`output.event`, because one visit now takes all the events that wait. The output of a wait that was
skipped or timed out is `{events: []}` and not `{}`, so test its `status` or `has(output.event)`.

The first release in which a mailbox keeps the later Until can't replay a mailbox that dropped a run
too early and then got another event. It stays Running with [TMPRL1100]. Finish or cancel the runs that
wait on it, then terminate it. That drops the events that it holds.

The first release in which Temporal keeps every Slack thread has no `slack.serveWorker` and no
`slack.pollInterval`, and the chart refuses values that still set one. Take both out of your values. To
reuse the values of the last release, use `--reset-then-reuse-values --set slack.serveWorker=null,slack.pollInterval=null`,
because `helm upgrade --reuse-values` keeps a value that you set to null. If `slack.serveWorker`
was `true`, end the open threads before the upgrade, because this release can't replay them. To go on in such a
thread afterwards, mention the bot in it:

```shell
temporal workflow terminate --yes --namespace <namespace> --reason upgrade \
  --query "WorkflowType = 'ChatThread_v1' AND ExecutionStatus = 'Running'"
```

If it was `false` or unset:

- Let the open runs finish before the upgrade. Otherwise their Slack threads get no news and no end after it, and a
  reply there doesn't reach the run, and its writer hears nothing. To bring such a thread back, mention the bot in it.
  The run doesn't signal the thread, so what it does shows up to 30 minutes late
  (`TestAMentionInAnOldRunsThread`). Without a mention, the buttons that are already posted still work: a task's
  buttons answer it and Stop stops the run, but the message doesn't change.
- The bridge needs `worker.enabled` and `server.enabled` in the same release.
- The bridge's ServiceAccount gets `create` on `chatevents` in `inbox.kworkflow.dev`, `create` on `tokenreviews` and
  `get` on `/openid/v1/jwks`, and the worker gets a token for the bridge. The chart adds all of it. Without the chart,
  create it from [who may call the Slack bridge](auth.md#who-may-call-the-slack-bridge), and set `--chat-caller` on
  the bridge, and `--chat-bridges` and `--chat-token-file` on the worker.
- In a channel conversation with an agent that began before the upgrade, mention the bot again. Otherwise the agent
  doesn't get the reply. A direct message needs no mention (`TestAConversationFromAnOlderBridge`).
  If someone edits a message that the old bridge answered, and it mentions the bot, it can get one more answer.

To roll back, run `helm upgrade` with the older chart and `slack.serveWorker: true`, so that Temporal goes on keeping
the threads. `helm rollback` alone restores your old values, so it's enough only if they already set that.

The first release after 0.39.0-alpha.8 reads a run once a minute while its agent works, so that the thread's first message
keeps up. It can't replay the open threads of an older release, and an older release can't replay its threads. Before the upgrade or a rollback, let
each open `ChatThread_v1` workflow end, or terminate it with the command above. Open runs replay and go on. To bring back the
thread of an open run, mention the bot in it.

The first release after 0.39.0-alpha.10 leaves a message in a run's thread alone when it
[mentions someone else and not the bot](slack.md#talk-to-each-other-in-a-runs-thread). It can't replay an open thread
that took such a message. Before the upgrade or a rollback, let each open `ChatThread_v1` workflow end, or terminate it
with the command above. Open runs replay and go on.

The first release after 0.39.0-alpha.13 tells a person whom the run refuses for their rights, or whom it can't show
the run, [in a private note](slack.md#what-a-reply-gets-back), and no more in the thread. It can't replay an open
thread that took such a message, and an older release can't replay its threads. Before the upgrade or a rollback, let each
open `ChatThread_v1` workflow end, or terminate it with the command above. Open runs replay and go on.

The same release shows an agent's prose for a report that fails or comes out empty on
[a person's message](stages.md#report-what-came-out). Open runs replay after the upgrade. After a rollback, a run whose
report failed on a reply in prose while the agent worked can't replay, so it stays `Running` with `[TMPRL1100]`. Roll forward again, or wait
until those runs have ended before you roll back.

The same release has the server tell a thread of a message whose writer a
[Person record](auth.md#what-a-suspension-stops) refuses, and the thread notes it and does nothing else. An older worker doesn't know
that signal and takes it for a message without a person. So the two can't replay each other's threads that got
such a signal while they were at work:

- After the upgrade, a thread breaks if a refused person wrote in it while a new server and an old worker ran
  at the same time. One `helm upgrade` replaces both, so that is the time the rollout takes, and it needs a Person
  record that refuses someone by then.
- After a rollback, each open thread breaks in which a refused person wrote since the upgrade. So does one that
  had taken a person's message to a run, or had passed it to an agent, before the record refused them.
- A thread gives its run up when a record refuses the channel's reader for 15 minutes. After a rollback, such a
  thread breaks only if it still owes a post or an answer. Otherwise it ended when it gave up.

Such a thread stays `Running` with `[TMPRL1100]`. It posts nothing more, a reply there reaches neither the run
nor the agent, and its writer hears nothing. After the upgrade or a rollback, list the open threads, and terminate
each one whose pending workflow task shows `[TMPRL1100]`:

```shell
temporal workflow list --namespace <namespace> \
  --query "WorkflowType = 'ChatThread_v1' AND ExecutionStatus = 'Running'"
temporal workflow describe --namespace <namespace> --workflow-id <id>
temporal workflow terminate --yes --namespace <namespace> --reason upgrade --workflow-id <id>
```

The run goes on. The next message in the thread starts the thread's workflow again. In a run's thread that is
also a reply that doesn't mention the bot. A run's thread and an agent's thread that were stuck this way on a dev
server, then terminated and written to again, did this:

- The thread took what people wrote while it was stuck, once and in order. Nobody had to send it again. A person
  who sent a message again had the run get it twice.
- It didn't take again what it took before it stuck, and it started no run a second time.
- It didn't take the refused person's message while the record still refused them. Once the record lets them in,
  the first read takes that message, like any that no event brought.
- In one of two tries, the agent's answer to the message that it worked on when the thread stuck never showed up.
  Ask again when an answer is missing.

A thread that such a signal started replays on both.

The first release after 0.39.0-alpha.15 moves the fields of a `Group` into `spec.scim`, so that a Group can list people by
name instead. The new CRD prunes the old fields, so a Group in the old shape reads as an empty object that counts for
nobody. It keeps its name, so the push of that group finds the name taken and fails with `503` instead of healing it. Deleting the
pushed Groups before the upgrade doesn't help, because the old server's next push makes them again in the old shape. Upgrade in this order:

1. Save the Groups that you wrote by hand for 0.39.0-alpha.15, with `kubectl get groups.kworkflow.dev -o yaml`.
2. Upgrade the CRDs and the chart together. The chart's admission policy for Groups changes with the CRD.
3. Delete every Group. This works although the stored objects are invalid:

   ```shell
   kubectl --namespace <namespace> delete groups.kworkflow.dev --all
   ```

4. Apply the Groups that you saved again in the new shape: `spec.users` for names, or `spec.scim` around `source`, `externalID`,
   `displayName` and `members` where a Group stands in for a pushed one.
5. Start a sync at the identity provider. Its push makes the pushed Groups again.

From step 2 until step 4, nobody has the groups that you wrote by hand, and until the push in step 5 nobody has the pushed ones.
Nobody can answer an approval through such a group then, and its timeout goes on. Somebody who may start a Workflow
only through such a group is refused. Upgrade when no such approval is close to its end. Run the delete command once. It deletes
the Groups that have `users` too, so don't run it again later. Envtest showed steps 2 to 5 with a stored old Group: the
push's `POST` got `503` before the delete, the delete removed the invalid object, and the next push made the Group
again.

The first release with `server.replicas` runs two pods each of the server, the worker and the
controller by default, where it ran one. The second pods request 110m CPU and 320Mi of memory
together, and may use up to 1280Mi. Set `server.replicas`, `worker.replicas` and `controller.replicas` to 1 to keep one
of each. Before the upgrade:

- Check that your cluster runs Kubernetes 1.30 or later. Helm refuses this release on an older one.
- `helm upgrade --reuse-values` keeps the old release's defaults, so you still get one pod of each. Pass
  `--reset-then-reuse-values`, from Helm 3.14, for two.
- `worker.maxConcurrentActivities` counts per worker pod. If you set it to protect kagent or a model, two
  pods now make up to twice as many calls at once. Halve the value, or set `worker.replicas` to 1.
- Two servers take two messages of a `nats` source at once, so a later one can start its run first more
  often. One server makes that rarer, as [JetStream sources](runtime.md#jetstream-sources) says.
- If a query of yours sums `kw_human_tasks_open`, `kw_human_tasks_overdue`, `kw_event_waits_open` or
  `kw_event_waits_overdue` over pods, take the `max` instead. Each server counts all of them, so the sum is now
  twice the number. The chart's alerts and dashboards take the `max`.
- On a cluster with one node, set the three values to 1 if you drain that node. Each process now has a
  PodDisruptionBudget, and `kubectl drain` waits forever for a second pod that has no node to go to.

The first release that evaluates an expression with a line break also refuses a `${{` without its own `}}`. Older
releases passed both on as text. A Workflow, trigger or correlation key with either can stop compiling after the
upgrade, so run the new release's `kworkflow compile -f` on yours first. For the text `${{`, write `${{ '$' }}{{`.
An open run evaluates such an expression in the steps that it still has to start. The gateway logs `correlation key
skipped` for a key that doesn't compile and delivers no events by it, as it did before for any wrong key.

The first release after 0.39.0-alpha.10 adds the [`Person` kind](auth.md#people-and-their-records), and the server and the controller read it.
Open runs replay and go on. Before the upgrade:

- Apply the new CRDs, as below. Without the `Person` kind the new server and the new
  controller log "apply the new CRDs" and exit. The chart can't check for the kind, because
  `helm template` and Argo CD see no cluster.
- Check the inbox tokens file. The server no longer loads a file that names a user or a
  group that starts with `system:`, `kworkflow:` or `machine:`.
- Check `server.oidc.issuer`. The server refuses to start with one that holds `#` or `?`.

With the chart, that is all. It upgrades every process at once. A click in Slack or on the inbox page can get an
error and decide nothing while an old worker still runs, so answer again once every worker runs the new release.
Without the chart, do these too, in this order:

1. Create the Roles in the people's namespace. The server's lets it `get`, `list` and `watch`
   `people` and `update` `people/status`. The controller's lets it `list` and `watch` `people`.
2. Grant the bridge's ServiceAccount `impersonate` on `chataccounts` named `slack` in
   `inbox.kworkflow.dev`. Without it the new inbox answers the new bridge 403 for every person.
3. Upgrade the workers. The new server signs a person's Slack accounts and sign-in with their answer, even
   with no Person records, and an older worker refuses such an answer.
4. Start the new server and the new controller with `--people-namespace`. The controller refuses to start
   without the flag, and an older one doesn't know it.
5. Upgrade the Slack bridge. With an older server, a new bridge lets a person with only a record pass, and the
   server then refuses each thing that they try. If such a person writes a message that only a read finds, they hear that
   kworkflow can't match their account. A proxy between the two that drops an empty
   `Impersonate-User` header makes this worse. If the bridge's token is a person's, that person's token then acts for a
   stranger.

To roll back, take the bridge first, then the server, and the workers last.

What changes after the upgrade:

- The inbox answers 503 until the server has listed the Person records, and `/readyz` fails until then. Later it
  answers 503 to everyone when the server [can't confirm its copy](auth.md#how-old-the-servers-copy-may-be) for 5 minutes.
  The new alert `KworkflowPeopleOutOfDate` fires before that.
- The server's event consumers start once it has listed the Person records. A server
  that may not list them takes no events from a broker, and isn't ready. After 10 seconds it
  logs once at WARN "the event consumers wait for the Person records", beside the `watch
  people` errors, which have the API server's answer.
- Give each person in `slack.people` a record now, because the
  [next release](#records-in-place-of-slackpeople) lets nobody act without one. Use
  [the same `user`](auth.md#one-name-for-each-person), and put every group that they need into the
  record. The groups in `slack.people` count for nothing then.
- A run that was open before the upgrade doesn't know its starter's Slack accounts and sign-in. Neither does a
  task that an older worker opened during the rollout, even after a new worker took it over, nor an answer that an older server
  took. A record that gives the person another name then makes them a stranger to the run, and they can approve
  it. So write no such record before these runs have ended, or
  [suspend the person first](auth.md#one-name-for-each-person).
- The bridge asks the server about each Slack account. For an account that no record
  lists, the server answers 403 with `Kworkflow-Reason: no_record` and logs nothing. It counts the question in
  `kw_inbox_requests_total` with `route="admitted"` and `outcome="forbidden"`, so that series grows with
  each read of a thread that a stranger wrote in. No alert of the chart reads it.

The same release records a GitHub sender's numeric user ID with the run, so that `excludeInitiator` still
[knows a person who renamed their login](auth.md#who-counts-as-the-initiator). To use it, give each person's ID in their
[record](auth.md#the-github-id-in-a-record), in `server.oidc.accountClaims` as `githubID`, or in `accounts` in `tokens.json`. Keep
the login under `github` until every run without an ID has ended and you plan no rollback:

- Some runs have no ID: those that an older server started, those whose event an older server had queued in a lane,
  and those that an older worker started during the rollout.
- On such a run the server compares logins. A person who has only an ID can't answer an approval or a question that
  excludes the initiator, and doesn't count as the `starter` who may send messages. Another person who has taken over the
  starter's old login counts as the starter.
- An older server can't load a `tokens.json` that holds an ID as a number. Write it as text until every
  server runs the new release, and before a rollback.
- The controller doesn't read `tokens.json`. With static tokens alone, its `SeparationOfDutiesUnenforced` check reports
  GitHub sources even when the tokens hold `githubID`.

#### Records in place of slack.people

The first release after 0.39.0-alpha.12 lets a person act in Slack only when a
[Person record](auth.md#people-and-their-records) lists their Slack account. `slack.people` lets nobody act any more.
The first release after 0.39.0-alpha.15 removes the value, and its chart fails while `slack.people` has entries. If you run
0.39.0-alpha.12 or older, upgrade to 0.39.0-alpha.12 first, then to 0.39.0-alpha.14, and only then to a newer release.
If you skip 0.39.0-alpha.12, channels get no news until the new servers are ready, because an older
server doesn't know the grant for a channel's reader. Open runs replay and go on. If you skip 0.39.0-alpha.14, two
things that its chart does are missing:

- It fails when an entry of `slack.people` has no record in `people.records` with that account and its groups, or
  another record lists the account. The old release goes on then. The chart of the later release can't tell that a
  person lacks a record, so each person without one loses Slack, and the upgrade doesn't say so. The chart can't see records that
  you apply yourself, so delete the entries of those people.
- It grants the bridge `impersonate` on `people` for the users in `slack.people`, because a bridge of
  0.39.0-alpha.12 sends their names, and a server of that release refuses a chat event that names someone without that
  grant. The later chart grants none, so an old bridge pod that still runs during the rollout has its events refused.

1. On 0.39.0-alpha.12, give each person in `slack.people` a record with the same `user`, their groups and their Slack
   account. This prints them as `people.records` for your values, and needs `jq`:

   ```shell
   helm get values kworkflow -n kworkflow -o json | jq '{people: {records: [
     (.slack.people // {}) | to_entries | group_by(.value.user)[] | {
       user: .[0].value.user,
       groups: (map(.value.groups // []) | add | unique),
       accounts: map({system: "slack", id: (.key | ltrimstr("slack:"))})
     }]}}'
   ```

   A person with two entries gets the groups of both. If you have records already, merge the two lists, with one record
   for each `user`.
2. Ask each person to type `/kw whoami` in Slack. It says "I know this from your Person record" once the record counts.
3. Upgrade to 0.39.0-alpha.14.
4. Once every pod runs 0.39.0-alpha.14, delete `slack.people` from your values, and upgrade to the newer release. To reuse
   the values of the last release, use `--reset-then-reuse-values --set slack.people=null`. The new bridge sends no names. Its
   `--slack-config` has no `people` any more, and a bridge that reads one stops with `unknown field "people"`. The
   chart leaves it out.

Without the chart, do these before you upgrade the servers:

- Apply the records.
- Take `people` out of the bridge's `--slack-config`.
- Grant the bridge `impersonate` on `chataccounts` named `slack`. Without it, the server answers 403 to each call for
  a person and to each chat event for the bot.
- Grant it `impersonate` on `readers` and `readergroups` for each channel's reader and their groups.

Take `people` and `peoplegroups` from the bridge once no old server runs.

Another caller that acts for people with `Impersonate-User` needs a record for each of them, or it gets 403 with
`Kworkflow-Reason: no_record`. The server takes the groups from the record and not from `Impersonate-Group`.

`helm rollback` to 0.39.0-alpha.12 needs no change of the values, also when you have deleted `slack.people`, because
that release acts from the records too. Its `--slack-config` has `people` again. A newer bridge pod that restarts
during the rollback stops on that, until the older one replaces it.

The first release with `document` adds a step field and `steps.<name>.document`. An older worker fails a run that
reads it with `no such key: document`, and can't replay that run. Upgrade every worker before you apply a Workflow that
has a `document`, and before you roll back, end each run of such a Workflow.

The first release after 0.39.0-alpha.13 labels every pod with `app.kubernetes.io/instance` (the release name),
and its Services, NetworkPolicies, PodDisruptionBudgets and PodMonitor select on that label. Every pod restarts
once, because its pod template changes. Until the first new pod of a process is ready, its Service has no
endpoints, so calls to it fail. The tools and Slack NetworkPolicies admit only worker pods with the new label,
so calls from an old worker pod are blocked until that pod is replaced. With `worker.versioning.enabled`, pods
of older worker versions stay without the label until the Worker Controller removes those versions. With
`quickstart.enabled`, Temporal restarts and loses all runs, because it keeps them only in memory.

**From an older release.** If you run a release older than 0.28.0, first upgrade to 0.28.0,
as [that release's notes](https://github.com/kworkflow-dev/kworkflow/blob/v0.28.0/docs/operations.md#upgrading)
describe.

**CRDs.** Helm never upgrades the CRDs, so apply the new release's CRDs before you upgrade
the chart. With Flux, the settings under [Deploying](#deploying) do this. Otherwise run:

```shell
helm show crds oci://ghcr.io/kworkflow-dev/charts/kworkflow --version <version> |
  kubectl apply --server-side --force-conflicts -f -
```

`--force-conflicts` takes over the fields that Helm set when it installed the CRDs.

When a release adds a field, wait until every kworkflow pod runs that release before you
apply an object that uses the field. An older pod ignores the field or fails the run.

**The controller's Lease.** A release's controllers elect a leader through the Lease
`<release>-controller`, and only the leader reconciles. In an upgrade or a rollback, the new
controllers wait until the old one stops and releases the Lease
(`TestOneControllerReconcilesAtATime`). Schedules keep firing while no controller runs.

**Rollback.** Before you roll back, do what **Open runs** says. Then remove from your objects
each field that the older release lacks. `helm rollback` leaves the newer CRDs in place.

**Unversioned, the default.** The worker is a Deployment. A rolling update replaces the
pod, and each open run continues on the new code at its next workflow task. For a moment
both pods take tasks.

**Versioned, with the Temporal Worker Controller.** Set `worker.versioning.enabled=true`.
The chart then renders a `WorkerDeployment` and a `Connection` (`temporal.io/v1alpha1`) for
the worker in place of its Deployment. The server, controller and authoring server don't
change, because they only start, signal and query workflows. Run the `temporal` commands
below with `--address` set to `temporal.address` and `--namespace` set to
`temporal.namespace`, and with [Temporal TLS](#temporal-tls) on, with the CLI's `--tls-*`
options.

- **Prerequisites.** Install the controller's two charts,
  `oci://docker.io/temporalio/temporal-worker-controller-crds` and
  `oci://docker.io/temporalio/temporal-worker-controller`. The chart's objects were checked
  against the v1.14.0 CRDs. The controller's chart needs cert-manager for its webhook
  certificate, unless you set `certmanager.enabled=false` and give it a certificate in
  `webhook.certSecretName`. Temporal server needs 1.29.1 or later. 1.32.2, which CI runs,
  needs no dynamic config for it.
- **How it works.** The controller runs a Deployment for each version of the worker's pod
  template, so a new image or any other change to the template is a new version. It sets
  `TEMPORAL_DEPLOYMENT_NAME` (`<namespace>/<release>-worker`) and `TEMPORAL_WORKER_BUILD_ID`
  on the pods, and with both set the worker registers as that version of the Worker
  Deployment. When the new version is healthy, the controller makes it current as
  `worker.versioning.rollout` says (`AllAtOnce` by default). Only the current version's pods
  get workflow tasks, so old and new code never take turns on one run. Every workflow type is
  AutoUpgrade, so an open run moves to the current version at its next workflow task. When
  the old version drains, the controller scales it down and deletes it as
  `worker.versioning.sunset` says.
- **First deploy.** A versioned worker gets no workflow task until its version is current.
  With `AllAtOnce` or `Progressive`, the controller makes it current. With `Manual`, you do.
  `temporal worker deployment describe --name <namespace>/<release>-worker` lists the build
  IDs, and `temporal worker deployment set-current-version --deployment-name
  <namespace>/<release>-worker --build-id <build>` makes one current. That works only while
  the controller has never managed the deployment. After the controller sets a version
  current, it owns the deployment's `ManagerIdentity`, and Temporal refuses routing changes
  from any other client. Take ownership with `temporal worker deployment manager-identity
  set --deployment-name <namespace>/<release>-worker --self`, and hand it back with
  `manager-identity unset` when you want the controller to manage it again.
- **Turning it on.** One `helm upgrade` deletes the worker Deployment and creates the
  WorkerDeployment. Workflow tasks wait in their queue until the controller makes the first
  version current, and nothing fails. Open runs move from unversioned to the first version at
  their next workflow task.
- **Rollback.** Set the old image again. The controller makes a version that was current in
  the last hour current again at once, without a rollout.
- **Turning it off.** Set `worker.versioning.enabled=false`, or `helm rollback` to a revision
  from before it. Either deletes the WorkerDeployment and its Connection and brings back the
  unversioned worker Deployment. The controller's `temporal.io/delete-protection` finalizer
  keeps both objects until the controller has cleaned up. It makes unversioned workers
  current, so open runs continue on the unversioned worker at their next workflow task. Then
  it deletes the versioned workers, each version, and the Worker Deployment in Temporal.
  Temporal refuses to delete a version until it forgets the version's pollers, 5 minutes
  after its pods stop by default, so both objects stay Terminating until then. Keep the
  controller installed until the WorkerDeployment is gone. If you took `ManagerIdentity`
  under "First deploy", hand it back first. Otherwise Temporal refuses the controller's
  cleanup with `ManagerIdentity ... does not match user identity`, and both objects stay
  Terminating.

  ```sh
  temporal worker deployment manager-identity unset --deployment-name <namespace>/<release>-worker
  ```

  If the controller is already gone, Temporal still routes every workflow task to the last
  current version. That version has no workers, so runs wait in the queue. Make unversioned
  workers current yourself, then remove the finalizer from the WorkerDeployment and the
  Connection:

  ```sh
  temporal worker deployment manager-identity set --deployment-name <namespace>/<release>-worker --self
  temporal worker deployment set-current-version --deployment-name <namespace>/<release>-worker --unversioned
  kubectl -n <namespace> patch workerdeployments.temporal.io <release>-worker --type merge -p '{"metadata":{"finalizers":null}}'
  kubectl -n <namespace> patch connections.temporal.io <release>-worker --type merge -p '{"metadata":{"finalizers":null}}'
  ```
- **Why not Pinned.** A pinned run stays on its version until it ends. Runs wait up to the
  session budget, 144 hours by default, so each release would keep its old worker running for
  days. AutoUpgrade moves runs forward instead.
- **Without the controller.** Anything that sets both variables gets a versioned worker and
  must make each version current itself.

## Metrics

Every process serves `/metrics`, `/healthz` and `/readyz` on `-metrics-addr`
(`METRICS_ADDR`, default `:9090`). The chart names that port `metrics`, probes liveness on
`/healthz`, and probes readiness on `/readyz`. The worker is ready once Temporal answers a
health check. The worker and the direct authoring server connect to Temporal before they
serve these endpoints, and exit when it takes more than 15 seconds to answer their first
call. The server is ready once the gateway has listed the WorkflowTriggers and Workflows in
every namespace in `--event-namespaces`, or across the cluster when that is empty. Until
then `/readyz` answers 503 with the last error from the API server, such as a refused
connection or `forbidden` with the namespace. During a rollout, the Service sends events to
the old pod until the new one is ready. The inbox, which the same pod serves, gets no
traffic until then either. The server doesn't check Temporal, because it must keep answering
503 during a Temporal outage. The controller is ready once it has listed the Person records, also while another one has the Lease. It
reconciles without them, so a missing Role on `people` stops a rollout and no reconcile. `/metrics` also
carries Go runtime, controller-runtime and Temporal SDK series.

A server that starts while the API server is unreachable still starts and answers
`/healthz`. It tries again each second until the API server answers. Once the API server
answers, the server retries each list it refuses with client-go's backoff, which starts
under two seconds and grows to between 30 and 60 seconds. A namespace in
`--event-namespaces` that the server may not list keeps it not ready, even when it may list
the others. After you grant the missing access, the server becomes ready at its next retry.

The metric names and labels are a contract. No label carries a run, task, event or user ID.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `kw_events_total` | counter | `namespace`, `source`, `outcome`, `reason` | Events by outcome. See [Event outcomes](#event-outcomes) for the values. For an HTTP delivery, `namespace` and `source` stay empty until the gateway finds the source, because anyone can post to any path. A failure after the lookup keeps them. A JetStream or Kafka delivery counts once. |
| `kw_kube_watch_errors_total` | counter | `watch` | Lists and watches of Kubernetes objects that the API server refused or that failed with an error. `watch` is `people` for the Person records, or `triggers` for the EventSources, WorkflowTriggers and Workflows. The counter leaves out a watch that ends on its own, and an API server that takes no connection, which client-go tries again by itself. `/readyz` stays ready once the first list worked, so this is what shows a watch that broke later. The server counts both, and the controller counts `people`. |
| `kw_people_confirmed_timestamp_seconds` | gauge | none | When the server's copy of the [Person records](auth.md#how-old-the-servers-copy-may-be) last had every change, in Unix time. The server compares it with the API server every 30 seconds, so it's normally up to a minute old, and at 5 minutes the inbox answers 503 to everyone. Only the server has it. |
| `kw_people_connected_total` | counter | `by`, `outcome` | Requests to connect a Slack account. `by` is `address` or `link`. `outcome` is `connected`, `again` (the same account and record), `none` or `several` (no record or more than one with the address, or with the sign-in for a link), `refused` (the record is suspended, inactive or broken), `taken` (another record lists the account), `has_account` (the record lists another Slack account), `no_match` or `operator` (a link only) or `failed`. |
| `kw_slack_connect_total` | counter | `outcome` | The bridge's tries to connect a Slack account that no record lists. `outcome` is `connected`, `skipped` (this bridge process tried less than 30 seconds ago), `not_member` (another workspace, deleted, a bot, a guest or a stranger), `unconfirmed_address`, `no_scope`, `not_connected` (the server added nothing), `timeout` (a call ran out of time, and the next message asks again) or `error`. |
| `kw_scim_users_listed_timestamp_seconds` | gauge | none | When this server last answered a list of users from the identity provider, in Unix time, or when it started, if none has come. Only a server with SCIM on has it. `KworkflowPeoplePushStopped` reads the newest in each namespace. A list that a wrong token asked for doesn't set it. |
| `kw_scim_requests_total` | counter | `resource`, `method`, `outcome` | Requests to `/scim/v2/`. `resource` is `users`, `groups` or `other`, and `method` an HTTP method or `other`. `outcome` is `ok`, `unauthorized`, `invalid`, `conflict`, `not_found`, `limit`, `unsupported`, `no_tokens` (the tokens file can't be read) or `unavailable`. |
| `kw_consumer_up` | gauge | `namespace`, `source` | 1 while the server consumes a `nats` or `kafka` source, and 0 while it can't start the consumer or reach the broker. Each server pod has its own. The server checks every 15 seconds, and the log line `source not consumed` gives the reason. The source's `Ready` condition says only whether the last start of its consumer worked, so it stays `True` when the broker goes away later. |
| `kw_trigger_skips_total` | counter | `namespace`, `source`, `reason` | Triggers on the source that an event started no run for, other than because their filter said no or failed. `reason` is `deadline` (the trigger's filter, inputs or concurrency key ran past its share of the event's 4 seconds of expression time) or `error` (an input or concurrency key failed, or the Workflow is missing or doesn't compile). The gateway logs `trigger skipped` at ERROR with the trigger's name, and the other triggers still start. When the request's 8 seconds run out, no run starts and the sender gets a 503. The gateway counts no skip for the trigger it was on then, but the triggers it skipped before that stay counted. |
| `kw_event_accept_seconds` | histogram | `namespace`, `source` | Time from the start of a delivery to the durable start, for `accepted` and `duplicate` events. |
| `kw_runs_total` | counter | `namespace`, `workflow`, `status` | Runs that ended. `status` is `completed`, `failed`, `canceled`, or `rejected` when a person rejected an approval and that ended the run. A run that Temporal terminates or times out counts nothing. |
| `kw_steps_total` | counter | `namespace`, `workflow`, `step`, `kind`, `status`, `failure_type` | Steps that ended. `kind` is `agent`, `approval`, `wait_event`, `workflow`, `parallel` or `for_each`. A fan-out counts once, and each step inside it counts once per branch or item, with no item label. `status` is `succeeded`, `skipped`, `rejected`, `failed`, `timed_out`, `replied` for an approval or a `waitEvent` stage that a message ended, or `canceled`, which means that a sibling's failure, its fan-out's timeout or a cancelled run cancelled the step. A `parallel` or `forEach` that times out counts as `timed_out`, even with `onFailure: continue`, where the run goes on. An agent step also counts each failed attempt that it tried again, with the status `retried`. `failure_type` is why a step or an attempt failed, such as `AgentFailed` or `StepTimedOut`, and empty when it didn't fail. It is one of the types in the `failures` map in `internal/engine/types.go`. A stage counts one more `failed` when its `next` fails, or when a transition into it would pass its `maxVisits`. |
| `kw_step_seconds` | histogram | `namespace`, `workflow`, `step`, `kind` | Time from a step's start to its end, retries and waits for people included. A skipped or canceled step counts nothing. The buckets go from a second to a week. |
| `kw_human_tasks_total` | counter | `namespace`, `workflow`, `step`, `kind`, `decision` | Human tasks that closed. `kind` is `question`, `approval` or `tool_approval`. `decision` is `answered`, `approved`, `rejected`, `timed_out` or `replied`, when a message closed an approval. |
| `kw_agent_questions_total` | counter | `namespace`, `workflow`, `step`, `asked`, `outcome` | Questions of agents whose step has [`askFirst`](runtime.md#when-the-agent-asks-a-question). `asked` is the step whose agent got the question. `outcome` is `answered`, or why a person got it instead: `no_answer` for a reply that has none, `failed` for a turn that failed or needed a person itself, `timed_out`, `unavailable` when the step has no session to ask, or `over_limit` after three questions in one attempt. |
| `kw_human_tasks_open` | gauge | none | Human tasks waiting for a decision, counted from Temporal on each scrape of the server. Each server pod counts all of them, so take the `max` over pods and not the `sum`. The same goes for the three gauges named next. A scrape waits at most 3 seconds for this count and those of `kw_human_tasks_overdue`, `kw_event_waits_open` and `kw_event_waits_overdue`. A count that gets no answer is `NaN`. |
| `kw_human_tasks_overdue` | gauge | none | Open human tasks past their `KwDeadline`. A deadline timer closes a task, so a value that stays above zero means the worker is stuck or down. |
| `kw_correlated_events_total` | counter | `namespace`, `source`, `key`, `outcome` | Events a mailbox received. `outcome` is `forwarded`, `buffered` or `duplicate`. A buffered event that a full mailbox later drops counts again as `dropped`. |
| `kw_lane_events_total` | counter | `namespace`, `group`, `outcome` | Keyed events a lane received. `group` is `<agent>/<group>` for an agent-authored trigger or Workflow. `outcome` is `started` (the event's run exists, running or already closed), `queued`, `skipped`, `replaced` (the event cancelled the running run), `superseded` (a waiting event dropped for a newer one), `duplicate`, `unconfirmed` (the start got no answer, so the lane holds the key until a check finds the run running or absent, and starts the event again when absent; counted once per event, however many rounds of starts follow) or `abandoned` (no start of the event landed in a day, so the lane dropped it and logged it at ERROR). |
| `kw_dispatch_dropped_total` | counter | `kind` | Starts and deliveries an event's dispatch dropped after a day of failed retries. `kind` is `start` or `delivery`. Each counts whether or not the rest of the dispatch succeeded. [A count can come twice](#a-count-that-comes-twice), so the counter can read more than the drops. A worker exports both kinds at 0 from its start. The worker logs `event dropped` at ERROR with the event's ID and namespace, the dispatch's ID `evt/<namespace>/<source>/...`, and the trigger or mailbox as `target`. |
| `kw_shown_events_total` | counter | `namespace`, `workflow`, `outcome` | Events that a wait with [`show`](runtime.md#waiting-for-events) got. `shown` is a new one in the run's thread, and `changed` a new text for one that is there. `counted` was over a limit, so the thread only counts it. The others don't show: `filtered` (`show.filter` refused it), `empty` (no text), `duplicate`, `old` (a change of one that left the run's last 30 posts, or an event that came after a later change of it) and `failed` (an expression failed, or the run ended before it was evaluated). |
| `kw_event_waits_open` | gauge | none | Runs waiting in a `waitEvent` step, counted on each scrape. |
| `kw_event_waits_overdue` | gauge | none | Open waits past their `KwDeadline`. A value that stays above zero means the worker is stuck or down. |
| `kw_kagent_calls_total` | counter | `method`, `reason` | Calls to kagent. `method` is `SendOpening`, `GetTask`, `SendAnswer` or `CancelTask`. `reason` is `ok`, an error reason (`TASK_NOT_FOUND`, `KAGENT_SEND_NOT_ACCEPTED`, `UNSUPPORTED_OPERATION`, `SESSION_LOCKED`, `conflict`, `KAGENT_RUNTIME_CRASHED`, `MESSAGE_ID_REUSED`, `INVALID_SESSION`, or `UNAUTHORIZED` when kagent answers 401 or 403), or `unknown`. |
| `kw_kagent_call_seconds` | histogram | `method` | Time each call in `kw_kagent_calls_total` took, whatever its result. |
| `kw_payload_decrypt_failures_total` | counter | none | Payloads a process could not decrypt, because its [key ring](#payload-encryption) lacks the key or the data is damaged. A process with a key ring exports it at 0 from its start. The process logs `payload not decrypted` at ERROR with the key's ID. After ten lines it logs at most one a second. Temporal retries a workflow task that meets such a payload, so one payload can count many times. |
| `kw_agent_lost_replies_total` | counter | `namespace`, `agent`, `outcome` | Agent tasks that failed before their last reply arrived, where the step or conversation turn [asked the agent to finish](runtime.md#when-the-last-reply-is-lost). `outcome` is `recovered`, `failed` or `canceled`. |
| `kw_agent_last_tasks_total` | counter | `namespace`, `agent`, `outcome` | Times a step [made sure](runtime.md#the-old-task-ends-first) that the agent of a failed attempt or turn has stopped. `outcome` is `ended`, `nothing` when the session is gone, `skipped` when the task can't be canceled but only waits for an answer, or `gave_up` when the agent may still be at work. The worker logs `checked that the last agent has stopped` with the same outcome and the task's ID. |
| `kw_agent_interrupts_total` | counter | `namespace`, `agent`, `outcome` | Turns of agents that a person [interrupted](runtime.md#interrupt-an-agent). `outcome` is `interrupted`, or `too_late` when the turn ended by itself before kagent canceled it. The worker logs `a person interrupted an agent` with the same outcome. |
| `kw_kubernetes_tokens_total` | counter | `audience`, `outcome` | Checks of Kubernetes bearer tokens at the gateway, the inbox, the [Slack bridge](auth.md#who-may-call-the-slack-bridge) and the [tools process](auth.md#who-may-have-a-tool-called). A request that waits on another request's review of the same token counts nothing. `audience` is `server.eventTokenAudience`, `server.inboxTokenReview.audience`, `kworkflow-chat` or `kworkflow-tools`. `outcome` is `kept` (a kept answer), `invalid` (over 8 KiB, not signed by a loaded key for the audience, or expired, refused with 401 and no API call), `unknownKey` (503 with no API call, for an unexpired token for the audience whose key ID the last read of the signing keys didn't have), `noKeys` (503 before the first read of the keys), `throttled` (503 because the review budget is spent) or `reviewed`. |
| `kw_inbox_requests_total` | counter | `route`, `outcome` | Requests to the inbox, those it refuses included. `route` is `tasks`, `task`, `respond`, `admitted`, `runs`, `run`, `requests`, `start`, `message`, `cancel`, `interrupt`, `converse`, `conversations`, `conversation` or `none` (a `POST` under `/v1/runs/` that is no action). `outcome` is `ok`, `unauthenticated` (401, or a 503 for a Kubernetes token whose key ID isn't loaded or that comes when the review budget is spent), `forbidden`, `not_found`, `conflict` (the task or run was already over, or changed), `limited` (429), `invalid` (any other 4xx), `canceled` (the caller hung up before the inbox had an answer) or `unavailable` (any other 503, as when Temporal or the OIDC issuer's keys can't be reached, or no worker answers in time). |
| `kw_inbox_impersonation_reviews_total` | counter | `outcome` | SubjectAccessReviews the inbox sent to check whether a caller may act for someone, or read as a channel's reader. `outcome` is `allowed`, `denied` or `error`. A kept answer sends none. A rise in `error` means the API server fails or throttles the reviews, and the bridge gets 503. |
| `kw_inbox_conversation_reviews_total` | counter | `outcome` | SubjectAccessReviews the inbox sent to check who may [talk to an agent](auth.md#who-may-talk-to-an-agent). `outcome` is `allowed`, `denied` or `error`. A kept answer sends none. While reviews fail, the conversation routes answer 503. |
| `kw_slack_calls_total` | counter | `method`, `outcome`, `error` | The bridge's calls to Slack, each try counted. `method` is the Web API method, `response_url` for an answer to `/kw`, `socket` for a Socket Mode connection that was lost, or `socket.ack` for an acknowledgement of an event that failed. `outcome` is `ok`, `denied` (Slack refuses the call until someone [changes the app, a token or the channel](#slack-alerts)), `refused` (Slack answered with another error), `limited` (Slack answered 429) or `failed`. `error` is Slack's error code, or `ratelimited`, `slack_<HTTP status>`, `timeout`, `connection`, `canceled` (the bridge was ending), `bad_answer` (something other than Slack answered, or the answer was cut off) or `other`. For `socket` it is `ping_timeout`, `closed` or `connection`. The call's span has the code of an `other`. |
| `kw_slack_inbox_calls_total` | counter | `acting_for`, `outcome`, `error` | The bridge's calls to the inbox, each try counted. `acting_for` is `reader` when the bridge reads runs as a channel's reader, `person` when it acts for someone in Slack, and `bridge` when it [hands over an event](auth.md#what-the-slack-bridge-may-tell-the-server). `outcome` is `ok`, `refused` (a 4xx) or `failed`. `error` is `inbox_<HTTP status>`, `timeout`, `connection`, `canceled`, `token_file` (the bridge can't read its token) or `other`. |
| `kw_slack_gave_up_total` | counter | `kind` | What the bridge stopped trying to do in Slack. [Slack alerts](#slack-alerts) lists the kinds. The bridge exports each at 0 from its start, and logs `gave up` at ERROR with the kind and the cause. |
| `kw_chat_events_total` | counter | `kind`, `outcome`, `reason` | What the Slack bridge [told the server](auth.md#what-the-slack-bridge-may-tell-the-server), each try counted. `kind` is `message`, `edited`, `deleted`, `clicked` or `unknown`. `outcome` is `stored` (Temporal has it), `ignored`, `refused`, `failed` or `canceled` (the bridge hung up first). `reason` is empty for `stored` and `canceled`. For `ignored` it is `not_for_the_bot`, `not_our_thread`, `not_our_channel` (no grant names the channel, and no home gives it to the bridge; each costs one look at Temporal, and the server logs the first 10 of them for each bridge and then one a second), `too_many_strangers`, `person_refused` when the person's [record](auth.md#what-a-suspension-stops) refuses them, or `too_large` when it doesn't mention the bot. For `refused` it is `caller`, `forbidden`, `invalid`, `too_large` or `too_many`. For `failed` it is `unavailable`, or `full` when the thread is too far behind to take more. The server logs each one as `chat event`, with its place and no text. For each bridge and reason it logs the first 10 that it refused or failed to take, and then one a second. It limits `not_our_channel` the same way, and logs every other event that it took. |
| `kw_inbox_chat_reviews_total` | counter | `outcome` | SubjectAccessReviews the inbox sent to check which channels a bridge may speak for. `outcome` is `allowed`, `denied` or `error`. A kept answer sends none. |
| `kw_chat_served_total` | counter | `call`, `outcome`, `reason` | [The worker's calls](auth.md#who-may-call-the-slack-bridge) that the Slack bridge answered. `outcome` is `done`, `refused`, `later` (it didn't happen, and can be tried again) or `uncertain` (Slack or the inbox gave no clear answer). `reason` is `caller` for a caller that isn't the worker. Each call has a span `chat serve <call>`. The bridge logs a call that Slack or the inbox refused or failed, and the username of a ServiceAccount that isn't the worker's. A caller without a good token shows only in the span and this counter. |
| `kw_tool_calls_total` | counter | `namespace`, `server`, `tool`, `outcome`, `type` | Calls that the [tools process](#call-an-mcp-tool-without-a-model) answered. `outcome` is `ok`, `error` (the tool said no), `not_sent` or `unsure`. `type` is the answer's, and empty for `ok` and `error`. `ToolNotOpen` shows a mistake in `tools.servers` or in the `RemoteMCPServer`. The labels hold only names that `tools.servers` lists, so a refused caller has none of the first three. |
| `kw_tool_call_seconds` | histogram | as `kw_tool_calls_total` | Time from the request to its answer. |
| `kw_chat_calls_total` | counter | `call`, `outcome`, `reason` | The worker's calls to the Slack bridge, each try counted. `call`, `outcome` and `reason` are as for `kw_chat_served_total`. `reason` is `unavailable` or `no_answer` when no answer of the bridge comes, and then the worker logs `call a chat bridge` with the cause. |
| `kw_chat_thread_events_total` | counter | `kind`, `outcome` | What people did in threads that Temporal keeps, counted by the worker once the thread has acted on it. `kind` is as for `kw_chat_events_total`, without `unknown`. `outcome` is `taken` (the thread passed it on or answered it), `started` (it started a run) or why nothing was done, such as `not_mentioned`, `mentions_others`, `no_text`, `unmapped`, `refused` or `unconfirmed`. |
| `kw_chat_run_answers_total` | counter | `outcome` | Replies that a run's [agent](slack.md#an-agent-that-answers) was asked to answer, in threads that Temporal keeps. `outcome` is `answered`, `quiet` when the agent had nothing to say or an agent that the writer interrupted got the message, or `fixed` when the thread got the fixed answer. |
| `kw_chat_agent_replies_total` | counter | `outcome` | Messages to a channel's agent that got an answer, in threads that Temporal keeps. `outcome` is `replied`, `no_reply` (the turn ended without words) or `failed_turn`. In the last two cases the thread says so. |
| `kw_chat_gave_up_total` | counter | `kind` | What a thread that Temporal keeps stopped trying to do. `kind` is `post`, `change` (of a post), `run` (it can no longer read its run), `reply` (it can't read the agent's answer), `order` (it acted on a message without a read of those before it), `private_note` (a note for one person), `channel` (a run shows in its thread and not in a channel of its own) or `messages` (more waited than it could keep. It couldn't read them from the chat again for 24 hours, and asks people to send them again, or they were more than 500 clicks and deletions). The worker logs `gave up` at ERROR with the kind as `what` and the reason, and the trace of the message has a span `chat give up`. |
| `kw_slack_connected` | gauge | none | 1 while the bridge has a Socket Mode connection to Slack, or 0. A bridge in [webhook mode](slack.md#webhook-mode) has no such series. |
| `kw_slack_requests_total` | counter | `kind`, `outcome`, `reason` | Slack's requests to a bridge in [webhook mode](slack.md#webhook-mode). `kind` is `event`, `click`, `command`, `challenge` (Slack checks the URL or its certificate) or `unknown` (refused before the bridge could tell). `outcome` is `taken` (a 200), `unsigned` (the signature didn't hold, which anyone can cause), `refused` (a signed request that the bridge can't read) or `failed` (a 503 for a signed request, after which Slack sends an event again). `reason` is empty for `taken`. For `unsigned` it is `no_signature` (the headers have none), `bad_signature` (a well-formed signature that doesn't fit, as with a wrong secret), `stale` (the timestamp is over five minutes off), `no_secret` (the signing secret's file is empty or unreadable), `busy` (no buffer was free), `body` (the body stalled or was cut off), `too_large` or `method`. For `refused` it is `malformed`. For `failed` it is `not_stored` (the server didn't take the event in time), `not_running`, `timeout` or `canceled`. A bridge over Socket Mode has no such series. |
| `kw_authoring_calls_total` | counter | `tool`, `outcome` | Authoring tool calls. `outcome` is `ok` or `error`. A request refused before any tool runs has an empty `tool`. Its `outcome` is `refused` when the caller's token isn't valid, or `unavailable` when the server couldn't check it, because kagent or the token issuer's keys can't be reached. Approvals of authored triggers count under `kw_human_tasks_total` with `step="set-live"`, and approvals of authored tools with `step="add-tool"`. |

The first failure of some kinds would create its series, and `increase()` misses the first count of
a new series. So these start at 0: `unavailable` on each inbox route, and `refused` and
`unavailable` in the authoring server. For each `EventSource` in `--event-namespaces`,
`unavailable` starts at 0 for the reasons `outage` and `error`. For a `nats` or `kafka` source,
`dead_lettered` and `dropped` do too, for those reasons and `invalid`.

The worker emits its series through Temporal's metrics handler, which adds the labels
`workflow_type`, `task_queue`, `activity_type`, `worker_type` and `client_name`. On
`kw_kagent_calls_total` and `kw_kagent_call_seconds`, `namespace` is Temporal's namespace, not the Kubernetes one.
A replayed history counts nothing.

#### A count that comes twice

Temporal can refuse the result of a workflow task, for example when a signal or a cancel arrives
while the worker runs it. The task then runs again. The worker counts what a workflow task did only
once Temporal has its result, and drops the counts when Temporal refuses it. Tests:
`TestARunWhoseLastTaskRunsAgainCountsOnce`, `TestATryThatPanicsCountsNothing`. These aren't exact:

- When the worker can't tell whether Temporal has the result, for example because the connection
  fails, it counts at once. If the task then runs again, the worker counts twice.
- When a workflow task runs for longer than twice its timeout, which is 10 seconds by default, Temporal
  refuses the results of the first two tries. The second try counts at once, so the counts can come twice.
- A worker that stops loses the counts that Prometheus hasn't scraped yet. If it stops just after
  Temporal got a result, it may never count what that task did.
- What a refused try logged stays in the log, so a line such as `run failed` can appear twice, or
  for a run that then ended `Canceled`. The same goes for spans that a workflow adds, such as `step failed`.

#### Event outcomes

| `outcome` | Meaning |
|---|---|
| `accepted` | The event's dispatch started. |
| `duplicate` | The event's dispatch had already started. |
| `noMatch` | No trigger matched and no correlation key had a value. The log line `event matched no trigger` names the source's triggers whose filter said no (`filtered`), that failed (`failed`) or that are suspended (`suspended`), up to 20 of each. It names the correlation keys that had no value as `correlation_keys`. |
| `rejected` | The sender got a 4xx, or a 503 with the reason `unknown_key`, `limited` or `canceled`. |
| `unavailable` | The sender got any other 503. For a broker's message, the gateway left it for another delivery. |
| `dead_lettered` | The gateway sent a broker's message to the dead-letter subject or topic. |
| `dropped` | The gateway gave up on a broker's message whose source has no dead-letter subject or topic. The event is lost. |

`reason` is empty for the first three. For the others it is why the event wasn't accepted:

| `reason` | Meaning |
|---|---|
| `unauthenticated` | A bad signature or token |
| `forbidden` | The caller may not send to this source |
| `unknown_source` | No `EventSource` has this name, the server doesn't watch its namespace, or it has another kind of route |
| `unknown_key` | The Kubernetes token's key ID isn't loaded |
| `canceled` | The sender hung up before the gateway had an answer |
| `limited` | The budget for reviews of new Kubernetes tokens is spent |
| `too_large` | The body is over the source's limit |
| `timeout` | The sender took too long to send the body |
| `invalid` | The body or a header isn't what the source's profile expects |
| `outage` | Temporal or Kubernetes couldn't be reached, was overloaded or timed out |
| `error` | Any other failure, such as a missing Secret, a start that Temporal refused or a panic |

Failed runs, and the steps that failed them, since each worker started:

```promql
sum by (namespace, workflow) (kw_runs_total{status="failed"})
sum by (workflow, step, status, failure_type) (kw_steps_total{status=~"failed|timed_out"})
```

`increase()` misses the first count of a new series, such as a Workflow's first failed run since its
worker started. For the failures in the last hour, copy the query of "Runs" or "Failures by reason" on the Workflows
dashboard, which adds it.

### Many triggers on one source

The gateway answers each delivery within 8 seconds of reading its body.

On every HTTP port of kworkflow, a request's headers have 10 seconds to arrive, and its body has 10
seconds from when the server starts to read it. A 25 MiB body needs about 2.6 MB a second. A slow
check of the sender before that, such as a Kubernetes token review, takes no time from the body.
When the server never reads the body, for example because it refuses the sender, the whole request
has 10 seconds. A late body gets a 408, or a 400 from the authoring server's `/mcp`, and the server
closes the connection. When the headers are late, it closes the connection with a 400 or no answer.

The server also closes a connection that sends no new request for 2 minutes. A client or proxy that
keeps its connections open must not reuse one that has been idle that long, or the request fails
with a connection reset. Set its idle timeout below 2 minutes.

The gateway runs the filter of every trigger that listens on the source. For each trigger
whose filter keeps the event, it reads the trigger's Workflow, then runs the trigger's
inputs and concurrency key.
The expressions share 4 of the 8 seconds. A trigger that doesn't compile takes none of them.
The reads and the durable start don't count
against those 4 seconds, but everything must fit in the 8. Once the 4 seconds are gone,
each filter, input or concurrency key left fails at once with the deadline. A call already
running, such as `matches` on a long string, runs to its end, as no deadline stops it.

When the request's 8 seconds run out before the durable start, no run starts and the
sender gets a 503, even for the triggers the gateway already matched. When the 8 seconds
run out after the expressions used up their 4, the server logs `event refused: it ran past
the accept deadline before the start` at ERROR. An event makes one durable start, so the
gateway starts all of its runs or none. A sender that retries a 503 delivers the whole
event again. GitHub doesn't retry, so the event is lost until someone
[gets it back](#get-lost-webhooks-back).

The durable start holds the event, its initiator and each matched Workflow once, and each
matched trigger's name, run ID and inputs. Temporal refuses a start over 2 MB, so the
sender gets a 503 and each retry fails the same way. `TestFanOutCost` in `internal/gateway`
gives each trigger three inputs that copy a 1.5 KB event field, about 1.7 KB of inputs. A
trigger then takes about 1.7 KB when the triggers share a Workflow and about 3 KB when each
has its own, so about 1200 or 700 triggers fit in one start. Inputs that copy more of the
event fit fewer, and so does a larger event. With [external storage](#large-payloads), a
start over the threshold goes to the bucket, and 2500 triggers with their own Workflows
start every run (`TestEventDispatchStartsEveryRunOnTheDevServer` in `internal/engine`).

`TestFanOut` in `test/load` runs 1000 triggers end to end, with the binaries, a dev server
and one to four workers. With a one-step Workflow per trigger, each trigger took about
2.1 KB and the input of the start of 1000 was 573 bytes over the limit. With one shared
Workflow the input was 82% of it, the sender got its answer in about 60 ms, and all 1000 runs started
within 1.3 s. The dev server limited the starts, and more workers didn't make them faster.
The server's heap stayed under 90 MiB with four such events at once. See
[Fan-out to 1000 triggers](load.md#fan-out-to-1000-triggers).

The dispatch starts the runs from `StartRuns` activities of 64 triggers each, or of more
when that would take over 16 activities, and puts the triggers of one Workflow together.
One `DeliverAll` activity delivers the event to every correlation mailbox. A `StartRuns`
activity carries the event, its initiator, its triggers and their Workflows, and
`DeliverAll` carries the event and the mailboxes. Each input is part of the start, so the
history is at most 18 times the start's size, under 36 MiB for a start under 2 MiB.
Temporal ends a workflow whose history passes 50 MB, so any start Temporal accepts
dispatches. This holds for Temporal's default `limit.blobSize.error` of 2 MiB. A server
that accepts larger payloads accepts starts whose history can pass 50 MB. A start just under 2 MiB with 1025 triggers and 60 mailboxes makes a 35.7 MB
history, and 449 triggers on a 700 KB event make a 6.6 MB one. Temporal warns about a
history over 10 MB. With external storage, an input over the threshold goes to the bucket,
and the history holds only its reference.

The dispatch keeps at most 2 MiB of activity inputs scheduled and unfinished, but always
lets one through, so a workflow task stays under Temporal's 4 MiB request limit. The
event's size sets how many activities run at once: two with a 700 KB event, and one with
an event near 1 MiB.

The dispatch schedules `DeliverAll` first, so a run that waits for the event in a
`waitEvent` step gets it without waiting for the runs to start. `StartRuns` and `DeliverAll` each work 64
at a time. A worker process sends each concurrency lane one run at a time, across all its
dispatches. Worker replicas don't share this limit, so several replicas can still send one
lane signals at once. On a dev server, with events of many small fields, the limit gave the
lane workflow tasks with no signal waiting, and the lane continued as new in one of them.
With events of one 950 KB string field, signals still reached the lane about 7 ms apart,
and the lane run that filled got 53 signals in about 390 ms and completed at most 3
workflow tasks. An attempt ends 5 seconds before its 30-second timeout, even while a start or
delivery hangs, and records which runs started or which mailboxes got the event, and the
retry tries only the others. A trigger whose start or a mailbox whose delivery keeps
failing holds its activity, and that activity's share of the 2 MiB, for the 24 hours of
retries, and the dispatch stays open until then. After that the dispatch drops it. The
worker logs `event dropped` at ERROR with the event's ID, the dispatch's ID
`evt/<namespace>/<source>/...` as `dispatch`, and the trigger or mailbox as `target`, and counts it under `kw_dispatch_dropped_total`, also when the rest of
the dispatch succeeded. The gateway answers a resend with the same event ID as a
`duplicate`, so a resend needs a new ID. When only one activity fits the 2 MiB,
the others wait behind it, so their runs start up to 24 hours late.

Each trigger with `concurrency` sends its run, with the whole event and its Workflow, to
its lane as a signal. Temporal writes a signal to the lane's history when it arrives, so
the triggers that share a group and key put one copy of the event each into one history.
The gateway refuses an event that would send one lane more than 2 MiB. The sender gets a
503, every retry fails the same way, and the server logs `event refused: its runs would
overfill a concurrency lane` at ERROR with the lane's `group`, `key` and `bytes`.
`kw_events_total` counts the event as `unavailable`. With a 1 MiB event, one trigger on a
group and key fits and two don't.

The 2 MiB bound applies to one event. A lane continues as new once its history reaches 4
MiB, but only in a workflow task with no new signals, and Temporal terminates a workflow
whose history passes 50 MB. Many events near the bound that reach one key together can pass
that limit first. How many varies with timing and with the event's shape. On a dev server, a
run held one key's lane, and events that each sent that key about 1.9 MB went out at once,
with a fresh server for each try. Events of one 950 KB string field for two triggers
terminated the lane in 0 of 3 tries at 30 events, 3 of 7 at 32, 13 of 15 at 36 and 3 of 3 at
40. The signals reach the lane about 7 ms apart, so they fill 50 MB before the lane gets a
workflow task with no signal waiting. Without the one-run-at-a-time limit, the string events
terminated the lane in 8 of 8 tries at 36. Events of many small fields, 56 KB for 34
triggers, didn't terminate the lane in 3 tries each at 28 to 40 events, because it continued
as new at about 5 MB. Temporal terminates the lane as `temporal workflow terminate` would.
The lane loses the run it had queued, and the key's next event opens a new lane whose run
can overlap the old one. [#12](https://github.com/kworkflow-dev/kworkflow/issues/12) tracks
the fix, smaller lane signals that carry a reference instead of the whole run.

The lane decodes every waiting signal in one workflow task. The worker's data converter
pauses the SDK's deadlock detector while it decodes, so a long decode doesn't fail the task
(`TestALaneTakesTwoFullBursts` in `internal/engine`). The worker sets the detector's
`DeadlockDetectionTimeout` to 5 seconds, where the SDK's default is 1 second. The detector
still fails a task whose workflow code runs that long without yielding.

The gateway reads EventSources, triggers and Workflows from a watch cache of the namespaces
in `server.namespaces`, so an event makes no call to the API server for them. The server
needs `list` and `watch` on all three kinds in each of those namespaces, which the chart
grants.
The server starts listing when it starts, and isn't ready until every list has loaded, as
[Metrics](#metrics) describes. An event that reaches the pod before then waits for the list,
and gets a 503 if it is still waiting when its 8 seconds run out. Without `list`, the
server stays not ready and `/readyz` names the refusal. Without `watch`, the cache lists
again after each refused watch, so changes reach it only after a backoff.

An empty `--event-namespaces` watches every namespace, which needs `list` and `watch` on
all three kinds across the cluster. When `server.namespaces` is empty, the chart grants this
with a ClusterRole. It also grants `get` on Secrets in every namespace, for webhook and
direct sources. The server consumes no NATS or Kafka source then, so the ClusterRole grants
no `eventsources/status`. Tenancy needs a
list, so the chart refuses to render an empty `server.namespaces` with
`tenancy.invokerServiceAccount` set. With a list, an
event in a namespace outside it gets a 503 at once, even when the server may read that
namespace.

A trigger the authoring server wrote in direct mode carries the
`kworkflow.dev/approved-workflow` annotation. When the cache holds such a trigger that
listens on the event's source, suspended or not, the gateway lists the namespace's triggers
from the API server for that event. That is one call however many triggers there are, and
at 1000 triggers it took about 30 ms against a local test API server. For
each such trigger whose filter keeps the event, the gateway also reads its Workflow from
the API server when the cached one isn't the pinned version. A trigger that waits for
approval, or that a person rejected or let time out, keeps costing that List until someone
applies it again or deletes it. [How the gateway reads triggers](runtime.md#how-the-gateway-reads-triggers)
says what an event sees while the cache lags.

Each process keeps the expressions it has compiled, up to an estimate of 16 MiB of heap.
The estimate counts each expression's checked syntax tree, with the type of each node, and
5 bytes for each byte of its text. One byte is for the cache key. The other 4 cover the copy
of the text that the syntax tree keeps, which takes up to 4 bytes a character. Of the
shapes measured, deeply nested lists keep the most heap for their estimate, and a cache
full of them keeps at most 40 MiB (`TestCompiledHeapIsBounded` in `internal/expr`). Past
the bound, a process compiles the least recently used expressions again when it next
evaluates them. An expression estimated at more than 1 MiB is compiled each time and isn't
kept.

Watch `kw_events_total{outcome="unavailable"}`, and `kw_event_accept_seconds` as it nears
8 seconds.

### Alerts

The chart's alerts are in [`files/alerts.yaml`](../charts/kworkflow/files/alerts.yaml), and
[`files/alerts-scim.yaml`](../charts/kworkflow/files/alerts-scim.yaml) for SCIM, and
[Load the alerts and dashboards](#load-the-alerts-and-dashboards) says how to turn them on. The alerts about
the Slack bridge have [their own section](#slack-alerts). Each of these is a `warning` unless it says
`critical`. The logs named here are JSON lines, and [Logs](#logs) says what they carry.

An alert that resolves doesn't mean that someone fixed the cause. Most of these count failures, and
resolve 15 minutes after the last one, also when nobody did anything. The last column says how long
each one stays, and what tells you that the cause is gone.

When nothing works:

| Alert | What people notice | What to do | How long it stays, and what says that it's over |
|---|---|---|---|
| `KworkflowTemporalUnreachable` (critical) | Runs stand still, and events and answers get a 503. Fires after 5 minutes, for the server, the worker or both | For both, look at Temporal. For one, read its log, and check its network path, its certificate and its `temporal.address` | Resolves within 2 minutes of the first good call. Then it's over |
| `KworkflowTargetDown` | Fires after 5 minutes, for a pod that doesn't answer its scrape or a process that has no pod. When one of two pods is down, the other still does the work, so people notice nothing. Without any worker, runs stand still. Without any server, events and answers fail. Without any controller, changes to Workflows and triggers do nothing | `kubectl get pods`, then the log and events of the pod that the alert names. Fix it also when the other pod works, because nothing is left when that one stops too. With no pod, describe the Deployment. This also fires when Prometheus doesn't scrape kworkflow | Resolves at the first scrape that works. Then it's over, unless `KworkflowContainerRestarting` fires |
| `KworkflowContainerRestarting` | Runs stop and go on again, or a message to the Slack bridge is lost. Fires on the third restart in an hour | `kubectl describe pod` has the last state, such as `OOMKilled`, and `kubectl logs --previous` has the last lines. After `OOMKilled`, raise the memory limit | Up to an hour. The restart count in `kubectl get pods` no longer grows |
| `KworkflowTaskQueueBacklog` | Runs are slow or stand still | Restart a worker that is stuck. For one that is only busy, see [Sizing the worker](#sizing-the-worker). Needs [Temporal's own metrics](#scrape-temporal-too) | Resolves when no task waits over a minute. Then it's over |
| `KworkflowDeadlinesOverdue` | Human tasks and event waits stay open past their deadline | As for `KworkflowTaskQueueBacklog`. A task closes a few seconds late in normal work, so this fires after 10 minutes | Resolves when the last overdue one closes. Then it's over |

When runs fail or stand still:

| Alert | What people notice | What to do | How long it stays, and what says that it's over |
|---|---|---|---|
| `KworkflowRunsFailing` | A run ended without its result. Fires on the first one, and not for a run that a person rejected | [Diagnose a failed run](#diagnose-a-failed-run). Nothing starts a failed run again | 15 minutes. The Workflow's next run ends as `completed` |
| `KworkflowStepsFailing` | A step failed or timed out. With `onFailure: continue`, the run goes on | The same. `failure_type` says why | 15 minutes. The step's next one ends as `succeeded` |
| `KworkflowRunsStuck` | Runs stay open, do nothing and don't fail | Find the runs by the `WorkflowID` in the worker's lines `Workflow panic` and `Failed to process workflow task.` First look whether the run is still open: `temporal workflow describe --namespace <namespace> --workflow-id <id>` shows its status. A finished run needs nothing. A read of it, such as a status call or a page that opens it, made the worker replay it, and a release that can't replay it fails that read with `NonDeterminismError` or `cannot replay query`. For an open run, after `NonDeterminismError`, roll the worker back, or terminate the runs and start them again, as [Upgrading](#upgrading) says. `ExternalStorageError` means that the bucket doesn't answer. Report any other reason on an open run as a bug | It fires when runs have failed for 30 minutes without a break, so one read of a finished run, or two reads less than 15 minutes apart, don't fire it. A worker that restarts between tries can delay it by up to 30 minutes more. It stays until 15 minutes after the last failure, and up to an hour for another reason. Temporal tries again at most 10 minutes and 10 seconds apart, so no new line in 15 minutes means that no run is stuck |
| `KworkflowPayloadUndecryptable` (critical) | Runs stand still or fail, and an event can be lost | Put the key that the line `payload not decrypted` names back in the key ring. See [Rotate a key](#rotate-a-key) | 15 minutes after the last read, also when the key is still missing. It's over when the key is back and the runs that stood still go on |
| `KworkflowKagentErrors` | Agent steps wait, then fail | For `UNAUTHORIZED`, check the worker's token, as [Deploying](#deploying) says. For `unknown`, check that kagent's controller runs, and read `Activity error.` in the worker's log | Up to 15 minutes. `kw_kagent_calls_total{reason="ok"}` grows for the same `method` |
| `KworkflowSessionLocked` (critical) | A person's answer or a message doesn't reach the agent. Fires on the second refusal within 15 minutes, because kagent refuses one call when an agent's worker restarts | [Locked sessions](#locked-sessions) | Up to 15 minutes. It's over when the step goes on. After 30 minutes the worker stops trying, and the step fails with `SessionLocked` |
| `KworkflowTaskNoticesFailing` | Nobody hears of a new human task. Fires once a notice failed all 5 tries | Check the webhook in `worker.notifySecret`, and tell the assignees. The worker's `Activity error.` lines with the `ActivityType` `Notify` have the task in their `WorkflowID` | Up to 15 minutes. The next task's notice arrives. Nothing sends the lost one again |

When events start no runs:

| Alert | What people notice | What to do | How long it stays, and what says that it's over |
|---|---|---|---|
| `KworkflowGatewayUnavailable` (critical) | The sender got a 503. GitHub doesn't send again, so the event is lost. Fires on the first one | Read `event refused` in the server's log, or `event not accepted` for a broker's message. For the reason `outage`, look at Temporal and the Kubernetes API. For `error`, look for a missing Secret. Then send the event again from the sender. A broker does that itself | 15 minutes. The event you sent again counts as `accepted` |
| `KworkflowWatchFailing` | The process that `container` names acts on its copy of the [people](auth.md#how-old-the-servers-copy-may-be) or the triggers and misses each change since. At the server, a new trigger does nothing, or a person who is suspended still acts for up to 5 minutes. `KworkflowPeopleOutOfDate` fires before that time is over. At the controller, only `SeparationOfDutiesUnenforced` is out of date. Fires when failed lists or watches keep coming for 10 minutes, and one every 4 minutes is enough. So not for a short outage | Read `Failed to watch` in the process's log, which has the cause. Most often its Role is missing | 5 minutes after the last failed list or watch |
| `KworkflowPeopleOutOfDate` (critical) | A server can't confirm its copy of the [people](auth.md#how-old-the-servers-copy-may-be), so it may not know who is suspended. 5 minutes after the last confirmation, its inbox answers 503 to everyone. Fires after 2.5 minutes, also when the API server takes no connection. An import of many records doesn't fire it | Read `the copy of the people isn't confirmed` in the server's log, which has the cause: the API server is away, the server's Role is missing, or the watch missed a change. For a missed change, restart the server's pod | At the next confirmation, within 30 seconds or a minute |
| `KworkflowPeoplePushStopped` | With [SCIM](#take-people-from-an-identity-provider) on, no list of users reached the servers of a release for 3 hours, so a disabled person may still act. It can stay silent while a sync fails, as [When the push stops](#take-people-from-an-identity-provider) says. The chart's PrometheusRule has it only when `people.scim.tokensSecret` is set | Read `SCIM request failed` and `SCIM sync failed` in Pocket ID's log, check the endpoint, and enter the token again if it may be wrong. `kw_scim_requests_total` by `outcome`, on the Operations dashboard, says whether calls arrive and what is refused. Press "Sync now" after the fix | At the next list of users. A server that starts clears it too |
| `KworkflowSourceDown` | Fires after 5 minutes, also when only one of two servers can't consume the source. The other then takes the messages, so people notice nothing. When no server can, messages wait in NATS or Kafka | Query `kw_consumer_up == 0`, whose `pod` label names the server. Then read `source not consumed` in that pod's log, which says why. The broker's own metrics have the backlog | Resolves when every server consumes the source. Then it's over |
| `KworkflowEventGivenUp` | A broker's message started nothing and won't come again | Read `message terminated` for NATS, or `message dead-lettered` for Kafka. Fix the cause, then publish the message again | 15 minutes. The message you published again counts as `accepted` |
| `KworkflowTriggerSkipped` | An event came in, and one trigger that should have started a run didn't | Read `trigger skipped`, which names the trigger. The Workflow or trigger usually has `Compiled=False`, or an input reads a field that the event lacks. Then send the event again, [with another ID](#send-an-event-again) if another trigger took it | 15 minutes. The trigger's next event starts a run |
| `KworkflowDispatchDelayed` | Runs start late. Fires after 15 minutes of failed tries | Read `Activity error.` under `WorkflowID=evt/...` in the worker's log. The worker tries for a day | Up to 10 minutes after the last failed try. The dispatch `evt/...` is `Completed` in Temporal |
| `KworkflowDispatchDropped` | The sender got a 202, and a run never started or a waiting run never got the event | Read `event dropped`, which has the run or the mailbox as `target`. Check whether the run exists, since a start can land and its answer get lost. If it doesn't, [send the event again](#send-an-event-again). When only the kind `event` fires, there is no such line, and the command below lists the dispatches | 15 minutes. Nothing tries that event again, so it's over when each lost event has its run |
| `KworkflowLaneEventAbandoned` | An event with a [concurrency key](runtime.md#concurrency-keys) never ran | Read `run abandoned`, which has the `run`. Then [send the event again](#send-an-event-again) | The same |
| `KworkflowMailboxEventDropped` | A run that waits for the event later doesn't see it. If no run ever does, nothing is lost | One value of the correlation key got over 100 events, or 1 MiB, with no run waiting. Use a narrower key, such as a pull request and not a repository | 15 minutes. It comes back with the next event over the limit |
| `KworkflowScheduleMissed` | A scheduled run didn't start, because Temporal was away for over a minute | Start the run by hand with [`POST /v1/runs/{namespace}/{workflow}`](auth.md#who-may-start-a-run-in-the-inbox). The commands below show which schedule counts a `MissedCatchupWindow`. A trigger with `at` has `Fired=False` with the reason `Missed`. Needs [Temporal's own metrics](#scrape-temporal-too) | 15 minutes. The schedule's next run starts |

The dispatches that failed, and the count of missed times of one schedule, in the Temporal namespace
that `temporal.namespace` names:

```shell
temporal workflow list --namespace <namespace> \
  --query "WorkflowType = 'EventDispatch_v2' AND ExecutionStatus = 'Failed'"
temporal schedule list --namespace <namespace>
temporal schedule describe --namespace <namespace> --schedule-id <ID>
```

When people or agents get errors:

| Alert | What people notice | What to do | How long it stays, and what says that it's over |
|---|---|---|---|
| `KworkflowInboxUnavailable` | The inbox, Slack or an API client answers with an error. Fires on the first one | Read the server's ERROR lines. The usual causes are Temporal, a worker that doesn't run, the Kubernetes API and the OIDC issuer. `look up person` says that the server can't tell who is suspended | 15 minutes. The same request works |
| `KworkflowAuthoringUnavailable` | An agent can't add or follow a Workflow | Read `caller not identified` at the authoring server. kagent or the token issuer didn't answer | 15 minutes. "Authoring calls" on the Operations dashboard shows `ok` |
| `KworkflowReconcileErrors` | A new or changed resource does nothing. Fires after 25 minutes of errors, so not for a short outage | Read `Reconciler error` in the controller's log, which names the object. A resource that is wrong itself has a condition and fires nothing | 20 minutes after the last error. The controller tries again within 17 minutes, so then it's over |

A [called run](runtime.md#calling-another-workflow) counts under its own Workflow's name, so its failure
fires `KworkflowRunsFailing` for the called Workflow and `KworkflowStepsFailing` for its failed step. The step
that called it doesn't fire. Without `onFailure: continue` the calling run fails too, and fires
`KworkflowRunsFailing` under its own name, also when a person rejected the called run.

No alert says that a step or a waiting event takes long, because a person may take days to answer.
"Slow steps" on the Workflows dashboard shows how long steps took. To see which run holds a concurrency key, read
`event queued` in the worker's log, which has the lane's `WorkflowID`, the waiting `run` and the `running` one.

No alert says that a source refuses events, because anyone can post to a source and could then fire it. When
a source goes quiet, look at "Refused events by source" on the [Gateway dashboard](#the-gateway-dashboard).
`unauthenticated` with nothing `accepted` beside it means that the sender and the Secret that the
`EventSource` names no longer agree, as after a changed webhook secret. `event refused` in the server's log has
each reason.

#### What the counts miss

Most counters get their series at their first failure, and `increase()` misses that count. It misses it
again after each restart. So the alerts read `kworkflow:failures:new15m`, a recording rule in the same file, which
takes the whole count of a new series. It needs the job name `kworkflow` for every process. It misses:

- A failure while Prometheus was away for over 15 minutes, when the container also restarted and has since counted
  no more than before.
- A failure in the first 15 minutes after you load the rules, when its counter already has a series. That is so
  after an earlier failure, and for a counter that starts at 0, such as the one of `KworkflowGatewayUnavailable`. The
  alert comes late and ends after a minute or two, or doesn't come. A process that starts after you load the rules
  isn't affected.
- Every failure while Prometheus was away for over a day.

So read the worker's ERROR lines after a long outage. `KworkflowScheduleMissed` reads Temporal's metrics and has
an expression of its own. It can also fire once for old misses, when you load the rules or after a day without scrapes.

[`tests/alerts.promtool.yaml`](../charts/kworkflow/tests/alerts.promtool.yaml) has these cases, and one for each alert in
which it fires and one in which it stays quiet. CI runs it with `promtool test rules`. The lane panel shows
`increase()` per hour, so it misses a lane series' first count. For an `abandoned` series, the alert catches that
count. Tests: `TestEveryAlertIsDocumentedAndTested`, `TestPanelsMatchTheirPromtoolCases`.

#### Send an event again

The gateway starts one dispatch per event ID, and answers a second event with the same ID as a `duplicate` until
Temporal's retention removes the first dispatch. A redelivery from GitHub's webhook page keeps its ID. So
after the gateway took an event, a redelivery starts nothing. You have two ways:

- Cause a new event at the sender, or send one with a new ID to a source whose sender sets the ID. It starts a
  run of every trigger that matches, also of those that took the first one.
- Start the Workflow with `POST /v1/runs/{namespace}/{workflow}`, when its `allowedStarters` lets you. See
  [Who may start a run in the inbox](auth.md#who-may-start-a-run-in-the-inbox).

An event that got a 503 has no dispatch, so there a redelivery with the same ID works.

### Load the alerts and dashboards

| Value | What the chart adds |
|---|---|
| `podMonitor.enabled` | A PodMonitor for every process. The alerts and dashboards read its series |
| `prometheusRule.enabled` | A PrometheusRule with the alerts. `KworkflowTargetDown` looks for each process that these values turn on |
| `dashboards.enabled` | A ConfigMap with four dashboards for Grafana's sidecar: "kworkflow / Operations", "kworkflow / Workflows", [Gateway](#the-gateway-dashboard) and [Slack](#the-slack-dashboard) |

The first two need the Prometheus Operator. kube-prometheus-stack takes only objects with its own `release` label, unless you
set `podMonitorSelectorNilUsesHelmValues` and `ruleSelectorNilUsesHelmValues` to `false` under its
`prometheus.prometheusSpec`. Without the operator, list the chart's
[`files/alerts.yaml`](../charts/kworkflow/files/alerts.yaml), and with SCIM on also
[`files/alerts-scim.yaml`](../charts/kworkflow/files/alerts-scim.yaml), under `rule_files` in Prometheus. Scrape each pod's
`metrics` port with the job name `kworkflow` and `honor_labels: true`, and set the labels `namespace`, `pod` and
`container` from the pod. Without Grafana's sidecar, import the JSON files in
[`dashboards/`](../charts/kworkflow/dashboards), or provision them from a folder. They pick their data
sources from variables. These files need no Helm. They select the Temporal namespace `kworkflow`. With another
`temporal.namespace`, take both the alerts and the dashboards from `helm template` with your values instead,
which writes that namespace into them. The file looks for a controller, a server and a worker, so do the same when you
run only some of them, or more than one release.

#### Scrape Temporal too

`KworkflowTaskQueueBacklog`, `KworkflowScheduleMissed` and the panels of the task queue's backlog read metrics that
Temporal's own server exports. The chart's PodMonitor scrapes only kworkflow, so without this they stay
silent and empty. Scrape the metrics port of Temporal's matching service for `approximate_backlog_age_seconds` and
of its worker service for `schedule_missed_catchup_window`. Leave `honor_labels` off for that job. Prometheus then
stores Temporal's `namespace` label as `exported_namespace`, which the queries select.
`KworkflowScheduleMissed` also needs that job's `up`, with the same `job`, `instance` and `pod` labels.

### The gateway dashboard

The EventSource variable of "kworkflow / Gateway" filters the panels that carry a source. It shows:

- Events by source and outcome, and those that weren't accepted among them, by reason. Posts that failed
  before the gateway found their source carry no source and have their own panel.
- Accept latency p95 by source, and how much of it the durable start in Temporal takes.
- Trigger skips by reason, and the durable starts Temporal refused.
- The average fan-out, derived from the runs the worker started per accepted event, and
  the retries and failures of the dispatch workflow's run starts and mailbox deliveries.
- Mailbox events by source and outcome.
- The server's requests to the Kubernetes API, by method and status code.
- Whether the server consumes each NATS and Kafka source.
- NATS JetStream and Kafka consumer problems, counted from the server's log lines in Loki,
  and the gateway's warnings and errors.

The Temporal panels use the Temporal SDK's series, which an SDK upgrade can rename. Like
the Operations dashboard and the `KworkflowTaskQueueBacklog` alert, they select the Temporal
namespace in `temporal.namespace`.

### The Slack dashboard

"kworkflow / Slack" shows what goes wrong between the Slack bridge and Slack, or between the bridge
and the inbox:

- Whether the bridge is connected to Slack.
- Failed calls to Slack, by method and Slack's error, and failed calls to the inbox.
- What the bridge gave up on, by kind, and what the threads in Temporal did.
- The worker's calls to the bridge that failed.
- The latest error spans of the bridge and of the threads in Temporal, from Tempo. A row's span ID opens the trace of the message, the
  click or the command.
- The bridge's warnings and errors, from Loki.

### Slack alerts

These alerts are about the [Slack bridge](slack.md), and stay silent without one. Deliver them somewhere
other than Slack too, such as by email or phone push. What breaks the bridge can also keep an alert out
of Slack.

| Alert | Fires when | What people in Slack miss | What to do | How long it stays, and what says that it's over |
|---|---|---|---|---|
| `KworkflowSlackDisconnected` (critical) | The bridge's pod has had no Socket Mode connection for 5 minutes, or doesn't answer scrapes. With `slack.mode: webhook` the chart leaves a bridge that answers no scrape to `KworkflowTargetDown`, and this never fires | Messages, buttons and `/kw` do nothing | Read the bridge's log. After `invalid_auth`, put a new app-level token in `slack.tokensSecret`. Otherwise search Tempo for `{ name = "slack connect" && status = error }`, and check that the pod can reach `slack.com` and `wss-primary.slack.com` | Resolves at the first scrape with a connection. Then it's over |
| `KworkflowSlackRequestsRefused` (warning) | In [webhook mode](slack.md#webhook-mode), the bridges took none of the requests they got, for 15 minutes. Either more than 20 requests in 15 minutes had the outcome `unsigned`, or one had a signature of the right form that didn't fit (`bad_signature`) and the bridges took nothing since they started. The second is for a wrong secret in a quiet workspace. A signing secret file that went away (`no_secret`) fires it too, while requests arrive and none passes. It is a warning because anyone can send such requests. A scanner's requests without a signature stay silent. When some of Slack's requests pass and others are cut off, nothing fires, and the `unsigned` series on the Slack dashboard show it | Messages, buttons and `/kw` do nothing, if the requests are Slack's | Compare `signingSecret` in `slack.tokensSecret` with the app's **Signing Secret**. For `stale`, check the nodes' clocks. If the app works, someone else calls the URL, and nothing is lost | Up to 15 minutes after a request passes |
| `KworkflowSlackRequestsFailing` (critical) | In webhook mode, more than 3 requests got a 503 in 15 minutes, and more than were taken | Messages arrive late or, after Slack's third retry, not at all. Clicks show Slack's error | Read `reason` on `kw_slack_requests_total`. For `not_stored`, look at the server and at Temporal. Only requests that Slack signed count here, so nobody else can fire it. Above 1,000 events an hour, Slack switches the app's events off when over 95 % fail in an hour, and mails the app's owner. Turn them on again in the app's settings | Up to 15 minutes after requests pass again |
| `KworkflowSlackConnectionUnstable` (warning) | The bridge lost its connection more than 3 times in 30 minutes. A reconnect that Slack asks for doesn't count | Messages, buttons and `/kw` work late or not at all | Search Tempo for `{ name = "slack disconnect" && status = error }`. For `ping_timeout`, look for a proxy or a firewall that drops quiet connections. For `closed` or `connection`, look for a proxy that ends long ones, then at [Slack's status page](https://slack-status.com) | Up to 30 minutes. "Failed calls to Slack" on the Slack dashboard shows no new `socket` error |
| `KworkflowSlackAccessRefused` (critical) | Slack refused a call for a reason that lasts until someone changes something. Fires on the first one. A refused code channel fires nothing, because its run goes on in its thread. `agents.conversations.create` and `conversations.info` don't count. The bridge's log line `no code channel` says why, and the span `chat serve open_channel` has Slack's error | Whatever the method is for: `chat.postMessage` posts, `chat.update` changes a post, `reactions.add` marks a message as taken | See the errors below. Then restart the bridge if you changed a token | 15 minutes after the last refusal, also when nobody changed anything. It's over when the same method works, as with a new post |
| `KworkflowSlackCallsFailing` (warning) | More than 3 calls of a method failed in 10 minutes with the same other error, for 10 minutes | Posts and changes are late. After `invalid_blocks` they have [no formatting](slack.md#when-slack-refuses-what-a-message-holds) | For `slack_503` or another `slack_` status from 500 up, look at [Slack's status page](https://slack-status.com) and wait. For `connection` or `timeout`, check the cluster's way out. For `bad_answer`, look for a proxy that answers in Slack's place. For `ratelimited`, give busy Workflows channels of their own | Up to 10 minutes. New posts arrive |
| `KworkflowSlackGaveUp` (warning) | The bridge, or a thread in Temporal, stopped trying something that a person needed. Fires on the first one | See the kinds below | Search Tempo for `{ span.slack.gave_up = "<kind>" \|\| span.chat.gave_up = "<kind>" }`. Tell the person, or answer the task in the inbox | 15 minutes. Nothing tries again, so it's over when each person has what they missed |
| `KworkflowSlackBridgeUnreachable` (critical) | More than 3 of the worker's calls to the bridge failed in 10 minutes with the same `reason`, for 10 minutes: `no_answer`, `unavailable` or `caller`. It needs a failure in the last 3 minutes, so an outage that is over fires nothing | All news of runs, questions and answers. The threads keep them and post them later | When `KworkflowSlackCallsFailing` or `KworkflowSlackInboxFailing` fires too, start there, because `unavailable` is also the bridge's answer while Slack or the inbox is down. Otherwise read the worker's lines `call a chat bridge` for the cause, and check the bridge's pod and its NetworkPolicy. For `caller`, the bridge's line has the ServiceAccount that it doesn't take calls from | 3 minutes. New posts arrive |
| `KworkflowSlackInboxFailing` (warning) | More than 3 calls to the inbox failed in 10 minutes with the same error, for 10 minutes. Of the 4xx, only a 401 counts, and a 403 or 404 for a channel's reader or for the bridge itself. A person whom the inbox refuses doesn't count | News of runs. Messages and buttons get an error | For `inbox_403` or `inbox_404`, check that the `reader` of each channel in `slack.channels` may read its runs. Also check that the bridge's ServiceAccount has the [grants of the chart](auth.md#what-the-slack-bridge-may-tell-the-server). For `inbox_401` or `token_file`, check the bridge's ServiceAccount token and `server.inboxTokenReview`. Otherwise check the server and Temporal | Up to 10 minutes. News of runs arrives in Slack |

What to change after an access error:

| `error` | Change |
|---|---|
| `invalid_auth`, `not_authed`, `token_revoked`, `token_expired`, `account_inactive`, `not_allowed_token_type` | The tokens in `slack.tokensSecret`. [Set it up](slack.md#set-it-up) says where each comes from |
| `missing_scope`, `no_permission` | The app's scopes. Then [install the app again](slack.md#update-an-app-you-already-have) |
| `not_in_channel`, `channel_not_found` | Invite the bot to the channel, or correct its ID in `slack.channels` or `slack.agents` |
| `is_archived` | Unarchive the channel, or take it out of the chart's values |
| `access_denied`, `ekm_access_denied`, `org_login_required`, `restricted_action`, `team_access_not_granted` | Ask an admin of the Slack workspace |
| `feature_disabled`, `user_not_enabled` | Ask an admin of the Slack workspace to turn the feature on for the app. Slack may refuse any method with these, posts too |
| `missing_scope` on `agents.conversations.create` or `conversations.info` | Add `code_channels:manage` or `channels:read`, as the [manifest](slack-app-manifest.yaml) has them. Then install the app again. It fires no alert: `kw_chat_gave_up_total{kind="channel"}` counts the run, and the bridge's line `no code channel` has the error |
| `invalid_origin_link`, `origin_channel_externally_shared`, `origin_channel_is_file_channel` | Only a code channel gets these, and they fire no alert. Its run goes on in its thread |
| `not_authorized` on `agents.conversations.setView` or `agents.conversations.setProperties` | Slack gives this for a channel that isn't a code channel of this app. Nothing for you to change, unless somebody pointed a run at a channel by hand |

Each failure is in three places. The metric fires the alert, and has only the method and Slack's error.
The bridge's log line has the detail and a `TraceID`. The trace has the failed span, with its cause, and
everything around it. Start from the logs on the dashboard, or from the search in the alert's description.
Tests: `TestEverySlackCallShowsItsFailure`, `TestTheSocketShowsItsFailures`.

The kinds of `kw_slack_gave_up_total`:

| `kind` | What nobody saw |
|---|---|
| `event` | A message, a click or a command that the bridge couldn't read or act on. Its sender got no answer. Also a message to the bot, in a thread where the bot hasn't written yet, that the server took at none of Slack's four tries. Its writer heard after the first that they may have to send it again |
| `private_note` | A note for one person, or an answer to `/kw`. The bridge tries each once |

The kinds of `kw_chat_gave_up_total`, for the threads that Temporal keeps:

| `kind` | What nobody saw |
|---|---|
| `post` | A question, an agent's answer, a note on a task, or how a run ended. Whoever wrote the message that it answers gets a private note |
| `reply` | An agent's answer in a conversation, because the thread can't read it |
| `run` | Everything more of a run that the thread may no longer read |
| `messages` | Messages that the thread had no room for, or couldn't read for 24 hours. The run or the agent never got them |
| `private_note` | A note for one person. A note for someone whom kworkflow doesn't know doesn't count, so a stranger can't set off the alert (`TestANoteThatNobodySees`) |
| `change`, `order` | Nothing. A post is out of date, or the thread took a message without a look at those before it. These two don't alert |
| `channel` | Nothing. A run that wanted a channel of its own shows in the thread where somebody asked for it, because Slack refused the channel, or the opener couldn't open it or read the run within 5 minutes. A run that the opener couldn't read counts too when it never wanted a channel, because nobody could know. This doesn't alert |

A thread whose workflow can't go on fires [`KworkflowRunsStuck`](#alerts) with the type `ChatThread_v1`.

Slack asks for a new connection every few hours, and that takes seconds, so it doesn't alert. When the
bridge restarts three times in an hour, `KworkflowContainerRestarting` fires. Slack doesn't send again what the bridge
was doing for someone when it ended. Search Tempo for `{ name = "slack panic" }`. When the bridge has no pod,
as after a wrong image name, `KworkflowTargetDown` fires with the container `slack`.
[`tests/alerts.promtool.yaml`](../charts/kworkflow/tests/alerts.promtool.yaml) has a case for each alert.

### Route alerts and task notices

kworkflow produces two kinds of message for two audiences:

| Message | From | For |
|---|---|---|
| Operator alerts | Alertmanager, from the chart's alert rules | Whoever runs the platform |
| Human task notices | The worker, once per new human task | The task's assignees |

Seven of the chart's alerts are `critical`: four of the [alerts](#alerts), for a locked kagent session,
an event that got a 503, a lost connection to Temporal and a payload that a process can't decrypt, and three
of the [Slack alerts](#slack-alerts), which need a receiver other than Slack. The rest are `warning`. Alertmanager routes them with its
built-in receivers, such as email, Slack, Discord, Telegram and Pushover, or with its
generic `webhook` receiver and a small bridge. One common split sends `critical` to a phone
push that can wake someone, and `warning` to a chat channel or a daily email.

This Alertmanager configuration sends every kworkflow alert by email, which works when Slack and
kworkflow don't:

```yaml
global:
  smtp_smarthost: smtp.example.com:587
  smtp_from: alertmanager@example.com
route:
  receiver: chat
  routes:
    - matchers: ['alertname =~ "Kworkflow.*"']
      receiver: kworkflow-operators
      routes:
        - receiver: kworkflow-operators
          continue: true   # a critical alert also goes on to the next route
        - matchers: ['severity = "critical"']
          receiver: phone
receivers:
  - name: chat         # your own default receiver
  - name: kworkflow-operators
    email_configs:
      - to: oncall@example.com
  - name: phone
    webhook_configs:
      - url: https://push.example.com/alerts
```

One outage fires several alerts. These rules hold back the ones that only follow from another:

```yaml
inhibit_rules:
  # Temporal is away. The inbox, the bridge and the worker's queue fail with it.
  - source_matchers: ['alertname = "KworkflowTemporalUnreachable"']
    target_matchers: ['alertname =~ "Kworkflow(InboxUnavailable|SlackInboxFailing|DispatchDelayed|DeadlinesOverdue|TaskQueueBacklog|ReconcileErrors)"']
  # kagent is away or refuses the worker. Steps fail or time out with it.
  - source_matchers: ['alertname = "KworkflowKagentErrors"']
    target_matchers: ['alertname = "KworkflowStepsFailing"', 'failure_type =~ "StepFailed|StepTimedOut|OpeningRefused"']
  # A failed step names its Workflow, so the run's own alert adds nothing.
  - source_matchers: ['alertname = "KworkflowStepsFailing"']
    target_matchers: ['alertname = "KworkflowRunsFailing"']
    equal: [namespace, workflow]
```

They leave `KworkflowGatewayUnavailable` and `KworkflowScheduleMissed` alone, because those name events and runs that nothing
brings back after the outage. After a kagent outage, look at "Failed runs" on the Workflows dashboard for the
runs to start again. If you run kworkflow in more than one cluster, add the label that names the cluster to each `equal`.

A warning from kworkflow goes only to `kworkflow-operators`, and a critical alert to `phone` too. Neither goes to
`chat`, and the alerts of other teams keep their own routes.

Alertmanager's `webhook` receiver can also post to kworkflow itself. An
`EventSource` with the `alertmanager` profile accepts its notifications, and a
`WorkflowTrigger` on that source can start a run per alert group. See
[the alertmanager profile](../skills/kworkflow/references/events.md#webhook-profile-alertmanager)
and [`examples/ops-triage`](../examples/ops-triage/README.md).

Add a dead man's switch. If the cluster, Prometheus or Alertmanager is down, nothing
alerts. kube-prometheus-stack ships `Watchdog`, an alert that always fires. Route it to a
check-in service outside the cluster that notifies you when the check-ins stop. A receiver
that runs in the same cluster, such as a self-hosted ntfy, goes down with it.

For task notices, set `worker.notifySecret` to a Secret whose key `url` holds a webhook. The
worker posts JSON with `text`, `task`, `kind`, `namespace`, `workflow` and `step`. Any
Slack-compatible endpoint (Slack, Discord's `/slack` webhook URL, Mattermost or
Rocket.Chat) shows the `text` field. Home Assistant reads the post with the package in
[`examples/home-assistant-approvals`](../examples/home-assistant-approvals/README.md), which
also answers approvals from its phone app. Another service needs a bridge.

## Logs

Logs are JSON on stdout, and each line has a `source` location. Errors are under `error`.

| Lines | Carry |
|---|---|
| Activity lines, including the audit line (`"audit":true`) | Temporal's `WorkflowID`, `RunID`, `ActivityType` and `Attempt` |
| Gateway | `namespace`, `event_source` (the EventSource's name) and `event` |
| `event refused`, for an HTTP event that wasn't accepted | `event_source`, `path`, `reason` and `error`. INFO for `rejected`, ERROR for a failure whose cause the sender doesn't see, and WARN for any other `unavailable` |
| `source not consumed`, each time the server can't start or reach a `nats` or `kafka` source | `event_source`, `reason` and `error` |
| Controller lines from controller-runtime, such as `Reconciler error` | `controller`, the object, `reconcileID` and `error` |
| Inbox | `task` and `responder` |
| `person refused`, when a [Person record](auth.md#what-a-suspension-stops) refuses a sign-in, a static token, a person a bridge acts for, or that person's chat event for the bot | `audit`, `person`, and `reason`, which names the record and what is wrong with it. A refusal by a Slack account or a listed sign-in has `system` and `account`, and `person` when one record that is in order lists the account. When the record of the person's name lists another sign-in, it has `sign_in`, the one that they used. [What the person hears](auth.md#what-a-suspension-stops) doesn't say why. A read of a Slack thread that has messages of a refused person writes the line once for each read |
| `inbox token's account left out`, at ERROR, each time the server loads a `tokens.json` in which a `githubID` isn't [a GitHub user ID](auth.md#who-counts-as-the-initiator) or another account isn't text | `user` and `account`, the account's key. The person signs in without that account |
| `slack account connected by address`, and `slack account not connected by address` with its WARN form, from the server | `audit`, `source`, `account`, `record`, and `reason`. Never the address. [Connect Slack by address](#connect-slack-by-address) lists them |
| `look up person`, at ERROR, when the server hasn't listed the Person records yet, or its copy [may be too old](auth.md#how-old-the-servers-copy-may-be) | `error`. The caller gets a 503 |
| `the copy of the people isn't confirmed`, at WARN, every 30 seconds while the server can't read the Person records or its copy lacks a change | `error`, `for`, the time since the copy was last confirmed, and `refuses_after`, the time after which the inbox answers 503 to everyone |
| `caller acts`, at DEBUG, for each inbox request that passed the identity checks | `person`, `via`, and `source`: `record` when a [Person record](auth.md#people-and-their-records) says who the person is, `reader` for a name under [a grant for reading](auth.md#a-grant-for-reading), `sign-in` otherwise |
| What the inbox refused: `answer refused`, `run not started`, `message refused`, `run not cancelled` and `caller may not act` (impersonation) | `audit`, `person`, `via`, `error` and the `task`, `run` or `workflow` |
| `caller not identified`, for an inbox request with no valid token | `route`, `error`, and under `oidc` why it isn't a valid ID token. ERROR when the OIDC issuer or the Kubernetes API server couldn't be asked |
| `caller refused` at the authoring server, and `caller not identified` when kagent or the token issuer couldn't be asked | `error`. The caller learns only that its token is invalid, or gets a 503 |
| `run not readable` at the authoring server, when `listRuns`, `runStatus`, `startRun` or `sendToRun` can't read who started a run | `error`, with the run's ID. The agent learns only that there is no such run, or that the list is incomplete. One line a call |
| `request failed`, `panic` | `error`, and the `stack` of a panic. The sender got a 503 that doesn't say why |
| `shutdown cut off requests` | `requests`, the number still open after 10 seconds |
| `tool call` (`"audit":true`), for each call that the worker has the [tools process](#call-an-mcp-tool-without-a-model) make | `run`, `step`, `call`, `namespace`, `server`, `tool`, `outcome`, `is_error`, `phase` (`open`, `connect` or `call`), `status`, `type`, `reason` and `error`. Never the arguments, a header or the answer |
| Mailbox | `WorkflowID=mbx/...`, `event` and the target `run` |
| `event refused by the wait's filter`, once for each `waitEvent` step and event | `WorkflowID`, the run's, `step`, `visit` and `event` |
| `event for the run's chat thread`, for each event that a wait with `show` got | `WorkflowID`, the run's, `step`, `event`, `outcome` and `post`, its number in the run's `shown` |
| `an event's show failed, and the evalShows activity's result says why` | The same. With the `outcome` `shown`, only its link was no good |
| `a wait returned as many events as it may` | `WorkflowID`, the run's, `step` and the number of `events` it returned |
| Lane | `WorkflowID=lane/...`, the event's `run`, the `running` run and the `policy` |

Anyone who reaches the port can cause `event refused`, `caller not identified`, `caller refused` and
`codec refused`. For each reason, each process logs the first 10 and then at most one a second, so a
flood of one kind of refusal doesn't hide another. The counters count them all.

A run's workflow ID is `run/<namespace>/<trigger>/<hash>`, where the hash covers the EventSource
and the event ID. A run started through the inbox has `run/<namespace>/<workflow>/api<hash>`. The IDs of its steps and human tasks extend it, as in
`run/team-a/review/<hash>/s/analyze/a1`. Inside a `forEach` they also carry the item's index,
as in `.../s/reviews/3/s/analyze/a1`. In Loki:

```logql
{namespace="kworkflow", container="worker"} | json | WorkflowID=~"run/team-a/review/<hash>.*"   # one run
{namespace="kworkflow", container="worker"} | json | WorkflowID=~"run/.*/s/reviews/3/.*"          # one forEach item
{namespace="kworkflow", container="worker"} | json | run=~"run/team-a/review/.*"                  # events forwarded to a trigger's runs
```

## Traces

Every process exports spans over OTLP gRPC when `OTEL_EXPORTER_OTLP_ENDPOINT` or
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set, and makes no connection otherwise. The other
standard `OTEL_*` variables apply. The service name is `kworkflow-<component>` unless
`OTEL_SERVICE_NAME` is set. The chart sets the endpoint from its `otlpEndpoint` value, empty
by default. The span of a request to a kworkflow server has `url.query` as `REDACTED`, because a query can
name a person or hold a signed link.

An event has a trace, which spans the server and the worker:

```text
server  POST /hooks/{namespace}/{source}
server    StartWorkflow:EventDispatch_v2
worker      RunWorkflow:EventDispatch_v2
worker        StartActivity:StartRuns
worker          RunActivity:StartRuns
```

Each run that the event starts has a trace of its own:

```text
worker  start run                 link to RunActivity:StartRuns
worker    StartWorkflow:WorkflowRun_v1
worker      RunWorkflow:WorkflowRun_v1
worker        StartChildWorkflow:AgentStep_v1
worker          RunWorkflow:AgentStep_v1        link to kagent.SendMessage
worker            StartActivity:PinOpening
worker              RunActivity:PinOpening
worker            StartActivity:SendOpening
worker              RunActivity:SendOpening
worker            StartActivity:AwaitTask
worker              RunActivity:AwaitTask
worker                POST
worker        step failed
```

Each message to an agent starts a trace of its own, linked to the activity that sends it:

```text
worker  kagent.SendMessage        link to RunActivity:SendOpening
worker    POST
kagent      the agent's spans
```

- `start run` links to the span that started the run: the event's activity, or the request to the
  inbox or the authoring server. That span links back to `start run`. When a concurrency lane
  held the run, `start run` links to the event's activity and to the lane's, and only the lane's
  links back. Runs that one caller or one lane starts are never in one trace. Tests:
  `TestALanesRunsHaveTheirOwnTraces` and `TestRunsThatShareAMailboxHaveTheirOwnTraces` in
  `internal/engine`.
- A called run is in the trace of the run that called it.
- `RunWorkflow:WorkflowRun_v1` links to each event that a `waitEvent` step returned. An event that the step's
  filter refused is a span event, `event refused by the wait's filter`, with `kworkflow.step` and
  `kworkflow.event.id` (`TestARefusedEventIsInTheRunsTrace`). A report, a part of the result or a wait's `asks` or
  `now` that begins to fail is the span event `a text failed to evaluate and is left out`, once, with the field in
  `kworkflow.field` (`TestAWaitsTextThatFailsIsInTheRunsTrace`), also when a reply in prose shows in place of the
  report (`TestAReplyThatStandsInDoesNotHideTheFailure`). A document's `text` that fails does the same, with the field
  ending in `document.text`. A document that gets a new version is the span event `a document got a new version`, with
  `kworkflow.step` and `kworkflow.document.version` (`TestADocumentCountsAVersionWhenItsWordsChange`).
- `show event` is in the trace of the event, with `kworkflow.shown.outcome` and `kworkflow.shown.post`, and links to the run's
  span. The post in Slack is in the same trace (`TestAReviewShowsInTheRunsThread`).
- A signal has no span. A mailbox has a trace of its own, which starts at `subscribe to mailbox`
  when a `waitEvent` step opened it, and a lane's spans are in the trace of the event that
  opened it.
- `RunWorkflow:WorkflowRun_v1` carries `kworkflow.namespace`, `kworkflow.workflow` and
  `kworkflow.run`, the run ID. `RunWorkflow:AgentStep_v1` is one attempt of an agent step. It adds
  `kworkflow.step`, `kworkflow.attempt`, and `kworkflow.visit` in a graph run. A turn that gives an
  agent [messages sent while it worked](runtime.md#a-message-while-an-agent-works) has a span of its
  own, with `kworkflow.turn` from 2 (`TestAMessageWhileTheAgentWorksOnTheDevServer`). A turn that a person
  interrupted has `kworkflow.interrupted` (`TestACrashDuringAnInterrupt`), and the next turn has a span too. So does the turn in
  which an agent answers [another agent's question](runtime.md#when-the-agent-asks-a-question). It is under the
  attempt that asked, has the answering step as `kworkflow.step` and the asking one as `kworkflow.asked_by`, and
  has no `kworkflow.attempt` (`TestACrashDuringAQuestionToAColleague`). A span that only [ended the last
  agent's task](runtime.md#the-old-task-ends-first) has `kworkflow.agent.last_task`, with an `outcome` of `kw_agent_last_tasks_total`
  (`TestARetryAfterATerminatedAttemptEndsItsTask`). When the run
  or the attempt failed, its span carries `kworkflow.failure.type`, with a value that `failure_type` of
  `kw_steps_total` can have.
- `step failed` marks each step that `kw_steps_total` counts with a `failure_type`, attempts left
  out. It lasts from the step's start to its failure, and carries the same attributes without
  `kworkflow.attempt`. A step whose failure lets the run go on has one too. A step in a
  `parallel` or `forEach` has one, and so does the fan-out when it fails. Tests:
  `TestAFailedStepIsInTheTraceWithItsReason` and `TestAReplayAddsNoFailedStep`.
- `wait to try again` is the time between a failed attempt and the next one
  ([how long](runtime.md#when-the-step-tries-again)). It carries the same attributes as `step failed`,
  and the failed attempt's number as `kworkflow.attempt`. It isn't marked as an error. The log line
  `agent step attempt failed` gives the same time as `wait`. When no time is left for another attempt,
  the line is `no time is left for another attempt of an agent step`, and there is no such span. Test:
  `TestAFailedStepIsInTheTraceWithItsReason`.
- `messages not handled` marks a [turn for messages](runtime.md#a-message-while-an-agent-works) that
  failed, with the same attributes. The step itself succeeded, so `kw_steps_total` doesn't count it.
  Test: `TestAFailedTurnForMessagesIsInTheTrace`.
- A Temporal span's name is `<operation>:<type>`, so a human task's span is
  `RunWorkflow:HumanTask_v1`.
- `POST` is a call to kagent, which also receives the `traceparent` header. Polling
  with `AwaitTask` stays in the run's trace.
- `RunActivity:SendOpening` starts a trace for the opening. `RunActivity:DeliverAnswer`
  starts one for each answer to a question or an approval. `RunActivity:Remind` starts one
  for a reminder's notifier agent.
- The `kagent.SendMessage` root span carries `kworkflow.agent.namespace` and
  `kworkflow.agent.name`, and a span link to the activity span. The activity span carries
  the new trace's ID as `kworkflow.agent.trace_id`.
- `RunWorkflow:AgentStep_v1` links to the trace of each opening that kagent accepted, and carries
  the latest one's ID as `kworkflow.agent.trace_id`. `kworkflow.agent.context_id` is the ID of the
  kagent session.
- When a task failed and its [last reply may be lost](runtime.md#when-the-last-reply-is-lost),
  its `RunActivity:AwaitTask` span has error status and `kworkflow.agent.reply_lost` set to
  true. The step then asks the agent to finish. If that works, the `RunWorkflow:AgentStep_v1`
  span above it has no error status. `TestALostReplyShowsInTheTrace` checks this.
- `kagent.SendMessage` has error status when the send fails. An answer refused because the
  session is locked is an error there but not on `RunActivity:DeliverAnswer`, which retries it.
- A `RunActivity:AwaitTask` span that ends because the agent is still working has no exception
  event and no error status. `TestAPollOfAWorkingAgentIsNoException` checks this.
- When an event ends a `waitEvent` step, the span `RunWorkflow:WorkflowRun_v1` links to the
  `RunActivity:DeliverAll` span in the event's trace. The link carries `kworkflow.step`.
  `TestAResumedWaitLinksToItsEvent` checks this for an event that comes before the wait and one
  that comes after.
- A workflow span ends when its workflow does, so a run waiting on a person keeps its span
  open until that person decides.
- Each inbox request is a server span named by its route, in its own trace unless the caller
  sends a `traceparent` header, as the Slack bridge does.
- A run started by a schedule has no parent, so its trace starts at
  `RunWorkflow:WorkflowRun_v1`.
- The authoring server's calls to GitHub are client spans under the tool's span. They carry no
  `traceparent` or `baggage` header, so GitHub learns nothing from the caller's trace.
  `TestGitOpsCallsToGitHubGetSpansButNoTraceHeaders` checks this. A lookup of a file that
  doesn't exist yet, as `proposeWorkflow`, `deleteWorkflow` and the list tool make, gets a
  span without error status for its 404, because the tool succeeds. Any other 4xx or 5xx
  still has error status. `TestGitOpsLookupsOfMissingFilesAreNotErrorSpans` checks this.
- A message to a [conversation](runtime.md#conversations-with-an-agent) starts
  `UpdateWithStartWorkflow:message` under its request's server span,
  `POST /v1/conversations/{namespace}/{agent}/{key}/messages`, and its turn runs under it:
  `HandleUpdate:message`, `StartChildWorkflow:AgentStep_v1`, `RunWorkflow:AgentStep_v1` and
  the agent step's activities. `TestTraceFromAConversationMessageToKagent` checks this for
  two messages sent from two traces. A turn that waits across continue-as-new runs in the
  trace of the message that started the conversation instead. Find it by its
  `temporalWorkflowID`, which ends in `t<turn>`.
  The server spans of both conversation routes carry `kworkflow.agent.namespace`,
  `kworkflow.agent.name` and `kworkflow.conversation`, the conversation's workflow ID. A
  sent message's span adds `kworkflow.turn`. The server also logs `conversation message` with
  the conversation, the turn, the sender and `via`.

A call that the [tools process](#call-an-mcp-tool-without-a-model) makes has a span `tool call`, in the
caller's trace. It carries what the log line does, and has error status unless the server answered. The process
sends the MCP server no `traceparent`.

The Slack bridge starts a trace for each event, click and command it
takes from Slack. Its calls to the inbox and to Slack's Web API are client spans in that
trace. The inbox continues the trace, so its span for each call and the spans under it
belong to it too. One click is one trace:

```text
slack   slack interaction
slack     POST
server      POST /v1/tasks/respond
server        UpdateWorkflow:respond
worker          HandleUpdate:respond
slack     slack post
slack       POST
```

The task's own span and the run's next step are in the run's trace, which has no link to the
click's. The click's `kworkflow.task` is the `temporalWorkflowID` of the task's
`RunWorkflow:HumanTask_v1` span, so search for that to go from one to the other.

The bridge's spans are:

| Span | When | Attributes besides the channel and the thread |
|---|---|---|
| `slack event` | Each event from Slack, from its arrival | `slack.message`, `slack.outcome`, `slack.reason`, `kworkflow.run` or the agent and `kworkflow.turn`. `slack.context.messages` and `slack.context.omitted` count the messages of the thread and of links that the bridge sent along and left out |
| `slack missed messages` | Each look for messages that the bridge may have [missed without a connection](slack.md#limits) | Error status when `auth.test` or the call to the server fails |
| `slack interaction` | Each click | `slack.message`, `slack.outcome`, `slack.reason`, `kworkflow.run`, `kworkflow.task` |
| `slack command` | Each `/kw`, with a `slack command reply` for each answer. It has no thread | `slack.command`, `slack.outcome`, `slack.reason`, and `kworkflow.run` for a run it started |
| `slack post` | Each try to post in a channel or a thread, except a message that only one person sees | `slack.post` says what the message is, such as `open`, `news/out/review/1` or `closed`. `slack.message`, `kworkflow.run`, `kworkflow.task` |
| `slack update` | Each try to replace a task's buttons with how it ended | `slack.post`, such as `answer/<task ID>`, `slack.message`, `kworkflow.run`, `kworkflow.task` |
| `chat thread status` | Each text of the [status line](slack.md#the-status-line) that a thread in Temporal sets, and each later try that fails. A try that only keeps the text up has no span (`TestAStatusLeavesOneTrace`) | `chat.channel`, `chat.thread` |
| `slack status` | Each call that changes the text of a thread's [status line](slack.md#the-status-line), and each one that fails. It is in the trace of the read, the post or the message that caused it | `slack.status`, empty for a cleared line. `kworkflow.run` or the agent |
| `slack give up` | Anything the bridge stops trying to do | `slack.gave_up`, the [kind](#slack-alerts) that `kw_slack_gave_up_total` counts |
| `chat give up` | What a thread in Temporal stops trying to do, in the trace of the message that it is about | `chat.gave_up`, the [kind](#slack-alerts) that `kw_chat_gave_up_total` counts, `chat.channel`, `chat.thread`, `chat.post` |
| `slack connect` | Each try to open the Socket Mode connection. It has no channel, and neither do the next two | Error status when the try fails |
| `slack disconnect` | Each loss of the connection. It has error status, unless Slack asked for a new one, as it does every few hours | `slack.reason`: `requested` when Slack asked, or `ping_timeout` (Slack went silent), `closed` or `connection` |
| `slack envelope` | A Socket Mode message the bridge couldn't read or acknowledge | `slack.reason`, such as `not_json`, and `slack.envelope` |
| `slack request` | Each HTTP request that Slack signed, to a bridge in [webhook mode](slack.md#webhook-mode). A request with a wrong signature gets no span, only a count. The `slack event`, `slack interaction` or `slack command` span of what it brought is its child | `slack.kind`, `slack.outcome` and `slack.reason`, with the values of `kw_slack_requests_total`. Error status unless the outcome is `taken` |
| `slack panic` | A crash of the bridge, just before its process ends. The log has the stack (`TestAPanicIsInTheTrace`) | None |

- `slack.outcome` on an event, a click or a command is `accepted`, `ignored`, `refused`,
  `unmapped` (kworkflow doesn't know the person's Slack account), `unconfirmed` (the inbox failed before it
  confirmed) or `failed`. The last two have error status. `slack.reason` says why the bridge did nothing, such as
  `not_a_message`, `not_a_persons_message`, `not_served` (a direct message that no agent takes), `shared_channel` (a shared channel that the config doesn't name), `not_our_channel` (the bridge sent no event of a channel that the server called nobody's in the last 5 seconds), `too_large`, `not_a_button`, `no_action_in_button`, `usage`,
  `invalid_input`, `already_open` or `already_stopping`. For an event or a click that the server took but didn't
  store, `slack.reason` is the server's reason, such as `not_for_the_bot`.
- The thread in Temporal decides what a message gets, so the bridge's span says only that the server took it. Why
  a thread did nothing with a message, such as `not_mentioned`, `mentions_others`, `no_text` or `unmapped`, is the `outcome` of `kw_chat_thread_events_total`. The `chat event` span has `chat.reason` for
  what the server refused or ignored first. A reply that the bridge couldn't read the thread's first message for
  stays in the thread's record until a later read works.
- Slack answers a call it refuses with HTTP 200 and `ok: false`. The call's `POST` span has
  error status, and `error.type` is Slack's code, such as `channel_not_found`. It is `bad_answer`
  when something other than Slack answered. `TestEverySlackCallShowsItsFailure` finds each method of
  `slack.Client` that the bridge's code names, breaks it, and wants an error span and a count for it.
- Each try of a call that Slack or the inbox fails is a span of its own.
- `slack.thread` is the timestamp of the thread's first message, and `slack.message` the
  timestamp of the message that the bridge got, posted or changed.
- The bridge calls `apps.connections.open` outside `slack connect`, so that `POST` has a trace of
  its own.
- A call that only keeps the same status line up has no span, because each thread gets one a
  minute. `kw_slack_calls_total` counts it. Test: `TestAStatusLeavesOneTrace` in `internal/chat/thread`.

No span holds a message, a task's title, an answer, a tool's arguments, a token, a command's
`response_url` or a person. `TestEveryPathIsTracedWithoutItsText` checks this, and that each
path has its span. [What you see in Slack](slack.md#find-out-why-in-tempo) maps to these
queries.

A message to an agent and its reply are one trace, though minutes can pass between them. The
turn runs under the inbox's span, as the conversation bullet above says:

```text
slack   slack event
slack     POST
server      POST /v1/conversations/{namespace}/{agent}/{key}/messages
worker        RunWorkflow:AgentStep_v1
```

The reply that the worker posts through the bridge joins the same trace. `slack event` carries `slack.channel` and `slack.thread`. The inbox logs `conversation message` with the turn and the Slack user. No span, log or metric holds what a message or a reply says. Test: `TestAnAnswerIsInTheTraceOfItsMessage` in `internal/chat/thread`.

A message from a Kafka or NATS JetStream `EventSource` starts a trace of its own, with the
consumer span `kafka message` or `nats message` in place of the webhook's server span. The
gateway doesn't read a `traceparent` header from the message.

The webhook's server span and the consumer span carry `kworkflow.namespace`,
`kworkflow.event_source`, `kworkflow.event.outcome` and `kworkflow.event.reason`, which are the
`outcome` and `reason` labels of `kw_events_total`. An `unavailable` outcome gives the span error
status, as it gives the webhook's server span a 5xx, so a search for `status = error` finds an
outage. The span's `exception` event holds the cause, or the log line `event refused` does. Tests: `TestAnEventThatIsNotAcceptedSaysWhy`,
`TestAnEventIsASpanNamedByRouteThatParentsTheStart`,
`TestAKafkaMessageIsASpanThatParentsTheStart` and
`TestAKafkaMessageTheServerCantStartEndsItsSpanAsAnError` in `internal/gateway`.

The controller starts a trace for each reconcile, named `Reconcile Workflow` or
`Reconcile WorkflowTrigger`, with the object's `kworkflow.namespace` and `kworkflow.name`. A
reconcile that returns an error or panics has error status. A schedule it creates is a
`CreateSchedule:<schedule ID>` span under it. Tests: `TestEachReconcileIsASpanNamedByKind`
and `TestAPanickingReconcileEndsItsSpanAsAnError` in `internal/controller`.

A request to the inbox has `kworkflow.outcome` on its server span, the `outcome` label of
`kw_inbox_requests_total`. An answer to a task has `kworkflow.task` too. Test:
`TestARefusedRequestLeavesAnAuditLine` in `internal/inbox`.

Each request to the authoring server is a server span, `POST /mcp`. Each tool call is a span
under it, named `tools/call <tool>`, such as `tools/call applyWorkflow`, with
`gen_ai.tool.name`, `kworkflow.agent.namespace` and `kworkflow.agent.name`. A call that
fails has error status. The tool's calls to Temporal, and to GitHub in GitOps mode, are spans
under it. The call to kagent's gRPC API that resolves the caller's identity is a span under
the request. Test:
`TestAToolCallIsASpanUnderItsRequest` in `cmd/kworkflow`.

The worker's `Notify` call to `NOTIFY_WEBHOOK_URL` and the Slack bridge's replies to a
command's `response_url` make no HTTP client span. Their URL holds a secret, and an HTTP client
span records the full URL. `RunActivity:Notify` and `slack command reply` time the calls. Their errors
leave the URL out. Tests: `TestNotifyErrorsLeaveOutTheURL` and `TestEveryPathIsTracedWithoutItsText`.

Every Temporal span carries `temporalWorkflowID`, so `{ span.temporalWorkflowID =~
"run/team-a/review/<hash>.*" }` finds one run's trace in Tempo. While tracing is on,
each log line that a process writes within a span carries `TraceID` and `SpanID`. Lines from
controller-runtime itself don't. To make the ID a link in Grafana, add a derived field to the Loki data
source, with the regular expression `"TraceID":"(\w+)"`, the query `${__value.raw}` and an internal link to
Tempo.

To find a trace in Grafana, open Explore, pick the Tempo data source, and run a TraceQL
query such as these:

```text
{ span.kworkflow.event_source = "github" && span.kworkflow.event.outcome = "unavailable" }
{ name = "Reconcile WorkflowTrigger" && span.kworkflow.name = "review" && status = error }
{ name =~ "tools/call .*" && span.kworkflow.agent.name = "assistant" && status = error }
```

These two find the agent steps that recovered a lost reply, and those that didn't:

```text
{ name = "RunWorkflow:AgentStep_v1" && status != error } >> { span.kworkflow.agent.reply_lost = true }
{ name = "RunWorkflow:AgentStep_v1" && status = error } >> { span.kworkflow.agent.reply_lost = true }
```

To see what the agent did when a step failed, for example the step `plan` of the Workflow
`issue-to-pr`, run this query. It returns each failed attempt with its reason:

```text
{ name = "RunWorkflow:AgentStep_v1" && span.kworkflow.workflow = "issue-to-pr" && span.kworkflow.step = "plan" && span.kworkflow.failure.type != nil } | select(span.kworkflow.failure.type, span.kworkflow.run, span.kworkflow.attempt, span.kworkflow.agent.trace_id, span.kworkflow.agent.context_id)
```

Open the span. Its link opens the agent's trace. You can also paste its
`kworkflow.agent.trace_id` into Tempo. From the agent's trace, the `kagent.SendMessage` span's
link opens the run's trace.

Each answer to an agent's question or tool approval starts another agent trace. The step's span
doesn't link to those, but kagent records the session on its own spans, so this query finds
everything the agent did in the session:

```text
{ span.gen_ai.conversation.id = "<kworkflow.agent.context_id>" }
```

This query finds every failed step, agent or not, and this one every failed run:

```text
{ name = "step failed" } | select(span.kworkflow.workflow, span.kworkflow.step, span.kworkflow.failure.type, span.kworkflow.run)
{ name = "RunWorkflow:WorkflowRun_v1" && span.kworkflow.failure.type != nil } | select(span.kworkflow.workflow, span.kworkflow.failure.type, span.kworkflow.run)
```

This query finds every agent trace for one agent:

```text
{ span.kworkflow.agent.namespace = "team-a" && span.kworkflow.agent.name = "reviewer" }
```

agentevals groups sessions by trace and never splits one, so it scores one session per
agent message. kagent sets the session's `contextId` as `gen_ai.conversation.id`. An opening
and its answers share it, so agentevals' `group_by=conversation` scores one session per
agent step. [`examples/agentevals-regression`](../examples/agentevals-regression/README.md)
scores one agent step against a golden EvalSet on a schedule.

The diagram follows one agent step's spans to a Collector at `otlpEndpoint`. The box
marked `examples/agentevals-regression` is that example's wiring, and the chart installs
none of it. The example's Collector drops kworkflow' own spans before agentevals and
sends Loki only agentevals' scores.

```mermaid
flowchart LR
	sender(["Event sender"]) -- "POST /hooks/{namespace}/{source}" --> post
	subgraph eventTrace["The event's trace"]
		post["server<br/>POST, StartWorkflow:EventDispatch_v2"] --> dispatch["worker<br/>EventDispatch_v2, StartRuns"]
	end
	subgraph runTrace["The run's trace"]
		run["worker<br/>start run, WorkflowRun_v1, AgentStep_v1"]
		run --> activity["worker<br/>RunActivity:SendOpening, with kworkflow.agent.trace_id"]
	end
	dispatch -- "starts a new root" --> run
	run -. "span link" .-> dispatch
	subgraph agentTrace["An agent trace, one per message"]
		send["worker<br/>kagent.SendMessage"] -- "POST with traceparent" --> agent["kagent<br/>the agent's spans"]
	end
	activity -- "starts a new root" --> send
	send -. "span link" .-> activity
	eventTrace -- "OTLP from the server and worker" --> collector["OpenTelemetry Collector"]
	runTrace -- "OTLP from the worker" --> collector
	agentTrace -- "OTLP from the worker and kagent" --> collector
	collector -- "every span" --> tempo[("Tempo")]
	subgraph example["examples/agentevals-regression"]
		agentevals["agentevals"]
		scorer["scorer"]
		source["direct EventSource agentevals-verdicts"]
		loki[("Loki")]
	end
	collector -- "kagent's spans and logs" --> agentevals
	agentevals -- "gen_ai.evaluation.result records" --> collector
	collector -- "score records only" --> loki
	scorer -- "export and evaluate each session" --> agentevals
	scorer -- "verdict CloudEvent, with a Kubernetes token" --> source
	source -- "correlation key session" --> wait["waitEvent step in the run"]
```

The sampler decides on the event's trace, the run's and each agent trace separately, so
`kworkflow.agent.trace_id` can name a trace that wasn't kept. agentevals needs every agent
trace. Keep the worker's default sampler, or sample at the Collector with tail sampling.
Don't set a ratio sampler, such as `parentbased_traceidratio`, in the worker.

## Diagnose a failed run

You need the run's workflow ID, `run/<namespace>/<trigger>/<hash>`, or
`run/<namespace>/<workflow>/api<hash>` for a run started through the inbox, or
`run/<namespace>/<workflow>/call<hash>` for one that another run called.

`KworkflowRunsFailing` and `KworkflowStepsFailing` name the Workflow. "Failed runs" on the
"kworkflow / Workflows" dashboard lists its runs that failed, with their IDs and causes. It is this query in Loki,
where `namespace` is kworkflow's own:

```logql
{namespace="kworkflow", container="worker"} | json | msg="run failed" | workflow="review" | line_format "{{.WorkflowID}} {{.error}}"
```

A run that a person rejected is in it too. A run whose failed step has `onFailure: continue` isn't, and "Recent
failed steps" beside it has that one, from Tempo. Without Loki, Temporal lists the runs that failed. The trigger's name is
in the ID:

```shell
temporal workflow list --namespace <namespace> \
  --query "WorkflowType = 'WorkflowRun_v1' AND ExecutionStatus = 'Failed'"
```

With the ID, two lookups explain the failure without Temporal's UI. The one in Tempo needs
[tracing](#traces), which is off by default.

In Loki, this query returns the run's `run failed` line and the failed activities under it:

```logql
{namespace="kworkflow", container="worker"} | json | WorkflowID=~"run/team-a/review/<hash>.*" | level=~"WARN|ERROR"
```

The worker logs `run failed` at ERROR, with the run's own `WorkflowID`. Its `error`
names each failed step from the top down and ends with the cause, such as `step each failed
...: step analyze failed ...: agent task ended in TASK_STATE_FAILED`. Each `Activity error.`
line carries the `WorkflowID` of the failed step and the `Error` the call returned.

In Tempo, this query returns the trace and its failed spans:

```text
{ span.temporalWorkflowID =~ "run/team-a/review/<hash>.*" && status = error }
```

A failed span carries the error as its status message. Open the trace to see its `step failed`
spans, whose status message is the failure's type.
The "kworkflow / Workflows" dashboard lists the recent failed steps with a link to each trace. Its
other failure panels show the reasons over time, and the steps that failed most. To go from a
log line to its trace, paste its `TraceID` into Tempo.

### An event started no run

There is no run ID to start from. Look for the event on the "kworkflow / Gateway" dashboard by its source, then in the
server's log:

| "Events by source and outcome" shows | Why | Look for |
|---|---|---|
| Nothing | The event never arrived. The sender's own page, such as a GitHub webhook's deliveries, says why | "Posts to no known source", for a wrong path |
| `rejected` or `unavailable` | The gateway didn't accept it | `event refused`, with the `reason` |
| `noMatch` | No trigger wanted it | `event matched no trigger`, an INFO line with the triggers whose filter said no (`filtered`), that failed (`failed`) or that are `suspended` |
| `duplicate` | An event with the same ID came before | The run of the first one |
| `accepted` | Another trigger took it, or its run hasn't started yet | `trigger skipped` or `trigger filter failed`, then `KworkflowDispatchDelayed` |

A trigger or Workflow that doesn't compile says why in its `Compiled` condition.

### A called run failed

A step that [calls another Workflow](runtime.md#calling-another-workflow) fails with
`CalledRunFailed`, and its message names the called run and that run's failure type. Diagnose
the called run by that ID, as above. Its spans are under the calling run's in the same trace.
The condition `CallsBlocked` on the calling Workflow names a call that would fail now, so read
it first.

| Type | Cause | What to do |
|---|---|---|
| `CallRefused` | A rule in [who may call a Workflow](auth.md#who-may-call-a-workflow) | The worker logs `call refused` at WARN with `run`, `parent` and `reason`. Most often, add the caller to the called Workflow's `allowedStarters.workflows` |
| `RunTooLarge` | The run's history, or the tree of runs it is in, is near a [limit](runtime.md#calling-another-workflow) | The step didn't start. The failure's message has the numbers. Start a new run for the work that is left |
| `WorkflowUnavailable` | The worker couldn't read the called Workflow, or it didn't compile, for an hour or the step's `timeout` | The worker logs `called workflow unavailable` at WARN with the error, on each try. Create or fix the called Workflow, or fix the worker's Role. An open call goes on at its next try, up to a minute later. A wrong `workflowRef.name` is in the calling run's own definition, which an edit to its Workflow doesn't change. Cancel that run, fix the name and start a new run |
| `CallConflict` | The run the call would start already exists, as after `temporal workflow reset` | Cancel the calling run and start a new one |

This lists every open run in one tree, for the run ID at the top:

```shell
temporal workflow list --namespace <namespace> \
  --query "RootWorkflowId = '<run ID>' AND WorkflowType = 'WorkflowRun_v1' AND ExecutionStatus = 'Running'"
```

`temporal workflow cancel` takes the same `--query`, with a `--reason`.

### The agent's task failed

A step fails with `AgentFailed` and `agent task ended in TASK_STATE_FAILED` when kagent ended the
task without a reply. The worker logs `agent task ended without a reply` at WARN with `task`,
`session` and `state`. What the agent said about why can quote a prompt, so it is in no log, span
or metric. It is in the result of the last `AwaitTask` activity of the step's workflow, whose ID is
the line's `WorkflowID`, cut to 4 KiB. That result is encrypted when payloads are. Read it as someone
in [`server.codecAccess`](#temporals-ui-and-cli):

```shell
temporal workflow show --namespace <namespace> --workflow-id <WorkflowID> --output json \
  --codec-endpoint https://kworkflow.example.com/codec --codec-auth "Bearer <inbox token>"
```

When kagent gave no reason, look up the session ID in kagent, or open the `kagent.SendMessage` trace
that the step's span links to.

### Opening refused

A step fails with `OpeningRefused` when kagent refused the last attempt of its first
message. kagent's gateway answered with HTTP 401 or 403, or with a JSON-RPC parse or
method error, which it sends before it creates a task. A proxy in front of kagent can also send
a 401 or 403 after kagent took the message. The engine retries a refusal like
any other error for 15 minutes, or until the step's `timeout` when that comes first, so a
token rotated in that time lets the step start its agent. When the step still fails,
kagent keeps refusing the credentials the worker presents, such as an expired token. A
step whose `timeout` ended the retries fails with `StepTimedOut` instead, and the failure
ends with the refusal. The `Activity error.` line for `SendOpening` names the HTTP status.
`retry.maxAttempts` retries the step in a new session, so credentials that work again by
then let a later attempt start. If every attempt fails, fix the credentials. If a proxy may
have sent the refusal, check kagent for an open task of this step and cancel it. Then start
the run again.

kagent v1.1.0 also refuses an opening whose message ID it has seen with a different body,
with `message ID was already used with a different request`. The body changes between
attempts when the agent moves to or from a kagent Harness, which decides whether the data
goes as a separate part. Each attempt reads the Harness and sends the body the agent takes
now. A refusal means kagent holds an earlier attempt's body, so the worker sends that body
again and gets the earlier attempt's task. An attempt that never reached kagent leaves
nothing to refuse.

kagent keys an opening's session by its sender, so a retry as another identity would open
a second task. Before the first attempt, the step picks once the identity the opening goes
as, and every attempt sends as it, also after a rollout turns `--tenancy` on or off. The
engine doesn't retry a refused send, and `retry.maxAttempts` retries the step with a new
message ID.

A worker without tenancy fails an opening that goes as the namespace's invoker. Temporal
retries it for 15 minutes, or until the step's `timeout` when that comes first, so a worker
with tenancy can take it. When a rollout has turned tenancy off on every worker, the step
fails.

After a failed opening the engine sends it once more, for up to 5 minutes, and cancels
the task it gets back, because an earlier attempt may have created one. If kagent refuses
that send for the whole 5 minutes, the step's next attempt
[tries again](runtime.md#the-old-task-ends-first). Without one, such a task stays running until its agent ends it.
Cancel it in kagent once the credentials work. Once tenancy is off for an opening that went
as the invoker, that send fails too, so the task kagent created stays running. Cancel it in
kagent.

### Agent forwards token

kagent v1.0.1 and v1.1.0 send the bearer token of the call that runs an agent to each
server or model of that agent that sets `tokenPassthrough: true`:

- A `RemoteMCPServer` the agent binds.
- A `ModelConfig` the agent's template names in `modelConfig`, which gets the token as its
  API key.
- The memory and summarizer `ModelConfig` of the agent's `Harness`.

The same holds for each subagent the template binds. For an agent step the token is the
worker's or the invoker's `kagent-invocation` token, and kagent authorizes nothing per
caller (see [Tenancy](tenancy.md)), so the server or model provider could call any agent
with it.

Before each message that carries a token, the worker reads the agent, the AgentTemplate it
names, the templates its `subAgent` bindings name, its Harness, and each `RemoteMCPServer`
and `ModelConfig` they name. A `modelConfig` or `modelConfigRef` with no namespace is in the
agent's namespace. When any of them sets `tokenPassthrough`, the worker sends nothing. The
step fails with `AgentForwardsToken`, which the engine doesn't retry, and its error names
each server and model. The worker refuses an answer to an open session the same way, and
the step then cancels the task. It sends no reminder to such a notifier.

kagent doesn't run the spec. It runs the revision in the Agent's
`status.latestSuccessfulRevision`, which each new session pins. So the worker also waits
until kagent runs the current spec. It sends only when `status.observedGeneration` equals
the Agent's `metadata.generation`, `status.desiredRevision` is set, and
`status.latestSuccessfulRevision` equals it, and when every object the spec names exists.
Until then the send fails with an error that names what isn't settled, and the engine
retries it. An opening retries for 15 minutes, or until the step's `timeout` when that
comes first, and then fails the attempt. An answer to an open session waits
the same way, though the session runs the revision it opened on, and the engine tries to
deliver it for 30 minutes of attempts. An agent whose rollout doesn't finish, or whose spec kagent can't compile, keeps failing this way.
`kubectl get agent` shows its `Ready` condition.

kagent compiles a new revision when an AgentTemplate, Harness, server or model changes,
without changing the Agent's generation. For the moment before kagent updates the Agent's
status, the worker can see the new objects next to the old revision's status. A change that
turns `tokenPassthrough` on, or binds a server or model that sets it, is refused at once. A
change that removes it may let an opening reach the old revision, which still forwards the
token, in that moment. kagent pins a session to the revision it opened on, so every later
message of that session goes to the old revision too. Treat a server or model that ever set
`tokenPassthrough` as one that may have seen the token.

The worker's ClusterRole lets it `get` Agents, AgentTemplates, Harnesses, ModelConfigs and
RemoteMCPServers in every namespace. An object it can't read fails the send, which the
engine retries like any other error. An opening to an agent that doesn't exist goes out, and
kagent fails it. An answer to an open session of a deleted agent goes out, and kagent
delivers it to the revision the session opened on.

A cancel still reaches kagent with the token, and kagent dials the agent's runtime with it
to deliver the cancel (`cancelTask` in `go/core/internal/a2agateway/interactions.go` and
`upstreamAuthInterceptor` in `go/core/internal/a2agateway/runtime.go` at kagent v1.0.1 and
v1.1.0).
The runtime stops the task and starts no turn, so no tool or model call happens. A read of
a task carries the token to kagent too. The worker doesn't check the agent before either.

To fix it, remove `tokenPassthrough` from the server or model, or point the step at an
agent that doesn't reach it. The check doesn't see kagent's install-wide token propagation
setting. See [Tenancy](tenancy.md#what-kagent-does-and-does-not-do).

### The page answers 403 behind a proxy

A click on the inbox page gets 403 with `Kworkflow-Reason: cross_site`, and the server logs
`request from another site refused` with the `Sec-Fetch-Site`, the `Origin` and the `Host`
that it saw. The inbox reads `Sec-Fetch-Site` first. A value other than `same-origin` or
`none` means that another site or a subdomain sent the request, and no proxy setting changes
that. When the browser sent no `Sec-Fetch-Site`, as over plain `http`, the inbox compares
`Origin` with `Host`, and the two differ. Make the proxy pass `Host` on as the browser sent
it, without a port, and serve the inbox over `https`. [The inbox](auth.md#the-inbox) has the
rule.

## Large payloads

By default every step output, decision and input is a payload in Temporal history, and
Temporal fails a payload over 2 MB. Without external storage, the worker keeps a run under
that limit:

- An agent reply over 256 KiB, or a request for input whose JSON is over 256 KiB, fails
  its step with `OutputTooLarge`. `retry.maxAttempts` retries it, because the agent may
  reply with less the next time, and `onFailure: continue` in a `forEach` or `parallel`
  lets the run go on.
- A step whose rendered message, title and body, `data` or `forEach` items come
  to more than 1.5 MiB of JSON fails with `InputTooLarge`. A message that copies a long
  reply several times is the usual cause. An approval gets a third of that, 512 KiB, because
  its task holds the title and the body twice, and a wait's correlation value gets 8 KiB.
- A declared `spec.output` over 1.5 MiB fails the run with `ResultTooLarge`. A run that was
  called or made calls ends without the output instead.
- A run's history holds every step's output, and a run may fill 45 MiB or 46,000 events of it.
  Temporal terminates a run at 50 MiB or 51,200 events. Each attempt of an agent step asks for
  room for its message and for the longest reply, 256 KiB, which count while it runs. One that
  doesn't fit waits for the agents that are running, which often add less.
  Only the timeout of the `forEach` or `parallel` bounds that wait. If the step doesn't fit
  once they are done, the run fails with `RunTooLarge`, also under `onFailure: continue`.

The run's result, which `temporal workflow result` shows, holds each step's status and the
declared `spec.output`. It doesn't hold the steps' outputs. The history has them.

A `waitEvent` step returns only [its share](runtime.md#waiting-for-events) of a burst of events, also with
external storage, and the rest at the stage's next visit. The share is half of what a message may hold, so the
next step can pass the events on. The first event comes back whatever its size, so a message or `spec.output`
that copies what 20 items of a `forEach` returned can still be too large, such as when each has 100 KiB.

An event takes room in the history when it arrives, and twice more in each agent step whose message or
`data` copies it. A loop that returns a full share of 768 KiB each time and hands it to an agent whole has
room for about 20 rounds, and then fails with `RunTooLarge` (`TestTheHistoryHoldsTwentyFullShares`). Pass on the
fields that the agent needs. Only the start of a step checks the history, so in a run near its limit, more than
5 MiB of events, or 5,000 events, that arrive while one step runs can still make Temporal terminate the run.

Expressions read
`steps.<name>.output.data`, which the worker parses from the reply, and `output.replies`, which has the
text and the parsed data of each reply. So a step that passes on another's whole `output` passes the
reply up to four times. Pass the key it needs. After a
[turn for messages](runtime.md#a-message-while-an-agent-works), `text` has every reply, and the 256
KiB limit counts them together.

External storage moves each payload at or over a threshold to an S3 bucket and leaves a
reference of about 500 bytes in history. It turns off the limits on a reply and on a request for
input. A rendered step and `spec.output` may then have just under 2 MiB in place of 1.5 MiB,
because the Temporal SDK refuses either one over 2 MiB, also with external storage. The limit on
the history stays, and references fill it slowly. The threshold
can be at most 262144, the reply cap, so every reply too large for the limits goes to
the bucket. With a larger threshold, every process that reads payloads refuses to start.
External storage covers long agent replies, large events and task memos. It uses Temporal's
[External Storage](https://docs.temporal.io/develop/go/data-handling/external-storage) with
the SDK's S3 driver, which Temporal calls Public Preview.

A webhook source takes bodies up to its `maxBodyBytes`, 1 MiB by default and at most 25 MiB.
GitHub [doesn't deliver a payload over 25 MB](https://docs.github.com/en/webhooks/webhook-events-and-payloads#payload-cap).
A source stored with a higher value before the CRD had this maximum still applies while its value
stays the same, but the gateway takes bodies only up to 25 MiB. The API server refuses a new or
changed value over the maximum.

Raise `maxBodyBytes` only with external storage:

- With external storage, a 5 MiB event starts its run
  (`TestALargeEventStartsItsRunWithExternalStorage`). The gateway has 8 seconds to decode the
  event, run the filters and upload the event. When the server or the bucket is too slow for
  that, the sender gets a 503.
- Without it, Temporal refuses the start of an event near or over 2 MiB, and the sender
  gets a 503 on every try.
- In both cases, the gateway answers 503 when a trigger with `concurrency` would send its lane
  more than [2 MiB](#many-triggers-on-one-source). A correlation mailbox forwards an event over
  1 MiB to the runs that already wait for it, but doesn't keep it for a later one.

Large events also need memory. In a test on a laptop, a push event just under 25 MiB with many
small commits started its run, and the gateway took it in under a second. The test process, which
also held the bucket, reached a heap of about 500 MiB. A 5 MiB event took about 120 MiB. The
chart limits the server and the worker to 512 MiB each, so raise both limits before you accept
events near the maximum.

The server holds a body in memory before it can check the signature over it, so anyone who can
reach a source can make it hold `maxBodyBytes` for each request. Set the value no higher than
the source needs.

Every process that reads payloads needs the same settings. The chart's `externalStorage`
values set them on the controller, worker, server and direct-mode authoring Deployments.
The GitOps authoring server gets neither these settings nor the payload keys, because it
reads only run metadata and failure messages. Without the chart, set these:

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-external-storage-bucket` | `EXTERNAL_STORAGE_BUCKET` | empty | The bucket. Empty keeps every payload in history. |
| `-external-storage-threshold` | `EXTERNAL_STORAGE_THRESHOLD` | `262144` | Size in bytes from which a payload goes to the bucket. At most 262144. |
| `-external-storage-path-style` | `EXTERNAL_STORAGE_PATH_STYLE` | `false` | Address the bucket by path, as self-hosted stores such as MinIO need unless their DNS serves bucket subdomains. |

The AWS SDK reads `AWS_REGION`, `AWS_ENDPOINT_URL_S3` for an S3-compatible store, and
`AWS_ACCESS_KEY_ID` with `AWS_SECRET_ACCESS_KEY`. The credentials need read and write access,
because the driver checks whether an object exists before it uploads.

- **Give the bucket a lifecycle rule.** Temporal never deletes what it stores. Objects live
  under `v0/`, keyed by namespace, workflow and content hash. Expire them only after the
  longest a run can stay open plus the namespace's retention. A schedule reads its stored
  input on every tick for its whole life, so keep the expiry longer than any trigger lives,
  or keep definitions under the threshold.
- **Once on, keep it on.** A process without the bucket fails with `TMPRL1105` on a stored
  payload, so open runs that stored payloads stall and the inbox can't show their tasks. Keep
  the bucket name, because each reference names its bucket.

## Payload encryption

Without encryption, every prompt, agent reply, human answer and event is readable in
Temporal's database and UI. With a key ring, each process encrypts every payload with
AES-256-GCM before it leaves the process. It uses a Temporal payload codec in the shape of
Temporal's [encryption sample](https://github.com/temporalio/samples-go/tree/main/encryption).
An encrypted payload has metadata `encoding: binary/encrypted` and an `encryption-key-id`
that names its key. The ciphertext holds the original payload, encoding included. The codec
runs before external storage, so the bucket holds ciphertext too.

### Turn it on

Turn encryption on in two rollouts, so that every process can decrypt before any process
encrypts. In one rollout, a pod still on the old settings can't read a payload that a new
pod wrote, and an activity that gets one fails.

1. Create a Secret in the release namespace that holds the key ring, without a `current`
   key. Each key is 32 random bytes in base64 under its key ID:

   ```sh
   kubectl -n kworkflow create secret generic payload-keys \
     --from-literal=k2026-11="$(openssl rand -base64 32)"
   ```

2. Set `payloadEncryption.keysSecret: payload-keys` and upgrade the release. The chart
   mounts the Secret on the controller, worker, server and direct-mode authoring
   Deployments, which are every process that reads or writes payloads, and points
   `PAYLOAD_KEYS_DIR` at it. Without `current`, each process decrypts payloads but still
   writes them in plaintext.
3. When every pod runs with the ring, add `current` with the ID of the key that encrypts,
   and restart every Deployment. Kubernetes updates the mounted files, but each process
   reads them only at start.

   ```sh
   kubectl -n kworkflow patch secret payload-keys \
     -p '{"stringData":{"current":"k2026-11"}}'
   kubectl -n kworkflow rollout restart deployment \
     -l 'app.kubernetes.io/instance=kworkflow,app.kubernetes.io/component!=temporal'
   ```

   The selector names the release, here `kworkflow`, and leaves out the quickstart's
   Temporal, which keeps runs only in memory and loses them all when it restarts.

**Versioned worker.** With `worker.versioning.enabled`, the Worker Controller creates the
worker's Deployments, so this `rollout restart` doesn't reach them. A change to the Secret
doesn't change the pod template either, so it makes no new worker version. Restart the
worker pods by deleting them, at this step and at every restart below. Each version's
Deployment recreates its pods, and each new pod reads the ring at start. This hasn't been
tried against the Worker Controller.

```sh
kubectl -n kworkflow delete pod -l app.kubernetes.io/instance=kworkflow,app.kubernetes.io/component=worker
```

Without the chart, give every process that talks to Temporal the same directory:

| Flag | Environment | Default | Meaning |
|---|---|---|---|
| `-payload-keys-dir` | `PAYLOAD_KEYS_DIR` | empty | Directory with one file per key ID and an optional file `current`. Empty leaves payloads unencrypted. |
| `-codec-cors-origin` | `CODEC_CORS_ORIGIN` | empty | Server only. The Temporal UI origin allowed to call `/codec/` from a browser. |
| `-codec-access` | `CODEC_ACCESS` | empty | Server only. Who may use `/codec/`, as `users=alice,bob,groups=oidc:sre`. Empty allows no one. |

A process reads the ring when it starts. It refuses to start if the ring holds no key, if
`current` is empty or names a key that isn't in the ring, or if a key isn't 32 bytes. Its
log says which key it encrypts with, or that it only decrypts. Payloads written before
encryption was on pass through unchanged, so open runs and old histories stay readable.

### Turn it off

Remove `current` from the Secret and restart every Deployment. Each process then writes
payloads in plaintext and still decrypts the payloads it encrypted before. Keep the Secret
and `payloadEncryption.keysSecret` until every encrypted payload has expired, as step 3 of
[Rotate a key](#rotate-a-key) describes.

Removing the key ring makes every payload encrypted with it unreadable, and nothing can
recover them. You remove it when you empty `payloadEncryption.keysSecret`, delete the
Secret, or delete a key that payloads still use. Open runs that hold such payloads stall or
fail, and the inbox and Temporal's UI can't show them.

### Rotate a key

A process encrypts with the new key only after every process can decrypt it, so rotation
takes two restarts:

1. Add the new key to the Secret and leave `current` as it is. Note the pods that run now,
   restart every Deployment, and wait until those pods are gone:

   ```shell
   old=$(kubectl -n kworkflow get pods --field-selector=status.phase=Running \
     -l 'app.kubernetes.io/instance=kworkflow,app.kubernetes.io/component!=temporal' -o name)
   kubectl -n kworkflow rollout restart deployment \
     -l 'app.kubernetes.io/instance=kworkflow,app.kubernetes.io/component!=temporal'
   echo "$old" | xargs -r kubectl -n kworkflow wait --for=delete --timeout=10m
   ```

   `rollout restart` returns at once. `rollout status` returns once the new pods are ready,
   while an old pod can still run for its termination grace period. An old pod can't
   decrypt payloads encrypted with the new key. The selectors leave out the quickstart's
   Temporal, which keeps runs only in memory. The block works in bash and zsh, and with no pods it waits
   for nothing. It lists only Running pods, because a Failed or Evicted pod stays until
   someone deletes it. With a versioned worker, delete the worker pods after `rollout
   restart` and before `wait`.
2. Set `current` to the new key ID and restart again.
3. Keep the old key for the longest a run stays open plus the namespace's retention, and
   as long for objects in the external storage bucket. After that, nothing written with it
   is read again. A schedule keeps the input it was created with, so also keep the old key
   while any trigger created before the rotation exists, or recreate those triggers.

A key ID is a Secret key, so it may hold letters, digits, `-`, `_` and `.`, and `current`
is reserved. Random nonces limit one key to about 4 billion payloads, so rotate well
before that.

### Temporal's UI and CLI

With a key ring, the server serves Temporal's codec endpoints at `/codec/decode` and
`/codec/encode`. A caller signs in the way the inbox accepts, with a static inbox token or
an OIDC ID token from `server.oidc.issuer` for a client in `server.oidc`. The caller
must also be in `server.codecAccess`:

```yaml
server:
  codecAccess:
    users: [alice@example.com]
    groups: ["oidc:sre"]
```

An OIDC group carries `server.oidc.groupsPrefix`, which is `oidc:` by default.

The lists are empty by default and allow no one, so the endpoint answers 403 until you list
someone. Anyone listed can decrypt any payload they send, whatever its tenant, so list only
people who may read every tenant's payloads. The server logs each call as a `codec` line
with the caller, the path and the number of payloads, and each refused call as a `codec
refused` line with the reason. The endpoint serves only POST.

The endpoint decodes only the payloads in the request and has no access to the external
storage bucket. A payload stored in the bucket shows as its storage reference, not its
content. With bucket access, the endpoint would read any object that the server's
credentials reach, for any caller who names that object in a reference.

Temporal's CLI decodes through the endpoint with an inbox token:

```sh
temporal workflow show --workflow-id <id> \
  --codec-endpoint https://kworkflow.example.com/codec \
  --codec-auth "Bearer <inbox token>"
```

With [Temporal TLS](#temporal-tls) on, the CLI also needs its `--tls-*` options to reach the
frontend. The codec endpoint itself never connects to Temporal.

For Temporal's UI, set `server.codecCORSOrigin` to the UI's origin, such as
`https://temporal.example.com`, and give the UI these settings:

```sh
TEMPORAL_CODEC_ENDPOINT=https://kworkflow.example.com/codec
TEMPORAL_CODEC_PASS_ACCESS_TOKEN=true
```

The UI calls the endpoint from the browser, and only over `https`. Temporal's UI 2.36 and
later sends the signed-in person's access token as `Authorization` and their ID token as
`Authorization-Extras`. When `Authorization-Extras` is present, the endpoint authenticates
the caller with that ID token. So the UI must sign people in through `server.oidc.issuer` as
one of the clients in `server.oidc`, the audience the inbox expects. Nobody has tried this against
Temporal's UI yet.

### What stays readable

Temporal can't encrypt what it indexes or routes on. These stay in plaintext in Temporal's
database and UI:

- Workflow IDs, which name the namespace and trigger and end in a hash of the event, such as
  `run/team-a/review/<hash>`.
- Search attributes: `KwNamespace`, `KwWorkflow`, `KwStep`, `KwKind`, `KwDeadline`,
  `KwWaitKey` and `KwAssignees`. `KwWaitKey` is the key a `waitEvent` step waits on and often
  comes from event data. `KwAssignees` holds the user and group names a human task is
  assigned to.
- Workflow and activity type names, task queues, timings, and the messages of failed
  steps and activities.

## Locked sessions

After a failed suspend ([kagent #3312](https://github.com/kagent-dev/kagent/issues/3312)), a
task reads as paused while kagent refuses every answer. On kagent v1.0.0-rc3 the lock
didn't clear when storage recovered. A locked task still refused answers eight minutes
later, and still read as paused 18 hours later. A new session worked normally. The engine
keeps the decision and resends it once a minute until it has tried for 30 minutes. Time
spent waiting for a worker doesn't count, so a decision survives a worker outage of any
length. An outage between attempts, together with any attempt it cuts short, counts as at
most one minute. After 30 minutes of trying the engine fails the step with `SessionLocked`,
and a step with attempts left opens a fresh session and asks again. It first tries for about 4
minutes to cancel the locked task, and goes on without it when the task still reads as paused.
The inbox shows nothing, because the task is decided and closed.

On kagent v1.0.0-rc3 the idle sweep didn't remove a locked session either. Three days after
the lock it still read as paused, and the sweep had removed a healthy session beside it. So
a locked session's snapshot stays in object storage until an operator removes it. Take the
`session` ID from the worker's warnings, described next, and unlock the session with the
reported steps after them.

Each refused answer logs a worker WARN line, `session is locked, answer not delivered yet`, with the
kagent `task` and `session` IDs, and counts in
`kw_kagent_calls_total{method="SendAnswer",reason="SESSION_LOCKED"}`. The chart's
`KworkflowSessionLocked` alert fires on the second refusal in 15 minutes, of any method. Cancelling a locked task hangs
upstream, so the engine caps each cancel attempt at 30 seconds.

kagent v1.1.0 sends the same refusal when a worker drains its runtime for a restart, and
the next send resumes the session on another worker. This refusal counts as
`SESSION_LOCKED`. One doesn't fire the alert, but a rolling restart of the agent workers can
refuse two answers within 15 minutes, and then it fires, and clears within 15 minutes after the resent answers land. A session that kagent is recovering from a crash
refuses the send with a different message. That refusal counts as
`KAGENT_SEND_NOT_ACCEPTED` and doesn't fire the alert. The paragraph on
`sessions.automaticRecovery` below describes how the engine retries it. kagent also sends
the drain refusal in two more cases, so these sends count as `SESSION_LOCKED` and can fire
the alert for a short time. One is a send that completes an admitted automatic recovery
after its revert finishes. The other is a send the runtime rejects with an internal error,
whether or not `sessions.automaticRecovery` is on. kagent v1.0.x refuses that send the
same way.

As of 2026-12-18 no kagent release fixes the lock. The fix,
[kagent #3654](https://github.com/kagent-dev/kagent/pull/3654), is open, and v1.1.0 is the
latest release. One user on #3312
[reports a way out](https://github.com/kagent-dev/kagent/issues/3312#issuecomment-6750655358)
on kagent 1.0.0. Restart the agent's worker so the actor reads `CRASHED`, then call
`RevertSession`, which kagent has shipped since v1.0.0
([#3395](https://github.com/kagent-dev/kagent/pull/3395)). The revert returns the session to
its last snapshot and drops the failed turn. Before the restart the actor stays in
`SUSPENDING` and the revert does nothing. The same user
[found](https://github.com/kagent-dev/kagent/issues/3312#issuecomment-6740687833) that force
delete ([#3530](https://github.com/kagent-dev/kagent/pull/3530)) does not clear the lock. We
have not tested either.

kagent v1.1.0 adds an opt-in `sessions.automaticRecovery`
([#3399](https://github.com/kagent-dev/kagent/pull/3399)) for a send blocked by a suspend
whose worker was lost. It does not claim to fix #3312, and #3654 is still the PR that
does. It covers sends only, not cancel or delete. While kagent recovers, it refuses the
send with `KAGENT_SEND_NOT_ACCEPTED` and state `RECOVERING`. The engine resends the answer
after that refusal, a turn-active conflict or a refusal during a lifecycle operation
(`TestRefusedAnswerIsRetried` in `internal/engine`), first after 5 seconds and then with a
delay that grows to a minute. When the refusals last for the whole 30 minutes, the step
fails with `SessionLocked`, and a step with attempts left opens a fresh session and asks
again (`TestPersistentRefusalOfAnAnswerRetriesTheStep`).

## Flags and environment variables

Each component takes the flags below, and reads each flag's environment variable when the
flag is not on the command line. `TEMPORAL_API_KEY`, `TEMPORAL_DEPLOYMENT_NAME`,
`TEMPORAL_WORKER_BUILD_ID` and the `OTEL_*` and `AWS_*` variables have no flag. A test
generates the table from the code. After you change a flag, run
`go test ./cmd/kworkflow -run TestFlagTable -update`.

<!-- flags:begin -->
| Flag | Environment variable | Default | Components | Description |
|---|---|---|---|---|
| `--actor-jwt-ca` | `ACTOR_JWT_CA_FILE` |  | authoring, authoring-gitops | CA bundle the issuer's certificate chains to |
| `--actor-jwt-issuer` | `ACTOR_JWT_ISSUER` |  | authoring, authoring-gitops | OIDC issuer of the actor JWT kagent's gateway sends, such as https://idp.ate-system.svc |
| `--agent-tokens` | `AGENT_TOKENS_FILE` |  | authoring, authoring-gitops | JSON file mapping bearer tokens to agent names. Development only |
| `--approval-deadline` | `APPROVAL_DEADLINE` | `72h0m0s` | authoring | Time the approvers have before a trigger stays suspended |
| `--approvers` | `APPROVERS` |  | authoring | Who sets triggers live and adds tools, as users=alice,bob,groups=sre |
| `--auto-approve` | `AUTO_APPROVE` | `false` | authoring | Land a workflow change with its trigger live and no approval. Only with the chart's admission policy, whose lists of agents and event sources approve in advance. The server refuses every change when that policy is missing or doesn't enforce |
| `--caller` | `CALLER` |  | tools | Username of the only ServiceAccount that may have tools called, the worker's, such as system:serviceaccount:kworkflow:kworkflow-worker |
| `--chat-bridges` | `CHAT_BRIDGES` |  | worker | Comma-separated service=URL pairs of the chat bridges that the worker calls, such as slack=http://kworkflow-slack:8080. Empty runs no chat threads |
| `--chat-caller` | `CHAT_CALLER` |  | slack | Username of the only ServiceAccount that may call the bridge, the worker's, such as system:serviceaccount:kworkflow:kworkflow-worker |
| `--chat-token-file` | `CHAT_TOKEN_FILE` |  | worker | File holding the worker's bearer token for the bridges, such as a projected ServiceAccount token. Read on every call |
| `--codec-access` | `CODEC_ACCESS` |  | server | Who may decrypt payloads at /codec/, as users=alice,bob,groups=sre. Empty allows no one |
| `--codec-cors-origin` | `CODEC_CORS_ORIGIN` |  | server | Origin of the Temporal UI that may call the codec endpoint from a browser, such as https://temporal.example.com |
| `--connect-by-email` | `CONNECT_BY_EMAIL` | `false` | server | Let the Slack bridge connect a Slack account that no Person lists to the pushed Person whose address Slack confirms for it. Needs --scim-tokens |
| `--connect-link-url` | `CONNECT_LINK_URL` |  | server | Let the Slack bridge give a person a link that adds their Slack account to the Person that their sign-in finds. The link opens the inbox at this address, such as https://inbox.example.com. Needs --oidc-issuer. Empty gives no link |
| `--event-namespaces` | `EVENT_NAMESPACES` |  | server | Comma-separated namespaces whose nats and kafka EventSources the server consumes, and whose EventSources, WorkflowTriggers and Workflows it watches. Empty watches every namespace, which needs list and watch on all three across the cluster |
| `--event-token-audience` | `EVENT_TOKEN_AUDIENCE` | `kworkflow` | server | Audience a Kubernetes token must carry to send to a direct or alertmanager source |
| `--external-storage-bucket` | `EXTERNAL_STORAGE_BUCKET` |  | controller, worker, server, authoring, authoring-gitops | S3 bucket for payloads too large for workflow history. Unset keeps every payload in history. The AWS SDK reads the endpoint, region and credentials from AWS_* variables |
| `--external-storage-path-style` | `EXTERNAL_STORAGE_PATH_STYLE` | `false` | controller, worker, server, authoring, authoring-gitops | Address the bucket by path, as self-hosted stores such as MinIO need |
| `--external-storage-threshold` | `EXTERNAL_STORAGE_THRESHOLD` | `262144` | controller, worker, server, authoring, authoring-gitops | Size in bytes from which a payload goes to the bucket. At most 262144 |
| `--f` | `COMPILE_FILE` |  | compile | YAML file to compile, or - for standard input. Repeat it for more files |
| `--github-api` | `GITHUB_API_URL` | `https://api.github.com/` | authoring-gitops | GitHub REST API base URL |
| `--github-branch` | `GITHUB_BRANCH` | `main` | authoring-gitops | Branch the pull requests target |
| `--github-dir` | `GITHUB_DIR` |  | authoring-gitops | Directory in the repository that holds one file per watch, and tools/ under it one per tool |
| `--github-repo` | `GITHUB_REPO` |  | authoring-gitops | Repository the pull requests go to, as owner/name |
| `--github-token-file` | `GITHUB_TOKEN_FILE` |  | authoring-gitops | File holding the GitHub token, read on every request |
| `--inbox-token` | `INBOX_TOKEN_FILE` |  | slack | File holding the bridge's inbox bearer token, such as a projected ServiceAccount token. Read on every call |
| `--inbox-token-audience` | `INBOX_TOKEN_AUDIENCE` |  | server | Audience a Kubernetes ServiceAccount token must carry for the inbox to accept it, such as kworkflow-inbox. A ServiceAccount may only act for a person it may impersonate. Empty accepts no ServiceAccount token |
| `--inbox-tokens` | `INBOX_TOKENS_FILE` |  | server | JSON file mapping inbox tokens to identities |
| `--inbox-url` | `INBOX_URL` |  | slack | Base URL of the inbox API the bridge calls, such as http://kworkflow-server:8080 |
| `--inbox-url` | `INBOX_URL` |  | worker | Inbox link for notifications |
| `--invoker-service-account` | `INVOKER_SERVICE_ACCOUNT` |  | worker | ServiceAccount in each run's namespace to call kagent as, through the TokenRequest API. Empty calls every namespace's agents as the worker |
| `--kagent-grpc` | `KAGENT_GRPC_ADDR` | `kagent-controller.kagent.svc:8083` | authoring, authoring-gitops | kagent gRPC address that resolves an actor JWT to its Agent |
| `--kagent-token-audience` | `KAGENT_TOKEN_AUDIENCE` | `kagent-invocation` | worker | Audience of the tokens minted for the invoker ServiceAccount |
| `--kagent-token-file` | `KAGENT_TOKEN_FILE` |  | worker | File holding the kagent bearer token. With a token, the worker reads each agent from the Kubernetes API before it calls it |
| `--kagent-url` | `KAGENT_URL` | `http://kagent-controller.kagent.svc:8083` | worker | kagent gateway URL |
| `--kagent-user-id` | `KAGENT_USER_ID` |  | worker | X-User-Id to send. Only insecure-mode kagent trusts it; development only |
| `--leader-election-id` | `LEADER_ELECTION_ID` | `kworkflow-controller` | controller | Name of the Lease that lets one controller reconcile at a time. Give each release in a namespace its own |
| `--leader-election-namespace` | `LEADER_ELECTION_NAMESPACE` |  | controller | Namespace of the Lease that lets one controller reconcile at a time. Empty uses the pod's namespace, so a controller outside a cluster must set it |
| `--listen` | `LISTEN` | `:8080` | server, authoring, authoring-gitops, tools | Listen address |
| `--listen` | `LISTEN` | `:8080` | slack | Listen address for the worker's calls |
| `--mapped-systems` | `MAPPED_SYSTEMS` |  | controller | Comma-separated systems the inbox knows people's accounts in without a Person record, such as github. githubID counts as github. A trigger whose source names initiators in a system that neither this nor a Person record names reports SeparationOfDutiesUnenforced |
| `--max-concurrent-activities` | `MAX_CONCURRENT_ACTIVITIES` | `0` | worker | Activities each worker pod runs at once, which bounds calls to kagent in flight across runs, not open sessions. 0 keeps the Temporal SDK's default |
| `--max-triggers-per-agent` | `MAX_TRIGGERS_PER_AGENT` | `20` | authoring | With --auto-approve, the most live triggers one agent may author |
| `--metrics-addr` | `METRICS_ADDR` | `:9090` | controller, worker, server, authoring, authoring-gitops, slack, tools | Address for /metrics, /healthz and /readyz |
| `--min-schedule-interval` | `MIN_SCHEDULE_INTERVAL` | `5m0s` | authoring | With --auto-approve, the shortest time between two fires of an authored trigger, with all its schedules measured together |
| `--n` | `COMPILE_NAMESPACE` |  | compile | Namespace of each object that names none, or default when unset. An object that names another fails, as kubectl create -n refuses it. The digest depends on it |
| `--namespace` | `AUTHORING_NAMESPACE` |  | authoring, authoring-gitops | Namespace every authored object lands in |
| `--namespace` | `AUTHORING_NAMESPACE` |  | worker | Namespace every authored object lands in. Set it when direct-mode authoring is on. The worker then runs the approvals, and only those for this namespace. Without it, the worker fails every approval, and none reaches the inbox |
| `--notify-webhook` | `NOTIFY_WEBHOOK_URL` |  | worker | Slack-compatible webhook for new human tasks |
| `--oidc-account-claims` | `OIDC_ACCOUNT_CLAIMS` |  | server | Comma-separated system=claim pairs naming the ID token claim that holds a person's account in each system, such as github=github_login,githubID=github_id. githubID is the numeric GitHub user ID, which stays when a person renames their login. separationOfDuties: excludeInitiator needs the system a run's initiator is in |
| `--oidc-ca-file` | `OIDC_CA_FILE` |  | server | CA bundle the issuer's certificate chains to. Empty uses the system roots |
| `--oidc-client-id` | `OIDC_CLIENT_ID` |  | server | Comma-separated clients of the issuer. The inbox accepts an ID token whose audience is one of them |
| `--oidc-groups-claim` | `OIDC_GROUPS_CLAIM` | `groups` | server | ID token claim that lists the person's groups |
| `--oidc-groups-prefix` | `OIDC_GROUPS_PREFIX` |  | server | Prefix added to each group, as the Kubernetes API server's --oidc-groups-prefix. Empty adds oidc:, and - adds none |
| `--oidc-issuer` | `OIDC_ISSUER` |  | server | OIDC issuer whose ID tokens the inbox accepts. Empty accepts only --inbox-tokens |
| `--oidc-username-claim` | `OIDC_USERNAME_CLAIM` | `email` | server | ID token claim that names the person |
| `--oidc-username-prefix` | `OIDC_USERNAME_PREFIX` |  | server | Prefix added to the username, as the Kubernetes API server's --oidc-username-prefix. Empty adds the issuer and # unless the claim is email, and - adds none |
| `--payload-keys-dir` | `PAYLOAD_KEYS_DIR` |  | controller, worker, server, authoring, authoring-gitops | Directory holding the payload encryption key ring, such as a mounted Secret. Empty leaves payloads unencrypted |
| `--people-namespace` | `PEOPLE_NAMESPACE` |  | controller, server | Namespace of the Person records. The chart sets the release namespace. The process stops when the API server doesn't serve the Person kind |
| `--response-keys-dir` | `RESPONSE_KEYS_DIR` |  | worker | Directory of PEM Ed25519 public keys, such as a mounted ConfigMap. A human task accepts only responses the inbox signed with one of them. Read at start |
| `--response-signing-key` | `RESPONSE_SIGNING_KEY_FILE` |  | server | PEM PKCS #8 Ed25519 private key the inbox signs each response with, such as a mounted Secret. Read at start |
| `--scim-source` | `SCIM_SOURCE` | `scim` | server | Name of the identity provider that pushes, the scim.source of each Person it writes |
| `--scim-tokens` | `SCIM_TOKENS_FILE` |  | server | File of bearer tokens, one a line, that an identity provider pushes people to /scim/v2/ with. Needs --oidc-issuer and --oidc-username-claim sub. Empty serves no SCIM |
| `--session-idle-budget` | `SESSION_IDLE_BUDGET` | `0s` | controller, server, authoring, authoring-gitops, compile | Longest an agent step waits for a person. Keep it under kagent's sessions.idleTtl. 0 means 144h, under kagent's 7-day default |
| `--slack-app-token` | `SLACK_APP_TOKEN_FILE` |  | slack | File holding the Slack app's app-level token with connections:write, xapp-. Set it for Socket Mode, and leave out --slack-signing-secret |
| `--slack-bot-token` | `SLACK_BOT_TOKEN_FILE` |  | slack | File holding the Slack app's bot token, xoxb- |
| `--slack-config` | `SLACK_CONFIG_FILE` |  | slack | JSON file mapping runs to channels and channels to agents |
| `--slack-requests-listen` | `SLACK_REQUESTS_LISTEN` | `:8081` | slack | Listen address for Slack's requests in webhook mode, which Slack sends to the path /slack/events |
| `--slack-signing-secret` | `SLACK_SIGNING_SECRET_FILE` |  | slack | File holding the Slack app's signing secret. Set it for webhook mode, and leave out --slack-app-token. Read on every request |
| `--sticky-cache-size` | `STICKY_CACHE_SIZE` | `0` | worker | Open workflows the worker keeps in memory between their workflow tasks. Each open human task is two: the task and the run or approval that waits on it. A workflow not kept replays its history at its next task. The SDK keeps one fewer than the size, so 1 keeps none. 0 keeps the Temporal SDK's default of 10000 |
| `--temporal-address` | `TEMPORAL_ADDRESS` | `localhost:7233` | controller, worker, server, authoring, authoring-gitops | Temporal frontend address |
| `--temporal-namespace` | `TEMPORAL_NAMESPACE` | `kworkflow` | controller, worker, server, authoring, authoring-gitops | Temporal namespace |
| `--temporal-tls` | `TEMPORAL_TLS` | `false` | controller, worker, server, authoring, authoring-gitops | Connect to Temporal over TLS, trusting the system roots. Any other --temporal-tls-* flag, or TEMPORAL_API_KEY, turns TLS on as well |
| `--temporal-tls-ca-path` | `TEMPORAL_TLS_SERVER_CA_CERT_PATH` |  | controller, worker, server, authoring, authoring-gitops | PEM file of the CA that signed Temporal's certificate, trusted in place of the system roots |
| `--temporal-tls-cert-path` | `TEMPORAL_TLS_CLIENT_CERT_PATH` |  | controller, worker, server, authoring, authoring-gitops | PEM client certificate for mutual TLS. It and the key are read again at each new connection, so a rotated pair takes effect without a restart |
| `--temporal-tls-key-path` | `TEMPORAL_TLS_CLIENT_KEY_PATH` |  | controller, worker, server, authoring, authoring-gitops | PEM private key of --temporal-tls-cert-path |
| `--temporal-tls-server-name` | `TEMPORAL_TLS_SERVER_NAME` |  | controller, worker, server, authoring, authoring-gitops | Name to verify Temporal's certificate against. Empty means the host in --temporal-address |
| `--tenancy` | `TENANCY` | `false` | server | Treat the namespaces in --event-namespaces as tenants: the runs list shows only namespaces whose Workflows the caller may get |
| `--tool-hosts` | `TOOL_HOSTS` |  | authoring, authoring-gitops | Comma-separated hosts an authored RemoteMCPServer may reach |
| `--tool-servers` | `TOOL_SERVERS_FILE` |  | tools | JSON file that lists the RemoteMCPServers open to steps, each with its URL, its tools and the Secrets of its headers. Read on every call |
<!-- flags:end -->
