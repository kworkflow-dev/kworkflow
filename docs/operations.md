# Operating kworkflow

Reference for deploying, Temporal TLS, response signing, who can decide tasks through
Temporal, sizing the worker, releases, compiling in CI, upgrading, metrics, logs, traces,
diagnosing a failed run, large payloads, payload encryption and locked sessions.

## Deploying

The chart `oci://ghcr.io/kworkflow-dev/charts/kworkflow` lists every setting in
[`values.yaml`](../charts/kworkflow/values.yaml): the Temporal address and namespace, the
kagent URL and token audience, the audience of senders' tokens, an OTLP endpoint, image
pull secrets, a node selector, resources, and the namespaces where the server may read
Secrets. `podMonitor`, `prometheusRule`, `dashboards` and `externalStorage` are off by default. The PodMonitor sets the job label from
the pods' `app.kubernetes.io/name`, so the alerts and dashboards select
`job="kworkflow"` whatever the release or namespace is named.

- **kagent auth.** The worker authenticates to kagent with a projected ServiceAccount token.
  Set `config.server.auth.serviceAccount.authority: kubernetes` in kagent's Helm values.
- **Release name.** Name the release `kworkflow` and keep that name. The chart names
  objects after the release, and kagent binds a session to the worker ServiceAccount's UID,
  so a new release name orphans the sessions of open runs.
- **Response signing key.** Create the inbox's key and list its public half before you
  install. See [Response signing](#response-signing).
- **CRDs.** Helm installs the CRDs in `crds/` but never upgrades them. With Flux, set
  `install.crds: CreateReplace` and `upgrade.crds: CreateReplace` on the HelmRelease.
  After a CRD upgrade that adds `stages`, roll out the controller and the worker before you
  apply a Workflow with stages. An older controller compiles it to a run with no steps. A
  worker without stage support refuses the run's definition version 2.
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

## Quickstart

`quickstart.enabled` is for trying kworkflow on a test cluster, as
[the README](../README.md#quickstart) shows. It is off by default. With it on, the chart:

- Runs a Temporal dev server, `temporal server start-dev` from `quickstart.temporalImage`,
  as the Deployment and Service `<release>-temporal`, and points every process at it in place
  of `temporal.address`. The dev server keeps its state in memory, so a restart of its pod
  loses every run, open or finished, and every schedule and open task. It registers
  kworkflow's search attributes at start, so after it restarts, new runs and the inbox work
  without a restart of the worker.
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
`temporal.apiKey` set, because the dev server takes only plaintext.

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
- Create the response signing key yourself and list its public key, as
  [Response signing](#response-signing) describes.
- Sign people in to the inbox with OIDC, `server.oidc`, rather than a static token, or
  manage the tokens Secret yourself.

Turning `quickstart.enabled` off on an existing release deletes the dev server with every
run in it, the demo Workflow and both Secrets.

## Temporal TLS

Every process connects to Temporal in plaintext unless you set one of the values below. An
upgrade that leaves them unset connects as before. Anything that reaches a plaintext frontend
can read every tenant's runs and decide any task. See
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

**When to raise the limit.** The sticky cache bounds the worker's memory, not the number of
open tasks. With the default cache, memory stops growing past about 5,000 open human tasks
per worker pod, and the default 512 MiB limit holds that full cache under `GOMEMLIMIT`. A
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

**When to add replicas.** `worker.replicas` runs more worker pods. Each pod has its own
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

## Releases and versions

[release-please](https://github.com/googleapis/release-please) cuts releases from the
Conventional Commits on `main`. It keeps a release PR open with the next version, a
`CHANGELOG.md` entry, and the chart's `version` and `appVersion`. Before 1.0.0, a `feat` or a
breaking change (`!`) bumps the minor version, and a `fix` bumps the patch. Merging the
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
ok workflow/kagent/review-loop digest=sha256:ce69a4417bd391ec1d907a5251799e4b228732c9396910cc6fc9418fc9857552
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

## Upgrading

Runs wait days on people, so every upgrade meets open runs. A new worker replays an open
run's history before it continues the run, so new workflow code must replay what the old
code recorded.

**The oldest version to upgrade from.** Releases after 0.27.0 support an upgrade only from
0.22.0 or later. An older install first upgrades to 0.27.0, as
[that release's notes](https://github.com/kworkflow-dev/kworkflow/blob/v0.27.0/docs/operations.md#upgrading)
describe, and runs it for at least a day after the last old server pod stops. An install that
moved from an older version to 0.22.0 or later within the last day waits out that day too.

Some of those older releases started each event's dispatch as `EventDispatch_v1`, which the
worker no longer has. If a dispatch of that type is still open, the worker fails each of its
workflow tasks, and its remaining runs never start. The worker in 0.27.0 still finishes
them, and each start or delivery stops retrying after 24 hours. Before you upgrade further,
check that this lists nothing in each Temporal namespace the old release used:

```shell
temporal workflow list --namespace <namespace> \
  --query "WorkflowType = 'EventDispatch_v1' AND ExecutionStatus = 'Running'"
```

**The patch rule.** A change that makes the interpreter issue different commands for a
history it already recorded goes behind `workflow.GetVersion` or into a new workflow type.
That covers a new activity, timer or child workflow, or the same ones in another order. Two
CI tests enforce the rule. `TestReplayRecordedHistories` replays histories recorded by
earlier releases. `TestUpgradeWithInFlightRuns` parks runs on the last release's worker and
finishes them on the current code. A change that fails either test leaves open runs stuck
on a failed workflow task. A rollback is an upgrade too, so the old code must replay what
the new code recorded.

**Gates and rollback.** A `workflow.GetVersion` gate records a marker when a run first
reaches it on the new code, and the run takes the new branch. The old code skips that
marker and the search attribute update after it, so a run that recorded a gate replays on
the old code until its first command that the old code doesn't issue, such as the new
branch's timer or activity. There the workflow task fails with
`[TMPRL1100] nondeterministic workflow`, and the run waits, still open, until a worker that
knows the gate returns. This follows the Temporal Go SDK's replay check (v1.53.0,
`matchReplayWithHistory`). A dev server showed it: histories recorded on the `forEach`
path's gate failed to replay on code without the gate, with `a matching Timer command was
expected`. A run that never reached the gate replays on either code.
So does a run whose new branch issues the same commands as the old one. A rollback after a
release that adds a gate is therefore safe only for the runs that never took the gate's
new branch. Before you roll back, list the runs that did with the `TemporalChangeVersion`
search attribute, which holds `<change ID>-<version>` for each gate a run recorded, for
example `temporal workflow list --query 'TemporalChangeVersion = "foreach-timeout-subscribes-1"'`.
Either wait for those runs to finish, or reset each one with `temporal workflow reset` to
a workflow task before the gate. A reset run takes the old branch and loses what it did
after that point, including a decision a person made. To find the gates a release adds,
compare the `workflow.GetVersion` calls in `internal/engine` between the two releases.

**Activities may change freely.** Replay reads an activity's result from history and never
runs it, so what an activity does can change between releases without a version guard.

**Messages and rollback.** A worker older than run messages has no handler for the
`message` update, so it can't replay a run that accepted one. A rollback to such a worker
fails each workflow task of those runs as nondeterministic. They wait that way until a
current worker returns. Runs that took no message replay on either worker.

**Tool approvals and rollback.** `deleteTool`, and an `applyTool` that replaces a waiting
tool, send the tool approval a `withdraw` update. A worker from a release before the update
rejects it, and the server then terminates the approval, as the earlier server did. So the
new authoring server works beside old workers during a rollout, as
`TestDeleteToolWithAnOldWorker` shows. A terminate doesn't stop a tool write that the old
worker already started, so the server first waits for such a write, as
`TestDeleteToolDuringAnOldWorkersWriteLeavesNoTool` shows. It also waits for a write you
paused with `temporal activity pause` until the attempt stops, as
`TestDeleteToolDuringAPausedOldWorkersWriteLeavesNoTool` shows. When it can't read the
approval from Temporal, it waits too, as
`TestDeleteToolThatCantReadAnOldWorkersApprovalLeavesNoTool` shows. If it still can't read
the approval after a minute, it answers that it couldn't check whether the tool is being
written, and logs the error, as `TestADeleteToolThatCantDescribeAnOldWorkersApprovalSaysSo`
shows. Check that the authoring server may call `DescribeWorkflow`. Two writes still land
after `deleteTool` answers `deleted`, as they could on the earlier release. One is a write
that starts between that check and the terminate. The other is a write whose attempt timed
out after its request reached the API server, while the next attempt waits to retry. A deleted tool can come back until every worker runs the new release. Each
release replays the other's open approvals, as
`TestToolApprovalReplaysAcrossTheWithdrawUpdate` shows. The older worker can't replay a run
that accepted a withdrawal. No open run holds one, because the approval closes in the
workflow task that accepts it, even while it checks the namespace, as
`TestAWithdrawnToolApprovalClosesAtOnce` and
`TestAWithdrawalDuringCheckNamespaceClosesTheApproval` show. So a rollback needs no cleanup.

**Answers through a bridge.** The inbox signs a response that a bridge sends for a person
with the bridge as `via`. A worker from before `via` drops the field and refuses the
response, because the signature no longer verifies. Upgrade the workers before a bridge
answers. `TestRespond` shows that the signature doesn't verify once `via` is cleared, as an
older worker reads it.

**The controller's Lease.** A release's controllers elect a leader through the Lease
`<release>-controller`, and only the leader reconciles. In an upgrade between releases that
both elect, the new controller waits until the old one stops and releases the Lease
(`TestOneControllerReconcilesAtATime`). The first upgrade to a release that elects has no such
wait, because the old controller takes no Lease. Both controllers reconcile until the old pod
exits, as old and new controllers did in every rollout before. While they overlap, they can
leave a deleted trigger's schedule in Temporal, delete or pause a live one, or roll a schedule
back to an older definition when the old controller's update lands after the new one's. If
the new controller can't read a Workflow while the old one can, the two rewrite the
trigger's `Compiled` condition at most once a minute
(`TestAControllerThatCantReadTheWorkflowDoesntFightOneThatCan`). The chart's
`maxSurge: 0` creates the new pod only once the old one is terminating. No test shows that this
order removes the overlap. To remove it, scale `<release>-controller` to 0 replicas
and wait for its pod to exit before you upgrade. Schedules keep firing while no controller
runs.

**Upgrading from kagent-workflows 0.21 to kworkflow 0.22.** The product is now named
kworkflow, and the chart is `oci://ghcr.io/kworkflow-dev/charts/kworkflow`. For an existing
install:

- The `--temporal-namespace` and `--event-token-audience` defaults are now `kworkflow`. To
  keep the runs and schedules in Temporal namespace `kagent-workflows` and accept sender
  tokens minted for audience `kagent-workflows`, set `temporal.namespace` and
  `server.eventTokenAudience` to `kagent-workflows`. The dashboards' Temporal panels and
  the `KworkflowTaskQueueBacklog` alert select the namespace `temporal.namespace` sets.
- The pods' `app.kubernetes.io/name` label is now `kworkflow`, and a Deployment's selector
  can't change, so `helm upgrade` from the old chart fails. Delete the release's
  Deployments first, or `helm uninstall` the old release and then install a new one. Don't
  run both releases at once, because their workers and servers would share the same Temporal
  task queues. Uninstalling keeps the CRDs, the Workflows and triggers under them, and the
  runs and schedules in Temporal. The versioning step below belongs to the uninstall path
  only. When you delete the Deployments and upgrade the release instead, the
  WorkerDeployment stays, and no one has tried that path on a cluster. With
  `worker.versioning.enabled` and the uninstall path, first run `helm upgrade` on the old
  release with the 0.21.0 chart and `--reuse-values`, and set
  `worker.versioning.enabled=false`. The new chart can't upgrade the old release. Wait for its
  WorkerDeployment to go, as **Turning it off** below describes, then uninstall the release.
  Uninstalling first also removes the Temporal proxy that the WorkerDeployment's finalizer
  needs, so with `temporal.proxy.enabled` the WorkerDeployment stays Terminating. Update
  NetworkPolicies that select the old label, and queries on `job="kagent-workflows"`.
- The authoring server accepts only actor JWTs for the audience `kworkflow-authoring`. Edit
  each kagent RemoteMCPServer that points at it to name `kworkflow-authoring` in place of
  `kagent-workflows-authoring` in `actorJwt.audiences`.
- Alerts are named `Kworkflow*` in place of `KagentWorkflows*`. Update routes and silences
  that match on `alertname`.

**Upgrading to the `kworkflow.dev` API group.** This release moves the API group from
`kworkflows.dev` to `kworkflow.dev`, so reapply every object under
`apiVersion: kworkflow.dev/v1alpha1`, and rename each `kworkflows.dev/` label and annotation
to `kworkflow.dev/`. Deleting the old CRDs deletes the objects left under them, and an old
WorkflowTrigger with a schedule waits on its `kworkflows.dev/schedules` finalizer until you
remove it.

**Stage and transition caps.** A Workflow may have at most 200 stages, and a stage at most
50 transitions in `next`. The API server refuses a Workflow over either cap. The compiler
refuses one already stored, with `next has N transitions, and a stage may have at most 50`,
so no new run of it starts. Before you upgrade, join the `when`s of adjacent transitions that
go to the same stage with `||` until each stage has 50 or fewer. `next` takes the first match,
so joining transitions that aren't adjacent can change which stage a run goes to. The stage cap breaks nothing that
compiled before, because 201 stages already went over the history budget.

**Bounds on correlation keys and trigger sources.** An EventSource's `correlation.keys` may
hold at most 64 keys, and a WorkflowTrigger at most 50 `sources`. The API server refuses a
new object over either bound. An object stored over a bound keeps working. An update that
leaves the list alone succeeds. An update that changes the list fails with `Too many`
until the list is at or under the bound, even if it only renames one entry.

**Retries in the stage history budget.** The compiler now counts 40 history events for
each attempt that a stage's agent step may make under `retry.maxAttempts`, where it counted
40 for each visit. A graph that compiled before may now fail with `the stages may add about
N events to a run's history`. A `forEach` stage whose agent step sets `retry.maxAttempts`
of 2 or more always fails, because one visit counts 200 items of 2 attempts at 40 events
each, 16,000 events in all. Lower `retry.maxAttempts` or `maxVisits` until the graph compiles.

**Upgrading to response signing.** Create the key and list its public half before the
upgrade, as [Create the key](#create-the-key) shows. Tasks opened before the upgrade need
nothing more, because the upgraded inbox signs answers to them as it does to new ones. While
the server and the worker roll, an answer is never lost and never accepted unsigned:

- **A new worker and the old server.** The worker refuses the old server's unsigned answer,
  and the old inbox answers 503 `temporarily unavailable`. The task stays open, and the
  person answers again once the new server is up.
- **A new server and the old worker.** The old worker ignores the signature and accepts the
  answer as before.

The chart rolls both in one upgrade, so the 503s last at most as long as the rollout.

**Unversioned, the default.** The worker is a Deployment. A rolling update replaces the
pod, and each open run continues on the new code at its next workflow task. For a moment
both pods take tasks, so only the patch rule protects open runs.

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
  their next workflow task. `TestUpgradeWithInFlightRuns` covers this move when its old
  worker predates versioning. Since v0.7.0 it builds a versioned old worker by default. To
  test the move again, build the old worker from v0.6.1 as
  [test/e2e/README.md](../test/e2e/README.md) describes.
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
  days. AutoUpgrade with the patch rule moves runs forward instead.
- **Without the controller.** Anything that sets both variables gets a versioned worker and
  must make each version current itself.

### Approval marks and pins

Direct-mode authoring writes `kworkflow.dev/approval-gated` on every Workflow it applies,
and a live trigger runs a marked Workflow only when its `kworkflow.dev/approved-workflow`
annotation names the Workflow's version. See
[The gate in direct mode](agent-authored-workflows.md#the-gate-in-direct-mode). Workflows
that agents applied through releases up to 0.14 have no mark, so they keep running as they
did, and a `kubectl` edit of one runs under its live trigger as before. The first apply an
agent makes to such a watch, changed or not, marks the Workflow and asks for approval. To
gate the Workflows in a namespace at once, pin each live authored trigger to the version it
runs, then mark each Workflow. Check that the versions in place are the approved ones
first.

```sh
ns=<namespace>
kubectl -n "$ns" get workflowtriggers -l kworkflow.dev/authored-by -o json |
  jq -r '.items[] | select(.spec.suspend != true and (.metadata.annotations["kworkflow.dev/approved-workflow"] // null) == null) | .metadata.name' |
  while read -r name; do
    version=$(kubectl -n "$ns" get workflow "$name" -o jsonpath='{.metadata.uid}/{.metadata.generation}') || continue
    kubectl -n "$ns" annotate workflowtrigger "$name" "kworkflow.dev/approved-workflow=$version"
  done
kubectl -n "$ns" annotate workflows -l kworkflow.dev/authored-by kworkflow.dev/approval-gated=true
```

Don't run it in a namespace that GitOps mode lands in. Flux applies merged files without the
mark, and a marked Workflow refuses the version Flux changes it to until a trigger is pinned
to it. To take an agent's Workflow over, remove its mark. The agent's next apply marks it
again. To keep the name, remove the `kworkflow.dev/authored-by` label from both the Workflow
and its trigger, or delete both.

A release after 0.27 also checks that label. A live trigger that carries it runs only a
Workflow with the same value, so a trigger stops at the upgrade if a person took over its
Workflow and left the label on the trigger. Its `Compiled` condition says so. This command
lists the live authored triggers whose Workflow has another author, or none:

```sh
ns=<namespace>
kubectl -n "$ns" get workflowtriggers -l kworkflow.dev/authored-by -o json |
  jq -r '.items[] | select(.spec.suspend != true) | [.metadata.name, .spec.workflowRef.name, .metadata.labels["kworkflow.dev/authored-by"]] | @tsv' |
  while IFS="$(printf '\t')" read -r trigger workflow agent; do
    author=$(kubectl -n "$ns" get workflow "$workflow" -o jsonpath='{.metadata.labels.kworkflow\.dev/authored-by}') || continue
    [ "$author" = "$agent" ] || echo "$trigger"
  done
```

To keep such a trigger, check that its Workflow is the one you want it to run, then remove
the trigger's label:

```sh
kubectl -n "$ns" label workflowtrigger <trigger> kworkflow.dev/authored-by-
```

The server applies the mark twice, once under the field manager it uses for everything it
writes and once under a manager of its own. A server-side apply removes a field only when
no manager applies it any more, so an apply that omits the mark leaves it in place. An
authoring pod from a release up to 0.14 can run beside this release during a rolling
update, or after a rollback of the authoring release alone. It applies without the mark,
under the same manager as this release, and the Workflow stays marked. Its new content then
runs under no trigger until a person approves it for one. The second write carries the
Workflow's UID, so it never creates a Workflow of its own if a delete removed the one just
written. An admin's `kubectl annotate` that removes the mark removes it from both managers,
which is how a Workflow is taken over.

An approval open across the upgrade can't be carried out, because the new server checks the
trigger's spec and the Workflow's version against a request that doesn't carry them. A
decision on it sets the trigger's `Approved` condition to `False` with reason `Superseded`,
and the agent's `listMine` says to apply again. A decision whose settling activity was
retrying through an API server outage at the upgrade fails outright, because the activity's
arguments changed. Once its approval has failed, `listMine` reports the watch `rejected`
with the failure's message, and the agent should apply it again. To spare approvers a decision
that does nothing, have each agent apply its waiting watches again after the upgrade, or
terminate the open approvals, whose Temporal workflow IDs are `approve/<namespace>/<name>`.

### Approvals on the worker

**Breaking.** Since this release, the worker runs the direct-mode approvals,
`TriggerApproval_v1` and `ToolApproval_v1`, and carries out each decision. The authoring
server runs no Temporal worker. With `authoring.enabled`, the chart passes the worker
`AUTHORING_NAMESPACE` and binds it a Role in `authoring.namespace`. The Role lets it read
Workflows, patch WorkflowTriggers and their status, and create and patch
`RemoteMCPServer`s.

**Set `authoring.policy.enabled`.** The chart refuses `authoring.enabled` without it. The
admission policy limits the authoring server and the worker to objects an agent authored.
Without it, the worker's Role would let it set a person's trigger live or create any
`RemoteMCPServer` in the namespace. The policy needs Kubernetes 1.30 or later. The chart
also refuses `authoring.enabled` without `worker.enabled`.

Outside the chart, start the worker with `--namespace` set to the authoring namespace. A
worker without it fails every approval's workflow task, so nothing reaches the inbox. So
does a worker of an earlier release, while a rollout or worker versioning still sends it the
approvals. Once an approval's workflow task has failed twice, the authoring server logs `the
worker fails the approval's workflow task`, and `listMine` tells the agent that a rollout
may be the cause and that the operator should otherwise check `--namespace`. A healthy
worker restart can fail a task too, so the count is a hint, not a diagnosis. The worker
runs an approval only in the namespace `--namespace` names. A worker whose `--namespace`
names another namespace fails each approval at once, before it opens a task in
the inbox, so no attempt count climbs. `listMine` then reports the watch or tool `rejected`,
with a message that names both namespaces.

The worker writes only what the admission policy allows. When the policy refuses a
decision, as when it stopped allowing an event source after the agent applied the watch,
the approval fails at once instead of retrying. The trigger stays suspended with
`Approved` set to `False` and reason `Refused`, and `listMine` reports it `rejected`, with
the decision and the policy's message. The worker retries any other error for up to a day.
In that time `listMine` reports the watch `pendingApproval`. Its detail says the worker is
recording the decision and, after a failed attempt, gives the attempt and its error. A new
tool the policy refuses is not created, and `listMine` reports it `rejected` with the
message. A refused change to a live tool leaves the tool live, and
`listMine` gives the message as the tool's detail. The detail stays until the agent asks
for another change, or Temporal's retention removes the failed approval. The worker drops a
decision on a trigger that a person took over or gave to another agent, and only its log
says so.

An approval open at the upgrade is not carried over. Older releases ran it on the authoring
server's own task queue, `kagent-workflows-authoring`, which nothing polls now. After it
starts, the new authoring server terminates every approval still running on that queue,
and with it the task in the inbox. It writes nothing to the cluster, and a suspended
trigger stays suspended. `listMine` reads the terminate reason, `approvals moved to the
worker`, and reports the workflow or tool `superseded` with a detail that says to apply it
again. That lasts until the agent applies it again or Temporal's retention removes the
closed approval. After that, `listMine` reports a workflow by its trigger's `Approved`
condition, such as a rejection from before the upgrade, and no longer lists a tool that
isn't live. So have each agent apply its waiting watches and tools again soon after the
upgrade.

The chart rolls the authoring pod with `maxSurge: 0`, so the new pod starts only once the
old one is terminating. The old pod can still start an approval on the retired queue while
it drains, which lasts at most its termination grace period, 30 seconds by default. Temporal
also lists a new run a moment after it starts. So the server searches again every 5
seconds, for at least a minute and until two searches in a row close nothing, and gives up
after 10 minutes. It logs each approval it closes, and the total. If the authoring server
logs that approvals may stay open, terminate them yourself, with the same reason so that
`listMine` asks the agent to apply them again:

```sh
temporal workflow terminate --namespace <temporal.namespace> \
  --query "TaskQueue = 'kagent-workflows-authoring' AND ExecutionStatus = 'Running'" \
  --reason "approvals moved to the worker"
```

With `worker.versioning.enabled`, the authoring server can start an approval before the new
worker version is current. Only the old version polls the queue until then, and it fails
the approval's workflow task, so the approval waits until the new version is current. A
rollback to an earlier release strands every approval open at the time. The old
worker can't run them, and the old authoring server doesn't poll the worker's queue. Terminate
them, and have each agent apply again:

```sh
temporal workflow terminate --namespace <temporal.namespace> \
  --query "WorkflowType IN ('TriggerApproval_v1','ToolApproval_v1') AND ExecutionStatus = 'Running'" \
  --reason "rolled back"
```

## Metrics

Every process serves `/metrics`, `/healthz` and `/readyz` on `-metrics-addr`
(`METRICS_ADDR`, default `:9090`). The chart names that port `metrics`, probes liveness on
`/healthz`, and probes readiness on `/readyz`. The worker is ready once Temporal answers a
health check. The server is ready once the gateway has listed the WorkflowTriggers and
Workflows in every namespace in `--event-namespaces`, or across the cluster when that is
empty. Until then `/readyz` answers 503 with the last error from the API server, such as a
refused connection or `forbidden` with the namespace. During a rollout, the Service sends
events to the old pod until the new one is ready. The inbox, which the same pod serves, gets
no traffic until then either. The server doesn't check Temporal, because it must keep
answering 503 during a Temporal outage. The controller is ready once it listens. `/metrics`
also carries Go runtime, controller-runtime and Temporal SDK series.

A server that starts while the API server is unreachable still starts and answers
`/healthz`. It tries again each second until the API server answers. Once the API server
answers, the server retries each list it refuses with client-go's backoff, which starts
under two seconds and grows to between 30 and 60 seconds. A namespace in
`--event-namespaces` that the server may not list keeps it not ready, even when it may list
the others. After you grant the missing access, the server becomes ready at its next retry.

The metric names and labels are a contract. No label carries a run, task, event or user ID.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `kw_events_total` | counter | `namespace`, `source`, `outcome` | Events by outcome. `outcome` is `accepted`, `duplicate`, `noMatch` (no trigger matched and no correlation key had a value), `rejected` (the sender got a 4xx, or a 503 for a Kubernetes token whose key ID isn't loaded) or `unavailable` (the sender got any other 503). For an HTTP delivery, `namespace` and `source` stay empty until the gateway finds the source, because anyone can post to any path. A failure after the lookup keeps them. A JetStream or Kafka delivery counts once. It counts as `unavailable` when the gateway naks it or leaves it uncommitted for a retry, and as `rejected` when the gateway dead-letters or drops it. |
| `kw_trigger_skips_total` | counter | `namespace`, `source`, `reason` | Triggers on the source that an event started no run for, other than because their filter said no or failed. `reason` is `deadline` (the trigger's filter, inputs or concurrency key ran past its share of the event's 4 seconds of expression time) or `error` (an input or concurrency key failed, or the Workflow is missing or doesn't compile). The gateway logs `trigger skipped` at ERROR with the trigger's name, and the other triggers still start. When the request's 8 seconds run out, no run starts and the sender gets a 503. The gateway counts no skip for the trigger it was on then, but the triggers it skipped before that stay counted. |
| `kw_event_accept_seconds` | histogram | `namespace`, `source` | Time from the start of a delivery to the durable start, for `accepted` and `duplicate` events. |
| `kw_runs_total` | counter | `namespace`, `workflow`, `status` | Runs that ended. `status` is `completed`, `failed` or `canceled`. |
| `kw_steps_total` | counter | `namespace`, `workflow`, `step`, `kind`, `status` | Steps that ended. `kind` is `agent`, `approval`, `wait_event`, `parallel` or `for_each`. A fan-out counts once, and each step inside it counts once per branch or item, with no item label. `status` is `succeeded`, `skipped`, `rejected`, `failed`, `timed_out` or `canceled`, which means a sibling's failure cancelled the step. |
| `kw_human_tasks_total` | counter | `namespace`, `workflow`, `step`, `kind`, `decision` | Human tasks that closed. `kind` is `question`, `approval` or `tool_approval`. `decision` is `answered`, `approved`, `rejected` or `timed_out`. |
| `kw_human_tasks_open` | gauge | none | Human tasks waiting for a decision, counted from Temporal on each scrape of the server. |
| `kw_human_tasks_overdue` | gauge | none | Open human tasks past their `KwDeadline`. A deadline timer closes a task, so a value that stays above zero means the worker is stuck or down. |
| `kw_correlated_events_total` | counter | `namespace`, `source`, `key`, `outcome` | Events a mailbox received. `outcome` is `forwarded`, `buffered` or `duplicate`. A buffered event that a full mailbox later drops counts again as `dropped`. |
| `kw_lane_events_total` | counter | `namespace`, `group`, `outcome` | Keyed events a lane received. `outcome` is `started` (the event's run exists, running or already closed), `queued`, `skipped`, `replaced` (the event cancelled the running run), `superseded` (a waiting event dropped for a newer one), `duplicate`, `unconfirmed` (the start got no answer, so the lane holds the key until a check finds the run running or absent, and starts the event again when absent; counted once per event, however many rounds of starts follow) or `abandoned` (no start of the event landed in a day, so the lane dropped it and logged it at ERROR). |
| `kw_dispatch_dropped_total` | counter | `kind` | Starts and deliveries an event's dispatch dropped after a day of failed retries. `kind` is `start` or `delivery`. Each counts whether or not the rest of the dispatch succeeded. A workflow task that counted a drop and then failed is retried, and the retry counts and logs the drop again, so the counter can read more than the drops. A retry never hides a drop. A worker exports both kinds at 0 from its start. The worker logs `event dropped` at ERROR with the event's ID and namespace, the dispatch's ID `evt/<namespace>/<source>/...`, and the trigger or mailbox as `target`. |
| `kw_event_waits_open` | gauge | none | Runs waiting in a `waitEvent` step, counted on each scrape. |
| `kw_event_waits_overdue` | gauge | none | Open waits past their `KwDeadline`. A value that stays above zero means the worker is stuck or down. |
| `kw_kagent_calls_total` | counter | `method`, `reason` | Calls to kagent. `method` is `SendOpening`, `GetTask`, `SendAnswer` or `CancelTask`. `reason` is `ok`, an error reason (`TASK_NOT_FOUND`, `KAGENT_SEND_NOT_ACCEPTED`, `UNSUPPORTED_OPERATION`, `SESSION_LOCKED`, `conflict`, `KAGENT_RUNTIME_CRASHED` or `MESSAGE_ID_REUSED`), or `unknown`. |
| `kw_kubernetes_tokens_total` | counter | `audience`, `outcome` | Checks of Kubernetes bearer tokens at the gateway and the inbox. A request that waits on another request's review of the same token counts nothing. `audience` is `server.eventTokenAudience` or `server.inboxTokenReview.audience`. `outcome` is `kept` (a kept answer), `invalid` (over 8 KiB, not signed by a loaded key for the audience, or expired, refused with 401 and no API call), `unknownKey` (503 with no API call, for an unexpired token for the audience whose key ID the last read of the signing keys didn't have), `noKeys` (503 before the first read of the keys), `throttled` (503 because the review budget is spent) or `reviewed`. |
| `kw_inbox_responses_total` | counter | `outcome` | Inbox responses. `outcome` is `decided`, `conflict`, `forbidden`, `invalid` or `unavailable`. |
| `kw_inbox_impersonation_reviews_total` | counter | `outcome` | SubjectAccessReviews the inbox sent to check whether a caller may act for someone with `Impersonate-User` and `Impersonate-Group`. `outcome` is `allowed`, `denied` or `error`. A kept answer sends none. A rise in `error` means the API server fails or throttles the reviews, and the bridge gets 503. |
| `kw_authoring_calls_total` | counter | `tool`, `outcome` | Authoring tool calls. `outcome` is `ok` or `error`. Approvals of authored triggers count under `kw_human_tasks_total` with `step="set-live"`, and approvals of authored tools with `step="add-tool"`. |

The worker emits its series through Temporal's metrics handler, which adds the labels
`workflow_type`, `task_queue`, `activity_type`, `worker_type` and `client_name`. On
`kw_kagent_calls_total`, `namespace` is Temporal's namespace, not the Kubernetes one.
Workflow series are replay-safe, so a replayed history counts nothing.

Failed runs in the last hour, and the steps that failed them:

```promql
sum by (namespace, workflow) (increase(kw_runs_total{status="failed"}[1h]))
sum by (workflow, step, status) (increase(kw_steps_total{status=~"failed|timed_out"}[1h]))
```

The chart's alerts are in
[`files/alerts.yaml`](../charts/kworkflow/files/alerts.yaml). A task closes a few
seconds after its deadline, once the worker has handled the timer and written the audit line.
So `KworkflowHumanTasksOverdue` fires only after `kw_human_tasks_overdue > 0` holds for
10 minutes. `KworkflowEventWaitsOverdue` does the same for `kw_event_waits_overdue`.
`KworkflowLaneEventAbandoned` fires when a concurrency lane drops an event because
no start of its run landed in a day, so the event never ran.
`KworkflowDispatchDropped` fires when an event's dispatch drops a start or a delivery
after a day of failed retries. The sender got a 202, so it doesn't send the event again.
Each of these two fires for about an hour after its counter goes up, including a worker's
first count and the first count after it restarts. A scrape outage shorter than a day
doesn't fire them alone, and a count that went up during it fires when the scrapes come
back. After an outage of a day or more, a series above zero fires them for an hour with no
new count, because they can't tell it from a new pod's first count. The alerts miss two
cases:

- A worker restarts in place and counts back to exactly its old count before Prometheus
  scrapes it again, so Prometheus never sees the reset.
- After a scrape outage of an hour or more, a worker that restarted during it reads no more
  than before.

So read the worker's ERROR lines after an outage. A worker exports a lane series only from
its first count, so the lane alert finds a series that appeared after a restart by comparing
its samples with the same pod's `up{job="kworkflow"}`. The chart's PodMonitor sets that
job, and the Prometheus Operator labels both series with the pod. With another job name it
still fires for a series with no sample in the day before the hour, but it misses a worker's
first count after a restart.
[`tests/alerts.promtool.yaml`](../charts/kworkflow/tests/alerts.promtool.yaml) has these
cases, the misses included, and CI runs it with `promtool test rules`. It also tests both
counters' dashboard panels, and `TestPanelsMatchTheirPromtoolCases` checks that the panels
query those expressions. The lane panel shows `increase()` per hour, so it misses a lane
series' first count. For an `abandoned` series, the alert catches that count.

### Many triggers on one source

The gateway answers each delivery within 8 seconds. It runs the filter of every trigger
that listens on the source. For each trigger whose filter keeps the event, it reads the
trigger's Workflow, then runs the trigger's inputs and concurrency key.
The expressions share 4 of the 8 seconds. The reads and the durable start don't count
against those 4 seconds, but everything must fit in the 8. Once the 4 seconds are gone,
each filter, input or concurrency key left fails at once with the deadline. A call already
running, such as `matches` on a long string, runs to its end, as no deadline stops it.

When the request's 8 seconds run out before the durable start, no run starts and the
sender gets a 503, even for the triggers the gateway already matched. When the 8 seconds
run out after the expressions used up their 4, the server logs `event refused: it ran past
the accept deadline before the start` at ERROR. An event makes one durable start, so the
gateway starts all of its runs or none. A sender that retries a 503 delivers the whole
event again. GitHub doesn't retry, so the event is lost until someone redelivers it from
the webhook's settings.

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

The 2 MiB bound applies to one event. A lane continues as new once its history
reaches 4 MiB, but only in a workflow task with no new signals, and Temporal terminates a
workflow whose history passes 50 MB. Many events near the bound that reach one key together
can pass that limit first. How many varies with timing and with the event's shape. On a
dev server, a run held one key's lane, and events that each sent that key about 1.9 MB went
out at once, with a fresh server for each try. Events of one 950 KB string field for two
triggers terminated the lane in 0 of 3 tries at 30 events, 3 of 7 at 32, 13 of 15 at 36 and
3 of 3 at 40. When each run carried its own copy of the event, they terminated it in 0 of 3,
3 of 7, 10 of 15 and 3 of 3. The fewest events that terminated it were 32 in both designs.
The dispatch no longer writes the 950 KB event into each run's start, so the signals reach one lane faster,
about 7 ms apart against 12 to 24 ms before. They fill 50 MB before the lane gets a workflow
task with no signal waiting. Without the one-run-at-a-time limit, the string events
terminated the lane in 8 of 8 tries at 36. Events of many
small fields, 56 KB for 34 triggers, didn't terminate the lane in 3 tries each at 28 to 40
events, because it continued as new at about 5 MB. When each run carried its own copy of the
event, the small-field events terminated it in every try at 32 and above. Temporal terminates the
lane as `temporal workflow terminate` would. The lane loses the run it had queued, and the key's
next event opens a new lane whose run can overlap the old one.
[#12](https://github.com/kworkflow-dev/kworkflow/issues/12) tracks the fix, smaller lane
signals that carry a reference instead of the whole run.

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

### The gateway dashboard

With `dashboards.enabled`, the chart also ships "kworkflow / Gateway". Its
EventSource variable filters the panels that carry a source. It shows:

- Events by source and outcome, and the 503s and 4xx answers among them. Posts that failed
  before the gateway found their source carry no source and have their own panel.
- Accept latency p95 by source, and how much of it the durable start in Temporal takes.
- Trigger skips by reason, and the durable starts Temporal refused.
- The average fan-out, derived from the runs the worker started per accepted event, and
  the retries and failures of the dispatch workflow's run starts and mailbox deliveries.
- Mailbox events by source and outcome.
- The server's requests to the Kubernetes API, by method and status code.
- NATS JetStream and Kafka consumer problems, counted from the server's log lines in Loki,
  and the gateway's warnings and errors.

The Temporal panels use the Temporal SDK's series, which an SDK upgrade can rename. Like
the Operations dashboard and the `KworkflowTaskQueueBacklog` alert, they select Temporal
namespace `kworkflow`, the default of `temporal.namespace`. They don't follow that value, so
with another namespace they show nothing. The consumer panel needs Loki, because the
consumers have no metrics of their own.

### Route alerts and task notices

kworkflow produces two kinds of message for two audiences:

| Message | From | For |
|---|---|---|
| Operator alerts | Alertmanager, from the chart's alert rules | Whoever runs the platform |
| Human task notices | The worker, once per new human task | The task's assignees |

Two of the chart's alerts are `critical`. `KworkflowSessionLocked` fires when a kagent
session is stuck and an answer can't reach it. `KworkflowGatewayUnavailable` fires
when the gateway refuses events. The rest are `warning`. Alertmanager routes them with its
built-in receivers, such as email, Slack, Discord, Telegram and Pushover, or with its
generic `webhook` receiver and a small bridge. One common split sends `critical` to a phone
push that can wake someone, and `warning` to a chat channel or a daily email.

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
| Gateway | `event_source` (the EventSource's name) and `event` |
| Controller lines from controller-runtime, such as `Reconciler error` | `controller`, the object, `reconcileID` and `error` |
| Inbox | `task` and `responder` |
| Mailbox | `WorkflowID=mbx/...`, `event` and the target `run` |
| Lane | `WorkflowID=lane/...`, the event's `run`, the `running` run and the `policy` |

A run's workflow ID is `run/<namespace>/<trigger>/<hash>`, where the hash covers the EventSource
and the event ID. A run started through the inbox has `run/<namespace>/<workflow>/api<hash>`. The IDs of its steps and human tasks extend it, as in
`run/team-a/review/<hash>/s/analyze/a1`. Inside a `forEach` they also carry the item's index,
as in `.../s/reviews/3/s/analyze/a1`. In Loki:

```logql
{app="kworkflow"} | json | WorkflowID=~"run/team-a/review/<hash>.*"   # one run
{app="kworkflow"} | json | WorkflowID=~"run/.*/s/reviews/3/.*"          # one forEach item
{app="kworkflow"} | json | run=~"run/team-a/review/.*"                  # events forwarded to a trigger's runs
```

## Traces

Every process exports spans over OTLP gRPC when `OTEL_EXPORTER_OTLP_ENDPOINT` or
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set, and makes no connection otherwise. The other
standard `OTEL_*` variables apply. The service name is `kworkflow-<component>` unless
`OTEL_SERVICE_NAME` is set. The chart sets the endpoint from its `otlpEndpoint` value, empty
by default.

An event starts the run's trace, which spans the server and the worker:

```text
server  POST /hooks/{namespace}/{source}
server    StartWorkflow:EventDispatch_v2
worker      RunWorkflow:EventDispatch_v2
worker        StartActivity:StartRuns
worker          RunActivity:StartRuns
worker            StartWorkflow:WorkflowRun_v1
worker              RunWorkflow:WorkflowRun_v1
worker                StartChildWorkflow:AgentStep_v1
worker                  RunWorkflow:AgentStep_v1
worker                    StartActivity:PinOpening
worker                      RunActivity:PinOpening
worker                    StartActivity:SendOpening
worker                      RunActivity:SendOpening
worker                    StartActivity:AwaitTask
worker                      RunActivity:AwaitTask
worker                        POST
```

Each message to an agent starts a trace of its own, linked to the activity that sends it:

```text
worker  kagent.SendMessage        link to RunActivity:SendOpening
worker    POST
kagent      the agent's spans
```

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
- `kagent.SendMessage` has error status when the send fails. An answer refused because the
  session is locked is an error there but not on `RunActivity:DeliverAnswer`, which retries it.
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
  `UpdateWithStartWorkflow:message` in the sender's trace, and its turn runs under it:
  `HandleUpdate:message`, `StartChildWorkflow:AgentStep_v1`, `RunWorkflow:AgentStep_v1` and
  the agent step's activities. `TestTraceFromAConversationMessageToKagent` checks this for
  two messages sent from two traces. A turn that waits across continue-as-new runs in the
  trace of the message that started the conversation instead. Find it by its
  `temporalWorkflowID`, which ends in `t<turn>`.

The Slack bridge starts a trace for each poll and for each event, click and command it
takes from Slack. Its calls to the inbox and to Slack's Web API are client spans in that
trace. The inbox continues the trace, so its span for each call and the spans under it
belong to it too. One click is one trace:

```text
slack   slack interaction
slack     POST
server      POST /v1/tasks/respond
```

The poll's trace is `slack poll`, with a `GET` for each run it reads. Replies and `/kw`
commands start `slack event` and `slack command`. Test: `TestAClickIsOneTrace` in
`internal/slackbridge`.

A poll that lists a run without a thread has a `slack scan` span, with `slack.channel`,
`slack.oldest` and `slack.threads_found`, for its read of the channel's history. After a
restart, the first poll has one for each channel. Each thread it reuses has a
`slack reuse thread` span, with `kworkflow.run`, `slack.channel`, `slack.thread` and
`slack.posts`, the number of its own messages it found in the thread. Both have error status
when Slack refuses the read. Test: `TestARestartShowsInTheTrace`.

A message from a Kafka or NATS JetStream `EventSource` starts a trace of its own, with the
consumer span `kafka message` or `nats message` in place of the webhook's server span. The
gateway doesn't read a `traceparent` header from the message.

The webhook's server span and the consumer span carry `kworkflow.namespace`,
`kworkflow.event_source` and `kworkflow.event.outcome`, which is the `outcome` label of
`kw_events_total`. An `unavailable` outcome gives the span error status, as it gives the
webhook's server span a 5xx, so a search for `status = error` finds an outage. Tests:
`TestAnEventIsASpanNamedByRouteThatParentsTheStart`,
`TestAKafkaMessageIsASpanThatParentsTheStart` and
`TestAKafkaMessageTheServerCantStartEndsItsSpanAsAnError` in `internal/gateway`.

The controller starts a trace for each reconcile, named `Reconcile Workflow` or
`Reconcile WorkflowTrigger`, with the object's `kworkflow.namespace` and `kworkflow.name`. A
reconcile that returns an error or panics has error status. A schedule it creates is a
`CreateSchedule:<schedule ID>` span under it. Tests: `TestEachReconcileIsASpanNamedByKind`
and `TestAPanickingReconcileEndsItsSpanAsAnError` in `internal/controller`.

Each request to the authoring server is a server span, `POST /mcp`. Each tool call is a span
under it, named `tools/call <tool>`, such as `tools/call applyWorkflow`, with
`gen_ai.tool.name`, `kworkflow.agent.namespace` and `kworkflow.agent.name`. A call that
fails has error status. The tool's calls to Temporal, and to GitHub in GitOps mode, are spans
under it. The call to kagent's gRPC API that resolves the caller's identity is a span under
the request. Test:
`TestAToolCallIsASpanUnderItsRequest` in `cmd/kworkflow`.

The worker's `Notify` call to `NOTIFY_WEBHOOK_URL` and the Slack bridge's replies to a
command's `response_url` make no span. Their URL holds a secret, and an HTTP client span
records the full URL. `RunActivity:Notify` still times the call.

Every Temporal span carries `temporalWorkflowID`, so `{ span.temporalWorkflowID =~
"run/team-a/review/<hash>.*" }` finds one run's trace in Tempo. While tracing is on,
workflow and activity log lines carry `TraceID` and `SpanID`.

To find a trace in Grafana, open Explore, pick the Tempo data source, and run a TraceQL
query such as these:

```text
{ span.kworkflow.event_source = "github" && span.kworkflow.event.outcome = "unavailable" }
{ name = "Reconcile WorkflowTrigger" && span.kworkflow.name = "review" && status = error }
{ name =~ "tools/call .*" && span.kworkflow.agent.name = "assistant" && status = error }
```

To follow an agent step in Grafana, open the step's `RunActivity:SendOpening` span in the
run's trace and paste its `kworkflow.agent.trace_id` into Tempo. From the agent's trace,
the `kagent.SendMessage` span's link opens the run's trace. This query finds every agent
trace for one agent:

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
	subgraph runTrace["The run's trace"]
		post["server<br/>POST, StartWorkflow:EventDispatch_v2"] --> run["worker<br/>EventDispatch_v2, WorkflowRun_v1, AgentStep_v1"]
		run --> activity["worker<br/>RunActivity:SendOpening, with kworkflow.agent.trace_id"]
	end
	subgraph agentTrace["An agent trace, one per message"]
		send["worker<br/>kagent.SendMessage"] -- "POST with traceparent" --> agent["kagent<br/>the agent's spans"]
	end
	activity -- "starts a new root" --> send
	send -. "span link" .-> activity
	runTrace -- "OTLP from the server and worker" --> collector["OpenTelemetry Collector"]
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

The sampler decides on the run's trace and on each agent trace separately, so
`kworkflow.agent.trace_id` can name a trace that wasn't kept. agentevals needs every agent
trace. Keep the worker's default sampler, or sample at the Collector with tail sampling.
Don't set a ratio sampler, such as `parentbased_traceidratio`, in the worker.

## Diagnose a failed run

You need the run's workflow ID, `run/<namespace>/<trigger>/<hash>`, or
`run/<namespace>/<workflow>/api<hash>` for a run started through the inbox. A
`KworkflowRunsFailing` alert names the workflow, and the dashboard's "Warnings and
errors" panel shows the failing lines. Two lookups explain the failure without Temporal's UI.

In Loki, this query returns the run's `run failed` line and the failed activities under it:

```logql
{app="kworkflow"} | json | WorkflowID=~"run/team-a/review/<hash>.*" | level=~"WARN|ERROR"
```

The worker logs `run failed` once, at ERROR, with the run's own `WorkflowID`. Its `error`
names each failed step from the top down and ends with the cause, such as `step each failed
...: step analyze failed ...: agent task ended in TASK_STATE_FAILED`. Each `Activity error.`
line carries the `WorkflowID` of the failed step and the `Error` the call returned.

In Tempo, this query returns the trace and its failed spans:

```text
{ span.temporalWorkflowID =~ "run/team-a/review/<hash>.*" && status = error }
```

A failed span carries the error as its status message. To go from a log line to its trace,
paste its `TraceID` into Tempo.

### Opening refused

A step fails with `OpeningRefused` when kagent refused the last attempt of its first
message. kagent's gateway answered with HTTP 401 or 403, or with a JSON-RPC parse or
method error, which it sends before it creates a task. The engine retries a refusal like
any other error for 15 minutes, or until the step's `timeout` when that comes first, so a
token rotated in that time lets the step start its agent. When the step still fails,
kagent keeps refusing the credentials the worker presents, such as an expired token. A
step whose `timeout` ended the retries fails with `StepTimedOut` instead, and the failure
ends with the refusal. The `Activity error.` line for `SendOpening` names the HTTP status.
`retry.maxAttempts` retries the step in a new session, so credentials that work again by
then let a later attempt start. If every attempt fails, fix the credentials, then start the
run again.

kagent v1.1.0 also refuses an opening whose message ID it has seen with a different body,
with `message ID was already used with a different request`. The body changes between
attempts when the agent moves to or from a kagent Harness, which decides whether the data
goes as a separate part. Each attempt reads the Harness and sends the body the agent takes
now. A refusal means kagent holds an earlier attempt's body, so the worker sends that body
again and gets the earlier attempt's task. An attempt that never reached kagent leaves
nothing to refuse.

kagent keys an opening's session by its sender, so a retry as another identity would open
a second task. Before the first attempt, the step picks once the identity the opening goes
as, and every attempt sends as it, also after a rollout turns `--tenancy` on or off. A step
that started before this release picks on each attempt. A worker from before this release
ignores the pick and doesn't send a refused body again, so both hold only once every worker
runs this release. Turn `--tenancy` on or off in a later rollout than the upgrade. The
engine doesn't retry a refused send, and `retry.maxAttempts` retries the step with a new
message ID.

A worker without tenancy fails an opening that goes as the namespace's invoker. Temporal
retries it for 15 minutes, or until the step's `timeout` when that comes first, so a worker
with tenancy can take it. When a rollout has turned tenancy off on every worker, the step
fails.

After a failed opening the engine sends it once more, for up to 5 minutes, and cancels
the task it gets back, because an earlier attempt may have created one. If kagent refuses
that send for the whole 5 minutes, such a task stays running until its agent ends it.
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

## Large payloads

By default every step output, decision and input is a payload in Temporal history, and
Temporal fails a payload over 2 MB. Without external storage, the worker keeps a run under
that limit:

- An agent reply over 256 KiB, or a request for input whose JSON is over 256 KiB, fails
  its step with `OutputTooLarge`. `retry.maxAttempts` retries it, because the agent may
  reply with less the next time, and `onFailure: continue` in a `forEach` or `parallel`
  lets the run go on.
- A step whose rendered message, title, `data`, correlation value or `forEach` items come
  to more than 1.5 MiB of JSON fails with `InputTooLarge`. A message that copies a long
  reply several times is the usual cause.
- The run's result holds every step's latest output. The worker adds up each step's
  output as the step ends, and each `forEach` item's as the item ends. When the total
  passes 1.5 MiB, the run fails with `ResultTooLarge` and starts nothing more, even under
  `onFailure: continue`. A declared `spec.output` over 1.5 MiB fails the same way.

The result holds an agent reply once, as `text`. Expressions still read
`steps.<name>.output.data`, which the worker parses from the text.

External storage moves each payload at or over a threshold to an S3 bucket and leaves a
reference of about 500 bytes in history, and it turns off all these limits. The threshold
can be at most 262144, the reply cap, so every payload too large for the limits goes to
the bucket. With a larger threshold, every process that reads payloads refuses to start.
External storage covers long agent replies, large events and task memos. It uses Temporal's
[External Storage](https://docs.temporal.io/develop/go/data-handling/external-storage) with
the SDK's S3 driver, which Temporal calls Public Preview.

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
- **Runs from before the limits.** A run that completed before this release with a result
  between 1.5 MiB and 2 MiB fails an offline replay, such as `temporal workflow replay`,
  under this release's worker. A run still open at the upgrade runs to its end, and fails
  there with `ResultTooLarge` if its result is over 1.5 MiB. That includes a run stuck
  retrying its last workflow task because its result was over 2 MB.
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
kubectl -n kworkflow delete pod -l app.kubernetes.io/name=kworkflow,app.kubernetes.io/component=worker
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
     -l 'app.kubernetes.io/name=kworkflow,app.kubernetes.io/component!=temporal' -o name)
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
   restart` and before `wait`. The chart's pods have no release label, so with a second
   release in the namespace, `get pods` also lists that release's pods, and `wait` times
   out on them ([#166](https://github.com/kworkflow-dev/kworkflow/issues/166)).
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
an OIDC ID token from `server.oidc.issuer` with audience `server.oidc.clientID`. The caller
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
client `server.oidc.clientID`, the audience the inbox expects. Nobody has tried this against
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
and a step with attempts left opens a fresh session and asks again. The inbox shows
nothing, because the task is decided and closed.

On kagent v1.0.0-rc3 the idle sweep didn't remove a locked session either. Three days after
the lock it still read as paused, and the sweep had removed a healthy session beside it. So
a locked session's snapshot stays in object storage until an operator removes it. Take the
`session` ID from the worker's warnings, described next, and unlock the session with the
reported steps after them.

Each attempt logs a worker WARN line, `session is locked, answer not delivered yet`, with the
kagent `task` and `session` IDs, and counts in
`kw_kagent_calls_total{method="SendAnswer",reason="SESSION_LOCKED"}`. The chart's
`KworkflowSessionLocked` alert fires on that counter. Cancelling a locked task hangs
upstream, so the engine caps each cancel attempt at 30 seconds.

kagent v1.1.0 sends the same refusal when a worker drains its runtime for a restart, and
the next send resumes the session on another worker. This refusal counts as
`SESSION_LOCKED`, so the alert can fire during a rolling restart of the agent workers and
clear once the resent answer lands. A session that kagent is recovering from a crash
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
| `--codec-access` | `CODEC_ACCESS` |  | server | Who may decrypt payloads at /codec/, as users=alice,bob,groups=sre. Empty allows no one |
| `--codec-cors-origin` | `CODEC_CORS_ORIGIN` |  | server | Origin of the Temporal UI that may call the codec endpoint from a browser, such as https://temporal.example.com |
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
| `--listen` | `LISTEN` | `:8080` | server, authoring, authoring-gitops | Listen address |
| `--mapped-systems` | `MAPPED_SYSTEMS` |  | controller | Comma-separated systems the inbox knows people's accounts in, such as github. A trigger whose source names initiators in any other system reports SeparationOfDutiesUnenforced |
| `--max-concurrent-activities` | `MAX_CONCURRENT_ACTIVITIES` | `0` | worker | Activities the worker runs at once, which bounds calls to kagent in flight across runs, not open sessions. 0 keeps the Temporal SDK's default |
| `--max-triggers-per-agent` | `MAX_TRIGGERS_PER_AGENT` | `20` | authoring | With --auto-approve, the most live triggers one agent may author |
| `--metrics-addr` | `METRICS_ADDR` | `:9090` | controller, worker, server, authoring, authoring-gitops, slack | Address for /metrics, /healthz and /readyz |
| `--min-schedule-interval` | `MIN_SCHEDULE_INTERVAL` | `5m0s` | authoring | With --auto-approve, the shortest time between two fires of an authored schedule. Over 24h refuses every schedule |
| `--n` | `COMPILE_NAMESPACE` |  | compile | Namespace of each object that names none, or default when unset. An object that names another fails, as kubectl create -n refuses it. The digest depends on it |
| `--namespace` | `AUTHORING_NAMESPACE` |  | authoring, authoring-gitops | Namespace every authored object lands in |
| `--namespace` | `AUTHORING_NAMESPACE` |  | worker | Namespace every authored object lands in. Set it when direct-mode authoring is on. The worker then runs the approvals, and only those for this namespace. Without it, the worker fails every approval, and none reaches the inbox |
| `--notify-webhook` | `NOTIFY_WEBHOOK_URL` |  | worker | Slack-compatible webhook for new human tasks |
| `--oidc-account-claims` | `OIDC_ACCOUNT_CLAIMS` |  | server | Comma-separated system=claim pairs naming the ID token claim that holds a person's account in each system, such as github=github_login. separationOfDuties: excludeInitiator needs the system a run's initiator is in |
| `--oidc-ca-file` | `OIDC_CA_FILE` |  | server | CA bundle the issuer's certificate chains to. Empty uses the system roots |
| `--oidc-client-id` | `OIDC_CLIENT_ID` |  | server | Audience the ID tokens must carry |
| `--oidc-groups-claim` | `OIDC_GROUPS_CLAIM` | `groups` | server | ID token claim that lists the person's groups |
| `--oidc-groups-prefix` | `OIDC_GROUPS_PREFIX` |  | server | Prefix added to each group, as the Kubernetes API server's --oidc-groups-prefix. Empty adds oidc:, and - adds none |
| `--oidc-issuer` | `OIDC_ISSUER` |  | server | OIDC issuer whose ID tokens the inbox accepts. Empty accepts only --inbox-tokens |
| `--oidc-username-claim` | `OIDC_USERNAME_CLAIM` | `email` | server | ID token claim that names the person |
| `--oidc-username-prefix` | `OIDC_USERNAME_PREFIX` |  | server | Prefix added to the username, as the Kubernetes API server's --oidc-username-prefix. Empty adds the issuer and # unless the claim is email, and - adds none |
| `--payload-keys-dir` | `PAYLOAD_KEYS_DIR` |  | controller, worker, server, authoring, authoring-gitops | Directory holding the payload encryption key ring, such as a mounted Secret. Empty leaves payloads unencrypted |
| `--poll-interval` | `POLL_INTERVAL` | `5s` | slack | How often the bridge reads each channel's runs from the inbox |
| `--response-keys-dir` | `RESPONSE_KEYS_DIR` |  | worker | Directory of PEM Ed25519 public keys, such as a mounted ConfigMap. A human task accepts only responses the inbox signed with one of them. Read at start |
| `--response-signing-key` | `RESPONSE_SIGNING_KEY_FILE` |  | server | PEM PKCS #8 Ed25519 private key the inbox signs each response with, such as a mounted Secret. Read at start |
| `--session-idle-budget` | `SESSION_IDLE_BUDGET` | `0s` | controller, server, authoring, authoring-gitops, compile | Longest an agent step waits for a person. Keep it under kagent's sessions.idleTtl. 0 means 144h, under kagent's 7-day default |
| `--slack-app-token` | `SLACK_APP_TOKEN_FILE` |  | slack | File holding the Slack app's app-level token with connections:write, xapp- |
| `--slack-bot-token` | `SLACK_BOT_TOKEN_FILE` |  | slack | File holding the Slack app's bot token, xoxb- |
| `--slack-config` | `SLACK_CONFIG_FILE` |  | slack | JSON file mapping Slack users to people and runs to channels |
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
<!-- flags:end -->
