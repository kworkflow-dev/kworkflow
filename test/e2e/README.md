# End-to-end tests

These tests run the platform against real components. They are behind the `e2e` build tag,
so `go test ./...` needs none of this.

## Environment

`env.sh` starts Temporal and a kind cluster with the CRDs in your current Docker context,
or in the one `DOCKER_CONTEXT` names. It doesn't change your current kubeconfig or Docker
context. `env.sh up` applies `deploy/crds` and kagent's `RemoteMCPServer` CRD from
`test/crds`. After a CRD change, re-run it, or run
`kubectl apply -f deploy/crds -f test/crds`, before you test.

The tests that need the cluster accept only a disposable cluster's kubeconfig. `KUBECONFIG`
must be set, and its current context must be a name that kind (`kind-...`) or vcluster
(`vcluster_...`) gave it. A test checks this before it starts any binary, and fails without
starting one otherwise. `smoke-deploy.sh` makes the same check on the kubeconfig it's given.

A binary that a test starts never reads the `KUBECONFIG` you set, or `~/.kube/config`. A
test that needs the cluster starts each binary with a copy of the context it checked. Any
other test starts each binary with the kubeconfig of an envtest API server, or with one
whose cluster refuses every connection.

Give Docker about 8 CPUs, 12 GB of memory and 80 GB of disk. On macOS with Colima, for
example, run `colima start --profile kw-e2e --cpu 8 --memory 12 --disk 80`.

```sh
export KUBECONFIG=$PWD/kind-kw-e2e.kubeconfig
bash test/e2e/env.sh up "$KUBECONFIG"
```

`TestEventToAgentToHuman` also needs a real kagent gateway, 1.1.0 or 1.0.x, on
`localhost:18083` and an agent that calls `ask_user`. `kw-e2e-agent.yaml` defines `kw-e2e`, the agent the test
calls unless `KW_E2E_AGENT` names another. Set its worker pool, snapshot location and model
config to match your kagent before you apply it. Each run makes a few model calls and leaves
one session owned by `kw-e2e@example.com` on that kagent. The test sends `X-User-Id`, so it
needs kagent's insecure auth mode.

```sh
kubectl -n kagent port-forward svc/kagent-controller 18083:8083
```

## Running

CI runs every test in this directory except `TestEventToAgentToHuman` and the smoke script,
which need a real kagent. `TestCIRunsEveryE2ETest` in `test/docnames` fails when a CI `-run`
list names no test here or a test here is in no list. The `e2e-temporal` job runs the tests that need only Temporal, or Temporal and
envtest, with `-race` against a fresh dev server. It also runs
`TestLargePayloadsStayOutOfHistory` against MinIO. `TestInboxListsFromSearchAttributes`
counts overdue tasks across the whole namespace, so it fails locally on a Temporal where
other runs left tasks open. The `chart-install` job uninstalls the chart and then runs the
six tests that need the cluster in a throwaway kind cluster. A pull request runs a smoke set
instead, or none of these tests, depending on the files it changes. See
[Project CI](../../CONTRIBUTING.md#how-much-of-the-end-to-end-suite-runs).

| Command | Covers |
|---|---|
| `go test -tags e2e ./test/e2e -run TestRealTemporalSemantics` | Real deadlines, cancellation, concurrent responders, reminders, and a run that waits for an answer, an approval and an event, using the fake gateway |
| `go test -tags e2e ./test/e2e -run TestInboxListsFromSearchAttributes` | The inbox's one list query on a real visibility store: assignees by user and by group see a task, the excluded initiator and others don't, and a task past its deadline counts as overdue while the worker is down. Needs only Temporal |
| `go test -tags e2e ./test/e2e -run TestScheduledTriggerStartsAPinnedRun` | A schedule source as a real Temporal Schedule: a pinned run on fire, overlap skip, a hand edit reverted, and deletion with the trigger. Needs only Temporal |
| `go test -tags e2e ./test/e2e -run TestOneShotScheduleFiresOnce` | A schedule source with `at`, reconciled on envtest against real Temporal, fires one run, which reads its fire time as `run.scheduledTime`, and the trigger reports `Fired=True`, then `Waiting` once `at` moves later. An `at` already past never fires, and the trigger reports it `Missed`. Needs Temporal and `KUBEBUILDER_ASSETS` |
| `go test -tags e2e ./test/e2e -run TestWaitEventRace` | The `waitEvent` race through the real gateway handler and real Temporal: a CI result before the pull request, after it, and both at once for 20 commits, each run receiving its CI result exactly once, a run that comes back to its wait and gets each event once, a wait with `collectFor` that returns two events, and an event sent at offsets around its mailbox's close. Needs only Temporal, and runs its worker on its own task queue |
| `go test -tags e2e ./test/e2e -run TestFanOutRespectsLimits` | The phase 4 limit: a `forEach` of 50 items at `concurrency: 10` never holds more than 10 sessions open on the fake gateway. It then measures the history events each item of a review, approval and CI wait costs, batched and one item at a time, and checks that the item cap stays 10% under Temporal's 10,240-event warning one item at a time. A `forEach` with `onFailure: continue` that times out must return its items and leave no agent task running. Needs only Temporal, and runs its worker on its own task queue |
| `go test -tags e2e ./test/e2e -run TestLargePayloadsStayOutOfHistory` | External Storage with the worker and server as built binaries configured by environment, real Temporal and MinIO: a 1 MB agent reply completes with its full output while no history event, the run's or its agent step's, holds more than a reference, and the server lists a task whose 300 KB memo is stored. Needs Temporal, envtest and MinIO (see [MinIO](#minio)), and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestTraceFromWebhookToKagent` | Three linked traces. One runs from a signed webhook through the real gateway handler to EventDispatch, one holds the run, the agent step and its activities, and one holds the opening to the fake gateway. Needs only Temporal |
| `go test -tags e2e ./test/e2e -run TestTraceFromAConversationMessageToKagent` | Two messages posted to one conversation, each from its own trace. Each trace runs from the HTTP request through the update, the turn's agent step and its activities, and the opening's `kagent.SendMessage` links to it. Needs only Temporal |
| `go test -tags e2e ./test/e2e -run TestAConversationIsListedToItsCaller` | A person sends an agent a message through the inbox and lists their conversations. The list has the new one with its last sender, and another person's list doesn't. Needs only Temporal |
| `go test -tags e2e ./test/e2e -run TestABridgesContextReachesTheAgent` | A caller that acts for a person sends two messages with the whole thread each. The agent gets the part of the thread it hasn't had, and no read returns it. Needs only Temporal |
| `go test -tags e2e ./test/e2e -run TestPayloadsAreEncryptedAcrossTheBinaries` | The worker and server binaries with one key ring: no history event in the namespace holds the prompt, the agent's question, the answer or the reply in plaintext, yet alice reads the question in the inbox and her answer reaches the agent. The server's `/codec/decode` decrypts a stored payload for a user `--codec-access` lists and for an OIDC user in a listed group, and refuses others. Needs Temporal and envtest, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestGitHubWebhookStartsARunThroughTheBinaries` | Signed GitHub deliveries to the server binary, which reads the EventSource, Secret and trigger from envtest: a forged signature gets 401, a closed pull request `noMatch`, the opened one a run that the worker binary finishes with the sender as initiator, a redelivery and the same body under a new `X-GitHub-Delivery` `duplicate`, and the body sent as an `issues` event 400. The server's `kw_events_total` counts each outcome, and the worker's `kw_runs_total`, `kw_steps_total` and `kw_kagent_calls_total` count the run. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestAlertmanagerNotificationStartsARunThroughTheBinaries` | Alertmanager notifications to the server binary at two `alertmanager` sources on envtest, which checks each ServiceAccount token with a TokenReview and a SubjectAccessReview. A ServiceAccount without access gets 403. One allowed to `create` `eventsources/events` on the source with no `secretRef` starts a run that the worker binary finishes, with no initiator and the source as `event.source`, and a repeat of the group is `duplicate`. The source with a `secretRef` accepts its `current` key as the bearer token. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestAgentStepOutcomesThroughTheBinaries` | The worker and server binaries against the fake gateway: a tool approval shows the tool in alice's inbox, and her approval or rejection, with its reason, reaches the agent. `GET /v1/runs/{namespace}/{id}` says how many agents work and which step was skipped. `POST /v1/runs/{namespace}/{id}/interrupt` cancels the agent's first task, and its next turn has alice's message and the original task in the same session. A step whose first task fails opens a second one and succeeds. A stage compiled with `continueFrom` sends its second visit on its first visit's session, opens a new one under `onMissing: fresh` when the session is gone, and fails with `ConversationLost` under `onMissing: fail`. A failed run logs one `run failed` line at ERROR with its `WorkflowID` and the failed step. `kw_human_tasks_total`, `kw_steps_total` and `kw_runs_total` count each. Needs Temporal and envtest, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestASuspendedPersonIsRefusedThroughTheBinary` | The server binary with a `Person` record: a suspended person's static token gets 403, and gets in once an admin lifts the suspension, with no restart. `GET /v1/admitted` answers 403 with the header `Kworkflow-Reason: person_refused` for the suspended person, 200 for a person without a record, and 403 without the header for a caller who may not act for someone else. Needs Temporal and envtest |
| `go test -tags e2e ./test/e2e -run TestAPushedPersonWritesTwiceAndApprovesThroughTheBinary` | The server binary with SCIM, `--connect-by-email` and an in-process worker. Pocket ID's POST makes a person with an address. A bridge's `POST /v1/connect` adds her Slack account for her address in other letters, and for no other address or second account. Her second message is hers, and her approval of a task that her name alone may answer finishes the run. Needs Temporal and envtest |
| `go test -tags e2e ./test/e2e -run TestAStrangerConnectsFromSlackWithTheButtonThroughTheBinary` | The same server, and the bridge with a fake Slack. A person whom no record lists uses `/kw whoami` and reads a private note with the button "Connect my account". The button's link opens with the person's ID token and connects them, and their next command is served. Needs Temporal and envtest |
| `go test -tags e2e ./test/e2e -run TestAPersonConnectsASlackAccountWithALinkThroughTheBinary` | The server binary with `--connect-link-url`, no SCIM, and a record that an operator made for a sign-in name. A bridge's `POST /v1/connect` with a handle answers a link. The person's ID token gets `ready` at `POST /v1/connect/link` with nothing written, then `connected`, and the record lists the Slack account. Needs Temporal and envtest |
| `go test -tags e2e ./test/e2e -run TestAGroupOfPushedPeopleAnswersATaskThroughTheBinary` | The server binary with SCIM and an in-process worker. Pocket ID's `POST /Groups` makes the group Site Team with jan in it, and a run that waits for `pocket-id:Site Team` shows him the task and ida none. A `PUT` that drops him refuses his answer, a `PUT` that lists him again lets him approve and the run complete, and a `DELETE` removes the Group. Needs Temporal and envtest |
| `go test -tags e2e ./test/e2e -run TestAPushedPersonSignsInAndIsRefusedOnceRemovedThroughTheBinary` | The server binary with `--scim-tokens` and an OIDC issuer. A record made by hand with only a Slack account and a handed-over `scim` block gets its sign-in from Pocket ID's POST, and a new person gets a record, with no second record for either. Each signs in with an ID token whose subject is the pushed ID. The SCIM token opens no inbox route, and an inbox token doesn't open `/scim/v2/`. A DELETE refuses the new person, and a push with her active lets her in again. Needs Temporal and envtest |
| `go test -tags e2e ./test/e2e -run TestTheBinaryTakesAPersonFromTheRecordOfTheirSlackAccount` | The server binary with a `Person` record that lists a Slack account: a caller with the `chataccounts` grant sends the account and gets the record's person with `githubID`, whatever name is beside it. An account that no record lists gets 403 with `no_record`. A caller with the `people` grant acts by name for someone with a record and gets `no_record` for anyone else. One with the `readers` grant reads and can't start a run or answer a task. A second record with the account makes it nobody's, and a caller without the grant gets 403. Needs Temporal and `KUBEBUILDER_ASSETS` |
| `go test -tags e2e ./test/e2e -run TestReviewLoopThroughTheBinaries` | `examples/review-loop`, applied unchanged to envtest, through the worker and server binaries against the fake gateway. Signed `issues` deliveries start the runs and signed `workflow_run` deliveries report CI. Another workflow's run doesn't end the `ci` wait. A failed CI run, a review that asks for changes and alice's rejection in the inbox each send the run back to `implement`, and each reason reaches `implement`'s next message. A `skipped` CI run counts as a pass. Each `implement` visit after the first continues the first visit's kagent session. The inbox lists the stages of `conversation.checklist` in order, each with its state, while the run is open and after it ends. The test checks each stage's visits, the transitions the run's history records and the run's output. In a second run, `implement` skips its sixth visit and goes to `stuck`, and in a third, a review without a verdict goes to `stuck`. At a merge approval, the agent in `conversation.agent` answers alice's question and the approval stays open. The same message without `answer` then closes it. At another, the reviewer answers in prose with a JSON object after it, and the approval opens again with that answer as its `body`. A bridge lists the phrase that alice may use in Slack, starts the run she asked for once, and finds its thread in the runs list. The inbox shows what a run of another Workflow is about, from `conversation.about`, once the agent step that knows it has succeeded. Alice cancels a run through the inbox, and it ends `Canceled` with one message that no agent step read. Needs Temporal and envtest, and runs in its own Temporal namespace. A question of the coder goes to alice before the first review, and after it to the reviewer, in the session that reviewed the commit. |
| `go test -tags e2e ./test/e2e -run TestRefactorInWavesThroughTheBinaries` | `examples/refactor`, applied unchanged to envtest, through the worker and server binaries against the fake gateway. Alice may start the refactor but not a wave. Bob approves each repository's merge, and alice, who started the refactor, isn't asked. She approves the second wave, in which the agent fails on one repository. The last gate names that repository to her, and the run completes once she approves it. Each called run names its parent, the inbox gives the wave's `conversation.place`, and `kw_steps_total` counts five calls, one failed. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestOnlyTheWorkerPollsThroughTheProxy` | Envoy with the config the chart renders for `temporal.proxy`, in front of the dev server. The server, authoring and controller certificates get `PermissionDenied` on every worker-only method, including a forged task token and `RespondActivityTaskCompletedById`, and a rogue worker with each completes no workflow task. A client with no certificate, or one from another CA, fails the TLS handshake. The worker's certificate polls and decides a human task, and a renewed proxy certificate is served without a restart. Needs Temporal, `helm`, and `envoy` on `PATH` or in `KW_E2E_ENVOY`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestTokenPassthroughIsRefusedAtRunTime` | The worker reads the agent when its step runs: a run completes, then its agent's `RemoteMCPServer` turns on `tokenPassthrough`, and a run of the same definition fails with `AgentForwardsToken` before any message reaches the fake gateway. Needs only Temporal, and runs its worker on its own task queue |
| `go test -tags e2e ./test/e2e -run TestExcludeInitiatorMatchesTheInitiatorsAccountInTheirSystem` | A GitHub delivery from a renamed login and a shared-token CloudEvent to the server binary on envtest, both triggering an approval whose policy sets `excludeInitiator`. Bob, whose inbox token names the sender's GitHub ID, neither sees nor may approve the GitHub run, and alice, whose old login the delivery names, approves it. The CloudEvent's run fails at the approval with `InitiatorUnmapped` and leaves no task. Needs Temporal and envtest |
| `go test -tags e2e ./test/e2e -run TestKeyedEventsRunOneAtATime` | Two pull request deliveries with one concurrency key, through the server and worker binaries on envtest: while the first run is held on the fake gateway, the second run doesn't exist and a run for another pull request completes. Once the first is released, it closes before the second starts, a third delivery for the pull request runs at once, and the lane stays open, idle, for a retried `StartRuns`. Records `run_lane_v1` and `workflow_run_keyed_v1`. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestRunsSurviveTheDeathOfAServerAndAWorker` | As many server, worker and controller binaries as the chart's `replicas` values say, on envtest against the fake gateway. The test kills one of each with SIGKILL. The worker dies while it has a call to the agent out. Its run finishes, and the agent gets that message twice with one ID and works on it once. The server dies while 20 signed deliveries arrive, after it took one of them and before the sender has the answer. The test sends each delivery without a 2xx again, and each starts one run. Alice answers an approval that opened before both deaths. The controller that leads dies, and another compiles a changed Workflow. Takes about 3.5 minutes, because Temporal repeats the lost call only after 3 (`engine.LongestActivity`). Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestReplacedRunIsCancelled` | Two deliveries for one pull request to a trigger with `policy: replace`, through the server and worker binaries on envtest: the lane cancels the first run in its agent step, the run ends canceled and its kagent task is cancelled on the fake gateway, and the second run starts after the first closed. Records `run_lane_replace_v1`. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestScheduleFiresThroughTheController` | The controller binary on envtest creates a trigger's Temporal Schedule, a tick starts a run that the worker binary finishes, and deleting the trigger deletes the schedule. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestAWrongInputIsRefusedThroughTheBinaries` | With a Workflow that declares its inputs, the controller binary names a misspelled input of a call in `CallsBlocked`, the server binary answers a wrong start with 400, and the call fails. A right start gets the default. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestTwoTenantsAreIsolated` | Two namespaces through the real server and worker binaries: a ServiceAccount sends only to its own namespace's direct source (403 at the other's) and is its run's initiator, each namespace's agents are called as that namespace's invoker (checked with TokenReview on the tokens the fake gateway received), and a person signed in through an in-test OIDC issuer sees and answers only their own namespace's tasks and runs. A token whose email the issuer hasn't verified gets 401. Needs Temporal and the cluster |
| `go test -tags e2e ./test/e2e -run TestJetStreamMessageStartsARun` | A message on an in-process JetStream server, consumed by the server binary through a real nats EventSource, starts a run on real Temporal and is acked, however many deliveries that takes. Needs Temporal and the cluster |
| `go test -tags e2e ./test/e2e -run TestASecretIsSentOnlyToASourceItIsSharedWith` | The server binary on envtest against an in-process NATS server that requires a login. While the source's Secret doesn't list the source in `kworkflow.dev/event-sources`, the server never connects and the source reports `Ready=False` with reason `SecretNotShared`. Once the Secret lists it, the source reports `Ready=True` and a message starts a run that the worker binary dispatches. Needs Temporal and `KUBEBUILDER_ASSETS`, and runs in its own Temporal namespace |
| `go test -tags e2e ./test/e2e -run TestOnlyASecretReaderMayWriteASourceThatUsesIt` | The chart's credentials policy on envtest: a user who may write EventSources but not `get` a Secret can't create a source that logs in with it or checks senders against it, change a source to log in with it, or change the URL of a source that does. A user who may `get` the Secret can create one. Needs `KUBEBUILDER_ASSETS` and `helm` |
| `go test -tags e2e ./test/e2e -run TestKafkaMessageStartsARun` | A message on an in-process Kafka cluster (franz-go's `kfake`), consumed by the server binary through a real kafka EventSource, starts a run on real Temporal and has its offset committed. Needs Temporal and the cluster |
| `go test -tags e2e ./test/e2e -run TestAgentAuthorsAWorkflowUnderApproval` | An agent, through the MCP SDK's client, compiles and applies the Jira example on the authoring binary, the trigger lands suspended under its label, alice approves in the inbox, and the trigger goes live. An edit to the Workflow that nobody approved then makes the controller report `Compiled=False`. Needs Temporal and the cluster |
| `go test -tags e2e ./test/e2e -run TestAgentAddsAToolUnderApproval` | An agent calls `applyTool` on the authoring binary: a tool on another host is refused, nothing exists in the cluster while the request waits, `listMine` shows it waiting through Temporal's visibility store, alice sees the URL in the inbox and approves, and the `RemoteMCPServer` appears under the agent's label. Needs Temporal and the cluster with `test/crds` applied |
| `go test -tags e2e ./test/e2e -run TestAgentProposesAWorkflowByPullRequest` | The GitOps-mode authoring binary against an in-memory GitHub (`internal/fakegithub`): a bad cron opens no pull request, the agent proposes the Jira example, the test merges it and applies the merged file as Flux would, the trigger compiles live under the agent's label, and a delete goes through a second pull request. It applies the file as the cluster's admin with no admission policy installed. `TestDirectMode` in `internal/authoring` checks the policy against a merged file. Needs Temporal and the cluster |
| `go test -tags e2e ./test/e2e -run TestEventToAgentToHuman` | Webhook to real agent to human to approval, with worker crashes and a mid-run edit, then a check suite from `send-github-check-suite.sh` that ends the run's `waitEvent` step. Needs `jq` and `openssl` |
| `bash test/e2e/smoke-deploy.sh "$KUBECONFIG"` | Image, chart, RBAC and a Temporal outage, in the cluster. Needs `helm` and `openssl` |

The smoke script builds the multi-arch Dockerfile, which needs BuildKit. Install the
`docker buildx` plugin first (on macOS with Homebrew, `brew install docker-buildx`).

## MinIO

`TestLargePayloadsStayOutOfHistory` needs an S3-compatible store. It reads
`KW_E2E_S3_ENDPOINT` (default `http://localhost:9000`), and `KW_E2E_S3_USER` and
`KW_E2E_S3_PASSWORD` (both default `minioadmin`). It creates its own bucket on each run. CI
runs MinIO's release binary of `RELEASE.2025-07-23T15-54-02Z`. MinIO's own images are gone
from Docker Hub, so this example uses Bitnami's frozen copy of the same release.

```sh
docker run -d --name kw-minio -p 9000:9000 -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  bitnamilegacy/minio:2025.7.23
go test -tags e2e ./test/e2e -run TestLargePayloadsStayOutOfHistory
docker rm -f kw-minio
```

## Layout

| File | Holds |
|---|---|
| `harness_test.go` | Environment variables, `temporalNamespace`, `waitFor`, `process`, which starts a binary on ports the kernel picks and reads them back from its log, `startPlatform`, which starts the four binaries, `metric`, which sums a series on a process's `/metrics`, `disposableCluster`, which returns the Kubernetes client and the kubeconfig for the binaries, `disposableKubeconfig`, which refuses a `KUBECONFIG` that doesn't name a kind cluster or a vcluster and writes the checked context to a file of its own, `apply`, `webhook`, `recordHistory`, `runInput`, `queueWorker`, and `testCluster` and `noCluster`, the kubeconfigs of an envtest API server and of no cluster |
| `inbox_test.go` | `inboxClient`, one server's inbox API as one user |
| `event_to_human_test.go` | `TestEventToAgentToHuman`, one named helper per phase over a shared fixture |
| `temporal_semantics_test.go` | `TestRealTemporalSemantics` and `withFake`, which runs the engine against the fake gateway |
| `inbox_search_test.go` | `TestInboxListsFromSearchAttributes`, the engine and inbox in-process on real Temporal |
| `wait_event_test.go` | `TestWaitEventRace`, the gateway on a fake Kubernetes client with dispatches moved to the test's own task queue |
| `fan_out_test.go` | `TestFanOutRespectsLimits`, the engine on real Temporal against the fake gateway, with approvals answered and CI events delivered by the test |
| `external_storage_test.go` | `TestLargePayloadsStayOutOfHistory` and `storedHistory`, which reads a history as the server stores it. It starts the binaries itself, with `buildBinary` and `process.env` from the harness |
| `send-release-cut.sh` | Sends a `release.cut` CloudEvent listing real pull requests, for `examples/release-review` |
| `trace_test.go` | `TestTraceFromWebhookToKagent` and `TestTraceFromAConversationMessageToKagent`, with spans kept in memory and the Kubernetes side faked |
| `conversations_test.go` | `TestAConversationIsListedToItsCaller` and `TestABridgesContextReachesTheAgent`, with the Kubernetes side faked |
| `send-github-pr.sh` | Replays a real GitHub pull request as a signed `pull_request.opened` webhook, for a gateway GitHub can't reach |
| `send-github-check-suite.sh` | Replays a commit's GitHub Actions check suite as a signed `check_suite.completed` webhook. With `CONCLUSION` set, it sends one built from its arguments instead |
| `tenancy_test.go` | `TestTwoTenantsAreIsolated`, with an in-test OIDC issuer, the fake gateway and the platform's binaries |
| `jetstream_test.go` | `TestJetStreamMessageStartsARun`, with an in-process NATS server and the platform's binaries |
| `kafka_test.go` | `TestKafkaMessageStartsARun`, with an in-process Kafka cluster and the platform's binaries |
| `credentials_test.go` | `TestASecretIsSentOnlyToASourceItIsSharedWith`, the server and worker binaries on envtest with an in-process NATS server, and `TestOnlyASecretReaderMayWriteASourceThatUsesIt`, the chart's credentials policy on envtest |
| `authoring_test.go` | `TestAgentAuthorsAWorkflowUnderApproval`, `TestAgentAddsAToolUnderApproval`, `TestAgentProposesAWorkflowByPullRequest` and `authoringClient`, an authoring server's tools as one agent |
| `inputs_test.go` | `TestAWrongInputIsRefusedThroughTheBinaries`, the controller, worker and server binaries on envtest |
| `schedule_test.go` | `TestScheduledTriggerStartsAPinnedRun`, the trigger reconciler on a fake Kubernetes client and real Temporal Schedules, `TestScheduleFiresThroughTheController`, the controller and worker binaries on envtest, and `TestOneShotScheduleFiresOnce`, the trigger reconciler on envtest and real Temporal Schedules |
| `encryption_test.go` | `TestPayloadsAreEncryptedAcrossTheBinaries`, the worker and server binaries with a key ring and an in-test OIDC issuer |
| `agent_step_test.go` | `TestAgentStepOutcomesThroughTheBinaries`, the worker and server binaries against the fake gateway |
| `review_loop_test.go` | `TestReviewLoopThroughTheBinaries` and `transitions`, which reads the stages a run chose from its history |
| `refactor_test.go` | `TestRefactorInWavesThroughTheBinaries` |
| `webhook_test.go` | `TestGitHubWebhookStartsARunThroughTheBinaries` and `delivered`, the server and worker binaries on envtest |
| `initiator_test.go` | `TestExcludeInitiatorMatchesTheInitiatorsAccountInTheirSystem`, the server and worker binaries on envtest |
| `concurrency_test.go` | `TestKeyedEventsRunOneAtATime` and `TestReplacedRunIsCancelled`, the server and worker binaries on envtest with a keyed trigger |
| `survival_test.go` | `TestRunsSurviveTheDeathOfAServerAndAWorker`, the server, worker and controller binaries on envtest, with a proxy in front of the servers and one in front of the fake gateway that can lose an answer |
| `temporal_proxy_test.go` | `TestOnlyTheWorkerPollsThroughTheProxy`, Envoy from the chart's config with certificates the test issues |
| `guard_test.go` | `TestDisposableClusterRefusesARealCluster`, which checks that the cluster tests accept only a kind cluster or a vcluster, and `TestFixtureStartsNothingWithoutADisposableCluster`, which runs `newFixture` in a child test process with `KUBECONFIG` unset and a `~/.kube/config` that names a listener. The fixture must fail at the check, and neither that listener nor the one in `TEMPORAL_ADDRESS` may see a connection. Both need no cluster and no Temporal. `TestABinaryNeverInheritsKUBECONFIG` sets `KUBECONFIG` to a `kind-*` context whose server is a listener, starts the server with no `KUBECONFIG` of its own, and checks that the listener gets no request. It needs Temporal |
| `people_test.go` | `TestASuspendedPersonIsRefusedThroughTheBinary`, the server binary with a suspended `Person` in an envtest API server, `TestTheBinaryTakesAPersonFromTheRecordOfTheirSlackAccount`, the same binary with a record that lists a Slack account, and `TestAPushedPersonSignsInAndIsRefusedOnceRemovedThroughTheBinary`, the binary with SCIM on, and `TestAPushedPersonWritesTwiceAndApprovesThroughTheBinary`, the same with connect-by-email, and `TestAPersonConnectsASlackAccountWithALinkThroughTheBinary`, `TestAStrangerConnectsFromSlackWithTheButtonThroughTheBinary`, the binary with a link and no SCIM, and `TestAGroupOfPushedPeopleAnswersATaskThroughTheBinary`, the same with a group that a push writes |
| `env.sh`, `smoke-deploy.sh` | Environment setup and the in-cluster smoke test. Both source `common.sh` for the cluster and container names |
| `kw-e2e-agent.yaml` | The kagent agent that `TestEventToAgentToHuman` calls |

When a binary exits early, or a wait for it times out, the test fails with the end of that
binary's log. The test deletes the logs when it ends. To keep them, add `-artifacts`, as in
`go test -tags e2e -artifacts ./test/e2e -run TestEventToAgentToHuman`. The logs land under
the test's directory in `-outputdir`, which defaults to the current directory.

`hack/record-histories.sh` re-records the histories that `TestReplayRecordedHistories` in
`internal/engine`, `TestReplayRecordedApprovals` in `internal/authoring` and
`TestReplayRecordedThreads` in `internal/chat/thread` replay. It takes your computer's name out of
the files, and then runs these tests and `TestHistoriesNameNoComputer` in `test/docnames`. It needs
Temporal at `TEMPORAL_ADDRESS` and `KUBEBUILDER_ASSETS`, but no cluster and no kagent. Run it after a
change to the commands a workflow issues.
[AGENTS.md](../../AGENTS.md#sources-of-truth) says what else such a change needs.

## Cleanup

```sh
bash test/e2e/env.sh down "$KUBECONFIG"
```

If you started a Colima profile for the tests, stop it with `colima stop --profile kw-e2e`.
