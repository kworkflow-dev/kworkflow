# Scheduled regression evals with agentevals

Every morning at 06:00 UTC, the schedule runs the agent under test, `cluster-check`, with a
fixed prompt. A small service, the scorer, scores exactly that step's session in
[agentevals](https://github.com/agentevals-dev/agentevals) against a golden EvalSet, a
recording of a known-good run, and sends its verdict back to the run as an event. Unless a
passing verdict for that session arrives, someone in the `oncall` group gets an inbox task.
No model decides whether the run passed.

Use it to catch a prompt, model or tool change that makes an agent behave differently, such
as calling a different tool for the same question.

## How it works

agentevals reads kagent's OpenTelemetry traces and logs and scores them. It never runs an
agent. kagent sets each session's `contextId` as `gen_ai.conversation.id`, and agentevals
uses that as the session ID, so the `contextId` of the `run` step's agent names that step's
session and nothing else.

The scorer, in [`scorer/`](scorer/), reads a list of gates from a ConfigMap. Each gate names
an agent, a golden EvalSet and a threshold for each agentevals metric. Every 5 seconds the
scorer lists agentevals' sessions. It scores each session of a gated agent once, after
agentevals marks it complete:

1. It exports the session with `GET /api/streaming/sessions/<id>/otlp` and streams the
   export, with the golden from its mounted directory, into `POST /api/evaluate/json`. Each
   threshold becomes the `threshold` of one agentevals metric. An export over
   `-max-export`, 32 MiB by default, fails the scoring.
2. It sends the verdict to the `agentevals-verdicts` EventSource as a CloudEvent of type
   `agentevals.verdict`, with the ID `<session>/<evalSet>` and the data below. `passed` is
   true only when agentevals scored every metric in `thresholds` and each result for it
   passed with a score at or above the threshold. A metric agentevals couldn't score or
   left out, a metric with any failed result, a passed result without a score or below the
   threshold, and an error that stopped every metric all fail the verdict. When scoring fails, the
   scorer still sends a verdict, with `passed: false` and the reason in `error`.

   ```json
   {
     "session_id": "7f3e2a9c-0d41-4c8e-9b6a-2f5d1e8c4a10",
     "agent": "kagent/cluster-check",
     "eval_set": "cluster-check",
     "thresholds": {"tool_trajectory_avg_score": 1},
     "passed": false,
     "scores": {"tool_trajectory_avg_score": 0},
     "details": {"tool_trajectory_avg_score": {"status": "FAILED", "threshold": 1}}
   }
   ```

The scorer scores one session at a time. When the events endpoint refuses a verdict, the
scorer keeps it and sends it again on the next poll. The gateway drops a second copy of an
event ID it has already seen.

The Workflow has four steps:

- `run` asks the agent under test the fixed question. Its agent step, `agent`, runs inside a
  one-item `forEach` with `onFailure: continue`, so when the agent fails, times out or asks
  a question, the run goes on to the alert. The step has no human policy, so a question,
  or a call to a tool bound with `requireApproval: true`, fails it at once. A session that
  stopped on a question isn't the session the golden describes, and the answer would
  continue that session after the scorer had scored it.
- `verdict` runs only when the agent step succeeded. It waits up to 10 minutes for a
  verdict whose correlation key `session` is the agent step's `contextId`. Its filter takes
  only a verdict for the trigger's `evalSet` and `thresholds` that has `passed`.
- `explain` runs only when the verdict failed. The `regression-explainer` agent writes a
  short summary of the scores and details for the alert. It runs inside a `forEach` with
  `onFailure: continue`, so a failed or timed-out summary, or a question, leaves the alert
  without one and doesn't fail the run. When no verdict arrived, there is nothing to
  summarize, so `explain` doesn't run.
- `alert` opens an approval for `oncall` unless the verdict arrived and passed. Its title
  gives the agent step's status when that step didn't succeed. Otherwise it gives the
  session ID with the verdict, or says that no verdict arrived. It adds the summary when
  there is one.

The run's output holds `passed`, the `verdict`, the `sessionId` and the `alert` step's
status. `sessionId` is empty when the agent step didn't succeed.

## What makes a verdict trustworthy

The gate passes only on a verdict event that the server took from the scorer, about the
`run` step's session, for the trigger's golden and thresholds:

- **The sender.** `agentevals-verdicts` has no `secretRef`, so it accepts only Kubernetes
  tokens. The server checks each token with a TokenReview for the audience
  `kworkflow`, then asks the API server whether that identity may `create`
  `eventsources/events` on the source. The Role in `scorer.yaml` allows that only for the
  scorer's ServiceAccount. The scorer sends a projected token with that audience, which the
  kubelet rotates, and reads it again for each verdict.
- **The session.** The source's correlation key is the event's `session_id`, and the wait
  takes only the key value of the `run` step's `contextId`. A verdict about another session
  never reaches the run.
- **The golden and thresholds.** The filter requires the event's `eval_set` and
  `thresholds` to equal the trigger's `evalSet` and `thresholds`. A verdict from a gate with
  a lower threshold, or against another golden, doesn't match, and the run alerts.

These don't protect the gate:

- Anyone who may `create` `eventsources/events` on `agentevals-verdicts` can send a passing
  verdict. A Role or ClusterRole that grants that verb on every EventSource in `kagent`, or
  on `*`, includes it, and so does `cluster-admin`. Review the bindings in `kagent` and the
  cluster-wide ones before you rely on the gate.
- Anyone who can change the scorer's gates ConfigMap, its Deployment or its image controls
  its verdicts. So can anyone who can write to agentevals' REST API or OTLP receivers, which
  check no credentials. The NetworkPolicy limits who reaches them.
- The verdict is only as good as the golden and the metrics. A golden that records a wrong
  run passes a wrong run.

## Files

| File | Holds |
|---|---|
| `agent.yaml` | The agent under test. Replace it with your own. |
| `workflow.yaml` | The `Workflow`, the schedule `WorkflowTrigger`, the `agentevals-verdicts` `EventSource`, the `regression-explainer` `Agent` and the golden EvalSets `ConfigMap` |
| `scorer.yaml` | The scorer's `ServiceAccount`, `Deployment` and gates `ConfigMap` in namespace `agentevals`, and the `Role` and `RoleBinding` in `kagent` that let it send verdicts |
| `scorer/` | The scorer's Go source, tests and `Dockerfile` |
| `collector-values.yaml` | Values for the OpenTelemetry Collector chart. It sends traces to Tempo and agentevals, agent logs to agentevals, and agentevals' scores to Loki |
| `agentevals-values.yaml` | Values for the agentevals chart, with its gRPC API and MCP server off |
| `network-policy.yaml` | Who may connect to agentevals, and no one to the scorer |

## Prerequisites

- kagent `v1.0.1` with content capture on and its OTLP exporters pointed at the Collector.
  agentevals reads prompts, replies and tool calls from span and log content, so it needs
  `captureContent: true`. That puts every prompt, reply and tool result of every agent in
  the cluster into traces and logs, including secrets a tool prints. Keep the Collector,
  Tempo, Loki and agentevals as private as the data the agents touch.

  ```sh
  C=http://otel-collector-opentelemetry-collector.agentevals.svc.cluster.local:4317
  helm upgrade kagent oci://ghcr.io/kagent-dev/kagent/helm/kagent -n kagent --version 1.0.1 \
    --reuse-values \
    --set-string config.runtimeDefaults.telemetry.traces.endpoint=$C \
    --set-string config.runtimeDefaults.telemetry.logs.endpoint=$C \
    --set config.runtimeDefaults.telemetry.captureContent=true
  ```

- The OpenTelemetry Collector and agentevals, from `collector-values.yaml` and
  `agentevals-values.yaml`. Set your Tempo and Loki endpoints in `collector-values.yaml`
  first. agentevals keeps sessions in memory, at most 100 of them, each for two hours after it
  completes.
- kworkflow with `kagent` in `server.namespaces`, and inbox users in the `oncall` group.
  For people who sign in with OIDC, the inbox names the issuer's group `oidc:oncall`, so list
  that in the policies instead. The scorer's token audience, `kworkflow`, is the
  server's default `--event-token-audience`. If you changed it, change the audience in
  `scorer.yaml` too.
- Keep the worker's default sampler. The sampler decides on each agent trace separately,
  and agentevals can't score a trace that wasn't kept. Don't set a ratio sampler such as
  `parentbased_traceidratio` in the worker. To sample, use tail sampling in the Collector.
  See [Traces](../../docs/operations.md#traces).

## Install

Each release publishes the scorer image as
`ghcr.io/kworkflow-dev/kworkflow/agentevals-scorer:<version>`, for `linux/amd64` and
`linux/arm64`. Each release PR sets the tag in `scorer.yaml` to the release version. Every
push to `main` also publishes the tags `sha-<commit>` and `main`. Until a release includes
the scorer, the version tag in `scorer.yaml` doesn't exist yet, so set the image to
`:main` or `:sha-<commit>`.

The image pulls without a secret once the package is public. A new package starts private,
and an owner makes it public once, as
[CONTRIBUTING.md](../../CONTRIBUTING.md#make-a-new-package-public) describes. If a pull
fails with an authorization error, create a pull secret from a GitHub token with
`read:packages`, and uncomment `imagePullSecrets` in `scorer.yaml`:

```sh
kubectl create namespace agentevals
kubectl -n agentevals create secret docker-registry ghcr-pull --docker-server=ghcr.io \
  --docker-username=<github-user> --docker-password=<token>
```

To use your own build, build the image from the repository root, push it to your registry,
and set it as `image` in `scorer.yaml`:

```sh
docker build -f examples/agentevals-regression/scorer/Dockerfile -t registry.example.com/agentevals-scorer:v1 .
docker push registry.example.com/agentevals-scorer:v1
```

If your kworkflow server isn't the release `kworkflow` in namespace
`kworkflow`, change `-events-url` in `scorer.yaml`. Then install the Collector and
agentevals, and apply the files. Skip `kubectl create namespace` if you created it for the
pull secret:

```sh
kubectl create namespace agentevals
helm install otel-collector opentelemetry-collector \
  --repo https://open-telemetry.github.io/opentelemetry-helm-charts \
  -n agentevals -f collector-values.yaml
helm install agentevals oci://ghcr.io/agentevals-dev/agentevals/helm/agentevals \
  --version 0.16.1 -n agentevals -f agentevals-values.yaml
kubectl apply -f network-policy.yaml -f agent.yaml -f workflow.yaml -f scorer.yaml
kubectl -n kagent get workflows,workflowtriggers,agents
```

The `Compiled` column reads `True` for the workflow and the trigger, and both agents become
`READY`. The scorer logs `polling` when it starts.

## Make a golden EvalSet

A golden is an agentevals EvalSet, in Google ADK's EvalSet JSON, made from one run you
checked by hand. The `cluster-check.json` in `workflow.yaml` came from a run of the example
agent. Replace it with one from your own agent:

1. Start a run by hand. The controller names the trigger's Temporal Schedule
   `sched/<namespace>/<trigger>/<key>`. Read the ID from the trigger's `status.schedules`:

   ```sh
   id=$(kubectl -n kagent get workflowtrigger agentevals-regression -o jsonpath='{.status.schedules[0]}')
   temporal schedule trigger --schedule-id "$id" \
     --namespace kworkflow --address temporal-frontend.temporal.svc:7233
   ```

2. Find the session ID. The run alerts, because the golden doesn't describe your agent yet,
   and the task's title holds the session ID. The run's output holds it as `sessionId`. Check in Tempo or in
   agentevals' UI that the agent did the right thing.
3. Within two hours, ask agentevals for the session as an EvalSet:

   ```sh
   kubectl -n agentevals port-forward svc/agentevals 8001:8001 &
   curl -s localhost:8001/api/streaming/create-eval-set -H 'Content-Type: application/json' \
     -d '{"session_id": "<session ID>", "eval_set_id": "cluster-check"}' | jq .data.evalSet
   ```

4. Trim what changes from run to run. Keep each invocation's `user_content` and the `name`
   and `args` of each entry in `intermediate_data.tool_uses`. Drop the `tool_responses`, the
   tool call IDs and `creation_timestamp`. Keep `final_response` only if a threshold names a
   metric that reads it.
5. Save it under the `agentevals-golden` ConfigMap as `<eval_set>.json`, apply it, and
   approve the run's alert. The scorer reads the file for each session, and the kubelet
   updates the mounted file a minute or two after the apply.

agentevals pairs the session with the golden's only case, or, when the golden has several
cases, with the one whose first user message has the same text. A session that matches no
case can't be scored, and the run alerts. Keep the `run` step's `message` the same as in the
run the golden came from, so each run is compared with a golden for the same question.

## Gates and thresholds

The scorer's gates, in the `agentevals-scorer-gates` ConfigMap, say what to score:

```json
[{"agent": "kagent/cluster-check", "evalSet": "cluster-check", "thresholds": {"tool_trajectory_avg_score": 1.0}}]
```

`agent` is the agent's namespace and name, as kagent reports it in the session's
`gen_ai.main_agent.id`. The scorer scores the sessions of that agent, whatever started them.
`thresholds` maps each agentevals metric to its lowest passing score, from 0 to 1. The
trigger's `evalSet` and `thresholds` inputs must equal the gate's, or the run's wait ignores
the verdict and alerts. Change both together. The scorer reads its gates when it starts, so
restart it after a change.

- `tool_trajectory_avg_score` compares the tool calls, names and arguments, with the
  golden's. With `1.0`, every call must match. It needs no model.
- `response_match_score` compares the final reply's words with the golden's (ROUGE-1). It
  needs no model either, but a reply that quotes live data, such as resource ages, scores
  lower on every run. Start low, such as `0.5`.
- Judge metrics such as `final_response_match_v2` and the `rubric_based_*` metrics run inside
  agentevals, which calls a model for each one. Name them in the gate like any other metric,
  and give agentevals that model's credentials. Each scoring pays for the calls. See
  agentevals' docs.
- Metrics that only report a value, such as `tool_call_count_v1`, take no threshold.
  agentevals rejects one, and the run alerts.

## What to expect

- A run that matches the golden completes with `passed: true`, the verdict and `alert:
  skipped`.
- A failed verdict, or none within 10 minutes, opens an approval task for `oncall`, titled
  with the session ID and the verdict, such as `"tool_trajectory_avg_score": {"status":
  "FAILED", "threshold": 1}`, and the summary. Approve it when the change is intended, then
  replace the golden. Reject it, or let the 12-hour deadline pass, and the run fails.
- When the agent under test fails, times out or asks a question, the alert opens at once,
  titled with the agent step's status, such as `failed`.
- A failed run shows in the chart's `KworkflowRunsFailing` alert.
- The scorer logs every verdict as a `scored session` line with the session, the eval set,
  `passed`, the scores and any error, and a refused send as `verdict not delivered`.
- agentevals also records each score as a `gen_ai.evaluation.result` log record with the
  session's `gen_ai.conversation.id`. `collector-values.yaml` sends those records to Loki, so
  in Grafana scores appear only through Loki. Tempo doesn't show them.

The verdict usually arrives some seconds after the `run` step ends, once agentevals marks the
session complete. The wait subscribes when the `verdict` step starts, and the source keeps an
event for up to a day for a run that hasn't subscribed yet, so a verdict that arrives first
still counts.

## Limits

- **A restarted scorer skips what it missed.** On its first successful poll, the scorer
  marks every complete session agentevals holds as done, so a restart doesn't score them
  again. A session that completed while no scorer ran gets no verdict, and neither does a
  session whose verdict the events endpoint had refused before the restart. Its run alerts
  after 10 minutes. Start that run again.
- **Sessions live in memory.** agentevals keeps at most 100 sessions, each for two hours after
  it completes, and loses them all on restart. A run whose session agentevals dropped before
  the scorer saw it complete alerts. Keep goldens in the ConfigMap, not in agentevals.
- **One session at a time.** The scorer scores sessions one after another, and each
  agentevals request may take a minute. Many gated sessions that complete at once can take
  longer than the 10-minute wait.

## Risks

- **Content in traces.** `captureContent: true` is cluster-wide in kagent `v1.0.1`. Every
  agent's prompts and tool output go to the Collector, Tempo, Loki and agentevals, and they
  hold it as long as they keep traces and logs.
- **No authentication on agentevals.** Its REST API, OTLP receivers, MCP server and gRPC API
  check no credentials. `agentevals-values.yaml` turns the MCP server and gRPC API off.
  `network-policy.yaml` admits only the Collector to the OTLP receivers and only the scorer
  to the REST API, and admits nothing to the scorer, which serves nothing. The policy needs
  a CNI that enforces NetworkPolicy. The Collector itself accepts OTLP from any pod unless
  you add a policy for it, so a pod that can reach it can send spans that agentevals scores.
- **Built-in tools on the explainer.** kagent `v1.0.1` gives every agent built-in tools on
  top of its `tools`, and neither the `Agent` nor the `Harness` can remove them per agent. The
  runtime always adds `read_file`, `write_file` and `edit_file`. They work only inside the
  agent's sandboxed workspace. `bash`, `list_files`, `grep_file` and `ask_user` can be turned
  off, but only for every agent in the cluster, with these kagent Helm values:

  ```yaml
  config:
    runtimeDefaults:
      builtinTools:
        disableBash: true
        disableFileSearch: true
        disableAskUser: true
  ```

  The verdict the explainer reads holds agentevals' error text, which can quote the session.
  To keep a model away from it, delete the `explain` step and the summary from the alert's
  title. The gate doesn't depend on it.
- **A young project.** agentevals is pre-1.0 and its README says to expect breaking changes.
  We tested this example with chart `0.16.1`. Pin the version, and rerun a passing and a
  failing run after each upgrade.
