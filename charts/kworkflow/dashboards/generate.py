#!/usr/bin/env python3
"""Generate the kworkflow Grafana dashboards as JSON.

Usage, from charts/kworkflow: python3 dashboards/generate.py dashboards
Writes kworkflow-operations.json, kworkflow-workflows.json,
kworkflow-gateway.json and kworkflow-slack.json. CI regenerates them and fails on a diff. A stand-in for
grafana-foundation-sdk.
"""
import json
import sys

PROM = {"type": "prometheus", "uid": "${datasource}"}
LOKI = {"type": "loki", "uid": "${loki}"}
TEMPO = {"type": "tempo", "uid": "${tempo}"}
JOB = 'job="kworkflow"'
QUEUE = 'exported_namespace="kworkflow", taskqueue="kagent_workflows"'
# The Temporal namespace. templates/dashboards.yaml swaps in temporal.namespace. honorLabels
# keeps it in place of the pod's namespace on temporal_ series.
TEMPORAL = 'namespace="kworkflow"'


def target(expr, legend="", ds=PROM, instant=False, ref="A"):
    t = {"datasource": ds, "expr": expr, "refId": ref}
    if legend:
        t["legendFormat"] = legend
    if instant:
        t["instant"] = True
        t["range"] = False
    return t


def panel(kind, title, x, y, w, h, targets, unit=None, desc=None, **extra):
    p = {
        "type": kind,
        "title": title,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "datasource": targets[0]["datasource"],
        "targets": targets,
    }
    if desc:
        p["description"] = desc
    if unit:
        p["fieldConfig"] = {"defaults": {"unit": unit}, "overrides": []}
    p.update(extra)
    return p


def stat(title, x, y, expr, unit=None, desc=None, steps=None, words=None, width=6):
    """steps are pairs of a color and the value it starts at, the first from None. words name values.
    Without steps, Grafana turns red at 80."""
    p = panel("stat", title, x, y, width, 4, [target(expr, instant=True)], unit, desc,
              options={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "value"})
    if steps:
        defaults = p.setdefault("fieldConfig", {"defaults": {}, "overrides": []})["defaults"]
        defaults["thresholds"] = {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in steps]}
        if words:
            defaults["mappings"] = [{"type": "value", "options": {v: {"text": t} for v, t in words.items()}}]
    return p


def series(title, x, y, w, h, targets, unit=None, desc=None):
    return panel("timeseries", title, x, y, w, h, targets, unit, desc)


def table(title, x, y, w, h, expr, desc=None):
    return panel("table", title, x, y, w, h, [target(expr, instant=True)], None, desc,
                 transformations=[{"id": "labelsToFields", "options": {"mode": "columns"}},
                                  {"id": "merge", "options": {}},
                                  {"id": "organize", "options": {"excludeByName": {"Time": True}}}])


def logs(title, x, y, w, h, expr, desc=None):
    return panel("logs", title, x, y, w, h, [target(expr, ds=LOKI)], None, desc,
                 options={"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending"})


def traces(title, x, y, w, h, query, desc=None):
    return panel("table", title, x, y, w, h, [{
        "datasource": TEMPO, "refId": "A", "queryType": "traceql", "query": query, "tableType": "spans", "limit": 50, "spss": 10,
    }], None, desc)


def row(title, y):
    return {"type": "row", "title": title, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "collapsed": False, "panels": []}


def counted(by, window, counter):
    """What counter counted in the window. increase() misses the first count of a new series, so a
    series that is new in the window adds its whole count. The second line has one that came back
    after its container restarted before the window."""
    return (f"sum by ({by}) ((last_over_time({counter}[{window}]) unless last_over_time({counter}[1d] offset {window}))"
            f" or ({counter} unless {counter} offset {window} and on (job, instance, pod) up offset {window} == 1)"
            f" or increase({counter}[{window}])) > 0")


def total(window, counter):
    return f"sum({counted('', window, counter)}) or vector(0)"


def datasource_var(name, label, kind):
    return {
        "name": name,
        "label": label,
        "type": "datasource",
        "query": kind,
        "current": {"text": "default", "value": "default"},
    }


# The Kubernetes namespace of the install, for the Loki selectors.
namespace_var = {
    "name": "namespace",
    "type": "query",
    "datasource": PROM,
    "query": {"query": f"label_values(up{{{JOB}}}, namespace)", "refId": "namespace"},
    "definition": f"label_values(up{{{JOB}}}, namespace)",
    "hide": 2,
    "refresh": 1,
}


def dashboard(uid, title, panels, variables=()):
    return {
        "uid": uid,
        "title": title,
        "tags": ["kworkflow"],
        "timezone": "browser",
        "schemaVersion": 39,
        "time": {"from": "now-24h", "to": "now"},
        "refresh": "1m",
        "templating": {"list": [
            datasource_var("datasource", "Prometheus", "prometheus"),
            datasource_var("loki", "Loki", "loki"),
            namespace_var,
            *variables,
        ]},
        "links": [{"type": "dashboards", "title": "kworkflow", "tags": ["kworkflow"], "asDropdown": True,
                   "keepTime": True, "includeVars": True}],
        "panels": panels,
    }


operations = dashboard("kw-operations", "kworkflow / Operations", [
    stat("Processes up", 0, 0, f"sum(up{{{JOB}}})", desc="Controller, worker and server pods answering scrapes. Expect one per pod."),
    stat("Human tasks open", 6, 0, "max(kw_human_tasks_open)"),
    stat("Oldest queued task", 12, 0, f"max(approximate_backlog_age_seconds{{{QUEUE}}})", "s",
         "Age of the oldest task waiting for the worker. Above a minute means the worker is down or stuck."),
    stat("Locked-session refusals (1h)", 18, 0, total("1h", 'kw_kagent_calls_total{reason="SESSION_LOCKED"}'),
         desc="kagent #3312: openings and answers refused because a failed suspend locked the session."),
    series("Events by outcome", 0, 4, 12, 8,
           [target("sum by (outcome) (rate(kw_events_total[5m]))", "{{outcome}}")], "reqps"),
    series("Event accept latency", 12, 4, 12, 8, [
        target("histogram_quantile(0.5, sum by (le) (rate(kw_event_accept_seconds_bucket[5m])))", "p50"),
        target("histogram_quantile(0.95, sum by (le) (rate(kw_event_accept_seconds_bucket[5m])))", "p95", ref="B"),
    ], "s", "From request start until the durable start returns."),
    series("kagent calls", 0, 12, 12, 8,
           [target("sum by (method, reason) (rate(kw_kagent_calls_total[5m]))", "{{method}} {{reason}}")], "reqps"),
    series("Task queue backlog age", 12, 12, 12, 8,
           [target(f"max by (task_type) (approximate_backlog_age_seconds{{{QUEUE}}})", "{{task_type}}")], "s"),
    series("Workflow task latency p95", 0, 20, 12, 8, [target(
        f'histogram_quantile(0.95, sum by (le, workflow_type) (rate(temporal_workflow_task_execution_latency_seconds_bucket{{{TEMPORAL}}}[5m])))',
        "{{workflow_type}}")], "s"),
    series("Inbox requests", 12, 20, 12, 8,
           [target("sum by (route, outcome) (rate(kw_inbox_requests_total[5m]))", "{{route}} {{outcome}}")], "reqps"),
    series("Event waits", 0, 28, 12, 8, [
        target("max(kw_event_waits_open)", "open"),
        target("max(kw_event_waits_overdue)", "overdue", ref="B"),
    ], desc="Runs waiting in a waitEvent step, and those past their timeout. Overdue above zero means the worker is down or stuck."),
    series("Correlated events by outcome", 12, 28, 12, 8,
           [target("sum by (outcome) (rate(kw_correlated_events_total[5m]))", "{{outcome}}")], "reqps",
           "What mailboxes did with events. dropped means a full mailbox lost a buffered event."),
    series("kagent call time p95", 0, 36, 12, 8, [target(
        "histogram_quantile(0.95, sum by (le, method) (rate(kw_kagent_call_seconds_bucket[5m])))", "{{method}}")], "s",
           "A rise means that kagent is slow. The Workflows dashboard has the time of whole steps."),
    series("Runs that can't go on", 12, 36, 12, 8, [
        target(counted("workflow_type, failure_reason", "1h", f"temporal_workflow_task_execution_failed_total{{{TEMPORAL}}}"), "{{workflow_type}} {{failure_reason}}"),
        target(counted("container", "1h", "kw_payload_decrypt_failures_total"), "{{container}} payload not decrypted", ref="B"),
    ], desc="Failed workflow tasks per hour. Temporal tries each again, and its run waits until one works. NonDeterminismError means that this release can't replay a run from another one."),
    series("Failed activities", 0, 44, 12, 8, [target(
        counted("activity_type", "1h", f"temporal_activity_execution_failed_total{{{TEMPORAL}}}"), "{{activity_type}}")],
           desc="Failed tries per hour. The worker tries most of them again. Notify is the notice of a new human task, and StartRuns and DeliverAll take an event to its runs."),
    series("Failed calls to Temporal", 12, 44, 12, 8, [target(
        f"sum by (container, operation, status_code) (rate(temporal_long_request_failure_total{{{TEMPORAL}}}[5m]))", "{{container}} {{operation}} {{status_code}}")], "reqps",
           "Polls for work that failed. While they fail without a break, the worker can't reach Temporal and no run goes on."),
    series("Controller errors and missed schedules", 0, 52, 12, 8, [
        target(f"sum by (controller) (increase(controller_runtime_reconcile_errors_total{{{JOB}}}[1h]))", "{{controller}} error"),
        target(counted("", "1h", 'schedule_missed_catchup_window{exported_namespace="kworkflow"}'), "missed schedule times", ref="B"),
    ], desc="Per hour. The missed times come from Temporal's own metrics."),
    series("Authoring calls", 12, 52, 12, 8,
           [target(counted("tool, outcome", "1h", "kw_authoring_calls_total"), "{{tool}} {{outcome}}")],
           desc="Per hour. A request that the server refused before any tool ran has no tool."),
    series("Container restarts", 0, 60, 24, 6,
           [target(f"changes(process_start_time_seconds{{{JOB}}}[1h])", "{{container}} {{pod}}")],
           desc="Restarts in the same pod, per hour. The end of the last container's log and the pod's last state have the cause."),
    stat("Time since the last list of users", 0, 66, f"time() - max by (namespace) (kw_scim_users_listed_timestamp_seconds{{{JOB}}})", "s",
         "Since the identity provider last asked a server for its users, or since a server started, for each namespace. Empty without SCIM. KworkflowPeoplePushStopped fires at 3 hours, and a disabled person may still act until then.",
         steps=[("green", None), ("red", 10800)]),
    series("SCIM requests", 6, 66, 18, 8,
           [target(counted("resource, method, outcome", "1h", "kw_scim_requests_total"), "{{resource}} {{method}} {{outcome}}")],
           desc="Per hour. Anything but ok was not served: unauthorized is a wrong token, no_tokens a tokens file that can't be read, unavailable a failure at the API server, not_found a record that isn't there, and invalid, conflict, limit and unsupported are pushes that the server won't store."),
    logs("Warnings and errors", 0, 74, 24, 10,
         '{namespace="$namespace", container!="slack"} | json | level=~"WARN|ERROR"',
         "The Slack dashboard has the bridge's lines."),
])

workflow_var = {
    "name": "workflow",
    "label": "Workflow",
    "type": "query",
    "datasource": PROM,
    "query": {"query": "label_values(kw_runs_total, workflow)", "refId": "workflow"},
    "definition": "label_values(kw_runs_total, workflow)",
    "includeAll": True,
    "multi": True,
    "allValue": ".*",
    "current": {"text": "All", "value": "$__all"},
    "refresh": 2,
}

W = 'workflow=~"$workflow"'
FAILED = f'kw_steps_total{{{W}, failure_type!=""}}'

workflows = dashboard("kw-workflows", "kworkflow / Workflows", [
    stat("Runs completed (24h)", 0, 0, total("24h", f'kw_runs_total{{{W}, status="completed"}}')),
    stat("Runs failed (24h)", 6, 0, total("24h", f'kw_runs_total{{{W}, status="failed"}}')),
    stat("Human tasks open", 12, 0, "max(kw_human_tasks_open)"),
    stat("Human tasks timed out (24h)", 18, 0, total("24h", f'kw_human_tasks_total{{{W}, decision="timed_out"}}')),
    series("Runs", 0, 4, 12, 8,
           [target(counted("workflow, status", "1h", f"kw_runs_total{{{W}}}"), "{{workflow}} {{status}}")],
           desc="Runs that ended, per hour. rejected is a run that a person rejected."),
    series("Steps", 12, 4, 12, 8,
           [target(counted("workflow, step, status", "1h", f"kw_steps_total{{{W}}}"), "{{workflow}}/{{step}} {{status}}")],
           desc="Steps that ended, per hour. retried is a failed attempt of an agent step that ran again."),
    table("Steps by outcome (24h)", 0, 12, 12, 8,
          counted("workflow, step, kind, status", "24h", f"kw_steps_total{{{W}}}")),
    table("Human decisions (24h)", 12, 12, 12, 8,
          counted("workflow, step, kind, decision", "24h", f"kw_human_tasks_total{{{W}}}")),
    logs("Decisions (audit)", 0, 20, 24, 10,
         '{namespace="$namespace", container="worker"} | json | audit="true" | line_format "{{.workflow}}/{{.step}} {{.kind}} by {{.responder}} approved={{.approved}} timedOut={{.timedOut}}"',
         "Who decided what. The audit line is the record of human decisions."),
    series("Concurrency lanes", 0, 30, 24, 8,
           [target("sum by (namespace, group, outcome) (increase(kw_lane_events_total[1h]))", "{{namespace}}/{{group}} {{outcome}}")],
           desc="What lanes did with keyed events, per hour. abandoned is an event whose run never started after a day of tries."),
    row("Failures", 38),
    series("Failures by reason", 0, 39, 12, 8,
           [target(counted("failure_type, status", "1h", FAILED), "{{failure_type}} {{status}}")],
           desc="Steps that failed, per hour, by failure type. retried is a failed attempt of an agent step that ran again."),
    table("Top failing steps (24h)", 12, 39, 12, 8,
          f'topk(20, {counted("workflow, step, failure_type, status", "24h", FAILED)})',
          "The steps that failed most, and why."),
    traces("Recent failed steps", 0, 47, 24, 10,
           '{ name = "step failed" && span.kworkflow.workflow =~ "$workflow" }'
           ' | select(span.kworkflow.workflow, span.kworkflow.step, span.kworkflow.failure.type, span.kworkflow.visit, span.kworkflow.run)',
           "A row's span ID opens the run's trace at the failed step. There, each attempt of an agent step is a RunWorkflow:AgentStep_v1 span with a link to the agent's own trace. A run that failed outside a step, such as in its output, isn't listed."),
    logs("Failed runs", 0, 57, 24, 8,
         '{namespace="$namespace", container="worker"} | json | msg="run failed" | workflow=~"$workflow" | line_format "{{.WorkflowID}} {{.error}}"',
         "The ID of each run that failed or was rejected, and why. docs/operations.md, Diagnose a failed run, starts from this ID."),
    row("Slow steps", 65),
    series("Agent step time p95", 0, 66, 12, 8, [target(
        f'histogram_quantile(0.95, sum by (le, workflow, step) (rate(kw_step_seconds_bucket{{{W}, kind="agent"}}[1h])))', "{{workflow}}/{{step}}")], "s",
           "From a step's start to its end, with its retries and the time it waited for a person."),
    table("Slowest steps (24h)", 12, 66, 12, 8,
          f'topk(20, ({counted("workflow, step, kind", "24h", f"kw_step_seconds_sum{{{W}}}")})'
          f' / ({counted("workflow, step, kind", "24h", f"kw_step_seconds_count{{{W}}}")}))',
          "The average time of a step, in seconds. An approval's time is a person's, and a wait_event's is the time until its event."),
], [datasource_var("tempo", "Tempo", "tempo"), workflow_var])

source_var = {
    "name": "source",
    "label": "EventSource",
    "type": "query",
    "datasource": PROM,
    "query": {"query": "label_values(kw_events_total, source)", "refId": "source"},
    "definition": "label_values(kw_events_total, source)",
    "regex": ".+",
    "includeAll": True,
    "multi": True,
    "allValue": ".*",
    "current": {"text": "All", "value": "$__all"},
    "refresh": 2,
}

S = 'source=~"$source"'
DISPATCH = f'{TEMPORAL}, workflow_type="EventDispatch_v2"'
START = f'operation="StartWorkflowExecution", {DISPATCH}'
RUN_START = f'{TEMPORAL}, operation="StartWorkflowExecution", workflow_type="WorkflowRun_v1"'
SERVER_LOGS = '{namespace="$namespace", container="server"} | json'
gateway = dashboard("kw-gateway", "kworkflow / Gateway", [
    row("Traffic", 0),
    stat("Events accepted (1h)", 0, 1, total("1h", f'kw_events_total{{{S}, outcome="accepted"}}')),
    stat("Events answered 503 (1h)", 6, 1, total("1h", f'kw_events_total{{{S}, outcome="unavailable"}}'),
         desc="Senders that don't retry lost these events. KworkflowGatewayUnavailable fires on any."),
    stat("Events rejected (1h)", 12, 1, total("1h", f'kw_events_total{{{S}, outcome="rejected"}}'),
         desc="Senders got a 4xx: a bad signature or token, a caller not allowed, a body too large or malformed, or an unknown source. With EventSource set to All, this includes posts to no known source."),
    stat("Posts to no known source (1h)", 18, 1, total("1h", 'kw_events_total{source=""}'),
         desc="HTTP posts that failed before the gateway found their EventSource, such as a 404 for an unknown path. These carry no source, so the EventSource variable doesn't filter them."),
    series("Events by source and outcome", 0, 5, 12, 8,
           [target(f"sum by (namespace, source, outcome) (rate(kw_events_total{{{S}}}[5m]))", "{{namespace}}/{{source}} {{outcome}}")], "reqps",
           "noMatch means no trigger matched and no correlation key had a value."),
    series("Refused events by source", 12, 5, 12, 8,
           [target(counted("namespace, source, outcome, reason", "1h", f'kw_events_total{{{S}, outcome=~"rejected|unavailable|dead_lettered|dropped"}}'), "{{namespace}}/{{source}} {{outcome}} {{reason}}")], None,
           "Per hour. rejected is a 4xx, or a 503 that callers alone can cause. No alert fires on it, because anyone can post to a source. When a source goes quiet, look for unauthenticated here. unavailable is a 503, or a broker message left for redelivery. dead_lettered and dropped are broker messages that start nothing and are not delivered again."),
    row("Latency", 13),
    series("Accept latency p95 by source", 0, 14, 12, 8,
           [target(f"histogram_quantile(0.95, sum by (le, namespace, source) (rate(kw_event_accept_seconds_bucket{{{S}}}[5m])))", "{{namespace}}/{{source}}")], "s",
           "From the start of a delivery to the durable start, for accepted and duplicate events. An event that runs out of its 8 seconds is answered 503 and isn't timed here."),
    series("Durable start", 12, 14, 12, 8, [
        target(f"histogram_quantile(0.5, sum by (le) (rate(temporal_request_latency_seconds_bucket{{{START}}}[5m])))", "p50"),
        target(f"histogram_quantile(0.95, sum by (le) (rate(temporal_request_latency_seconds_bucket{{{START}}}[5m])))", "p95", ref="B"),
    ], "s", "How long Temporal takes for the one start each event makes, across all sources. It is part of the accept latency."),
    row("Triggers and dispatch", 22),
    series("Trigger skips by reason", 0, 23, 12, 8,
           [target(counted("namespace, source, reason", "1h", f"kw_trigger_skips_total{{{S}}}"), "{{namespace}}/{{source}} {{reason}}")], None,
           "Per hour. Triggers an event started no run for, other than because their filter said no. deadline means the trigger's expressions ran past their share of 4 seconds. The gateway logs each skip at ERROR with the trigger's name."),
    series("Durable start errors", 12, 23, 12, 8,
           [target(f'sum by (status_code) (rate(temporal_request_failure_total{{{START}, status_code!="ALREADY_EXISTS"}}[5m]))', "{{status_code}}")], "reqps",
           "Starts Temporal refused, across all sources. ALREADY_EXISTS is left out, as it is a duplicate event."),
    series("Average fan-out", 0, 31, 12, 8, [target(
        f"(sum(rate(temporal_request_total{{{RUN_START}}}[15m])) - (sum(rate(temporal_request_failure_total{{{RUN_START}}}[15m])) or vector(0)))"
        ' / sum(rate(kw_events_total{outcome="accepted"}[15m]))', "runs started per event")],
           desc="Runs the worker started, over accepted events, across all sources. A keyed target counts when its lane starts the run. A start that Temporal refuses as ALREADY_EXISTS, such as a redelivered event's, doesn't count. A dispatch retries for up to a day, so its runs can start hours after the event, and short windows are noisy."),
    series("Dispatch retries and failures", 12, 31, 12, 8, [
        target(f"sum by (activity_type, failure_reason) (rate(temporal_activity_execution_failed_total{{{DISPATCH}}}[5m]))", "{{activity_type}} {{failure_reason}}"),
        target(f"sum(rate(temporal_workflow_failed_total{{{DISPATCH}}}[5m]))", "dispatch failed", ref="B"),
        target("sum by (kind) (rate(kw_dispatch_dropped_total[5m]))", "dropped {{kind}}", ref="C"),
    ], "reqps", "Run starts and mailbox deliveries that failed an attempt. The dispatch retries each for a day. dispatch failed means no run started and no delivery landed. dropped counts each start or delivery the dispatch gave up on, including in a dispatch that completed."),
    row("Correlation", 39),
    series("Mailbox events by source and outcome", 0, 40, 24, 8,
           [target(counted("namespace, source, outcome", "1h", f"kw_correlated_events_total{{{S}}}"), "{{namespace}}/{{source}} {{outcome}}")], None,
           "Per hour. What mailboxes did with events. dropped means a full mailbox lost a buffered event."),
    row("Server", 48),
    series("Broker consumer problems", 0, 49, 12, 8, [target(
        f'sum by (event_source, msg) (count_over_time({SERVER_LOGS} | event_source=~"$source" | level=~"WARN|ERROR" | msg=~"(nats|jetstream|kafka|message|settle|commit|dead-letter|event not accepted|source not consumed|list event sources|report source status).*" [5m]))',
        "{{event_source}} {{msg}}", ds=LOKI)],
           desc="This counts the warning and error lines of NATS JetStream and Kafka consumers, such as redeliveries, dead letters and failed fetches. Failures to list EventSources carry no source, so they show only with EventSource set to All."),
    series("Kubernetes API requests", 12, 49, 12, 8,
           [target(f'sum by (method, code) (rate(rest_client_requests_total{{{JOB}, namespace="$namespace", container="server"}}[5m]))', "{{method}} {{code}}")], "reqps",
           "Requests from the server process, the inbox's included. Each HTTP event reads its EventSource, a caller token makes a TokenReview and a SubjectAccessReview, and a source with a pinned trigger lists its triggers. A 403 means the server lacks RBAC in a namespace."),
    series("Broker sources consumed", 0, 57, 24, 6,
           [target(f"min by (namespace, source) (kw_consumer_up{{{S}}})", "{{namespace}}/{{source}}")],
           desc="1 while every server consumes the NATS or Kafka source, and 0 while one can't."),
    logs("Gateway warnings and errors", 0, 63, 24, 10,
         f'{SERVER_LOGS} | event_source=~"$source" | level=~"WARN|ERROR"'),
], [source_var])

CALLS = 'kw_slack_calls_total{outcome!="ok", error!="canceled"}'
INBOX_CALLS = 'kw_slack_inbox_calls_total{outcome!="ok", error!="canceled"}'
GAVE_UP = '{__name__=~"kw_slack_gave_up_total|kw_chat_gave_up_total"}'
BRIDGE = 'resource.service.name = "kworkflow-slack"'
slack = dashboard("kw-slack", "kworkflow / Slack", [
    stat("Connected to Slack", 0, 0, "max(kw_slack_connected)",
         desc="1 while the bridge has a Socket Mode connection. At 0, messages, buttons and /kw do nothing. Slack asks for a new connection every few hours, which takes seconds. Empty in webhook mode, which has no connection. The panel for Slack's requests shows what arrives there.",
         steps=[("red", None), ("green", 1)], words={"0": "No", "1": "Yes"}, width=8),
    stat("Given up (24h)", 8, 0, total("24h", GAVE_UP),
         desc="What the bridge, or a thread in Temporal, stopped trying to do in Slack. The panel below has the kinds.",
         steps=[("green", None), ("orange", 1)], width=8),
    stat("Failed calls to Slack (1h)", 16, 0, total("1h", CALLS),
         desc="Calls that Slack refused, limited or didn't answer. The bridge tries most of them again.",
         steps=[("green", None), ("orange", 1)], width=8),
    series("Failed calls to Slack", 0, 4, 12, 8,
           [target(counted("method, error", "1h", CALLS), "{{method}} {{error}}")],
           desc="Per hour, by Web API method and Slack's error. response_url is an answer to /kw, socket a lost connection, and socket.ack an acknowledgement of an event."),
    series("Given up", 12, 4, 12, 8,
           [target(counted("kind", "1h", GAVE_UP), "{{kind}}")],
           desc="Per hour. checklist, buttons and change are messages that no longer change, and order is a message taken without a look at those before it. Each other kind is something that a person needed and never got."),
    series("Calls to Slack", 0, 12, 12, 8,
           [target("sum by (method) (rate(kw_slack_calls_total[5m]))", "{{method}}")], "reqps"),
    series("Failed calls to the inbox", 12, 12, 12, 8,
           [target(counted("acting_for, error", "1h", INBOX_CALLS), "{{acting_for}} {{error}}")],
           desc="Per hour. acting_for is reader for the bridge's own reads, and person when it acts for one, who may not be allowed what they asked for."),
    series("Slack's requests in webhook mode", 12, 20, 12, 8,
           [target('sum by (kind, outcome, reason) (rate(kw_slack_requests_total[5m]))', "{{kind}} {{outcome}} {{reason}}")], "reqps",
           desc="What Slack, or anyone else, sent to the bridges' URL. unsigned has no signature that holds, which anyone can cause and a wrong signing secret causes for all of Slack's. failed got a 503, after which Slack sends an event again. Empty over Socket Mode."),
    series("Failed calls of the worker to the bridge", 0, 20, 12, 8,
           [target(counted("call, reason", "1h", 'kw_chat_calls_total{outcome!="done"}'), "{{call}} {{reason}}")],
           desc="Per hour, for the threads that Temporal keeps. no_answer, unavailable and caller mean that the bridge is down, or can't reach Slack or the inbox, or doesn't take the worker's calls. An alert fires on those."),
    traces("Recent errors", 0, 28, 24, 10,
           f'{{ ({BRIDGE} || name =~ "chat .*") && status = error }}'
           ' | select(span.error.type, span.slack.gave_up, span.chat.gave_up, span.slack.channel, span.slack.thread, span.kworkflow.run)',
           "A row's span ID opens the trace of the event, click, command or poll that the error is in."),
    logs("Warnings and errors", 0, 38, 24, 10,
         '{namespace="$namespace", container="slack"} | json | level=~"WARN|ERROR"',
         "A line's TraceID is the ID of the trace that it's about. docs/operations.md says how to make it a link."),
], [datasource_var("tempo", "Tempo", "tempo")])

out = sys.argv[1]
for name, d in (("kworkflow-operations.json", operations), ("kworkflow-workflows.json", workflows),
                ("kworkflow-gateway.json", gateway), ("kworkflow-slack.json", slack)):
    with open(f"{out}/{name}", "w") as f:
        json.dump(d, f, indent=2)
        f.write("\n")
