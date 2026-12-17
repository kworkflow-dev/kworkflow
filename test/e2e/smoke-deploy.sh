#!/usr/bin/env bash
# Proves the image and the chart work in a cluster, including RBAC. Needs env.sh up and helm.
# Usage: smoke-deploy.sh <kubeconfig>
set -euo pipefail

cd "$(dirname "$0")/../.."
export KUBECONFIG="$1"
source "$(dirname "$0")/common.sh"
case "$(kubectl config current-context)" in
  kind-* | vcluster_*) ;;
  *) echo "the current context of $KUBECONFIG must be a kind cluster (kind-...) or a vcluster (vcluster_...)" >&2; exit 1 ;;
esac
IMAGE=kagent-workflows:smoke
NS=kagent-workflows
TOKEN=smoke-alice
KEY=smoke-webhook-key
PF=""
# The outage section stops Temporal, so any exit must bring it back.
trap 'kill $PF 2>/dev/null || true; docker start "$TEMPORAL" >/dev/null 2>&1 || true' EXIT
fail() { echo "FAIL: $*" >&2; kubectl -n "$NS" get pods >&2 || true; exit 1; }
# retry N cmd... runs cmd once a second until it succeeds or N tries are used.
retry() {
  local n="$1" i; shift
  for ((i = 0; i < n; i++)); do "$@" && return 0; sleep 1; done
  return 1
}
sign() { echo "sha256=$(printf '%s' "$1" | openssl dgst -sha256 -hmac "$KEY" -r | cut -d' ' -f1)"; }
post_event() { # delivery-id body
  curl -s -o /dev/null -w '%{http_code}' --max-time 40 -X POST http://localhost:18090/hooks/kagent/smoke \
    -H "X-Hub-Signature-256: $(sign "$2")" -H "X-GitHub-Delivery: $1" -H 'X-GitHub-Event: pull_request' -d "$2"
}
port_forward() {
  kill $PF 2>/dev/null || true
  kubectl -n "$NS" port-forward svc/kagent-workflows-server 18090:8080 >/dev/null 2>&1 &
  PF=$!
  retry 20 curl -fs -o /dev/null http://localhost:18090/healthz || true
}

docker build -q -t "$IMAGE" . >/dev/null
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null
docker network connect kind "$TEMPORAL" 2>/dev/null || true

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$NS" create secret generic inbox-tokens \
  --from-literal=tokens.json="{\"$TOKEN\":{\"user\":\"alice\"}}" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
KEYS="$(mktemp -d)"
openssl genpkey -algorithm ed25519 -out "$KEYS/key.pem"
openssl pkey -in "$KEYS/key.pem" -pubout -out "$KEYS/public.pem"
kubectl -n "$NS" create secret generic response-signing --from-file=key.pem="$KEYS/key.pem" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
helm upgrade --install kagent-workflows charts/kagent-workflows -n "$NS" \
  --set image.repository="${IMAGE%:*}",image.tag="${IMAGE#*:}",temporal.address="$TEMPORAL:7233" \
  --set-file 'responseSigning.publicKeys[0]'="$KEYS/public.pem" >/dev/null
rm -r "$KEYS"
for d in controller worker server; do
  kubectl -n "$NS" rollout status "deploy/kagent-workflows-$d" --timeout=120s >/dev/null || fail "$d did not become ready"
done
echo "ok: all components ready"

kubectl -n kagent apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Secret
metadata: {name: smoke-hook, annotations: {kworkflow.dev/event-sources: smoke}}
stringData: {current: $KEY}
---
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata: {name: smoke}
spec:
  webhook:
    profile: github
    secretRef: {name: smoke-hook, keys: [current]}
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata: {name: smoke}
spec:
  humanPolicies:
    p: {users: [alice]}
  steps:
    - name: ok
      approval: {policy: p, title: Smoke}
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata: {name: smoke}
spec:
  workflowRef: {name: smoke}
  sources:
    - eventSourceRef: {name: smoke}
EOF

has_revision() { revision="$(kubectl -n kagent get workflow smoke -o jsonpath='{.status.latestRevision}')"; [ -n "$revision" ]; }
retry 60 has_revision || fail "controller did not write status (RBAC?)"
echo "ok: controller wrote status: $revision"

port_forward

ID="smoke-$(date +%s)"
CODE="$(post_event "$ID" '{"action":"opened","number":1,"after":"'"$ID"'","pull_request":{},"sender":{"login":"bob"}}')"
[ "$CODE" = 202 ] || fail "webhook returned $CODE, want 202 (server may lack RBAC for sources, secrets or triggers)"
echo "ok: signed webhook accepted"

auth=(-H "Authorization: Bearer $TOKEN")
first_task() { TASK="$(curl -s "${auth[@]}" http://localhost:18090/v1/tasks | jq -r '.tasks[0].id // empty')"; [ -n "$TASK" ]; }
retry 30 first_task || fail "no human task appeared, so the in-cluster worker is not processing"
echo "ok: in-cluster worker created a human task"

BODY="$(jq -n --arg id "$TASK" '{id: $id, approved: true}')"
CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST "${auth[@]}" http://localhost:18090/v1/tasks/respond -d "$BODY")"
[ "$CODE" = 200 ] || fail "respond returned $CODE"
echo "ok: approval recorded"

for d in controller worker server; do
  non_root="$(kubectl -n "$NS" get deploy "kagent-workflows-$d" -o jsonpath='{.spec.template.spec.securityContext.runAsNonRoot}')"
  [ "$non_root" = true ] || fail "$d is not set to run as non-root"
done
if kubectl -n "$NS" auth can-i get secrets -n kagent --as="system:serviceaccount:$NS:kagent-workflows-worker" 2>/dev/null | grep -qx yes; then
  fail "worker can read secrets, but only server should"
fi
echo "ok: worker has no access to secrets"

# During a Temporal outage, senders must get a retryable 503, and the server must stay up
# even if it restarts. The dev server keeps state in memory, so this test runs last.
OUTAGE="outage-$(date +%s)"
EVENT='{"action":"opened","number":2,"after":"'"$OUTAGE"'","pull_request":{},"sender":{"login":"bob"}}'
docker stop "$TEMPORAL" >/dev/null
CODE="$(post_event "$OUTAGE" "$EVENT")"
[ "$CODE" = 503 ] || fail "webhook during outage returned $CODE, want 503"
echo "ok: webhook during a Temporal outage gets 503"

kubectl -n "$NS" delete pod -l app.kubernetes.io/component=server --wait=false >/dev/null
sleep 3
kubectl -n "$NS" wait pod -l app.kubernetes.io/component=server --for=condition=Ready --timeout=60s >/dev/null \
  || fail "server did not start while Temporal was down"
echo "ok: server starts while Temporal is down"

docker start "$TEMPORAL" >/dev/null
port_forward
redeliver() { CODE="$(post_event "$OUTAGE" "$EVENT")"; [ "$CODE" = 202 ]; }
retry 60 redeliver || fail "redelivery after the outage returned $CODE, want 202"
echo "ok: the sender's retry succeeds once Temporal returns"

kubectl -n kagent delete workflowtrigger/smoke eventsource/smoke workflow/smoke secret/smoke-hook >/dev/null
echo "PASS: deployment smoke test"
