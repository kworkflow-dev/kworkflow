#!/usr/bin/env bash
# Brings up the disposable e2e environment: Temporal and a kind cluster in the current
# Docker context, or the one DOCKER_CONTEXT names. It writes the cluster's kubeconfig to its
# own file and doesn't switch your kubeconfig or Docker context.
#   env.sh up [kubeconfig-path]
#   env.sh down [kubeconfig-path]
set -euo pipefail

source "$(dirname "$0")/common.sh"
KUBECONFIG_FILE="${2:-${TMPDIR:-/tmp}/kind-kw-e2e.kubeconfig}"
TEMPORAL_IMAGE=temporalio/temporal:1.10.0
export KUBECONFIG="$KUBECONFIG_FILE"

case "${1:-}" in
  up)
    if ! docker ps --format '{{.Names}}' | grep -qx "$TEMPORAL"; then
      docker rm -f "$TEMPORAL" >/dev/null 2>&1 || true
      docker run -d --name "$TEMPORAL" -p 7233:7233 -p 8233:8233 "$TEMPORAL_IMAGE" \
        server start-dev --ip 0.0.0.0 --namespace kagent-workflows \
        --search-attribute KwNamespace=Keyword --search-attribute KwWorkflow=Keyword \
        --search-attribute KwStep=Keyword --search-attribute KwKind=Keyword \
        --search-attribute KwAssignees=KeywordList --search-attribute KwDeadline=Datetime \
        --search-attribute KwWaitKey=Keyword >/dev/null
    fi
    if ! kind get clusters | grep -qx "$CLUSTER"; then
      kind create cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG_FILE" --wait 90s
    else
      kind export kubeconfig --name "$CLUSTER" --kubeconfig "$KUBECONFIG_FILE"
    fi
    kubectl apply -f "$(dirname "$0")/../../deploy/crds" >/dev/null
    kubectl apply -f "$(dirname "$0")/../crds" >/dev/null
    kubectl wait --for=condition=Established crd --all --timeout=60s >/dev/null
    kubectl create namespace kagent --dry-run=client -o yaml | kubectl apply -f - >/dev/null
    echo "KUBECONFIG=$KUBECONFIG_FILE"
    ;;
  down)
    kind delete cluster --name "$CLUSTER" || true
    docker rm -f "$TEMPORAL" >/dev/null 2>&1 || true
    ;;
  *)
    echo "usage: $0 up|down [kubeconfig-path]" >&2
    exit 2
    ;;
esac
