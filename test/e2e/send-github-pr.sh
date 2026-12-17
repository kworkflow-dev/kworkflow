#!/usr/bin/env bash
# Replay a real GitHub pull request as a signed pull_request.opened webhook.
#
#   GITHUB_WEBHOOK_SECRET=... test/e2e/send-github-pr.sh <owner/repo> <number> <server-url>
#
# Use it when GitHub can't reach the gateway, as in a cluster without public ingress:
# the payload is the pull request and repository as GitHub's API returns them, so a
# workflow sees the same event.data a delivery from GitHub would carry. Reading the pull
# request needs the gh CLI, logged in. NAMESPACE and SOURCE pick the EventSource and
# default to kagent and github. The gateway identifies a GitHub event by its body, so a
# second replay of an unchanged pull request is a duplicate and starts no run.
set -euo pipefail

if [ $# -ne 3 ] || [ -z "${GITHUB_WEBHOOK_SECRET:-}" ]; then
  sed -n '4p' "$0" >&2
  exit 2
fi
repo="$1" number="$2" server="$3"

body="$(gh api "repos/$repo/pulls/$number" | jq -c '{action: "opened", number, pull_request: ., repository: .base.repo, sender: .user}')"
signature="sha256=$(printf '%s' "$body" | openssl dgst -sha256 -hmac "$GITHUB_WEBHOOK_SECRET" | awk '{print $NF}')"

curl -sS -X POST "$server/hooks/${NAMESPACE:-kagent}/${SOURCE:-github}" \
  -H 'Content-Type: application/json' \
  -H 'X-GitHub-Event: pull_request' \
  -H "X-GitHub-Delivery: replay-${repo//\//-}-$number-$(date +%s)" \
  -H "X-Hub-Signature-256: $signature" \
  --data-binary "$body"
echo
