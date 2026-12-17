#!/usr/bin/env bash
# Replay a commit's GitHub Actions check suite as a signed check_suite.completed webhook.
#
#   GITHUB_WEBHOOK_SECRET=... test/e2e/send-github-check-suite.sh <owner/repo> <sha> <server-url>
#
# Use it with send-github-pr.sh when GitHub can't reach the gateway: a run waiting for CI
# on the pull request's head commit sees the same event.data a delivery from GitHub would
# carry. Reading the suite needs the gh CLI, logged in. With CONCLUSION set, the script
# sends a suite with that conclusion instead and reads nothing from GitHub, as the e2e test
# does. NAMESPACE and SOURCE pick the EventSource and default to kagent and github. The
# gateway identifies a GitHub event by its body, so sending the same suite twice is a
# duplicate the second time.
set -euo pipefail

if [ $# -ne 3 ] || [ -z "${GITHUB_WEBHOOK_SECRET:-}" ]; then
  sed -n '4p' "$0" >&2
  exit 2
fi
repo="$1" sha="$2" server="$3"

if [ -n "${CONCLUSION:-}" ]; then
  suite="$(jq -nc --arg sha "$sha" --arg conclusion "$CONCLUSION" \
    '{id: 1, head_sha: $sha, status: "completed", conclusion: $conclusion, app: {slug: "github-actions"}}')"
  repository="$(jq -nc --arg repo "$repo" '{full_name: $repo}')"
else
  suite="$(gh api "repos/$repo/commits/$sha/check-suites" \
    --jq '[.check_suites[] | select(.app.slug == "github-actions")] | max_by(.id)')"
  repository="$(gh api "repos/$repo")"
fi
if [ -z "$suite" ] || [ "$suite" = null ]; then
  echo "no GitHub Actions check suite on $repo@$sha" >&2
  exit 1
fi
body="$(jq -nc --argjson suite "$suite" --argjson repository "$repository" \
  '{action: "completed", check_suite: $suite, repository: $repository}')"
signature="sha256=$(printf '%s' "$body" | openssl dgst -sha256 -hmac "$GITHUB_WEBHOOK_SECRET" | awk '{print $NF}')"

curl -sS -X POST "$server/hooks/${NAMESPACE:-kagent}/${SOURCE:-github}" \
  -H 'Content-Type: application/json' \
  -H 'X-GitHub-Event: check_suite' \
  -H "X-GitHub-Delivery: replay-${repo//\//-}-$sha-$(date +%s)" \
  -H "X-Hub-Signature-256: $signature" \
  --data-binary "$body"
echo
