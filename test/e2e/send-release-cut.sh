#!/usr/bin/env bash
# Send a release.cut CloudEvent that lists real pull requests, for examples/release-review.
#
#   RELEASE_TRAIN_TOKEN=... test/e2e/send-release-cut.sh <owner/repo> <version> <server-url> <pr-number>...
#
# Each pull request's title and head commit come from GitHub through the gh CLI, logged in,
# so the release's ci waits match the check suites that send-github-check-suite.sh replays.
# NAMESPACE and SOURCE pick the EventSource and default to kagent and release-train.
set -euo pipefail

if [ $# -lt 4 ] || [ -z "${RELEASE_TRAIN_TOKEN:-}" ]; then
  sed -n '4p' "$0" >&2
  exit 2
fi
repo="$1" version="$2" server="$3"
shift 3

prs='[]'
for number in "$@"; do
  pr="$(gh api "repos/$repo/pulls/$number" \
    --jq '{number: .number, title: .title, repo: .base.repo.full_name, headSha: .head.sha}')"
  prs="$(jq -c --argjson pr "$pr" '. + [$pr]' <<<"$prs")"
done
body="$(jq -nc --arg version "$version" --arg repo "$repo" --argjson prs "$prs" \
  '{specversion: "1.0", id: "release-\($repo)-\($version)", source: "release-train",
    type: "release.cut", data: {version: $version, prs: $prs}}')"

curl -sS -X POST "$server/v1/events/${NAMESPACE:-kagent}/${SOURCE:-release-train}" \
  -H "Authorization: Bearer $RELEASE_TRAIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary "$body"
echo
