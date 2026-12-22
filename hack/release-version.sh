#!/usr/bin/env bash
# Prints version=<version> when SHA is the merge commit of the release pull request
# labelled LABEL (default autorelease: pending), and nothing when it isn't. Fails when
# another merged pull request also has the label, because release-please would tag it too.
#
#   GH_TOKEN=... hack/release-version.sh OWNER/REPO SHA
#
# Both lookups list pull requests directly. gh's --label filter uses search, which can lag
# behind a merge.
set -euo pipefail

repo=$1
sha=$2
label=${LABEL:-autorelease: pending}

pr=$(gh api "repos/$repo/commits/$sha/pulls" --jq "map(select(
  .base.ref == \"main\" and .merged_at != null and .merge_commit_sha == \"$sha\" and
  any(.labels[]; .name == \"$label\"))) | .[0].number // empty")
[ -n "$pr" ] || exit 0

merged=$(gh api -X GET --paginate "repos/$repo/issues" -f state=closed -f labels="$label" -f per_page=100 \
  --jq '.[] | select(.pull_request.merged_at != null) | .number')
if [ "$merged" != "$pr" ]; then
  echo "::error::Merged pull requests labelled $label: $(paste -sd " " - <<<"$merged"). release-please would tag each, so only #$pr may have it." >&2
  exit 1
fi

gh api -H 'Accept: application/vnd.github.raw+json' "repos/$repo/contents/.release-please-manifest.json?ref=$sha" |
  jq -er '"version=" + ."."'
