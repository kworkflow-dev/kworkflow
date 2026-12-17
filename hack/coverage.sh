#!/usr/bin/env bash
# Prints statement coverage per package from a profile written with -coverpkg=./..., and fails
# when the total is below COVERAGE_FLOOR. With -coverpkg every test binary reports every
# package, so a block counts as covered when any test binary ran it.
#   go test ./... -coverpkg=./... -coverprofile=coverage.out
#   hack/coverage.sh coverage.out
set -euo pipefail
profile=${1:-coverage.out}
floor=${COVERAGE_FLOOR:-85.0}
module=$(go list -m)

awk -v module="$module/" -v floor="$floor" '
  NR == 1 { next }
  {
    block = $1
    stmts[block] = $2
    if ($3 > 0) hit[block] = 1
  }
  END {
    for (block in stmts) {
      pkg = block
      sub(/:.*/, "", pkg)
      sub(/\/[^\/]*$/, "", pkg)
      sub(module, "", pkg)
      total[pkg] += stmts[block]
      all += stmts[block]
      if (block in hit) { covered[pkg] += stmts[block]; done += stmts[block] }
    }
    print "| Package | Coverage | Statements |"
    print "|---|---|---|"
    n = 0
    for (pkg in total) names[++n] = pkg
    for (i = 2; i <= n; i++) for (j = i; j > 1 && names[j] < names[j-1]; j--) { t = names[j]; names[j] = names[j-1]; names[j-1] = t }
    for (i = 1; i <= n; i++) printf "| `%s` | %.1f%% | %d |\n", names[i], 100 * covered[names[i]] / total[names[i]], total[names[i]]
    pct = 100 * done / all
    printf "\n**Total: %.1f%%** of %d statements. Floor: %.1f%%.\n", pct, all, floor
    if (pct < floor) { printf "\nCoverage %.1f%% is below the %.1f%% floor.\n", pct, floor; exit 1 }
  }' "$profile"
