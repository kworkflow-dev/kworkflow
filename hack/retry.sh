#!/usr/bin/env bash
# Runs a command up to 3 times, waiting RETRY_DELAY seconds (default 20) after the first
# failure and twice that after the second. Exits with the last try's status.
# test_retry.py tests it.
set -uo pipefail
for try in 1 2 3; do
  "$@" && exit 0
  status=$?
  [ "$try" -lt 3 ] || exit "$status"
  echo "Try $try of $1 failed with status $status, retrying" >&2
  sleep $((${RETRY_DELAY:-20} * try))
done
