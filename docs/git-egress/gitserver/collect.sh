#!/bin/sh
# collect.sh OUT ROOT... runs in a sandbox and gathers what run.sh searches for the
# credential. It writes into the new directory OUT:
#   environ     the environment of every process but its own, read from /proc/<pid>/environ
#   reads       the PID and command name of each process whose environment it read
#   counts      how many of those reads succeeded, failed, or found the process gone
#   fs.tgz      the ROOT directories, archived relative to /
#   tar.log     tar's error output
#   tar.status  tar's exit status
# It builds OUT in /dev/shm and moves it into place last.
set -eu
out=$1
shift
tmp=$(mktemp -d -p /dev/shm)

readable=0
unreadable=0
exited=0
: >"$tmp/environ"
: >"$tmp/reads"
for p in /proc/[0-9]*; do
  pid=${p#/proc/}
  [ "$pid" = $$ ] && continue
  if err=$(cat "$p/environ" 2>&1 >>"$tmp/environ"); then
    readable=$((readable + 1))
    echo "$pid $(cat "$p/comm" 2>/dev/null || echo '?')" >>"$tmp/reads"
  else
    case $err in
    *"No such file"* | *"No such process"*) exited=$((exited + 1)) ;;
    *) unreadable=$((unreadable + 1)) ;;
    esac
  fi
done
echo "readable=$readable unreadable=$unreadable exited=$exited" >"$tmp/counts"

for root; do
  shift
  set -- "$@" "${root#/}"
done
status=0
tar -czf "$tmp/fs.tgz" -C / "$@" 2>"$tmp/tar.log" || status=$?
echo "$status" >"$tmp/tar.status"
mv "$tmp" "$out"
