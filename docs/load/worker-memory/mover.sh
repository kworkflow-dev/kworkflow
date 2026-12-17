#!/bin/sh
# Moves each worker process into /sys/fs/cgroup/worker as soon as it starts. The pattern
# matches the binary's absolute path, so it skips shells whose command line names it.
while :; do
  for p in $(pgrep -f '^/[^ ]*/kagent-workflows worker'); do
    grep -q '^0::/worker$' /proc/$p/cgroup 2>/dev/null || { echo "$p" > /sys/fs/cgroup/worker/cgroup.procs && echo "$(date +%T) moved $p"; }
  done
  sleep 0.02
done
