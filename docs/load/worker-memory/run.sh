#!/bin/sh
# run.sh LABEL [NAME=VALUE ...] runs TestLoad with the worker in a fresh 512 MiB cgroup and
# writes its result, logs and memory samples to $OUT/LABEL. The variables go to the test,
# and from it to the server and the worker. See "Worker memory" in docs/load.md.
set -u
here=$(dirname "$(readlink -f "$0")")
label=$1; shift
out=${OUT:-/out}/$label
mkdir -p "$out"
G=/sys/fs/cgroup/worker
rmdir $G 2>/dev/null
mkdir $G && echo 512M > $G/memory.max && echo 0 > $G/memory.swap.max || exit 1
"$here/mover.sh" > "$out/mover.log" 2>&1 & mover=$!
"$here/sampler.sh" "$out/samples.tsv" 2>/dev/null & sampler=$!
# After an OOM kill nothing runs the parked workflows, so the test would only wait out its
# limits. Stop it once the sampler has recorded the kill.
( until [ "$(awk '$1=="oom_kill" {print $2}' $G/memory.events)" != 0 ]; do sleep 2; done
  echo "$(date +%T) oom_kill, stopping the test" > "$out/watchdog.log"; sleep 20; pkill -f load.test ) & watchdog=$!
cd /src/test/load
env KUBEBUILDER_ASSETS="$(cat /root/.cache/kubebuilder-assets-path)" KW_LOAD_OUT="$out" "$@" \
  /work/load.test -test.run TestLoad -test.v -test.timeout 90m > "$out/test.log" 2>&1
echo "test exit $?" >> "$out/test.log"
kill $mover $sampler $watchdog 2>/dev/null
# A test stopped by the watchdog leaves its children running.
pkill -9 -f '^/[^ ]*/kagent-workflows (worker|server)'; pkill -9 -x etcd; pkill -9 -x kube-apiserver
cat $G/memory.peak $G/memory.events > "$out/cgroup-final.txt"
