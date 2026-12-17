#!/bin/sh
# Runs once in the load container: a child cgroup for the worker, and envtest's binaries.
set -eu
cd /sys/fs/cgroup
mkdir -p init
for p in $(cat cgroup.procs); do echo "$p" > init/cgroup.procs 2>/dev/null || true; done
echo +memory > cgroup.subtree_control
go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.3 use 1.37.0 -p path > /root/.cache/kubebuilder-assets-path
cat /root/.cache/kubebuilder-assets-path
