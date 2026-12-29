# Load results

These numbers show how much one server and one worker handle, and which component limits
each number. They come from `test/load`, a Go test behind the `load` build tag, so
`go test ./...` never runs it.

## What the harness measures

The test builds `cmd/kworkflow` and starts `server` and `worker` with the chart's
default flags against the Temporal that `TEMPORAL_ADDRESS` and `TEMPORAL_NAMESPACE` name. It
does not need a dev server. The Kubernetes API is envtest's `kube-apiserver` and `etcd`,
which the test starts with `UseExistingCluster` off, so it touches no cluster. The gateway
reads the EventSource, its Secret, the WorkflowTriggers and the Workflow from that API on
every event, as it does in a cluster. The fake kagent is `internal/fakea2a`, inside the test
process. Each agent task stays working for `KW_LOAD_REPLY_DELAY` (2 s) and then completes.
The engine rechecks a working task every 5 s, so an agent run takes about 5 s end to end.

Each run creates a Kubernetes namespace named `load-<unix time>`. Every workflow it starts
has an ID that begins `evt/<namespace>/` or `run/<namespace>/`, and every approval goes to
one user named after the namespace. The test's queries and cleanup touch only those IDs, so
runs never count each other's work. If the test fails, it terminates its open workflows
before it exits.

### Gateway throughput

The events go to a direct source with a shared bearer token. One trigger matches every
event and starts a workflow with one agent step. vegeta sends events at a constant rate for
each step: 25, 50, 100, 200 and 400 per second, 30 s each by default. vegeta keeps the rate
whatever the latency, so a slow gateway shows as latency, not as a lower rate.

For each step the result records the events sent, the events the gateway accepted (202),
the errors (any other answer, or none), and the latency of every request, errors included,
at p50, p95, p99 and max. Percentiles use the nearest rank, so p99 is the smallest latency
that at least 99% of requests did not exceed. After the last send, the test waits until
every run of the step has finished. A step passes when its p99 is under 250 ms, under 0.1%
of its events fail, its runs finish within `KW_LOAD_DRAIN_LIMIT` (15 minutes), and every
event sampled in the next section has a run. The rates must rise, and the ramp stops at the
first step that fails.

An accepted event only means its dispatch workflow started. Runs can fall behind while the
gateway still answers fast, so the result has two headlines. The first is the highest rate
that passed. The second is the highest passing rate whose runs also started within 1 s at
p99.

Two more figures show whether runs kept up. `runsPerSecond` is the step's runs over the
time from its first send until its last run finished. That time includes the last runs'
agent turn of about 5 s, so a short step understates it. `queues` is Temporal's view of the
engine's task queues at the step's last send: the backlog, the age of the oldest task, and
the rates at which Temporal added and dispatched tasks. A growing backlog means the worker
polls slower than Temporal creates tasks. No backlog while runs fall behind means Temporal
itself is slow.

### Event to run start

For up to 100 accepted events per step, spread evenly over the step, the test reads the
run's start time from Temporal (`DescribeWorkflow`) and subtracts the time it sent
the event. The start time is when the dispatch workflow's `StartRuns` activity created the
run in Temporal, not when the worker began the run's first step. A backlog of the runs' own
workflow tasks shows in the drain time and `runsPerSecond` instead. With 100 samples, p99 is
the second-highest. The difference includes any skew between this machine's clock and Temporal's. The gateway
starts the dispatch workflow before it answers, so the dispatch workflow's start time must
fall inside the request. `clockSkewMs` in the result is how far it fell outside, which
bounds the skew.

### CPU per process

The test reads each process's CPU time from `ps` before and after a step's sends, and
around the inbox list timing. CPU time over wall time is the cores that process used. It
covers `server`, `worker`, `kube-apiserver`, `etcd`, the test process itself (`harness`,
which is vegeta and the fake kagent), and Temporal when `KW_LOAD_TEMPORAL_PID` names its
process. macOS reports CPU time in hundredths of a second. Linux reports whole seconds, so a
short window reads coarsely there. Over the 4 s of 20 lists of 1,000 tasks, 1 s of CPU time
is 0.25 cores.

### Open human tasks

A second source and trigger start a workflow with one approval step, assigned to the run's
one user with a 24 h deadline. For each level in `KW_LOAD_PARK` (1,000, then 10,000), the
test sends events until that many approvals are open and waits until Temporal's visibility
store counts all of them. It then times 20 `GET /v1/tasks` calls as that user. The inbox
answers from one visibility query that it pages 100 executions at a time, so 10,000 tasks
take 100 list calls to Temporal per request. The result records each level's list latency, the CPU each process used while listing, and
the memory of the worker and the server. The chart limits each to 512 MiB. Memory is the Go
heap in use (`go_memstats_heap_inuse_bytes` from each binary's `/metrics`) and the resident
set size from `ps`. On Linux the resident set size is what the container limit counts. On
macOS it drops when the system compresses or swaps idle pages, so compare the heap across
machines. A level passes when the inbox lists every task, and the next level runs only if
this one passed.

At the end the test approves every task through `POST /v1/tasks/respond`, 16 at a time,
and waits until every run has finished.

## Run it

You need the envtest binaries and a Temporal namespace. The test registers the namespace
when it's missing. If the server refuses to register it, create it first. The worker
registers the search attributes it needs in that namespace.

```sh
export KUBEBUILDER_ASSETS=$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@v0.25.3 use 1.37.0 -p path)
```

### Against a dev server

```sh
temporal server start-dev --headless --port 17233 --namespace kw-load &
TEMPORAL_ADDRESS=127.0.0.1:17233 TEMPORAL_NAMESPACE=kw-load \
  KW_LOAD_TEMPORAL_PID=$(pgrep -f 'temporal server start-dev') KW_LOAD_OUT=$PWD/load-out \
  go test -tags load ./test/load -run TestLoad -v -timeout 90m
```

### Against a real Temporal

Use a namespace that holds nothing else, so the load does not compete with real runs and
the inbox user sees only the test's tasks. If the test's credentials can't register a
namespace, create it once:

```sh
temporal operator namespace create --address <host:port> --namespace kw-load --retention 24h
```

Then run the test with that address. Leave `KW_LOAD_TEMPORAL_PID` unset when Temporal runs
on another machine, and watch Temporal's own metrics instead.

```sh
TEMPORAL_ADDRESS=<host:port> TEMPORAL_NAMESPACE=kw-load KW_LOAD_OUT=$PWD/load-out \
  go test -tags load ./test/load -run TestLoad -v -timeout 90m
```

The server and worker run on the machine that runs the test, so every call to Temporal
crosses the network between them. Run the test next to Temporal. Through a `kubectl
port-forward`, each call took about 100 ms and the run measured the tunnel. The [four-node
cluster results](#four-node-cluster-postgres-on-longhorn) came from a `golang` pod in the
cluster, with the repository copied in and `TEMPORAL_ADDRESS` set to the frontend Service.

On a Temporal that serves anything else, set `KW_LOAD_PARK=1000`. Parking and then
terminating 10,000 tasks loads its persistence for every namespace (see
[Four-node cluster](#four-node-cluster-postgres-on-longhorn)).

### Settings

| Variable | Default | Meaning |
|---|---|---|
| `TEMPORAL_ADDRESS` | none, required | Temporal frontend, `host:port` |
| `TEMPORAL_NAMESPACE` | none, required | Namespace to load. The test registers it when it's missing, unless the server refuses |
| `KW_LOAD_RATES` | `25,50,100,200,400` | Events per second of each gateway step |
| `KW_LOAD_STEP` | `30s` | Length of each step. It must be longer than 0 |
| `KW_LOAD_REPLY_DELAY` | `2s` | How long each fake agent task stays working |
| `KW_LOAD_PARK` | `1000,10000` | Open approvals at each inbox level |
| `KW_LOAD_PARK_RATE` | `100` | Events per second while parking approvals |
| `KW_LOAD_TEMPORAL_PID` | unset | Temporal's PID, to record its CPU. Only when it runs on this machine |
| `KW_LOAD_DRAIN_LIMIT` | `15m` | How long the test waits for workflows to close. It must be longer than 0 |
| `KW_LOAD_OUT` | `out` | Directory for `result.json`, `result.md`, `server.log` and `worker.log`, relative to `test/load` |

`result.json` is the machine-readable result, and `result.md` holds the tables below. The
test writes both after every step, so a run that fails keeps the steps it finished.

## Dev server (SQLite), harness check only

These numbers show that the harness works and names a limiter. They do not measure the
platform's capacity. The dev server keeps everything in SQLite with one history shard, and
it ran on the same laptop as the binaries, envtest and the load generator. That laptop was
busy with other work. Its load average was 4 to 9 on 10 cores, and 18 of its 19 GB of swap
were in use.

The table is the second of two full runs on 2026-11-12, and `docs/load/devserver.json` holds
its full result. The first run differed only in that it recorded neither task queues nor
the Go heap. It ran this harness before its rebase onto `main`.
That harness took percentiles one rank high. So in this table the run start p99 and the list
p95 are the maximum of their samples, and the 25 events/s step traced 108 events instead of
100.

Temporal 1.32.2 on sqlite, visibility on sqlite, history shards: 1, namespace `kw-load`.

Binaries, envtest and the load generator on Apple M1 Pro, 10 cores, 16 GB, darwin/arm64, go1.27.4. Commit c83804b-dirty. Load at start: 16:03  up 10 days,  7:25, 10 users, load averages: 3.94 8.14 9.04.

Steps of 30s each. The fake agent replies after 2s.

Highest rate the gateway accepts with p99 under 250ms and errors under 0.1%: **100 events/s**. Highest of those whose runs also start within 1s at p99: **25 events/s**.

| Rate/s | Sent/s | Sent | Accepted | Errors | Accept p50 | p99 | max | Run start p50 | p99 | Drain | Runs/s | Workflow task backlog | CPU cores | Pass |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| 25 | 25.0 | 750 | 750 | 0 | 6.2 ms | 36.2 ms | 64.7 ms | 85 ms | 323 ms | 6 s | 21.1 | 3, 78 ms old | etcd 0.04, harness 0.02, kube-apiserver 0.10, server 0.05, temporal 1.29, worker 0.25 | yes |
| 50 | 50.0 | 1500 | 1500 | 0 | 10.8 ms | 40.4 ms | 61.6 ms | 188 ms | 3184 ms | 7 s | 40.2 | 139, 3616 ms old | etcd 0.07, harness 0.04, kube-apiserver 0.19, server 0.09, temporal 2.56, worker 0.46 | yes |
| 100 | 100.0 | 3000 | 3000 | 0 | 17.9 ms | 66.8 ms | 85.5 ms | 6538 ms | 45618 ms | 90 s | 24.9 | 2410, 21253 ms old | etcd 0.14, harness 0.04, kube-apiserver 0.35, server 0.18, temporal 3.22, worker 0.34 | yes |
| 200 | 200.1 | 6000 | 6000 | 0 | 68.6 ms | 1109.6 ms | 1277.1 ms | 28314 ms | 94701 ms | 228 s | 23.2 | 5990, 28274 ms old | etcd 0.24, harness 0.06, kube-apiserver 0.64, server 0.34, temporal 1.67, worker 0.10 | no |

Worker before parking: heap 47 MiB, RSS 161 MiB. Inbox list timed over 20 requests.

| Open tasks | Time to park | Listed | List p50 | p95 | max | CPU cores while listing | Worker heap, RSS | Server heap, RSS | Pass |
|---:|---:|---:|---:|---:|---:|---|---:|---:|---|
| 1000 | 27 s | 1000 | 216 ms | 653 ms | 653 ms | etcd 0.01, harness 0.01, kube-apiserver 0.01, server 0.10, temporal 1.38, worker 0.04 | 100, 29 MiB | 44, 89 MiB | yes |
| 10000 | 334 s | 10000 | 10181 ms | 11576 ms | 11576 ms | etcd 0.00, harness 0.00, kube-apiserver 0.01, server 0.02, temporal 1.13, worker 0.02 | 426, 22 MiB | 123, 150 MiB | yes |

Approving all 10000 tasks through the inbox, 16 at a time: 85 s to answer, 85 s until every run finished, 0 errors.

### What limits each number

The gateway accepted 100 events/s with p99 72 ms and 67 ms in the two full runs. At
200 events/s its p99 was 2,507 ms and 1,110 ms, and no step returned an error. The server
used 0.34 cores at 200 events/s, and its one Temporal call per event starts the dispatch
workflow. So the dev server limits accepts here, not the gateway. That conclusion comes from
CPU, because the harness does not split accept time between the Kubernetes API and Temporal.
The p99 at 100 events/s is not stable on this machine. Across six runs of that step, the two
full runs and the four poller runs below, it ranged from 67 ms to 1,326 ms, and one of the
six failed the 250 ms bar.

Runs kept up to 25 events/s, where 99% started within 253 ms and 323 ms of the send. At
50 events/s the p99 was 3 to 5 s. At 100 events/s the runs finished at 25 per second while
2,410 workflow tasks waited in the backlog, and the worker used 0.34 cores. The worker polls
workflow tasks with the Temporal SDK's default of 2 pollers. A test build of the worker with
16 pollers ran alternately with the shipped worker on the same dev server, two runs of each
at 100 events/s:

| Worker | Runs/s | Drain after the step | Workflow tasks dispatched/s |
|---|---:|---:|---:|
| Shipped, 2 pollers | 23.5, 22.6 | 98 s, 103 s | 30, 22 |
| 16 pollers | 33.4, 31.8 | 60 s, 64 s | 50, 52 |

So the two pollers limit run starts first. With 16 pollers the backlog still reached about
2,600 tasks and Temporal used about 2 cores, so the dev server is the next limit. The
16-poller build is not part of this change.

Listing 10,000 open tasks took 10.6 s and 10.2 s at p50, and 1,000 took 197 ms and
216 ms. While listing 10,000, Temporal used 1.1 cores and the server 0.02. The inbox makes
100 sequential list calls of 100 executions each, about 100 ms per call on SQLite, so
Temporal's visibility store limits the list.

The worker's Go heap grew from 47 MiB with no open tasks to 100 MiB at 1,000 and 426 MiB at
10,000. The chart limits the worker to 512 MiB, and a Go process's resident set is larger
than its heap, so 10,000 open approvals on one worker are near that limit. The worker's
resident set read 22 MiB at the same moment, because macOS had swapped its pages out. Check
the resident set size on Linux before you size the limit.

Approving all 10,000 tasks through the inbox, 16 at a time, took 114 s and 85 s with no
errors.

## Four-node cluster (Postgres on Longhorn)

These numbers come from a cluster built for cost and failover, not for speed. It has four
4-core nodes with 32 GB each. Temporal 1.32.2 runs with 4 history shards on one Postgres 12
pod with the default 128 MB `shared_buffers`. That pod's volume is Longhorn, which replicates
every write to other nodes over the same 1 GbE link that carries pod traffic. The harness ran
in a pod on one of those nodes and reached Temporal over the cluster
network. The run was on 2026-11-13, and `docs/load/cluster.json` holds its full result.

Temporal 1.32.2 on postgres12, visibility on postgres12, history shards: 4, namespace `kw-load`.

Binaries, envtest and the load generator on Intel(R) Core(TM) i5-6500 CPU @ 3.20GHz, 4 cores, 31 GB, linux/amd64, go1.27.4. Commit efac2a3. Load at start: 01:20:13 up 2 days, 12:43,  0 users,  load average: 13.52, 6.22, 3.94.

Steps of 30s each. The fake agent replies after 2s.

Highest rate the gateway accepts with p99 under 250ms and errors under 0.1%: **50 events/s**. Highest of those whose runs also start within 1s at p99: **0 events/s**.

| Rate/s | Sent/s | Sent | Accepted | Errors | Accept p50 | p99 | max | Run start p50 | p99 | Drain | Runs/s | Workflow task backlog | CPU cores | Pass |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| 25 | 25.0 | 750 | 750 | 0 | 46.5 ms | 147.7 ms | 213.2 ms | 9983 ms | 40186 ms | 69 s | 7.6 | 620, 19696 ms old | etcd 0.13, harness 0.03, kube-apiserver 0.37, server 0.17, worker 0.33 | yes |
| 50 | 50.0 | 1500 | 1500 | 0 | 45.6 ms | 166.0 ms | 247.4 ms | 19686 ms | 252112 ms | 349 s | 4.0 | 1429, 24901 ms old | etcd 0.20, harness 0.03, kube-apiserver 0.63, server 0.30, worker 0.30 | yes |
| 100 | 100.0 | 3000 | 3000 | 0 | 107.2 ms | 1170.3 ms | 1274.6 ms | 81601 ms | 210455 ms | 420 s | 6.7 | 2991, 28781 ms old | etcd 0.30, harness 0.07, kube-apiserver 0.83, server 0.43, worker 0.10 | no |

Worker before parking: heap 37 MiB, RSS 110 MiB. Inbox list timed over 20 requests.

| Open tasks | Time to park | Listed | List p50 | p95 | max | CPU cores while listing | Worker heap, RSS | Server heap, RSS | Pass |
|---:|---:|---:|---:|---:|---:|---|---:|---:|---|
| 1000 | 180 s | 1000 | 1159 ms | 1749 ms | 2097 ms | etcd 0.04, harness 0.00, kube-apiserver 0.04, server 0.13, worker 0.09 | 98, 185 MiB | 33, 110 MiB | yes |
| 5240 | 635 s | 6004 | 5852 ms | 22895 ms | 23292 ms | etcd 0.00, harness 0.00, kube-apiserver 0.02, server 0.04, worker 0.05 | 364, 610 MiB | 86, 195 MiB | no |

The second parking row is not a 10,000-task result. Parking slowed to about 8 tasks a
second, 4,760 of the sends failed, and the step ended with 5,240 tasks open. The list then
found 6,004, because starts the gateway had already accepted were still landing.

### What limits each number

Temporal's persistence limits every number here, not the platform. During the steps the
Temporal pods used under 2 cores between them, Postgres 0.78 of them, and the worker spent
about 0.5 ms executing each workflow task. The rest of the time went to waiting on storage.
The history service's metrics over the run show these Postgres means:

| Postgres operation | Mean |
|---|---:|
| `UpdateWorkflowExecution` | 15.7 ms |
| `CreateWorkflowExecution` | 21.4 ms |
| `GetWorkflowExecution` | 8.9 ms |

The gateway accepted 50 events/s with p99 166 ms. Each accept is one start of the dispatch
workflow, which is one `CreateWorkflowExecution`.

Runs fell behind from 25 events/s. The worker's SDK metrics show that each workflow task
cost a poll of 52 ms and a completion of 43 ms on average. With the SDK's default of 2
workflow task pollers, that caps the worker near 20 workflow tasks a second, and each run
takes several. The backlog was 620 tasks after the 25 events/s step.

More pollers do not help while storage is the limit. With poller autoscaling
(`worker.NewPollerBehaviorAutoscaling`), the 25 events/s step accepted only 668 of 750
events, with p99 4,014 ms, and run starts were no faster. The same comparison on a local dev
server at 50 events/s, alternated and with a fresh server per run:

| Worker | Accept p99 | Accepted | Runs/s |
|---|---:|---:|---:|
| 2 pollers, the SDK default | 86 ms, 88 ms | 1500, 1500 | 11.0, 11.7 |
| Poller autoscaling | 3,313 ms, 4,035 ms | 1500, 1027 | 11.0, 8.8 |

The extra pollers load the frontend and delay the gateway's starts, so the worker keeps the
SDK default. The 16-poller test build in the dev server section did raise runs/s there. A
fixed poller count is worth exposing once Temporal's persistence has headroom to use it.

Listing 1,000 open tasks took 1,159 ms at p50, which is 10 list calls of about 115 ms each
against Postgres visibility.

The worker's Go heap was 98 MiB at 1,000 open tasks and 364 MiB at 5,240, with a resident
set of 610 MiB. The chart limits the worker to 512 MiB, so one worker cannot hold 10,000
open approvals. Raise the limit or run more workers before you expect that many.

Cleanup costs as much as the load. Terminating about 25,000 parked workflows in one batch
raised `GetWorkflowExecution` to a mean of 309 ms and `UpdateWorkflowExecution` to 53 ms
for the next hour, for every namespace on that Temporal. On a shared Temporal, park 1,000
tasks (`KW_LOAD_PARK=1000`), not 10,000.

## Worker memory

These runs measure how the worker's memory grows with open human tasks under a container
memory limit, with and without `GOMEMLIMIT`, and with a smaller sticky cache. They ran on
2026-11-18 on the branch of the change that sets `GOMEMLIMIT` from the cgroup limit and adds `STICKY_CACHE_SIZE`.
`docs/load/worker-memory` holds each run's `result.json`, its memory samples and the
scripts.

The whole harness ran in a privileged `golang:1.27` container on an 8-core, 12 GB arm64
Linux VM, next to a fresh Temporal dev server container for each run. `setup.sh` gives the
worker a child cgroup, and `run.sh` sets its `memory.max` to 512 MiB, as the chart's limit,
and `memory.swap.max` to 0. `mover.sh` moves the worker into it within about 20 ms of its
start, so the server, envtest and the load generator stay outside the limit. Every 5 s
`sampler.sh` records the cgroup's memory and OOM kills, the worker's resident set, and its
Go and sticky cache metrics.

Each run parked 1,000, 2,500, 5,000 and 7,500 open approvals at 30 events/s, then approved
them all. The worker may read its cgroup before `mover.sh` moves it, so the runs with
`GOMEMLIMIT` set it to 483183820 bytes, which is what `automemlimit` sets in a `docker run
--memory=512m` container, and the runs without set `AUTOMEMLIMIT=off`.

```sh
# Once, in the container: OUT, TEMPORAL_ADDRESS and TEMPORAL_NAMESPACE set, the repository at /src.
docs/load/worker-memory/setup.sh
(cd /src && go test -c -tags load -o /work/load.test ./test/load)
# Each run, against a fresh dev server:
common="KW_LOAD_RATES=5 KW_LOAD_STEP=2s KW_LOAD_PARK=1000,2500,5000,7500 KW_LOAD_PARK_RATE=30"
docs/load/worker-memory/run.sh A1-nolimit $common AUTOMEMLIMIT=off
docs/load/worker-memory/run.sh B1-gomemlimit $common GOMEMLIMIT=483183820
docs/load/worker-memory/run.sh C1-gomemlimit-cache2000 $common GOMEMLIMIT=483183820 STICKY_CACHE_SIZE=2000
docs/load/worker-memory/run.sh D1-nolimit-cache2000 $common AUTOMEMLIMIT=off STICKY_CACHE_SIZE=2000
# A2 and B2 repeat A1 and B1.
```

The runs alternated A1, B1, C1, D1, A2, B2. Memory is the cgroup's anonymous memory, which
is what the kernel can't reclaim before it kills the process. The peak is the cgroup's
`memory.peak`. The resident set is about 55 MiB larger, because it includes the binary's
pages, which the build charged to another cgroup.

| Run | `GOMEMLIMIT` | Sticky cache | Most workflows cached | Peak | Open tasks parked | Approving them all |
|---|---|---:|---:|---:|---:|---:|
| A1 | none | 10,000 | 9,225 | 512 MiB, OOM killed | 2,500, killed on the way to 5,000 | none |
| A2 | none | 10,000 | 8,782 | 512 MiB, OOM killed | 2,500, killed on the way to 5,000 | none |
| B1 | 461 MiB | 10,000 | 9,999 | 442 MiB | 7,493, failed its check | 82 s |
| B2 | 461 MiB | 10,000 | 9,999 | 440 MiB | 7,500 | 80 s |
| C1 | 461 MiB | 2,000 | 1,999 | 165 MiB | 7,500 | 102 s |
| D1 | none | 2,000 | 1,999 | 167 MiB | 7,500 | 82 s |

B1's last step failed the harness's check. Nine of its event sends returned errors, and two
of those still opened a task, so 7,493 tasks opened against the 7,491 the harness counted as
sent. It waited 15 minutes for exactly 7,491 and then failed the step. The approvals
answered all 7,493. Its `result.json` records the step with `pass: false`.

### What limits each number

The sticky cache limits the worker's memory. Each open approval is two cached workflows, the
run and its `HumanTask_v1` child. A line fitted to the samples of A1, A2, B1 and B2 between
500 and 7,000 cached workflows gives 55 to 57 KiB per cached workflow, over 21 to 30 MiB
with nothing cached. About 12 KiB of each is the workflow's goroutine stack, and the rest is
heap. At a full cache under `GOMEMLIMIT`, B1 and B2 held 9,999 workflows in about 431 MiB,
so about 42 KiB of each workflow stays in use and the collector frees the rest.

Without `GOMEMLIMIT` the worker grew at that rate until the kernel killed it at 512 MiB,
with about 4,500 open tasks. With `GOMEMLIMIT` it grew at the same rate to about 430 MiB,
and then held under 442 MiB with the cache full at 9,999 workflows, so the open tasks past
about 5,000 added no memory. A cache of 2,000 held the worker near 165 MiB from 1,000 to
7,500 open tasks, with or without `GOMEMLIMIT`.

Up to the same cache fill, `GOMEMLIMIT` added no collections. At the first sample with at
least 8,700 workflows cached, A1, A2, B1 and B2 had run 49, 44, 51 and 48. Their whole-run
totals don't compare, because the kernel killed A1 and A2 partway and B1 includes a
15-minute wait. The worker's busiest 30 s used 0.84 and 0.70 cores in B1 and B2. In that
window B1 ran 8 collections and B2 about 24, each over about 300 MiB of heap in use and 120
MiB of goroutine stacks. C1 and D1 ran 51 to 85 collections in their busiest 30 s, and 295
and 308 in all, over at most 125 MiB of heap and 27 MiB of stacks, and used at most 0.47
cores. So the extra CPU in B1 and B2 went to marking a larger heap, and more collections
over a small heap cost less.

Each run here has one approval step and nothing else. Runs with agent steps or larger
payloads keep larger histories and more state per cached workflow, so 56 KiB is a lower
bound.

Approving about 7,500 tasks took 102 and 82 s in C1 and D1, where most of them replayed, and
82 and 80 s in B1 and B2. The run-to-run spread is larger than any difference, so these runs
don't measure the cost of a replay.

`temporal_sticky_cache_forced_eviction_total` read 12,512 in B1 before the approvals. That
is about 7,500 finished dispatch workflows leaving the cache plus about 5,000 open workflows
pushed out of a full one, so the counter is not a count of replays.

## Fan-out to 1000 triggers

`TestFanOut` in `test/load/fanout_test.go` sends events that each match every trigger on one
source, through the server and worker binaries and a real Temporal. `TestFanOutCost` in
`internal/gateway` measures the gateway alone, with a stub in place of Temporal. This test adds
the dispatch workflow, the run starts, more than one worker, and the JetStream and Kafka
consumers.

The test creates 1000 WorkflowTriggers on a direct source, a JetStream source and a Kafka
source. Each trigger's filter keeps the event, and its inputs copy three event fields, about
1.7 KB, as in `TestFanOutCost`. Its Workflow has one agent step on the fake kagent. The
server runs with `--event-namespaces` set to the run's namespace, so it consumes the two
broker sources. A NATS server with JetStream and a Kafka from `kfake` run inside the test
process, as in the gateway's own tests. `kfake` is a fake, so the Kafka figures
cover the gateway's consumer, not a real broker or a rebalance.

The test waits until the server's `/readyz` answers 200, which it does once the server has
listed every WorkflowTrigger and Workflow. Then it sends one warm-up event. If that event
gets any answer other than `202`, such as a `503` or a transport error, the test fails and
gives the code and body. It also fails when the reply names fewer than 1000 runs, or when the
dispatch or a run is missing or closes other than completed. After a warm-up failure, the
results files hold no cases. Then, for each worker count, the test sends 1, 2 and then 4 events at once
over HTTP.
For each case it records:

- The sender's latency, and the runs each reply names.
- How long each dispatch workflow took from its start to its close, and how long from each
  send until the start of that event's last run. The test reads these from each workflow's
  own record in Temporal, not from the visibility store, which can lag a start.
- The size of each dispatch's start input, its whole history, and the events that the
  commands of one workflow task added, against Temporal's limits of 2 MiB per payload,
  50 MB per history and 4 MiB per request. The test notes any that passes its limit.
- Which worker process ran each `StartRuns` activity.
- The highest Go heap in use and resident set of every process, sampled every 200 ms, and
  the largest task queue backlog, sampled every second.
- The time from the first send until the last dispatch or run closed.

The test fails when an event gets an answer other than 202, when a reply names fewer runs
than there are triggers, when a dispatch is missing or closes other than completed, or when
a run a reply named doesn't exist or closes other than completed. It also fails when a
case's workflows are still open after `KW_LOAD_DRAIN_LIMIT`, and then it runs no more
cases, the broker cases below included. Either way it writes its results, with a note for
each failure. It also writes them, with the cases it finished, when it stops on an error.
Past the limit, the first failed read of a workflow ends the reads of workflows. So when
Temporal stops during a case, the test ends within about a minute of the limit. Each read
it still makes waits for the Temporal client's 10-second timeout: one workflow, the history
of each closed dispatch, and the task queue samples. In one run with a 20-second limit, the
test ended 27 s after the limit. In `fanout.md`, a case's Dispatch cell gives its longest closed dispatch. When
none closed, the cell says `open` if a dispatch was still open after the limit, and `none`
if not, as when no event was accepted. The Drained cell says `open` when a dispatch or a run
was still open after the limit, and `none` when no event was accepted. A case whose
dispatches closed but whose runs didn't shows `open` only for Drained.

Then it publishes 3 events back to back to each broker, and times each from its publish to
the start of its dispatch and to the server's ack or commit. The test polls the ack floor and
the committed offset every 50 ms, so the settle times are up to 50 ms late. It waits for each
event's 1000 runs. It fails when an event never settles, when a dispatch is missing or closes
other than completed, or when a run is missing or closes other than completed. It counts
JetStream's redeliveries from the consumer's delivery sequence. It doesn't count Kafka's.
A broker's two timing cells in `fanout.md` say `none` when none of its dispatches completed.

Run it like `TestLoad`, with the same `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`,
`KW_LOAD_TEMPORAL_PID`, `KW_LOAD_REPLY_DELAY`, `KW_LOAD_DRAIN_LIMIT` and `KW_LOAD_OUT`. It
writes `fanout.json` and `fanout.md`.

```sh
TEMPORAL_ADDRESS=127.0.0.1:17233 TEMPORAL_NAMESPACE=kw-load \
  KW_LOAD_TEMPORAL_PID=$(pgrep -f 'temporal server start-dev') KW_LOAD_OUT=$PWD/load-out \
  go test -tags load ./test/load -run TestFanOut -v -timeout 60m
```

| Variable | Default | Meaning |
|---|---|---|
| `KW_FANOUT_TRIGGERS` | `1000` | Triggers on the source |
| `KW_FANOUT_WORKERS` | `1,2,4` | Worker processes for each round of cases. The test adds workers between rounds |
| `KW_FANOUT_EVENTS` | `1,2,4` | Events sent at once in each case |
| `KW_FANOUT_BROKER_EVENTS` | `3` | Events published to each broker |
| `KW_FANOUT_OWN_WORKFLOWS` | unset | `1` gives every trigger its own Workflow, in place of one shared Workflow. At 1000 triggers the start is then over 2 MiB, and the test fails on the warm-up event |

### Results on a dev server

These ran on 2026-12-09, with a fresh dev server (SQLite, one history
shard) for each of three runs, on the same laptop as the binaries, envtest, the brokers and
the test. Other work kept its load average at 4 to 6 on 10 cores. So, as in the [dev server
section](#dev-server-sqlite-harness-check-only), these numbers name limiters and check that
nothing breaks at 1000 triggers. They are not the platform's capacity.

Every trigger pointed at one Workflow. With one Workflow each (`KW_FANOUT_OWN_WORKFLOWS=1`),
no event started. In one run, Temporal's history service logged the
start's input as 2,097,725 bytes, 573 bytes over the 2 MiB limit, or about 2.1 KB per
trigger. The figure is the `wf-size` field of its "Blob data size exceeds the warning
limit" line. The gateway answered every try with a 503, as [Many triggers on one source](operations.md#many-triggers-on-one-source)
describes.

Each cell is the median of the three runs, with the range in brackets.

| Workers | Events at once | Accept, slowest event | All 1000 runs of each event started | Drained | Server heap | Largest worker heap | Temporal cores | Worker cores, all |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 59 ms (59 to 60) | 1.3 s (1.3 to 1.4) | 23 s (21 to 26) | 60 MiB | 116 MiB | 1.8 | 0.37 |
| 1 | 2 | 66 ms (64 to 69) | 3.1 s (2.8 to 3.2) | 58 s (56 to 59) | 66 MiB | 146 MiB | 1.7 | 0.30 |
| 1 | 4 | 95 ms (90 to 107) | 7.9 s (7.3 to 8.2) | 132 s (132 to 135) | 80 MiB | 163 MiB | 1.7 | 0.27 |
| 2 | 1 | 58 ms (57 to 60) | 2.3 s (2.2 to 2.5) | 31 s (30 to 32) | 62 MiB | 85 MiB | 1.6 | 0.33 |
| 2 | 2 | 68 ms (65 to 68) | 4.0 s (3.5 to 4.1) | 70 s (52 to 71) | 65 MiB | 104 MiB | 1.5 | 0.30 |
| 2 | 4 | 98 ms (98 to 106) | 8.6 s (6.6 to 8.9) | 147 s (121 to 156) | 80 MiB | 129 MiB | 1.6 | 0.29 |
| 4 | 1 | 59 ms (57 to 63) | 2.0 s (1.9 to 2.4) | 18 s (16 to 19) | 61 MiB | 79 MiB | 2.6 | 0.59 |
| 4 | 2 | 73 ms (70 to 76) | 4.6 s (3.7 to 4.8) | 37 s (33 to 38) | 61 MiB | 93 MiB | 2.7 | 0.59 |
| 4 | 4 | 98 ms (96 to 101) | 9.8 s (8.0 to 10.7) | 81 s (68 to 81) | 71 MiB | 109 MiB | 3.0 | 0.56 |

The heaps are medians of each case's highest sample.

`docs/load/fanout.json` holds a fourth run, after a change that fixed how the test
measures sizes and waits for runs. That run's dev server kept its SQLite database in a file.
The recipe above keeps it in memory. Its runs started up to 5 times slower than in the
three runs, so the tables here leave out its times. Its sizes don't depend on time:

- Each dispatch's start input was 1,714,215 to 1,714,217 bytes, 82% of the 2 MiB payload
  limit.
- Each history was 3.53 MB in 56 to 67 events, 7% of 50 MB.
- The commands of one workflow task added events of at most 1,749,291 bytes, 42% of 4 MiB.
- Each dispatch ran 16 `StartRuns` activities.

| Broker | Publish to dispatch start | Publish to ack or commit |
|---|---|---|
| JetStream | 52 to 57, 546 to 633, 1,076 to 1,364 ms | 109 to 114, 1,050 to 1,347, 1,645 to 1,921 ms |
| Kafka (`kfake`) | 71 to 78, 510 to 534, 1,098 to 1,314 ms | 117 to 121, 1,088 to 1,282, 1,496 to 1,893 ms |

Each broker cell gives the first, second and third event's range over the three runs.

In all four runs, every event got a 202. In the fourth run, no worker log had a
`ResourceExhausted` line, every run completed, and JetStream redelivered no message. The
results of the three runs above don't show these, and the test doesn't count Kafka's
redeliveries.

Some events started 999 runs. In one case of the third run, one of two events did, and the
server skipped trigger `wf-0757` with `trigger skipped: its expressions ran past the
deadline`, though the request took about 76 ms. In the fourth run, with four workers and
four events at once, three of the four events did.
[#4](https://github.com/kworkflow-dev/kworkflow/issues/4) tracks it. The test fails when
a reply names fewer runs than there are triggers, so it would fail the fourth run today, and it
fails any run that hits #4.

### What limits each number

The dev server limits how fast runs start. One event's 1000 runs all started within 1.3 s,
and four events' 4000 within 7.9 s, about 500 starts per second. Temporal used 1.5 to 1.8
cores with one or two workers, and the workers together used about 0.3. A second or fourth worker
didn't start runs sooner. With one event, the last run started later with more workers. It
started after 2.2 to 2.5 s with two and 1.9 to 2.4 s with four, against 1.3 to 1.4 s with
one. The ranges don't overlap, and this test doesn't show why. Every worker ran some of
the 16 `StartRuns` activities, so the extra workers took part. Sixteen activities per event
are far below the worker's default of 1000 activity slots, so the slots never limited the
starts. This test didn't run a case with fewer slots.

The workers limit how fast the runs finish. Four workers drained four events' runs in 81 s
against 132 s for one worker, while each worker used under 0.2 cores and Temporal rose to
3 cores. That matches the [two workflow task pollers](#what-limits-each-number) that limit
each worker in the gateway throughput test above.

The dispatch's close can wait much longer than its runs. In four of the six cases with two
or four workers and four events at once, the slowest dispatch closed 22 to 55 s after it
started, though all its runs had started within 11 s. Its last workflow task timed out on
the sticky queue and then waited on the normal queue behind about 4,000 workflow tasks of the
runs it had started. Here only the close waited, because all 16 activities fit in the first
workflow task. With a larger event, the dispatch holds activities back and each one waits
behind that backlog. [#5](https://github.com/kworkflow-dev/kworkflow/issues/5) tracks it.

Memory stays far below the chart's 512 MiB limit. The server's heap peaked at 84 MiB and
its resident set at 170 MiB with four 1000-match events at once. `TestFanOutCost` measured
one 1000-match event allocating about 436 MB before the cache and payload fixes, but that
was bytes allocated over the event, not heap in use, and only the heap and resident set
count against the limit. One worker with 4,000 runs open peaked at 169 MiB of heap and
281 MiB resident. A sample every 200 ms can miss a shorter peak.

The start's input limits fan-out first. 1000 triggers of one Workflow fill 82% of the 2 MiB
limit with this event, and 1000 triggers of their own one-step Workflows pass it by 573
bytes. The history and the workflow task stay well under their limits, because the history
holds each activity's input once and all 16 fit in one task.

Through either broker, the first event reached its dispatch in 52 to 78 ms and settled in
about 115 ms, close to the 59 ms an HTTP sender waits. The next events reached their
dispatch about 0.5 s apart. Both consumers take one message at a time, so a broker source
handles about two of these events per second, whatever the worker count. That is far inside
JetStream's ack deadline of 72 s and Kafka's rebalance timeout of
`pullBatch × 3 × acceptTimeout + 30 s`, 126 s. The test doesn't split those 0.5 s between
matching and the durable start, which ran while the previous event's 1000 runs were
starting on the same dev server. Over HTTP, four events sent at once all got their answer
within 107 ms, before any of their runs started.
