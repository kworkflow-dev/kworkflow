# Running on engines other than Temporal

Status: findings from 2026-11-09, recorded for later. Nothing here is planned or
implemented. The platform runs on Temporal only, as the plan decided.

## The question

Could the platform run on another workflow system, such as River, a job queue for Go
built on Postgres? The reason is operations. Temporal is a cluster to run, and the plan
lists that as a top risk. River needs only Postgres.

## What already does not depend on Temporal

The CRDs, the compiler, the CEL expressions, the kagent client and the authoring skill do
not import Temporal. A user's `Workflow`, `EventSource` and `WorkflowTrigger` would not
change. A `WorkflowEngine` CRD, which does not exist, would be the one place an operator
chose an engine.

## What depends on Temporal

As of e9b372b, 20 files import `go.temporal.io`. They hold about 6,600 of 14,000 lines of
non-test, non-generated Go:

| Area | File | Temporal feature |
|---|---|---|
| Interpreter | `internal/engine/run.go`, `agentstep.go`, `humantask.go`, `dispatch.go`, `types.go`, `fanout.go` | Workflows replayed after a crash, child workflows, `SideEffect`, `Await` |
| Concurrency lanes and event waits | `internal/engine/lane.go`, `mailbox.go`, `waitevent.go` | Long-lived workflows with signals and continue-as-new |
| Agent polling | `internal/engine/activities.go` | Activity retry with `NextRetryDelay` |
| Event dedupe | `internal/gateway/gateway.go`, `internal/engine/activities.go` | `WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE` |
| Human answers | `internal/inbox/inbox.go` | `UpdateWorkflow` with a validator, so one answer wins |
| Schedules | `internal/controller/schedule.go`, `trigger.go` | Temporal Schedules with catch-up and overlap |
| Runs list | `internal/engine/visibility.go`, `internal/authoring/runs.go` | Temporal visibility queries |
| Authoring | `internal/authoring/approval.go`, `submit.go` | A workflow per pending approval |
| Payload encryption | `internal/encryption/encryption.go` | The payload codec interface |
| Wiring | `cmd/kagent-workflows/main.go` | Client and worker setup |

The platform has no database of its own. Temporal holds all run state.

## How River maps

| Need | Temporal | River |
|---|---|---|
| Durable run | Workflow code, replayed | No replay. Each step is a job and run progress is a row we own. |
| Poll a waiting agent | Retry delay | `JobSnooze` |
| One human answer wins | Update validator | A Postgres transaction on our task row, or River Pro signals |
| Deadlines | Durable timers | Scheduled jobs, or River Pro timers |
| Event dedupe | Reject duplicate workflow IDs | Unique jobs |
| Cron triggers | Schedules with catch-up and overlap | Periodic jobs, which have no catch-up and are registered in the leader's memory, so the controller re-adds them (check against current River docs) |
| Runs list | Visibility | SQL over our tables |

## Licensing

Open-source River (MPL-2.0) is a job queue. Workflow DAGs, signals, timers and
approval-style waits are River Pro features, paid and installed from a private module.
An upstream kagent-dev proposal cannot depend on River Pro. On open-source River, the
platform would build its own workflow layer on plain jobs. That goes against the decision
to prefer off-the-shelf tooling.

## Work needed to add a second engine

1. Rewrite the interpreter as a pure state machine that maps a run state and an event to
   a new state and actions. The events are step finished, answer received and timer fired.
   A thin driver per engine runs the state machine. Without it, every feature is written
   twice.
2. Add a Postgres schema for runs, human tasks and audit, since River does not hold run
   state.
3. Put event dedupe, answers, schedules and the runs list behind one interface with an
   implementation per engine.
4. Build `WorkflowEngine` so the engine is chosen per installation.
5. Run the e2e suite against both engines. Temporal replay tests do not apply to River.

Step 1 touches every file in `internal/engine` and is about the size of the original
engine.

## If this comes back

Spike before building. There are two candidates:

- DBOS, a durable workflow library that replays like Temporal but needs only Postgres.
  Fewer engine changes than River. Confirm its Go SDK covers messages, durable sleep,
  idempotent start by ID and schedules.
- River Pro, by mapping the compiled IR onto a River Pro workflow, if a paid dependency
  is acceptable for the work deployment.

Either spike should show whether step 1 is the only large piece.

## Sources

- [River Pro workflows](https://riverqueue.com/docs/pro/workflows)
- [riverqueue/river](https://github.com/riverqueue/river)
