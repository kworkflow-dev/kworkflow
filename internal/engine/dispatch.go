package engine

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

// startRunOptions keep trying for a day, so a shorter Temporal outage delays runs and
// doesn't drop the events that should have started them. Deliveries use them too. After the
// day, the dispatch drops what failed and reports each with dropped.
var startRunOptions = workflow.ActivityOptions{
	ScheduleToCloseTimeout: 24 * time.Hour,
	StartToCloseTimeout:    30 * time.Second,
	RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 2 * time.Second, MaximumInterval: 5 * time.Minute},
}

// startBatch is how many targets one StartRuns activity takes, more when a dispatch would
// need over maxBatches activities, and how many runs or deliveries an activity makes at once.
const startBatch = 64

// maxBatches bounds the StartRuns activities of one dispatch, because each carries a copy
// of the event.
const maxBatches = 16

// inFlightBytes bounds the encoded inputs of the activities a dispatch has scheduled and
// not seen finish, but one activity is always let through. A workflow task's completion
// carries only activities still in flight, so it stays under Temporal's 4 MiB request
// limit (TestEventDispatchStartsEveryRunOnTheDevServer).
const inFlightBytes = 2 << 20

// EventDispatch starts the matched targets in batches and delivers the event to each
// mailbox from one activity. Every activity's input is part of the dispatch's input, so
// its history is at most maxBatches+2 times the size of a start that fits Temporal's payload
// limit (TestEventDispatchStartsEveryRunOnTheDevServer). Each batch and the delivery
// fail independently, and a target that already started or a delivery the mailbox
// already has counts as success, so redelivery is harmless.
func EventDispatch(ctx workflow.Context, in DispatchInput) (*DispatchResult, error) {
	var a *Activities
	actx := workflow.WithActivityOptions(ctx, startRunOptions)
	sel := workflow.NewSelector(ctx)
	inFlight := 0
	schedule := func(activity, arg any) workflow.Future {
		size := encodedSize(arg)
		for inFlight > 0 && inFlight+size > inFlightBytes {
			sel.Select(ctx)
		}
		inFlight += size
		f := workflow.ExecuteActivity(actx, activity, arg)
		sel.AddFuture(f, func(workflow.Future) { inFlight -= size })
		return f
	}

	// Delivery goes first, so a run waiting for this event doesn't wait behind the batches.
	var delivered workflow.Future
	if len(in.Mailboxes) > 0 {
		delivered = schedule(a.DeliverAll, DispatchInput{EventID: in.EventID, Event: in.Event, Retention: in.Retention, Mailboxes: in.Mailboxes})
	}

	// Targets of one Workflow share a batch, so a batch carries few Definitions.
	targets := slices.Clone(in.Targets)
	slices.SortStableFunc(targets, func(x, y Target) int { return cmp.Compare(x.Definition, y.Definition) })
	type batch struct {
		targets []Target
		started workflow.Future
	}
	var batches []batch
	for chunk := range slices.Chunk(targets, max(startBatch, (len(targets)+maxBatches-1)/maxBatches)) {
		b := DispatchInput{EventID: in.EventID, Event: in.Event, Initiator: in.Initiator, InitiatorSystem: in.InitiatorSystem, InitiatorUnmapped: in.InitiatorUnmapped}
		for _, t := range chunk {
			b.Add(t, in.Definitions[t.Definition])
		}
		batches = append(batches, batch{chunk, schedule(a.StartRuns, b)})
	}

	res := &DispatchResult{Failed: map[string]string{}}
	for _, b := range batches {
		failed := failedCalls(len(b.targets), b.started.Get(ctx, nil))
		for i, t := range b.targets {
			if msg, ok := failed[i]; ok {
				res.Failed[t.Trigger] = msg
				dropped(ctx, in.EventID, "start", in.Definitions[t.Definition].Namespace, t.Trigger, msg)
				continue
			}
			res.Started = append(res.Started, t.WorkflowID)
		}
	}
	if delivered != nil {
		failed := failedCalls(len(in.Mailboxes), delivered.Get(ctx, nil))
		for i, k := range in.Mailboxes {
			if msg, ok := failed[i]; ok {
				res.Failed[k.ID()] = msg
				dropped(ctx, in.EventID, "delivery", k.Namespace, k.ID(), msg)
				continue
			}
			res.Delivered = append(res.Delivered, k.ID())
		}
	}
	return res.settle(len(in.Targets) + len(in.Mailboxes))
}

func encodedSize(v any) int {
	b, err := json.Marshal(v)
	if err != nil {
		return inFlightBytes
	}
	return len(b)
}

// failedCalls maps each of an activity's n calls that failed to its error, from what
// each returns. An error names them in its details. An attempt that timed out names the
// calls that succeeded in its heartbeat. Without either, every call counts as failed.
func failedCalls(n int, err error) map[int]string {
	if err == nil {
		return nil
	}
	var done []int
	if timeout, ok := errors.AsType[*temporal.TimeoutError](err); ok {
		_ = timeout.LastHeartbeatDetails(&done)
	} else if appErr, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		var failed map[int]string
		if appErr.Details(&failed) == nil {
			return failed
		}
	}
	failed := map[int]string{}
	for i := range n {
		if !slices.Contains(done, i) {
			failed[i] = err.Error()
		}
	}
	return failed
}

// eventDispatchV1 is EventDispatch_v1, which started each target with its own StartRun
// activity. It stays registered for the dispatches started before EventDispatch_v2, and
// replays what the releases before it recorded (TestEventDispatchV1ReplaysWhatOlderWorkersRecorded).
func eventDispatchV1(ctx workflow.Context, in dispatchInputV1) (*DispatchResult, error) {
	var a *Activities
	actx := workflow.WithActivityOptions(ctx, startRunOptions)
	starts := make([]workflow.Future, len(in.Targets))
	for i, t := range in.Targets {
		starts[i] = workflow.ExecuteActivity(actx, a.StartRun, t)
	}
	deliveries := make([]workflow.Future, len(in.Mailboxes))
	for i, k := range in.Mailboxes {
		deliveries[i] = workflow.ExecuteActivity(actx, a.Deliver, Delivery{MailboxKey: k, Retention: in.Retention, Event: in.Event})
	}
	res := &DispatchResult{Failed: map[string]string{}}
	for i, f := range starts {
		if err := f.Get(ctx, nil); err != nil {
			res.Failed[in.Targets[i].Trigger] = err.Error()
			dropped(ctx, in.EventID, "start", in.Targets[i].Run.Definition.Namespace, in.Targets[i].Trigger, err.Error())
			continue
		}
		res.Started = append(res.Started, in.Targets[i].WorkflowID)
	}
	for i, f := range deliveries {
		if err := f.Get(ctx, nil); err != nil {
			res.Failed[in.Mailboxes[i].ID()] = err.Error()
			dropped(ctx, in.EventID, "delivery", in.Mailboxes[i].Namespace, in.Mailboxes[i].ID(), err.Error())
			continue
		}
		res.Delivered = append(res.Delivered, in.Mailboxes[i].ID())
	}
	return res.settle(len(in.Targets) + len(in.Mailboxes))
}

var droppedTotal, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_dispatch_dropped_total",
	metric.WithDescription("Starts and deliveries a dispatch dropped after a day of retries, by kind."))

// exportDrops exports kw_dispatch_dropped_total at 0 for each kind (TestAWorkerExportsDropsAtZero),
// so a drop after Prometheus scraped the 0 reads as an increase. The counter has only the
// kind label so that every series it can have is known here.
func exportDrops() {
	for _, kind := range []string{"start", "delivery"} {
		droppedTotal.Add(context.Background(), 0, metric.WithAttributes(attribute.String("kind", kind)))
	}
}

// dropped logs at ERROR a start or delivery the dispatch gave up on, and counts it under
// kw_dispatch_dropped_total. A dispatch where something else succeeded still completes, so
// its result's Failed, the log line and the counter record the loss. The dispatch's ID,
// evt/<namespace>/<source>/..., names the EventSource.
func dropped(ctx workflow.Context, eventID, kind, namespace, target, msg string) {
	workflow.GetLogger(ctx).Error("event dropped: a "+kind+" the dispatch gave up on",
		"event", eventID, "dispatch", workflow.GetInfo(ctx).WorkflowExecution.ID, "namespace", namespace, "target", target, "error", msg)
	if !workflow.IsReplaying(ctx) {
		droppedTotal.Add(context.Background(), 1, metric.WithAttributes(attribute.String("kind", kind)))
	}
}

// settle fails the dispatch when nothing of the asked starts and deliveries happened.
func (res *DispatchResult) settle(asked int) (*DispatchResult, error) {
	slices.Sort(res.Started)
	if len(res.Started)+len(res.Delivered) == 0 && asked > 0 {
		return res, errors.New("no target could be started and no delivery made")
	}
	return res, nil
}
