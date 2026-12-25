package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// StartSignal carries a DispatchTarget to its lane.
const StartSignal = "start"

// runCheckInterval is how often a lane asks Temporal whether its run has closed without
// saying so. A terminated run never says.
var runCheckInterval = 15 * time.Minute

// laneLinger is how long an idle lane waits for a retried StartRuns to deliver an event
// again: the dispatch's retry window, with slack for a Signal-With-Start sent just before
// the window ends to land, since Temporal cancels the attempt but not the request.
var laneLinger = startRunOptions.ScheduleToCloseTimeout + startRunOptions.StartToCloseTimeout

// A run signals its lane from the task before the one that records its close, so the lane
// confirms the close with DescribeRun and, while Temporal still shows the run open, asks
// again every settleInterval, settleChecks times. lateCloseCheck is also how long after a
// start got no answer the lane asks whether the run exists. It assumes that a request the
// last attempt sent lands within one StartToClose, if at all.
const (
	settleInterval = time.Second
	settleChecks   = 5
	lateCloseCheck = 30 * time.Second
)

var checkRunOptions = workflow.ActivityOptions{
	ScheduleToCloseTimeout: 2 * time.Minute,
	StartToCloseTimeout:    30 * time.Second,
}

var laneStartOptions = workflow.ActivityOptions{
	ScheduleToCloseTimeout: 5 * time.Minute,
	StartToCloseTimeout:    30 * time.Second,
	RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 2 * time.Second, MaximumInterval: time.Minute},
}

// LaneState is one concurrency key value's run in flight and the newest event waiting
// for it. It is the lane's input, so continue-as-new carries it over.
type LaneState struct {
	Namespace string
	Group     string
	Key       string
	Running   string    `json:",omitempty"`
	Replaced  bool      `json:",omitempty"`
	Cancelled bool      `json:",omitempty"`
	NextCheck time.Time `json:",omitzero"`
	IdleUntil time.Time `json:",omitzero"`
	// Pending is the target that starts when Running closes.
	Pending *LaneTarget `json:",omitempty"`
	// Unconfirmed is Running's target while its start has had no answer, so that a check
	// that finds no run can start it again.
	Unconfirmed *LaneTarget `json:",omitempty"`
	Seen        []SeenRun   `json:",omitempty"`
	// CancelBackoff is how long the lane waits to ask again after the last failed cancel.
	CancelBackoff time.Duration `json:",omitempty"`
	// CancelRequested is an operator's cancel of the lane, which a new run of the lane
	// would not otherwise see.
	CancelRequested bool `json:",omitempty"`
}

// LaneTarget is a DispatchTarget a lane has admitted.
type LaneTarget struct {
	DispatchTarget
	// FirstStart is when the lane first tried to start the target and got no answer.
	FirstStart time.Time `json:",omitzero"`
}

type SeenRun struct {
	ID string
	At time.Time
	// Behind is the run that was running when the lane skipped this one.
	Behind string `json:",omitempty"`
}

// behindQuery asks a lane for SeenRun.Behind of the run with an ID.
const behindQuery = "kw-behind"

func (st *LaneState) behind(id string) (string, error) {
	if i := slices.IndexFunc(st.Seen, func(s SeenRun) bool { return s.ID == id }); i >= 0 {
		return st.Seen[i].Behind, nil
	}
	return "", nil
}

// LaneKeyOf is the concurrency key that tpl gives for vars. An empty one is an error, like a failed
// input, because every run would otherwise share one lane.
func LaneKeyOf(b *expr.Budget, tpl string, vars map[string]any) (string, error) {
	v, err := b.Value(tpl, vars)
	if err != nil {
		return "", err
	}
	key := expr.Format(v)
	if v == nil || key == "" {
		return "", errors.New("the key is empty")
	}
	if len(key) > maxKeyBytes {
		return "", fmt.Errorf("the key is %d bytes, more than %d", len(key), maxKeyBytes)
	}
	return key, nil
}

const maxKeyBytes = 1 << 10

// laneAsks is how often StartInLane looks for the lane's decision.
const laneAsks = 100 * time.Millisecond

// LaneClient is the part of the Temporal client that StartInLane needs.
type LaneClient interface {
	RunClient
	SignalWithStartWorkflow(ctx context.Context, id, signal string, arg any, o client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
}

// StartInLane hands t to its lane and waits until its run exists, or until the lane skipped it
// behind the run that open names. Without a worker the lane decides nothing, so ctx bounds the
// wait. After an error the lane may still start the run, and a second call finds it.
func StartInLane(ctx context.Context, c LaneClient, queue string, t DispatchTarget) (open string, err error) {
	if err := signalLane(ctx, c, queue, t); err != nil {
		return "", err
	}
	for {
		_, err := c.DescribeWorkflow(ctx, t.WorkflowID, "")
		if _, absent := errors.AsType[*serviceerror.NotFound](err); !absent {
			return "", err
		}
		v, err := c.QueryWorkflow(ctx, t.Lane.ID(), "", behindQuery, t.WorkflowID)
		if err != nil {
			return "", err
		}
		if err := v.Get(&open); err != nil || open != "" {
			return open, err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(laneAsks):
		}
	}
}

const maxSeen = 1024

func RunLane(ctx workflow.Context, st LaneState) error {
	var a *Activities
	uncancelled, done := workflow.NewDisconnectedContext(ctx)
	defer done()
	if err := workflow.SetQueryHandler(ctx, behindQuery, st.behind); err != nil {
		return err
	}
	for {
		if st.Running == "" && st.Pending != nil {
			st.start(uncancelled, a)
		}
		// The run-closed signal comes first, so a close buffered with an event is read before it.
		sel := workflow.NewSelector(uncancelled)
		sel.AddReceive(workflow.GetSignalChannel(uncancelled, RunClosedSignal), func(c workflow.ReceiveChannel, _ bool) {
			var id string
			c.Receive(uncancelled, &id)
			if id == st.Running {
				st.settle(uncancelled, a)
			}
		})
		sel.AddReceive(workflow.GetSignalChannel(uncancelled, StartSignal), func(c workflow.ReceiveChannel, _ bool) {
			var t DispatchTarget
			c.Receive(uncancelled, &t)
			st.IdleUntil = workflow.Now(ctx).Add(laneLinger)
			if !st.has(t.WorkflowID) {
				st.recheck(uncancelled, a)
			}
			st.admit(ctx, t)
		})
		// CancelRun reads NotFound as done, so a cancel waits until a check finds the run.
		if st.Replaced && !st.Cancelled && st.Unconfirmed == nil {
			st.cancel(uncancelled, a)
		}
		deadline := st.IdleUntil
		if st.Running != "" {
			deadline = st.NextCheck
		} else if !workflow.Now(ctx).Before(st.IdleUntil) {
			// A signal already delivered to this task would be lost by closing, so handle it
			// first. One that arrives later makes Temporal reject the close and run again.
			if sel.HasPending() {
				sel.Select(uncancelled)
				continue
			}
			// An operator's cancel ends the lane only here, because a new lane would not
			// know what this one decided.
			if st.CancelRequested {
				return temporal.NewCanceledError()
			}
			return ctx.Err()
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() && !sel.HasPending() {
			st.CancelRequested = st.CancelRequested || ctx.Err() != nil
			return workflow.NewContinueAsNewError(ctx, LaneWorkflowName, st)
		}
		tctx, cancel := workflow.WithCancel(uncancelled)
		sel.AddFuture(workflow.NewTimer(tctx, deadline.Sub(workflow.Now(ctx))), func(workflow.Future) {
			// A timer that fired before a retry landed runs first in their shared task, so
			// forgetting then would drop the retry's event
			// (TestLaneRemembersAnEventWhoseRetryWaitedBehindAFiredTimer).
			if workflow.GetSignalChannel(ctx, StartSignal).Len() == 0 {
				st.forget(ctx)
			}
			if st.Running == "" {
				return
			}
			switch st.check(uncancelled, a) {
			case RunClosed:
				workflow.GetLogger(ctx).Info("run closed without saying so", "run", st.Running)
				st.closed()
			case RunAbsent:
				st.absent(ctx)
			}
		})
		sel.Select(uncancelled)
		cancel()
	}
}

// admit applies the target's policy. The newest event's policy decides, so a replace
// after a queue cancels the run and a queue after a replace still waits for the cancel.
func (st *LaneState) admit(ctx workflow.Context, t DispatchTarget) {
	logger := workflow.GetLogger(ctx)
	outcome := "queued"
	switch {
	case st.has(t.WorkflowID):
		outcome = "duplicate"
	case st.Running == "":
		st.remember(ctx, t.WorkflowID)
		st.Pending = &LaneTarget{DispatchTarget: t}
		return
	case t.Lane.Policy == ir.Skip:
		st.remember(ctx, t.WorkflowID)
		st.Seen[len(st.Seen)-1].Behind = st.Running
		outcome = "skipped"
	default:
		if st.Pending != nil {
			logger.Info("queued run superseded", "run", st.Pending.WorkflowID, "by", t.WorkflowID)
			st.count(ctx, "superseded")
		}
		st.remember(ctx, t.WorkflowID)
		st.Pending = &LaneTarget{DispatchTarget: t}
		if t.Lane.Policy == ir.Replace {
			st.Replaced = true
			outcome = "replaced"
		}
	}
	logger.Info("event "+outcome, "run", t.WorkflowID, "running", st.Running, "policy", t.Lane.Policy)
	st.count(ctx, outcome)
}

// recheck frees the key when Running closed without saying so, before a new target is judged against
// it (TestLaneAdmitsAnEventOnceItsRunWasTerminated). A lane that judged a target before this check
// existed keeps to that until it closes or continues as new, so that its history replays.
func (st *LaneState) recheck(ctx workflow.Context, a *Activities) {
	if st.Running == "" || workflow.GetVersion(ctx, "recheck", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return
	}
	next := st.NextCheck
	if st.check(ctx, a) != RunClosed {
		st.NextCheck = next
		return
	}
	st.closed()
	if st.Pending != nil {
		st.start(ctx, a)
	}
}

func (st *LaneState) forget(ctx workflow.Context) {
	window := workflow.Now(ctx).Add(-laneLinger)
	st.Seen = slices.DeleteFunc(st.Seen, func(s SeenRun) bool { return s.At.Before(window) })
}

// has says whether the lane decided on the run id already.
func (st *LaneState) has(id string) bool {
	return id == st.Running || st.Pending != nil && id == st.Pending.WorkflowID || slices.ContainsFunc(st.Seen, func(s SeenRun) bool { return s.ID == id })
}

func (st *LaneState) remember(ctx workflow.Context, id string) {
	st.Seen = append(st.Seen, SeenRun{ID: id, At: workflow.Now(ctx)})
	if len(st.Seen) > maxSeen {
		workflow.GetLogger(ctx).Warn("forgetting a run inside the retry window", "run", st.Seen[0].ID, "admitted", st.Seen[0].At)
		st.Seen = st.Seen[1:]
	}
}

func (st *LaneState) start(ctx workflow.Context, a *Activities) {
	t := st.Pending
	st.Pending = nil
	run := t.DispatchTarget
	run.Run.Lane = workflow.GetInfo(ctx).WorkflowExecution.ID
	logger := workflow.GetLogger(ctx)
	at := workflow.Now(ctx)
	var running bool
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, laneStartOptions), a.StartLaneRun, run).Get(ctx, &running)
	if err != nil {
		logger.Error("run start unconfirmed, holding the key until a check", "run", t.WorkflowID, "error", err)
		st.hold(t.WorkflowID, workflow.Now(ctx).Add(lateCloseCheck))
		if t.FirstStart.IsZero() {
			t.FirstStart = at
			st.count(ctx, "unconfirmed")
		}
		st.Unconfirmed = t
		return
	}
	if running {
		st.hold(t.WorkflowID, workflow.Now(ctx).Add(runCheckInterval))
	}
	logger.Info("run started", "run", t.WorkflowID, "running", running)
	st.count(ctx, "started")
}

func (st *LaneState) hold(run string, nextCheck time.Time) {
	st.Running, st.Replaced, st.Cancelled, st.CancelBackoff, st.NextCheck = run, false, false, 0, nextCheck
}

func (st *LaneState) cancel(ctx workflow.Context, a *Activities) {
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, cancelTaskOptions), a.CancelRun, st.Running).Get(ctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("could not cancel the run", "run", st.Running, "error", err)
		st.CancelBackoff = min(max(2*st.CancelBackoff, lateCloseCheck), runCheckInterval)
		if again := workflow.Now(ctx).Add(st.CancelBackoff); again.Before(st.NextCheck) {
			st.NextCheck = again
		}
		return
	}
	st.Cancelled, st.CancelBackoff = true, 0
}

func (st *LaneState) settle(ctx workflow.Context, a *Activities) {
	for i := range settleChecks {
		if i > 0 {
			_ = workflow.Sleep(ctx, settleInterval)
		}
		switch st.check(ctx, a) {
		case RunClosed, RunAbsent:
			st.closed()
			return
		}
	}
	workflow.GetLogger(ctx).Warn("run said it closed but is still running", "run", st.Running)
	st.NextCheck = workflow.Now(ctx).Add(lateCloseCheck)
}

// check asks Temporal about Running, and answers "" when it could not.
func (st *LaneState) check(ctx workflow.Context, a *Activities) RunState {
	st.NextCheck = workflow.Now(ctx).Add(runCheckInterval)
	var state RunState
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, checkRunOptions), a.DescribeRun, st.Running).Get(ctx, &state); err != nil {
		workflow.GetLogger(ctx).Warn("could not check the run", "run", st.Running, "error", err)
		return ""
	}
	if state == RunRunning {
		st.Unconfirmed = nil
	}
	return state
}

func (st *LaneState) absent(ctx workflow.Context) {
	t := st.Unconfirmed
	st.closed()
	if t == nil {
		return
	}
	logger := workflow.GetLogger(ctx)
	switch {
	case st.Pending != nil:
		logger.Info("queued run superseded", "run", t.WorkflowID, "by", st.Pending.WorkflowID)
		st.count(ctx, "superseded")
	case workflow.Now(ctx).After(t.FirstStart.Add(startRunOptions.ScheduleToCloseTimeout)):
		logger.Error("run abandoned: no start landed in a day of starts", "run", t.WorkflowID, "first start", t.FirstStart)
		st.count(ctx, "abandoned")
	default:
		logger.Info("run never started, starting it again", "run", t.WorkflowID)
		st.Pending = t
	}
}

func (st *LaneState) closed() {
	st.Running, st.Replaced, st.Cancelled, st.CancelBackoff, st.Unconfirmed, st.NextCheck = "", false, false, 0, nil, time.Time{}
}

func (st *LaneState) count(ctx workflow.Context, outcome string) {
	count(ctx, "kw_lane_events_total", map[string]string{"namespace": st.Namespace, "group": st.Group, "outcome": outcome})
}

// LaneBurstBytes bounds what one event may send one lane, as Temporal's 2 MiB payload limit
// did when each run carried its own copy of the event. The bound holds per event. Temporal
// writes each signal to the lane's history when it arrives, and the lane doesn't continue as
// new while a signal waits (TestLaneContinuesAsNewWithItsState and
// TestLaneCarriesACancelAcrossContinueAsNew), so many events to one key that arrive together
// can pass the 50 MB history limit, which terminates the lane (#12).
const LaneBurstBytes = 2 << 20

// LaneBytes is what in sends each lane: the encoded size of each of its targets' signals.
func (in *DispatchInput) LaneBytes() map[LaneKey]int {
	out := map[LaneKey]int{}
	event := -1
	defs := make([]int, len(in.Definitions))
	for i, t := range in.Targets {
		if t.Lane == nil {
			continue
		}
		if event < 0 {
			event = encodedSize(in.Event)
		}
		if defs[t.Definition] == 0 {
			defs[t.Definition] = encodedSize(in.Definitions[t.Definition])
		}
		rest := in.Target(i)
		rest.Run.Event, rest.Run.Definition = nil, ir.Definition{}
		out[t.Lane.LaneKey] += event + defs[t.Definition] + encodedSize(rest)
	}
	return out
}
