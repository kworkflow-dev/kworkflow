package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// laneRuns stands in for the runs a lane starts.
type laneRuns struct {
	env           *testsuite.TestWorkflowEnvironment
	mu            sync.Mutex
	started       []string
	answered      []string
	lastStart     map[string]time.Time
	absent        map[string]bool
	cancelled     []string
	checks        []check
	startErr      map[string]error
	cancelFails   map[string]int
	holdCancel    bool
	landsAfter    map[string]time.Duration
	closedByCheck map[string]bool
	// during runs inside StartRun, before the lane reads its result, so the events it sends
	// reach the lane once that run is in flight.
	during map[string]func()
}

func (r *laneRuns) finish(id string) {
	r.mu.Lock()
	r.closedByCheck[id] = true
	r.mu.Unlock()
	r.env.SignalWorkflow(engine.RunClosedSignal, id)
}

func (r *laneRuns) closeAt(d time.Duration, id string) {
	r.env.RegisterDelayedCallback(func() { r.finish(id) }, d)
}

func (r *laneRuns) landed(id string) bool {
	d, ok := r.landsAfter[id]
	return !ok || !r.env.Now().Before(r.lastStart[id].Add(d))
}

func (r *laneRuns) closedQuietly(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closedByCheck[id] = true
}

// check is one DescribeRun call, at the lane's time.
type check struct {
	id string
	at time.Time
}

func (r *laneRuns) checksOf(id string) []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	var at []time.Time
	for _, c := range r.checks {
		if c.id == id {
			at = append(at, c.at)
		}
	}
	return at
}

func laneEnv(t *testing.T) (*testsuite.TestWorkflowEnvironment, *laneRuns) {
	t.Helper()
	env := newEnv(t, nil)
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: lane.ID()})
	r := &laneRuns{env: env, startErr: map[string]error{}, lastStart: map[string]time.Time{}, absent: map[string]bool{}, cancelFails: map[string]int{}, landsAfter: map[string]time.Duration{}, closedByCheck: map[string]bool{}, during: map[string]func(){}}
	var a *engine.Activities
	env.OnActivity(a.StartLaneRun, mock.Anything, mock.Anything).Return(func(_ context.Context, target engine.DispatchTarget) (bool, error) {
		if target.Run.Lane != lane.ID() {
			t.Errorf("the lane started %s with Run.Lane %q: the run would not report to it", target.WorkflowID, target.Run.Lane)
		}
		r.mu.Lock()
		r.started = append(r.started, target.WorkflowID)
		r.lastStart[target.WorkflowID] = r.env.Now()
		err, during := r.startErr[target.WorkflowID], r.during[target.WorkflowID]
		if err == nil {
			r.answered = append(r.answered, target.WorkflowID)
			delete(r.absent, target.WorkflowID)
		}
		r.mu.Unlock()
		if err != nil {
			return false, err
		}
		if during != nil {
			during()
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		return !r.closedByCheck[target.WorkflowID], nil
	})
	env.OnActivity(a.DescribeRun, mock.Anything, mock.Anything).Return(func(_ context.Context, id string) (engine.RunState, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.checks = append(r.checks, check{id, r.env.Now()})
		switch {
		case r.closedByCheck[id]:
			return engine.RunClosed, nil
		case r.absent[id], !r.landed(id):
			return engine.RunAbsent, nil
		}
		return engine.RunRunning, nil
	})
	env.OnActivity(a.CancelRun, mock.Anything, mock.Anything).Return(func(_ context.Context, id string) error {
		r.mu.Lock()
		r.cancelled = append(r.cancelled, id)
		fails, hold := r.cancelFails[id], r.holdCancel || !r.landed(id)
		if fails > 0 {
			r.cancelFails[id]--
		}
		r.mu.Unlock()
		if fails > 0 {
			return temporal.NewNonRetryableApplicationError("down", "Down", nil)
		}
		if !hold {
			r.finish(id)
		}
		return nil
	})
	return env, r
}

var lane = engine.LaneKey{Namespace: "ns", Group: "pr", Key: "o/r#7"}

func target(event string, policy ir.ConcurrencyPolicy) engine.DispatchTarget {
	return engine.DispatchTarget{Trigger: "pr-review", WorkflowID: "run/ns/pr-review/" + event, Lane: &engine.Lane{LaneKey: lane, Policy: policy}}
}

func runLane(t *testing.T, env *testsuite.TestWorkflowEnvironment) {
	t.Helper()
	runLaneFrom(t, env, engine.LaneState{Namespace: lane.Namespace, Group: lane.Group, Key: lane.Key})
}

func runLaneFrom(t *testing.T, env *testsuite.TestWorkflowEnvironment, st engine.LaneState) {
	t.Helper()
	env.ExecuteWorkflow(engine.LaneWorkflowName, st)
	if !env.IsWorkflowCompleted() {
		t.Fatal("the lane did not complete")
	}
}

func carried(t *testing.T, env *testsuite.TestWorkflowEnvironment) engine.LaneState {
	t.Helper()
	can, ok := errors.AsType[*workflow.ContinueAsNewError](env.GetWorkflowError())
	if !ok {
		t.Fatalf("error = %v, want continue-as-new", env.GetWorkflowError())
	}
	var next engine.LaneState
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &next); err != nil {
		t.Fatal(err)
	}
	return next
}

func laneOutcome(t *testing.T, outcome string) func() float64 {
	t.Helper()
	return growth(t, "kw_lane_events_total", map[string]string{"namespace": "ns", "group": "pr", "outcome": outcome})
}

func TestLaneRunsEventsOneAtATime(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2, e3 := target("e1", ir.Queue), target("e2", ir.Queue), target("e3", ir.Queue)
	queued, superseded, started := laneOutcome(t, "queued"), laneOutcome(t, "superseded"), laneOutcome(t, "started")
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() {
		env.SignalWorkflow(engine.StartSignal, e2)
		env.SignalWorkflow(engine.StartSignal, e3)
	}
	r.closeAt(time.Minute, e1.WorkflowID)
	r.during[e3.WorkflowID] = func() { r.finish(e3.WorkflowID) }
	runLane(t, env)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if want := []string{e1.WorkflowID, e3.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
	if queued() != 2 || superseded() != 1 || started() != 2 {
		t.Errorf("queued %v, superseded %v, started %v", queued(), superseded(), started())
	}
}

func TestLaneSkipsAnEventWhileItsRunIsRunning(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2 := target("e1", ir.Skip), target("e2", ir.Skip)
	skipped := laneOutcome(t, "skipped")
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() { env.SignalWorkflow(engine.StartSignal, e2) }
	r.closeAt(time.Minute, e1.WorkflowID)
	runLane(t, env)
	if want := []string{e1.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
	if skipped() != 1 {
		t.Errorf("skipped = %v", skipped())
	}
	for id, want := range map[string]string{e1.WorkflowID: "", e2.WorkflowID: e1.WorkflowID, "unknown": ""} {
		v, err := env.QueryWorkflow("kw-behind", id)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		if err := v.Get(&got); err != nil || got != want {
			t.Errorf("%s is behind %q, %v, want %q", id, got, err, want)
		}
	}
}

func TestLaneSkipsAnEventWhileAnotherWaits(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2, e3 := target("e1", ir.Queue), target("e2", ir.Queue), target("e3", ir.Skip)
	skipped := laneOutcome(t, "skipped")
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() {
		env.SignalWorkflow(engine.StartSignal, e2)
		env.SignalWorkflow(engine.StartSignal, e3)
	}
	r.closeAt(time.Minute, e1.WorkflowID)
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLane(t, env)
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v: the skip must not displace the waiting event", r.started, want)
	}
	if skipped() != 1 {
		t.Errorf("skipped = %v", skipped())
	}
}

func TestLaneReplacesTheRunningRun(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2 := target("e1", ir.Replace), target("e2", ir.Replace)
	replaced := laneOutcome(t, "replaced")
	at(env, 0, engine.StartSignal, e1)
	// e1 ends only when cancelled, so e2 starting proves the lane asked.
	r.during[e1.WorkflowID] = func() { env.SignalWorkflow(engine.StartSignal, e2) }
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLane(t, env)
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
	if want := []string{e1.WorkflowID}; !slices.Equal(r.cancelled, want) {
		t.Errorf("cancelled %v, want %v", r.cancelled, want)
	}
	if replaced() != 1 {
		t.Errorf("replaced = %v", replaced())
	}
}

func TestLaneAsksAgainWhenACancelFails(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Replace), target("e2", ir.Replace)
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() { env.SignalWorkflow(engine.StartSignal, e2) }
	r.cancelFails[e1.WorkflowID] = 2
	r.closeAt(20*time.Minute, e1.WorkflowID)
	var e2At time.Duration
	r.during[e2.WorkflowID] = func() {
		e2At = env.Now().Sub(start)
		r.finish(e2.WorkflowID)
	}
	runLane(t, env)
	if want := []string{e1.WorkflowID, e1.WorkflowID, e1.WorkflowID}; !slices.Equal(r.cancelled, want) {
		t.Errorf("cancelled %v, want %v: a failed cancel is asked again", r.cancelled, want)
	}
	if limit := 2*engine.LateCloseCheck + time.Minute; e2At == 0 || e2At > limit {
		t.Errorf("e2 started %v after e1, want by %v: each failed cancel is asked again %v later, not at the next check", e2At, limit, engine.LateCloseCheck)
	}
}

func TestLaneBacksOffWhenACancelKeepsFailing(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2 := target("e1", ir.Replace), target("e2", ir.Replace)
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() { env.SignalWorkflow(engine.StartSignal, e2) }
	r.cancelFails[e1.WorkflowID] = 1000
	r.closeAt(time.Hour, e1.WorkflowID)
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLane(t, env)
	if n := len(r.cancelled); n > 12 {
		t.Errorf("cancelled %d times in an hour of failures, want at most 12: each failure waits longer than the last", n)
	}
}

func TestLaneKeepsCancellingAReplacedRunAfterALaterEvent(t *testing.T) {
	for _, policy := range []ir.ConcurrencyPolicy{ir.Queue, ir.Skip} {
		t.Run("then "+string(policy), func(t *testing.T) {
			env, r := laneEnv(t)
			start := env.Now()
			e1, e2, e3 := target("e1", ir.Queue), target("e2", ir.Replace), target("e3", policy)
			r.cancelFails[e1.WorkflowID] = 1
			at(env, 0, engine.StartSignal, e1)
			r.during[e1.WorkflowID] = func() { env.SignalWorkflow(engine.StartSignal, e2) }
			at(env, 10*time.Second, engine.StartSignal, e3)
			r.closeAt(6*time.Hour, e1.WorkflowID)
			next := e3
			if policy == ir.Skip {
				next = e2
			}
			var nextAt time.Duration
			r.during[next.WorkflowID] = func() {
				nextAt = env.Now().Sub(start)
				r.finish(next.WorkflowID)
			}
			runLane(t, env)
			if want := []string{e1.WorkflowID, e1.WorkflowID}; !slices.Equal(r.cancelled, want) {
				t.Errorf("cancelled %v, want %v: the failed cancel must be asked again when the next event arrives", r.cancelled, want)
			}
			if nextAt == 0 || nextAt > 2*time.Minute {
				t.Errorf("%s started at %v, want within a minute of the event that retried the cancel; started %v", next.WorkflowID, nextAt, r.started)
			}
		})
	}
}

func TestLaneFreesTheKeyOfAStartThatNeverHappened(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		limit time.Duration
	}{
		"refused":    {temporal.NewNonRetryableApplicationError("namespace is gone", "Gone", nil), engine.LateCloseCheck + time.Minute},
		"unanswered": {errors.New("deadline exceeded"), engine.LaneStartTimeout + engine.LateCloseCheck + time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			env, r := laneEnv(t)
			start := env.Now()
			e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
			unconfirmed, superseded := laneOutcome(t, "unconfirmed"), laneOutcome(t, "superseded")
			r.startErr[e1.WorkflowID] = tc.err
			r.absent[e1.WorkflowID] = true
			at(env, 0, engine.StartSignal, e1)
			at(env, 0, engine.StartSignal, e2)
			var e2At time.Duration
			r.during[e2.WorkflowID] = func() {
				e2At = env.Now().Sub(start)
				r.finish(e2.WorkflowID)
			}
			runLane(t, env)
			if e2At == 0 || e2At > tc.limit {
				t.Errorf("e2 started %v after e1, whose start never happened, want by %v; started %v", e2At, tc.limit, r.started)
			}
			if unconfirmed() != 1 || superseded() != 1 {
				t.Errorf("unconfirmed = %v, superseded = %v, want 1 and 1: e2 waited, so e1, which never started, is dropped for it", unconfirmed(), superseded())
			}
		})
	}
}

func TestLaneDropsARedeliveredTarget(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	duplicates := laneOutcome(t, "duplicate")
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() {
		env.SignalWorkflow(engine.StartSignal, e1)
		env.SignalWorkflow(engine.StartSignal, e2)
		env.SignalWorkflow(engine.StartSignal, e2)
		r.finish(e1.WorkflowID)
	}
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLane(t, env)
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
	if duplicates() != 2 {
		t.Errorf("duplicates = %v", duplicates())
	}
}

func TestLaneStartsAnEventThatArrivesAsItsRunCloses(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	// e2 is buffered and reaches the lane in the task that sees e1 close.
	r.during[e1.WorkflowID] = func() {
		env.SignalWorkflowSkippingWorkflowTask(engine.StartSignal, e2)
		r.finish(e1.WorkflowID)
	}
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLane(t, env)
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
}

func TestLaneConfirmsACloseBeforeItStartsTheNextRun(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	at(env, 0, engine.StartSignal, e2)
	at(env, time.Minute, engine.RunClosedSignal, e1.WorkflowID)
	r.closeAt(10*time.Minute, e1.WorkflowID)
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLane(t, env)
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(r.started, want) {
		t.Fatalf("started %v, want %v", r.started, want)
	}
	want := []time.Duration{0}
	for i := range engine.SettleChecks {
		want = append(want, time.Minute+time.Duration(i)*time.Second)
	}
	want = append(want, want[len(want)-1]+30*time.Second, 10*time.Minute)
	var got []time.Duration
	for _, at := range r.checksOf(e1.WorkflowID) {
		got = append(got, at.Sub(start))
	}
	if !slices.Equal(got, want) {
		t.Errorf("checked e1 at %v, want %v: as e2 arrived, each second after it said it closed, 30 seconds after that, then when it closed", got, want)
	}
}

func TestLaneFindsARunThatClosedWithoutSayingSo(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	at(env, 0, engine.StartSignal, e2)
	closedAfter := 40 * time.Minute
	env.RegisterDelayedCallback(func() { r.closedQuietly(e1.WorkflowID) }, closedAfter)
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLane(t, env)
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
	if n, want := len(r.checksOf(e1.WorkflowID)), int(closedAfter/engine.RunCheckInterval)+2; n != want {
		t.Errorf("checked e1 %d times, want %d", n, want)
	}
}

// A terminated run doesn't tell its lane. The next event starts at once, or after the event that
// waited for the run.
func TestLaneAdmitsAnEventOnceItsRunWasTerminated(t *testing.T) {
	for _, policy := range []ir.ConcurrencyPolicy{ir.Skip, ir.Queue, ir.Replace} {
		for _, waits := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, another waits: %v", policy, waits), func(t *testing.T) {
				env, r := laneEnv(t)
				start := env.Now()
				e1, e2, e3 := target("e1", policy), target("e2", ir.Queue), target("e3", policy)
				next := e3
				at(env, 0, engine.StartSignal, e1)
				if waits {
					next = e2
					at(env, 10*time.Second, engine.StartSignal, e2)
				}
				env.RegisterDelayedCallback(func() { r.closedQuietly(e1.WorkflowID) }, time.Minute)
				at(env, 2*time.Minute, engine.StartSignal, e3)
				r.closeAt(3*time.Minute, next.WorkflowID)
				r.closeAt(4*time.Minute, e3.WorkflowID)
				runLane(t, env)
				want := []string{e1.WorkflowID, next.WorkflowID}
				if waits && policy != ir.Skip {
					want = append(want, e3.WorkflowID)
				}
				if !slices.Equal(r.started, want) {
					t.Errorf("started %v, want %v", r.started, want)
				}
				if at := r.lastStart[next.WorkflowID].Sub(start); at != 2*time.Minute {
					t.Errorf("%s started at %v, want when e3 came", next.WorkflowID, at)
				}
				if slices.Contains(r.cancelled, e1.WorkflowID) {
					t.Errorf("cancelled %v, but e1 was over", r.cancelled)
				}
			})
		}
	}
}

func TestLaneChecksARunOnTimeWhileEventsKeepArriving(t *testing.T) {
	const closedAfter, every = 5 * time.Minute, 10 * time.Minute
	limit := closedAfter + engine.RunCheckInterval + time.Minute
	for _, policy := range []ir.ConcurrencyPolicy{ir.Queue, ir.Skip} {
		t.Run(string(policy), func(t *testing.T) {
			env, r := laneEnv(t)
			start := env.Now()
			e1 := target("e1", policy)
			at(env, 0, engine.StartSignal, e1)
			env.RegisterDelayedCallback(func() { r.closedQuietly(e1.WorkflowID) }, closedAfter)
			var freed time.Duration
			for i := 1; i <= 18; i++ {
				e := target(fmt.Sprint("e", i+1), policy)
				r.during[e.WorkflowID] = func() {
					if freed == 0 {
						freed = env.Now().Sub(start)
					}
					r.finish(e.WorkflowID)
				}
				at(env, time.Duration(i)*every, engine.StartSignal, e)
			}
			runLane(t, env)
			if freed == 0 || freed > limit {
				t.Errorf("the next run started %v after %s closed quietly, want by %v; started %v", freed, e1.WorkflowID, limit, r.started)
			}
		})
	}
}

func TestLaneContinuesAsNewWithItsState(t *testing.T) {
	env, r := laneEnv(t)
	env.SetContinueAsNewSuggested(true)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	at(env, 0, engine.StartSignal, e2)
	runLane(t, env)
	next := carried(t, env)
	if next.Running != e1.WorkflowID || next.Pending == nil || next.Pending.WorkflowID != e2.WorkflowID || next.Key != lane.Key {
		t.Errorf("carried state = %+v", next)
	}
	if in := next.NextCheck.Sub(start); in <= 0 || in > engine.RunCheckInterval+time.Minute {
		t.Errorf("carried NextCheck is %v after the start, want about %v: the next run of the lane would check late", in, engine.RunCheckInterval)
	}
	if in := next.IdleUntil.Sub(start); in < engine.LaneLinger || in > engine.LaneLinger+time.Minute {
		t.Errorf("carried IdleUntil is %v after the start, want about %v: the next run of the lane would complete early", in, engine.LaneLinger)
	}
	var seen []string
	for _, s := range next.Seen {
		seen = append(seen, s.ID)
	}
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(seen, want) {
		t.Errorf("carried Seen = %v, want %v", next.Seen, want)
	}
	if want := []string{e1.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
}

func TestLaneCarriesACancelAcrossContinueAsNew(t *testing.T) {
	env, r := laneEnv(t)
	env.SetContinueAsNewSuggested(true)
	r.holdCancel = true
	e1, e2 := target("e1", ir.Replace), target("e2", ir.Replace)
	at(env, 0, engine.StartSignal, e1)
	at(env, 0, engine.StartSignal, e2)
	runLane(t, env)
	next := carried(t, env)
	if next.Running != e1.WorkflowID || !next.Cancelled || next.Pending == nil || next.Pending.WorkflowID != e2.WorkflowID {
		t.Fatalf("carried state = %+v, want e1 running and cancelled with e2 waiting", next)
	}
	if want := []string{e1.WorkflowID}; !slices.Equal(r.cancelled, want) {
		t.Fatalf("cancelled %v, want %v", r.cancelled, want)
	}

	env, r = laneEnv(t)
	r.closeAt(time.Minute, e1.WorkflowID)
	r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
	runLaneFrom(t, env, next)
	if len(r.cancelled) != 0 {
		t.Errorf("the next run of the lane cancelled %v again", r.cancelled)
	}
	if want := []string{e2.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
}

// The run's close arrives in the task in which the lane would continue as new. A close the
// lane left unread would be lost with the old run, and the key held until the next check.
func TestLaneReadsACloseBeforeItContinuesAsNew(t *testing.T) {
	env, r := laneEnv(t)
	env.SetContinueAsNewSuggested(true)
	e1 := target("e1", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() {
		r.closedQuietly(e1.WorkflowID)
		env.SignalWorkflowSkippingWorkflowTask(engine.RunClosedSignal, e1.WorkflowID)
	}
	runLane(t, env)
	if next := carried(t, env); next.Running != "" {
		t.Fatalf("the lane continued as new with %s still running: the close went unread", next.Running)
	}
}

// A target's Signal-With-Start is retried after a lost reply, so a lane sees events it
// already decided on. Each must change nothing.
func TestLaneDropsARedeliveryOfAnEventItDecidedOn(t *testing.T) {
	t.Run("superseded under queue", func(t *testing.T) {
		env, r := laneEnv(t)
		e1, e2, e3 := target("e1", ir.Queue), target("e2", ir.Queue), target("e3", ir.Queue)
		at(env, 0, engine.StartSignal, e1)
		r.during[e1.WorkflowID] = func() {
			env.SignalWorkflow(engine.StartSignal, e2)
			env.SignalWorkflow(engine.StartSignal, e3)
			env.SignalWorkflow(engine.StartSignal, e2)
		}
		r.closeAt(time.Minute, e1.WorkflowID)
		r.during[e3.WorkflowID] = func() { r.finish(e3.WorkflowID) }
		runLane(t, env)
		if want := []string{e1.WorkflowID, e3.WorkflowID}; !slices.Equal(r.started, want) {
			t.Errorf("started %v, want %v: the older event came back and replaced the newer one", r.started, want)
		}
	})
	t.Run("skipped, redelivered as the run closes", func(t *testing.T) {
		env, r := laneEnv(t)
		e1, e2 := target("e1", ir.Skip), target("e2", ir.Skip)
		at(env, 0, engine.StartSignal, e1)
		at(env, time.Minute, engine.StartSignal, e2)
		env.RegisterDelayedCallback(func() {
			env.SignalWorkflowSkippingWorkflowTask(engine.StartSignal, e2)
			r.finish(e1.WorkflowID)
		}, 2*time.Minute)
		runLane(t, env)
		if want := []string{e1.WorkflowID}; !slices.Equal(r.started, want) {
			t.Errorf("started %v, want %v: a skipped event ran on redelivery", r.started, want)
		}
	})
	t.Run("superseded under replace", func(t *testing.T) {
		env, r := laneEnv(t)
		e1, e2, e3 := target("e1", ir.Replace), target("e2", ir.Replace), target("e3", ir.Replace)
		at(env, 0, engine.StartSignal, e1)
		r.during[e1.WorkflowID] = func() {
			env.SignalWorkflow(engine.StartSignal, e2)
			env.SignalWorkflow(engine.StartSignal, e3)
		}
		// e1 takes a while to cancel, so e3 supersedes e2 before it closes.
		r.holdCancel = true
		r.closeAt(time.Minute, e1.WorkflowID)
		r.during[e3.WorkflowID] = func() {
			env.SignalWorkflow(engine.StartSignal, e2)
			r.finish(e3.WorkflowID)
		}
		runLane(t, env)
		if want := []string{e1.WorkflowID, e3.WorkflowID}; !slices.Equal(r.started, want) {
			t.Errorf("started %v, want %v", r.started, want)
		}
		if want := []string{e1.WorkflowID}; !slices.Equal(r.cancelled, want) {
			t.Errorf("cancelled %v, want %v: a superseded event came back and cancelled the live run", r.cancelled, want)
		}
	})
	t.Run("already ran under replace", func(t *testing.T) {
		env, r := laneEnv(t)
		e1, e3 := target("e1", ir.Replace), target("e3", ir.Replace)
		at(env, 0, engine.StartSignal, e1)
		r.during[e1.WorkflowID] = func() { env.SignalWorkflow(engine.StartSignal, e3) }
		r.during[e3.WorkflowID] = func() {
			env.SignalWorkflow(engine.StartSignal, e1)
			r.finish(e3.WorkflowID)
		}
		runLane(t, env)
		if want := []string{e1.WorkflowID}; !slices.Equal(r.cancelled, want) {
			t.Errorf("cancelled %v, want %v: a finished event came back and cancelled the live run", r.cancelled, want)
		}
	})
}

func TestLaneOutlivesTheRetryOfAnEventItDecidedOn(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Skip), target("e2", ir.Skip)
	at(env, 0, engine.StartSignal, e1)
	at(env, time.Minute, engine.StartSignal, e2)
	r.closeAt(2*time.Minute, e1.WorkflowID)
	at(env, 3*time.Hour, engine.StartSignal, e2)
	runLane(t, env)
	if want := []string{e1.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v: a skipped event ran when StartRuns's retry delivered it again", r.started, want)
	}
	if open, want := env.Now().Sub(start), 3*time.Hour+engine.LaneLinger; open < want || open > want+time.Minute {
		t.Errorf("the lane completed %v after its first event, want %v: the retry window after its last event", open, want)
	}
}

func TestLaneFindsALateCloseSoonAfterItSettles(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	at(env, 0, engine.StartSignal, e2)
	at(env, time.Minute, engine.RunClosedSignal, e1.WorkflowID)
	env.RegisterDelayedCallback(func() { r.closedQuietly(e1.WorkflowID) }, time.Minute+20*time.Second)
	var e2At time.Duration
	r.during[e2.WorkflowID] = func() {
		e2At = env.Now().Sub(start)
		r.finish(e2.WorkflowID)
	}
	runLane(t, env)
	if e2At == 0 || e2At > 2*time.Minute {
		t.Errorf("e2 started %v after e1 said it would close and closed 20s late, want within a minute of the close", e2At)
	}
}

func TestLaneForgetsAnEventAfterTheRetryWindow(t *testing.T) {
	env, r := laneEnv(t)
	e1, e2 := target("e1", ir.Skip), target("e2", ir.Skip)
	skipped := laneOutcome(t, "skipped")
	at(env, 0, engine.StartSignal, e1)
	at(env, time.Minute, engine.StartSignal, e2)
	wake := (time.Minute + engine.LaneLinger).Truncate(engine.RunCheckInterval) + engine.RunCheckInterval
	at(env, wake+5*time.Minute, engine.StartSignal, e2)
	r.closeAt(wake+6*time.Minute, e1.WorkflowID)
	runLane(t, env)
	if want := []string{e1.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v", r.started, want)
	}
	if skipped() != 2 {
		t.Errorf("skipped = %v, want 2: the second e2 came after the window and is a new event", skipped())
	}
}

func TestLaneRemembersAnEventForTheRetryWindow(t *testing.T) {
	t.Run("superseded", func(t *testing.T) {
		env, r := laneEnv(t)
		e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
		at(env, 0, engine.StartSignal, e1)
		r.during[e1.WorkflowID] = func() {
			env.SignalWorkflow(engine.StartSignal, e2)
			for i := 3; i <= 300; i++ {
				env.SignalWorkflow(engine.StartSignal, target(fmt.Sprint("e", i), ir.Queue))
			}
		}
		at(env, time.Hour, engine.StartSignal, e2)
		r.closeAt(2*time.Hour, e1.WorkflowID)
		r.during["run/ns/pr-review/e300"] = func() { r.finish("run/ns/pr-review/e300") }
		runLane(t, env)
		if want := []string{e1.WorkflowID, "run/ns/pr-review/e300"}; !slices.Equal(r.started, want) {
			t.Errorf("started %v, want %v: e2 was superseded and must never run", r.started, want)
		}
	})
	t.Run("ran", func(t *testing.T) {
		env, r := laneEnv(t)
		e1 := target("e1", ir.Skip)
		at(env, 0, engine.StartSignal, e1)
		r.during[e1.WorkflowID] = func() {
			for i := 2; i <= 300; i++ {
				env.SignalWorkflow(engine.StartSignal, target(fmt.Sprint("e", i), ir.Skip))
			}
		}
		r.closeAt(time.Minute, e1.WorkflowID)
		at(env, time.Hour, engine.StartSignal, e1)
		runLane(t, env)
		if want := []string{e1.WorkflowID}; !slices.Equal(r.started, want) {
			t.Errorf("started %v, want %v: the retry of e1 ran it again", r.started, want)
		}
	})
}

func TestLaneFreesTheKeyOfARunThatHadClosed(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	r.closedQuietly(e1.WorkflowID)
	at(env, 0, engine.StartSignal, e1)
	r.during[e1.WorkflowID] = func() { env.SignalWorkflow(engine.StartSignal, e2) }
	var e2At time.Duration
	r.during[e2.WorkflowID] = func() {
		e2At = env.Now().Sub(start)
		r.finish(e2.WorkflowID)
	}
	runLane(t, env)
	if want := []string{e1.WorkflowID, e2.WorkflowID}; !slices.Equal(r.started, want) || e2At > time.Minute {
		t.Errorf("started %v, e2 %v after e1, which had already closed; want %v with e2 at once", r.started, e2At, want)
	}
}

func TestLaneHoldsTheKeyWhenAStartAnswersNothing(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	r.startErr[e1.WorkflowID] = errors.New("reply lost")
	at(env, 0, engine.StartSignal, e1)
	at(env, 0, engine.StartSignal, e2)
	r.closeAt(time.Hour, e1.WorkflowID)
	var e2At time.Duration
	r.during[e2.WorkflowID] = func() {
		e2At = env.Now().Sub(start)
		r.finish(e2.WorkflowID)
	}
	runLane(t, env)
	if e2At < time.Hour {
		t.Errorf("e2 started %v after e1, whose start answered nothing, want after e1 closed an hour later: the two overlap", e2At)
	}
}

func TestLaneCancelledFinishesItsRunBeforeItCompletes(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
	at(env, 2*time.Minute, engine.StartSignal, e2)
	r.closeAt(3*time.Minute, e1.WorkflowID)
	var e2At time.Duration
	r.during[e2.WorkflowID] = func() {
		e2At = env.Now().Sub(start)
		r.finish(e2.WorkflowID)
	}
	runLane(t, env)
	if !temporal.IsCanceledError(env.GetWorkflowError()) {
		t.Errorf("the lane ended with %v, want cancelled", env.GetWorkflowError())
	}
	if e2At < 3*time.Minute {
		t.Errorf("e2 started %v after e1, want after e1 closed at 3m", e2At)
	}
	if open, want := env.Now().Sub(start), 2*time.Minute+engine.LaneLinger; open < want || open > want+time.Minute {
		t.Errorf("the cancelled lane completed %v after its first event, want %v: the retry window after its last event", open, want)
	}
}

func TestLaneCancelledEndsCancelledAfterItContinuesAsNew(t *testing.T) {
	env, _ := laneEnv(t)
	e1 := target("e1", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	env.RegisterDelayedCallback(func() {
		env.CancelWorkflow()
		env.SetContinueAsNewSuggested(true)
	}, time.Minute)
	runLane(t, env)
	next := carried(t, env)

	env, r := laneEnv(t)
	r.closeAt(time.Minute, e1.WorkflowID)
	runLaneFrom(t, env, next)
	if !temporal.IsCanceledError(env.GetWorkflowError()) {
		t.Errorf("the lane ended with %v after it continued as new, want cancelled", env.GetWorkflowError())
	}
}

func TestLaneCancelledStillDropsARetryOfAnEventItDecidedOn(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Skip)
	skipped := laneOutcome(t, "skipped")
	at(env, 0, engine.StartSignal, e1)
	at(env, time.Minute, engine.StartSignal, e2)
	r.closeAt(2*time.Minute, e1.WorkflowID)
	env.RegisterDelayedCallback(env.CancelWorkflow, 3*time.Minute)
	at(env, 4*time.Minute, engine.StartSignal, e2)
	runLane(t, env)
	if !temporal.IsCanceledError(env.GetWorkflowError()) {
		t.Errorf("the lane ended with %v, want cancelled", env.GetWorkflowError())
	}
	if want := []string{e1.WorkflowID}; !slices.Equal(r.started, want) {
		t.Errorf("started %v, want %v: the retry of a skipped event ran", r.started, want)
	}
	if skipped() != 1 {
		t.Errorf("skipped = %v, want 1: the cancelled lane took the retry of e2 as a new event", skipped())
	}
	if open, want := env.Now().Sub(start), 4*time.Minute+engine.LaneLinger; open < want || open > want+time.Minute {
		t.Errorf("the cancelled lane completed %v after its first event, want %v: the retry window after its last event", open, want)
	}
}

func TestLaneRemembersAnEventWhoseRetryWaitedBehindAStart(t *testing.T) {
	env, r := laneEnv(t)
	e1, e3, e5 := target("e1", ir.Queue), target("e3", ir.Queue), target("e5", ir.Queue)
	at(env, 0, engine.StartSignal, e1)
	at(env, time.Minute, engine.StartSignal, e3)
	at(env, 2*time.Minute, engine.StartSignal, e5)
	r.startErr[e5.WorkflowID] = errors.New("unavailable")
	r.closedQuietly(e5.WorkflowID)
	r.closeAt(engine.LaneLinger-time.Minute, e1.WorkflowID)
	at(env, engine.LaneLinger+30*time.Second, engine.StartSignal, e3)
	runLane(t, env)
	if slices.Contains(r.started, e3.WorkflowID) {
		t.Errorf("started %v: e3 was superseded by e5, and its retry ran it", r.started)
	}
}

func TestLaneStartsAgainAnEventWhoseStartNeverLanded(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1 := target("e1", ir.Queue)
	started := laneOutcome(t, "started")
	r.startErr[e1.WorkflowID] = errors.New("unavailable")
	r.absent[e1.WorkflowID] = true
	env.RegisterDelayedCallback(func() {
		r.mu.Lock()
		delete(r.startErr, e1.WorkflowID)
		r.mu.Unlock()
	}, engine.LaneStartTimeout+time.Minute)
	at(env, 0, engine.StartSignal, e1)
	var ranAt time.Duration
	r.during[e1.WorkflowID] = func() {
		ranAt = env.Now().Sub(start)
		r.finish(e1.WorkflowID)
	}
	runLane(t, env)
	if limit := engine.LaneStartTimeout + engine.LateCloseCheck + 2*time.Minute; ranAt == 0 || ranAt > limit {
		t.Errorf("e1 ran %v after its first start got no answer, want by %v: the check found no run and the lane dropped it", ranAt, limit)
	}
	if started() != 1 {
		t.Errorf("started = %v, want 1", started())
	}
}

func TestLaneDropsAnUnlandedStartForANewerEvent(t *testing.T) {
	for _, policy := range []ir.ConcurrencyPolicy{ir.Queue, ir.Replace} {
		t.Run(string(policy), func(t *testing.T) {
			env, r := laneEnv(t)
			e1, e2 := target("e1", ir.Queue), target("e2", policy)
			superseded := laneOutcome(t, "superseded")
			r.startErr[e1.WorkflowID] = errors.New("unavailable")
			r.absent[e1.WorkflowID] = true
			r.holdCancel = true
			at(env, 0, engine.StartSignal, e1)
			at(env, time.Minute, engine.StartSignal, e2)
			r.during[e2.WorkflowID] = func() { r.finish(e2.WorkflowID) }
			runLane(t, env)
			if want := []string{e2.WorkflowID}; !slices.Equal(r.answered, want) {
				t.Errorf("ran %v, want %v", r.answered, want)
			}
			if superseded() != 1 {
				t.Errorf("superseded = %v, want 1: e1 never started and e2 waited for the key", superseded())
			}
		})
	}
}

func TestLaneAbandonsAnEventWhoseStartNeverLandsInADay(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	unconfirmed, abandoned := laneOutcome(t, "unconfirmed"), laneOutcome(t, "abandoned")
	for _, e := range []engine.DispatchTarget{e1, e2} {
		r.startErr[e.WorkflowID] = errors.New("unavailable")
		r.absent[e.WorkflowID] = true
	}
	at(env, 0, engine.StartSignal, e1)
	retryThatKeepsTheLaneOpen := 20 * time.Hour
	at(env, retryThatKeepsTheLaneOpen, engine.StartSignal, e1)
	e2Sent := engine.StartRunTimeout + 10*time.Minute
	at(env, e2Sent, engine.StartSignal, e2)
	runLane(t, env)
	if unconfirmed() != 2 || abandoned() != 2 {
		t.Errorf("unconfirmed = %v, abandoned = %v, want 2 and 2: once per event, however many rounds of starts it took", unconfirmed(), abandoned())
	}
	window, slack := engine.StartRunTimeout, engine.LaneStartTimeout+engine.LateCloseCheck
	for id, sent := range map[string]time.Duration{e1.WorkflowID: 0, e2.WorkflowID: e2Sent} {
		if last := r.lastStart[id].Sub(start.Add(sent)); last < window-slack || last > window+slack {
			t.Errorf("the last start of %s was %v after its event, want about %v: the lane tries for as long as the dispatch would", id, last, window)
		}
	}
	if open := env.Now().Sub(start); open > e2Sent+window+slack+time.Minute {
		t.Errorf("the lane completed %v after its first event, want soon after it abandoned e2", open)
	}
}

func TestLaneStartsAgainAnEventThatWaitedTwoDaysBehindARun(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Queue)
	abandoned := laneOutcome(t, "abandoned")
	at(env, 0, engine.StartSignal, e1)
	at(env, time.Minute, engine.StartSignal, e2)
	r.closeAt(48*time.Hour, e1.WorkflowID)
	r.startErr[e2.WorkflowID] = errors.New("unavailable")
	r.absent[e2.WorkflowID] = true
	env.RegisterDelayedCallback(func() {
		r.mu.Lock()
		delete(r.startErr, e2.WorkflowID)
		r.mu.Unlock()
	}, 48*time.Hour+engine.LaneStartTimeout+time.Minute)
	var e2At time.Duration
	r.during[e2.WorkflowID] = func() {
		e2At = env.Now().Sub(start)
		r.finish(e2.WorkflowID)
	}
	runLane(t, env)
	if limit := 48*time.Hour + engine.LaneStartTimeout + engine.LateCloseCheck + 2*time.Minute; e2At == 0 || e2At > limit {
		t.Errorf("e2 ran %v after its event, want by %v: abandoned = %v after one five-minute blip", e2At, limit, abandoned())
	}
}

func TestLaneCarriesAnUnconfirmedStartAcrossContinueAsNew(t *testing.T) {
	env, r := laneEnv(t)
	env.SetContinueAsNewSuggested(true)
	e1 := target("e1", ir.Queue)
	r.startErr[e1.WorkflowID] = errors.New("unavailable")
	r.absent[e1.WorkflowID] = true
	at(env, 0, engine.StartSignal, e1)
	runLane(t, env)
	next := carried(t, env)
	if next.Running != e1.WorkflowID {
		t.Fatalf("carried %+v, want e1 held unconfirmed", next)
	}

	env, r = laneEnv(t)
	start := env.Now()
	r.startErr[e1.WorkflowID] = errors.New("unavailable")
	r.absent[e1.WorkflowID] = true
	runLaneFrom(t, env, next)
	window, slack := engine.StartRunTimeout, engine.LaneStartTimeout+engine.LateCloseCheck
	if last := r.lastStart[e1.WorkflowID].Sub(start); last < window-slack || last > window+slack {
		t.Errorf("the next run of the lane last started e1 %v after it took over, want about %v: the day of starts began in the first run", last, window)
	}
}

func TestLaneCancelsAReplacedRunWhoseStartLandedLate(t *testing.T) {
	env, r := laneEnv(t)
	start := env.Now()
	e1, e2 := target("e1", ir.Queue), target("e2", ir.Replace)
	r.startErr[e1.WorkflowID] = errors.New("reply lost")
	r.landsAfter[e1.WorkflowID] = 10 * time.Second
	at(env, 0, engine.StartSignal, e1)
	at(env, time.Minute, engine.StartSignal, e2)
	r.closeAt(10*time.Hour, e1.WorkflowID)
	var e2At time.Duration
	r.during[e2.WorkflowID] = func() {
		e2At = env.Now().Sub(start)
		r.finish(e2.WorkflowID)
	}
	runLane(t, env)
	if limit := engine.LaneStartTimeout + engine.LateCloseCheck + time.Minute; e2At == 0 || e2At > limit {
		t.Errorf("e2 started %v after e1, want by %v: the lane cancelled %v, and e1 ran until it closed on its own", e2At, limit, r.cancelled)
	}
}
