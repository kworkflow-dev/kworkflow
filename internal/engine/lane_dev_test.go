package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// These tests need what the SDK's test environment can't give: activity slots, resets,
// terminations and histories to replay. They skip without a dev server at TEMPORAL_ADDRESS.

const devNamespace = "kworkflow"

// startTimeout is LaneStart in the tests whose lane loses a start.
const startTimeout = 15 * time.Second

func laneBounds(linger, check time.Duration) engine.Bounds {
	b := engine.ProductBounds()
	b.LaneLinger, b.LaneCheck = linger, check
	return b
}

func startBounds() engine.Bounds {
	b := engine.ProductBounds()
	b.LaneStart = startTimeout
	return b
}

func registerLane(w worker.Worker, b engine.Bounds) {
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, st engine.LaneState) error { return engine.RunLane(ctx, st, b) },
		workflow.RegisterOptions{Name: engine.LaneWorkflowName})
}

// stopTimeout lets a worker finish its workflow task before its test ends.
const stopTimeout = 10 * time.Second

func devClient(t *testing.T) client.Client {
	t.Helper()
	c := testutil.Temporal(t, client.Options{Namespace: devNamespace, DataConverter: engine.DataConverter()})
	if err := engine.RegisterSearchAttributes(context.Background(), c.OperatorService(), devNamespace); err != nil {
		t.Fatal(err)
	}
	return c
}

// heldRun stands in for WorkflowRun_v1 and keeps its contract with the lane.
func heldRun(ctx workflow.Context, in engine.RunInput) error {
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, nil)
	if in.Lane != "" {
		return workflow.SignalExternalWorkflow(ctx, in.Lane, "", engine.RunClosedSignal, workflow.GetInfo(ctx).WorkflowExecution.ID).Get(ctx, nil)
	}
	return nil
}

func devWorker(t *testing.T, c client.Client, queue string, opts worker.Options, b engine.Bounds, dispatch any) worker.Worker {
	t.Helper()
	opts.WorkerStopTimeout = stopTimeout
	w := testutil.Worker(c, queue, opts)
	w.RegisterWorkflowWithOptions(heldRun, workflow.RegisterOptions{Name: engine.RunWorkflowName})
	w.RegisterWorkflowWithOptions(dispatch, workflow.RegisterOptions{Name: engine.DispatchWorkflowName})
	registerLane(w, b)
	w.RegisterActivity(&engine.Activities{Temporal: c})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	return w
}

type devLane struct {
	t     *testing.T
	c     client.Client
	ns    string
	queue string
}

func newDevLane(t *testing.T, c client.Client, opts worker.Options, b engine.Bounds) *devLane {
	t.Helper()
	ns := fmt.Sprintf("dev-%d", time.Now().UnixNano())
	d := &devLane{t: t, c: c, ns: ns, queue: ns}
	devWorker(t, c, d.queue, opts, b, engine.EventDispatch)
	return d
}

func (d *devLane) target(key, event string, p ir.ConcurrencyPolicy) engine.DispatchTarget {
	return engine.DispatchTarget{Trigger: "t", WorkflowID: engine.RunID(d.ns, "t", event),
		Lane: &engine.Lane{Namespace: d.ns, Group: "g", Key: key, Policy: p}}
}

func (d *devLane) laneID(key string) string {
	return engine.LaneKey{Namespace: d.ns, Group: "g", Key: key}.ID()
}

func (d *devLane) dispatch(targets ...engine.DispatchTarget) client.WorkflowRun {
	d.t.Helper()
	id := fmt.Sprintf("evt/%s/%d", d.ns, time.Now().UnixNano())
	in := engine.DispatchInput{EventID: id}
	for _, t := range targets {
		in.Add(engine.Target{Trigger: t.Trigger, WorkflowID: t.WorkflowID, Input: t.Run.Input, Lane: t.Lane}, t.Run.Definition)
	}
	run, err := d.c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{ID: id, TaskQueue: d.queue},
		engine.DispatchWorkflowName, in)
	if err != nil {
		d.t.Fatal(err)
	}
	return run
}

func (d *devLane) finish(id string) {
	d.t.Helper()
	if err := d.c.SignalWorkflow(context.Background(), id, "", "finish", nil); err != nil {
		d.t.Fatal(err)
	}
}

// finishAndClose ends a run and returns how long its lane may take to free the key. A lane checks five times
// in 4 seconds for the close, and again after LateCloseCheck (TestLaneConfirmsACloseBeforeItStartsTheNextRun).
func (d *devLane) finishAndClose(run string) time.Duration {
	d.t.Helper()
	finished := time.Now()
	d.finish(run)
	d.awaitStatus(run, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, time.Minute)
	desc, err := d.c.DescribeWorkflow(context.Background(), run, "")
	if err != nil {
		d.t.Fatal(err)
	}
	took := desc.WorkflowCloseTime.Sub(finished)
	if took < 4*time.Second {
		return 20 * time.Second
	}
	d.t.Logf("%s took %s to close", run, took)
	return engine.LateCloseCheck + 20*time.Second
}

func (d *devLane) status(id string) enumspb.WorkflowExecutionStatus {
	desc, err := d.c.DescribeWorkflow(context.Background(), id, "")
	if err != nil {
		return enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	}
	return desc.Status
}

func (d *devLane) exists(id string) bool {
	return d.status(id) != enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
}

func (d *devLane) awaitStart(id string, limit time.Duration) time.Duration {
	d.t.Helper()
	start := time.Now()
	for time.Since(start) < limit {
		if d.exists(id) {
			return time.Since(start)
		}
		time.Sleep(100 * time.Millisecond)
	}
	d.t.Fatalf("%s did not start within %s", id, limit)
	return 0
}

// awaitQuiet waits until id has had no workflow task or activity in flight for quiet.
func (d *devLane) awaitQuiet(id string, quiet, limit time.Duration) {
	d.t.Helper()
	if !d.quiet(id, quiet, limit) {
		d.t.Fatalf("%s still had work in flight after %s", id, limit)
	}
}

func (d *devLane) quiet(id string, quiet, limit time.Duration) bool {
	start := time.Now()
	quietSince := time.Time{}
	for time.Since(start) < limit {
		desc, err := d.c.DescribeWorkflow(context.Background(), id, "")
		if err != nil || desc.RawResponse.GetPendingWorkflowTask() != nil || len(desc.RawResponse.GetPendingActivities()) > 0 {
			quietSince = time.Time{}
		} else if quietSince.IsZero() {
			quietSince = time.Now()
		} else if time.Since(quietSince) >= quiet {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return false
}

func (d *devLane) awaitStatus(id string, want enumspb.WorkflowExecutionStatus, limit time.Duration) {
	d.t.Helper()
	start := time.Now()
	for time.Since(start) < limit {
		if d.status(id) == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	d.t.Fatalf("%s is %s after %s, want %s", id, d.status(id), limit, want)
}

func TestLaneWaitsWithoutAnActivitySlot(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{MaxConcurrentActivityExecutionSize: 2}, engine.ProductBounds())
	for i := range 2 {
		tg := d.target(fmt.Sprint("key", i), fmt.Sprint("busy", i), ir.Queue)
		d.dispatch(tg)
		d.awaitStart(tg.WorkflowID, 20*time.Second)
	}
	time.Sleep(2 * time.Second)
	plain := engine.DispatchTarget{Trigger: "plain", WorkflowID: engine.RunID(d.ns, "plain", "e")}
	d.dispatch(plain)
	if took := d.awaitStart(plain.WorkflowID, 15*time.Second); took > 10*time.Second {
		t.Errorf("a plain run waited %s for an activity slot behind two busy lanes", took)
	}
}

func TestLaneKeepsTheKeyAcrossAReset(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{}, engine.ProductBounds())
	e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 20*time.Second)
	d.dispatch(e2)
	time.Sleep(2 * time.Second)
	if d.exists(e2.WorkflowID) {
		t.Fatal("e2 started while e1 was running")
	}
	desc, err := c.DescribeWorkflow(context.Background(), e1.WorkflowID, "")
	if err != nil {
		t.Fatal(err)
	}
	// Event 4 is the first workflow task's completion: the run starts over from the top.
	if _, err := c.ResetWorkflowExecution(context.Background(), &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: devNamespace, WorkflowExecution: desc.RawResponse.GetWorkflowExecutionInfo().GetExecution(),
		Reason: "test", WorkflowTaskFinishEventId: 4, RequestId: d.ns,
	}); err != nil {
		t.Fatal(err)
	}
	d.awaitStatus(e1.WorkflowID, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, 10*time.Second)
	time.Sleep(3 * time.Second)
	if d.exists(e2.WorkflowID) {
		t.Fatal("e2 started while the reset e1 was still running: two runs of one key overlap")
	}
	d.awaitStart(e2.WorkflowID, d.finishAndClose(e1.WorkflowID))
	if status := d.status(e1.WorkflowID); status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("e1 is %s, want completed before e2 started", status)
	}
}

func TestLaneFreesTheKeyAfterATermination(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{}, laneBounds(time.Second, 2*time.Second))
	e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 20*time.Second)
	d.dispatch(e2)
	time.Sleep(time.Second)
	if err := c.TerminateWorkflow(context.Background(), e1.WorkflowID, "", "test"); err != nil {
		t.Fatal(err)
	}
	d.awaitStart(e2.WorkflowID, 20*time.Second)
	d.awaitStatus(d.laneID("k"), enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, d.finishAndClose(e2.WorkflowID))
	// The key's next event starts a new lane under the completed one's ID.
	e3 := d.target("k", "e3", ir.Queue)
	d.dispatch(e3)
	d.awaitStart(e3.WorkflowID, 20*time.Second)
	d.finish(e3.WorkflowID)
}

// The lane would look for the terminated run 15 minutes later by itself.
func TestLaneRechecksATerminatedRunOnTheDevServer(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{}, engine.ProductBounds())
	e1, e2 := d.target("k", "e1", ir.Skip), d.target("k", "e2", ir.Skip)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 20*time.Second)
	if err := c.TerminateWorkflow(t.Context(), e1.WorkflowID, "", "test"); err != nil {
		t.Fatal(err)
	}
	d.dispatch(e2)
	d.awaitStart(e2.WorkflowID, 20*time.Second)
	d.awaitQuiet(d.laneID("k"), time.Second, 20*time.Second)
	liveTemporal{t, c}.record(d.laneID("k"), "run_lane_recheck_v1")
	d.finish(e2.WorkflowID)
}

func TestOneLaneTakesRacingEvents(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{}, laneBounds(time.Second, engine.RunCheckInterval))
	e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue)
	var wg sync.WaitGroup
	for _, tg := range []engine.DispatchTarget{e1, e2} {
		wg.Go(func() { d.dispatch(tg).Get(context.Background(), nil) })
	}
	wg.Wait()
	var first, second string
	for start := time.Now(); time.Since(start) < 20*time.Second && first == ""; {
		switch {
		case d.exists(e1.WorkflowID):
			first, second = e1.WorkflowID, e2.WorkflowID
		case d.exists(e2.WorkflowID):
			first, second = e2.WorkflowID, e1.WorkflowID
		default:
			time.Sleep(100 * time.Millisecond)
		}
	}
	if first == "" {
		t.Fatal("neither run started")
	}
	time.Sleep(2 * time.Second)
	if d.exists(second) {
		t.Fatalf("%s and %s run at once", first, second)
	}
	d.awaitStart(second, d.finishAndClose(first))
	d.awaitStatus(d.laneID("k"), enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, d.finishAndClose(second))
}

func lostReplyLane(t *testing.T, ns, lost string, release <-chan struct{}) *devLane {
	t.Helper()
	c := devClient(t)
	d := &devLane{t: t, c: c, ns: ns, queue: ns}
	a := &engine.Activities{Temporal: c}
	w := testutil.Worker(c, d.queue, worker.Options{WorkerStopTimeout: stopTimeout})
	w.RegisterWorkflowWithOptions(heldRun, workflow.RegisterOptions{Name: engine.RunWorkflowName})
	w.RegisterWorkflowWithOptions(engine.EventDispatch, workflow.RegisterOptions{Name: engine.DispatchWorkflowName})
	registerLane(w, startBounds())
	w.RegisterActivityWithOptions(a.StartLaneRun, activity.RegisterOptions{Name: "StartLaneRun"})
	w.RegisterActivityWithOptions(a.DescribeRun, activity.RegisterOptions{Name: "DescribeRun"})
	w.RegisterActivityWithOptions(a.CancelRun, activity.RegisterOptions{Name: "CancelRun"})
	// StartRuns that records no progress, as when its worker stops before a heartbeat
	// reaches Temporal, so the retry delivers every target again.
	w.RegisterActivityWithOptions(func(ctx context.Context, in engine.DispatchInput) error {
		for i := range in.Targets {
			if err := engine.StartTarget(a, ctx, in.Target(i)); err != nil {
				return err
			}
		}
		if activity.GetInfo(ctx).Attempt == 1 && slices.ContainsFunc(in.Targets, func(t engine.Target) bool { return t.Lane != nil && t.WorkflowID == lost }) {
			<-release
			return errors.New("reply lost")
		}
		return nil
	}, activity.RegisterOptions{Name: "StartRuns"})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	return d
}

func TestLaneDropsAnEventStartRunRetriesAfterItDecided(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	t.Parallel()
	for _, policy := range []ir.ConcurrencyPolicy{ir.Skip, ir.Queue} {
		t.Run(string(policy), func(t *testing.T) {
			t.Parallel()
			release := make(chan struct{})
			ns := testutil.Queue(t)
			d := lostReplyLane(t, ns, engine.RunID(ns, "t", "e2"), release)
			e1 := d.target("k", "e1", ir.Queue)
			d.dispatch(e1)
			d.awaitStart(e1.WorkflowID, 20*time.Second)
			e2 := d.target("k", "e2", policy)
			d.dispatch(e2)
			time.Sleep(2 * time.Second)
			last := e1
			if policy == ir.Queue {
				e3 := d.target("k", "e3", ir.Queue)
				d.dispatch(e3)
				time.Sleep(2 * time.Second)
				d.awaitStart(e3.WorkflowID, d.finishAndClose(e1.WorkflowID))
				last = e3
			}
			d.finish(last.WorkflowID)
			d.awaitStatus(last.WorkflowID, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, 20*time.Second)
			d.awaitQuiet(d.laneID("k"), 3*time.Second, 30*time.Second)
			if d.exists(e2.WorkflowID) {
				t.Fatalf("%s ran before the retry", e2.WorkflowID)
			}
			close(release)
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				if d.exists(e2.WorkflowID) {
					t.Fatalf("%s, which the lane dropped under %s, started after StartRuns's retry delivered it again", e2.WorkflowID, policy)
				}
				time.Sleep(200 * time.Millisecond)
			}
		})
	}
}

type lostReplies struct {
	client.Client
	lose string
	// describes loses the replies to StartLaneRun's DescribeWorkflow too.
	describes bool
}

func (l lostReplies) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	run, err := l.Client.ExecuteWorkflow(ctx, o, wf, args...)
	if strings.Contains(o.ID, l.lose) {
		return nil, serviceerror.NewUnavailable("reply lost")
	}
	return run, err
}

func (l lostReplies) DescribeWorkflow(ctx context.Context, id, runID string) (*client.WorkflowExecutionDescription, error) {
	if l.describes && strings.Contains(id, l.lose) && activity.GetInfo(ctx).ActivityType.Name == "StartLaneRun" {
		return nil, serviceerror.NewUnavailable("reply lost")
	}
	return l.Client.DescribeWorkflow(ctx, id, runID)
}

func TestLaneHoldsTheKeyWhenItsStartLosesItsReply(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	t.Parallel()
	c := devClient(t)
	for name, describes := range map[string]bool{"the start's": false, "the start's and the describe's": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ns := testutil.Queue(t)
			w := testutil.Worker(c, ns, worker.Options{WorkerStopTimeout: stopTimeout})
			w.RegisterWorkflowWithOptions(heldRun, workflow.RegisterOptions{Name: engine.RunWorkflowName})
			w.RegisterWorkflowWithOptions(engine.EventDispatch, workflow.RegisterOptions{Name: engine.DispatchWorkflowName})
			registerLane(w, startBounds())
			w.RegisterActivity(&engine.Activities{Temporal: lostReplies{Client: c, lose: "/e1", describes: describes}})
			if err := w.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(w.Stop)
			d := &devLane{t: t, c: c, ns: ns, queue: ns}
			e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue)
			d.dispatch(e1)
			d.awaitStart(e1.WorkflowID, 20*time.Second)
			time.Sleep(startTimeout + 5*time.Second)
			d.dispatch(e2)
			time.Sleep(5 * time.Second)
			if d.exists(e2.WorkflowID) {
				t.Fatalf("%s started while %s, whose start lost its reply, was running", e2.WorkflowID, e1.WorkflowID)
			}
			d.awaitStart(e2.WorkflowID, d.finishAndClose(e1.WorkflowID))
			d.finish(e2.WorkflowID)
		})
	}
}

func TestLaneCancelledFinishesItsRunOnTheDevServer(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{}, laneBounds(5*time.Second, engine.RunCheckInterval))
	e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 20*time.Second)
	if err := c.CancelWorkflow(context.Background(), d.laneID("k"), ""); err != nil {
		t.Fatal(err)
	}
	d.dispatch(e2)
	time.Sleep(3 * time.Second)
	if d.exists(e2.WorkflowID) {
		t.Fatalf("%s started while %s was running, after the lane was cancelled", e2.WorkflowID, e1.WorkflowID)
	}
	d.awaitStart(e2.WorkflowID, d.finishAndClose(e1.WorkflowID))
	d.awaitStatus(d.laneID("k"), enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, d.finishAndClose(e2.WorkflowID))
}

func TestLaneFreesTheKeyOfARunThatHadClosedOnTheDevServer(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{}, laneBounds(time.Second, engine.RunCheckInterval))
	e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 20*time.Second)
	d.awaitStatus(d.laneID("k"), enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, d.finishAndClose(e1.WorkflowID))
	d.dispatch(e1)
	d.dispatch(e2)
	if took := d.awaitStart(e2.WorkflowID, 20*time.Second); took > 10*time.Second {
		t.Errorf("e2 started %s after a replay of e1, whose run had closed, want at once", took)
	}
	d.finish(e2.WorkflowID)
	if status := d.status(e1.WorkflowID); status != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the replayed e1 is %s, want its old run left completed", status)
	}
}

func TestLaneCancelledStillDropsARetryOnTheDevServer(t *testing.T) {
	c := devClient(t)
	d := newDevLane(t, c, worker.Options{}, laneBounds(10*time.Second, engine.RunCheckInterval))
	e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Skip)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 20*time.Second)
	d.dispatch(e2)
	time.Sleep(2 * time.Second)
	if d.exists(e2.WorkflowID) {
		t.Fatalf("%s started while %s was running", e2.WorkflowID, e1.WorkflowID)
	}
	d.finish(e1.WorkflowID)
	d.awaitStatus(e1.WorkflowID, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, 20*time.Second)
	d.awaitQuiet(d.laneID("k"), 2*time.Second, 30*time.Second)
	if err := c.CancelWorkflow(context.Background(), d.laneID("k"), ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	d.dispatch(e2)
	time.Sleep(3 * time.Second)
	if d.exists(e2.WorkflowID) {
		t.Fatalf("%s, which the lane skipped, ran when its retry landed after the lane was cancelled", e2.WorkflowID)
	}
	d.awaitStatus(d.laneID("k"), enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, 30*time.Second)
}

// The lane's worker is down while its check timer fires and a retry of e2 lands inside
// e2's window. The next worker gets both in one workflow task after the window ends, so the
// timer runs first, and it must not forget e2 with e2's retry buffered. The test reads the
// lane's history to check that the run reached that task, and fails if it didn't. With
// KW_E2E_RECORD_DIR set, it keeps the lane's history for TestReplayRecordedHistories.
func TestLaneRemembersAnEventWhoseRetryWaitedBehindAFiredTimer(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	c := devClient(t)
	const linger = 30 * time.Second
	within := laneBounds(linger, 5*time.Second)
	ns := fmt.Sprintf("dev-%d", time.Now().UnixNano())
	d := &devLane{t: t, c: c, ns: ns, queue: ns}
	live := liveTemporal{t, c}
	w := devWorker(t, c, d.queue, worker.Options{}, within, engine.EventDispatch)
	e1, e2, e3 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue), d.target("k", "e3", ir.Queue)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 20*time.Second)
	d.dispatch(e2)
	time.Sleep(500 * time.Millisecond)
	d.dispatch(e3)
	d.awaitQuiet(d.laneID("k"), time.Second, 20*time.Second)
	w.Stop()
	stopped := time.Now()
	for !d.taskWaiting(d.laneID("k")) {
		if time.Since(stopped) > linger/2 {
			t.Fatal("the lane's check timer did not fire while its worker was down")
		}
		time.Sleep(100 * time.Millisecond)
	}
	events := live.history(d.laneID("k")).Events
	admitted := taskStartedAfter(t, events, startSignals(t, events, e2.WorkflowID)[0])
	if err := c.SignalWorkflow(t.Context(), d.laneID("k"), "", engine.StartSignal, e2); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(admitted.Add(linger + 3*time.Second)))
	devWorker(t, c, d.queue, worker.Options{}, within, engine.EventDispatch)
	d.awaitQuiet(d.laneID("k"), time.Second, 20*time.Second)
	events = live.history(d.laneID("k")).Events
	signals := startSignals(t, events, e2.WorkflowID)
	if len(signals) != 2 || !timerFiredBefore(events, signals[1]) || !taskStartedAfter(t, events, signals[1]).After(admitted.Add(linger)) {
		t.Fatal("scenario not reached: e2's retry did not wait behind a fired timer for a task after e2's window")
	}
	limit := d.finishAndClose(e1.WorkflowID)
	for start := time.Now(); time.Since(start) < limit && !d.exists(e2.WorkflowID) && !d.exists(e3.WorkflowID); {
		time.Sleep(100 * time.Millisecond)
	}
	if ran2, ran3 := d.exists(e2.WorkflowID), d.exists(e3.WorkflowID); ran2 || !ran3 {
		t.Fatalf("e2 ran=%v, e3 ran=%v: the lane forgot e2 with its retry buffered, and the retry superseded e3", ran2, ran3)
	}
	d.finish(e3.WorkflowID)
	d.awaitStatus(e3.WorkflowID, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, 20*time.Second)
	d.awaitQuiet(d.laneID("k"), time.Second, 20*time.Second)
	// The test records the lane while it is open, because its close depends on the shortened
	// LaneLinger, which TestReplayRecordedHistories doesn't set.
	live.record(d.laneID("k"), "run_lane_retry_behind_timer_v1")
}

func startSignals(t *testing.T, events []*historypb.HistoryEvent, run string) []int {
	t.Helper()
	var found []int
	for i, e := range events {
		a := e.GetWorkflowExecutionSignaledEventAttributes()
		if a.GetSignalName() != engine.StartSignal {
			continue
		}
		var target engine.DispatchTarget
		if err := engine.DataConverter().FromPayloads(a.GetInput(), &target); err != nil {
			t.Fatal(err)
		}
		if target.WorkflowID == run {
			found = append(found, i)
		}
	}
	if len(found) == 0 {
		t.Fatalf("no start signal carries %s", run)
	}
	return found
}

// taskStartedAfter returns when the first workflow task to complete after events[i] started,
// which is the time workflow.Now reads in that task. A task that failed applied nothing, so
// it doesn't count.
func taskStartedAfter(t *testing.T, events []*historypb.HistoryEvent, i int) time.Time {
	t.Helper()
	for _, e := range events[i+1:] {
		if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
			return events[a.GetStartedEventId()-1].GetEventTime().AsTime()
		}
	}
	t.Fatalf("no workflow task completed after event %d", events[i].GetEventId())
	return time.Time{}
}

// timerFiredBefore reports whether a timer fired between the last completed workflow task and
// events[i], so that the next task gets both.
func timerFiredBefore(events []*historypb.HistoryEvent, i int) bool {
	for j := i - 1; j >= 0; j-- {
		switch events[j].GetEventType() {
		case enumspb.EVENT_TYPE_TIMER_FIRED:
			return true
		case enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
			return false
		}
	}
	return false
}

func (d *devLane) taskWaiting(id string) bool {
	desc, err := d.c.DescribeWorkflow(context.Background(), id, "")
	return err == nil && desc.RawResponse.GetPendingWorkflowTask() != nil
}

type refusedStarts struct {
	client.Client
	id    string
	until time.Time
}

func (r refusedStarts) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	if strings.Contains(o.ID, r.id) && time.Now().Before(r.until) {
		return nil, serviceerror.NewUnavailable("refused")
	}
	return r.Client.ExecuteWorkflow(ctx, o, wf, args...)
}

func TestLaneStartsAgainARunWhoseStartNeverLandedOnTheDevServer(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	t.Parallel()
	c := devClient(t)
	ns := testutil.Queue(t)
	w := testutil.Worker(c, ns, worker.Options{WorkerStopTimeout: stopTimeout})
	w.RegisterWorkflowWithOptions(heldRun, workflow.RegisterOptions{Name: engine.RunWorkflowName})
	w.RegisterWorkflowWithOptions(engine.EventDispatch, workflow.RegisterOptions{Name: engine.DispatchWorkflowName})
	registerLane(w, startBounds())
	// The lane tries at 0, 2, 6 and 14 s, then waits until 44 s. The refusals end in that wait.
	refusedUntil := time.Now().Add(startTimeout + engine.LateCloseCheck/2)
	w.RegisterActivity(&engine.Activities{Temporal: refusedStarts{Client: c, id: "/e1", until: refusedUntil}})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	d := &devLane{t: t, c: c, ns: ns, queue: ns}
	e1, e2 := d.target("k", "e1", ir.Queue), d.target("k", "e2", ir.Queue)
	d.dispatch(e1)
	d.awaitStart(e1.WorkflowID, 2*time.Minute)
	if early := time.Until(refusedUntil); early > 0 {
		t.Errorf("e1 started %s too early, while refusedStarts still refused it", early)
	}
	limit := d.finishAndClose(e1.WorkflowID)
	d.dispatch(e2)
	d.awaitStart(e2.WorkflowID, limit)
	d.finish(e2.WorkflowID)
}

// slowDecoding takes two seconds for the first signal of a burst.
type slowDecoding struct{ once sync.Once }

func (*slowDecoding) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	return payloads, nil
}

func (d *slowDecoding) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	for _, p := range payloads {
		if len(p.Data) > 500_000 {
			d.once.Do(func() { time.Sleep(2 * time.Second) })
		}
	}
	return payloads, nil
}

// Two events that each send a lane just under engine.LaneBurstBytes reach a busy lane while
// its worker is away, so the lane's next workflow task decodes every signal of both. Their
// JSON has many small fields, which decodes slowest, and one takes longer than the worker's
// deadlock detector allows. No workflow task fails in the worker, no run of the lane is
// terminated, its history stays 10 MiB under Temporal's limit, and one run runs at a time.
func TestALaneTakesTwoFullBursts(t *testing.T) {
	if testing.Short() {
		t.Skip("takes tens of seconds on the dev server")
	}
	c := devClient(t)
	ns := fmt.Sprintf("dev-%d", time.Now().UnixNano())
	d := &devLane{t: t, c: c, ns: ns, queue: ns}
	slow := testutil.Temporal(t, client.Options{Namespace: devNamespace, DataConverter: engine.DataConverter(&slowDecoding{})})
	startWorker := func() worker.Worker {
		w := testutil.Worker(slow, d.queue, worker.Options{DeadlockDetectionTimeout: 1500 * time.Millisecond})
		w.RegisterWorkflowWithOptions(heldRun, workflow.RegisterOptions{Name: engine.RunWorkflowName})
		registerLane(w, engine.ProductBounds())
		w.RegisterActivity(&engine.Activities{Temporal: c})
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	lane := &engine.Lane{Namespace: d.ns, Group: "g", Key: "k", Policy: ir.Queue}
	signal := func(tg engine.DispatchTarget) {
		if _, err := c.SignalWithStartWorkflow(ctx, d.laneID("k"), engine.StartSignal, tg, client.StartWorkflowOptions{ID: d.laneID("k"), TaskQueue: d.queue},
			engine.LaneWorkflowName, engine.LaneState{Namespace: d.ns, Group: "g", Key: "k"}); err != nil {
			t.Fatal(err)
		}
	}

	w := startWorker()
	defer w.Stop()
	first := engine.DispatchTarget{Trigger: "t", WorkflowID: engine.RunID(d.ns, "t", "first"), Lane: lane}
	signal(first)
	d.awaitStatus(first.WorkflowID, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, 20*time.Second)
	d.awaitQuiet(d.laneID("k"), time.Second, time.Minute)
	w.Stop()

	burst := func(name string) engine.DispatchInput {
		var items []any
		for i := range 15000 {
			items = append(items, map[string]any{"id": i, "sha": "abcdef0123", "ok": true, "path": "a/b/c.go", "n": 1.5})
		}
		in := engine.DispatchInput{EventID: name, Event: map[string]any{"id": name, "data": map[string]any{"items": items}}}
		def := definition(agentStep("assess", "Assess ${{ input.service }}"))
		for i := 0; ; i++ {
			in.Add(engine.Target{Trigger: fmt.Sprint("t", i), WorkflowID: engine.RunID(d.ns, fmt.Sprint("t", i), name), Lane: lane}, def)
			if in.LaneBytes()[lane.LaneKey] > engine.LaneBurstBytes {
				in.Targets = in.Targets[:len(in.Targets)-1]
				return in
			}
		}
	}
	bursts := []engine.DispatchInput{burst("e1"), burst("e2")}
	for _, in := range bursts {
		t.Logf("%s: %d targets, %d bytes to the lane", in.EventID, len(in.Targets), in.LaneBytes()[lane.LaneKey])
		for i := range in.Targets {
			signal(in.Target(i))
		}
	}
	w = startWorker()
	defer w.Stop()
	if !d.quiet(d.laneID("k"), 2*time.Second, time.Minute) {
		t.Errorf("the lane still had work in flight after a minute")
	}

	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: devNamespace, Query: fmt.Sprintf("WorkflowId = '%s'", d.laneID("k"))})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range resp.Executions {
		if e.Status == enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
			t.Errorf("lane run %s was terminated", e.Execution.RunId)
		}
		size := 0
		iter := c.GetWorkflowHistory(ctx, e.Execution.WorkflowId, e.Execution.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for iter.HasNext() {
			ev, err := iter.Next()
			if err != nil {
				t.Fatal(err)
			}
			size += proto.Size(ev)
			if a := ev.GetWorkflowTaskFailedEventAttributes(); a.GetCause() == enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE {
				t.Errorf("lane run %s: workflow task failed: %s", e.Execution.RunId, a.GetFailure().GetMessage())
			}
		}
		if size > historyLimit-10<<20 {
			t.Errorf("lane run %s has a %d byte history, over %d", e.Execution.RunId, size, historyLimit-10<<20)
		}
		t.Logf("lane run %s: %s, %d bytes", e.Execution.RunId, e.Status, size)
	}
	running := 0
	for _, in := range bursts {
		for _, tg := range in.Targets {
			if d.status(tg.WorkflowID) == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				running++
			}
		}
	}
	if running != 0 || d.status(first.WorkflowID) != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		t.Errorf("%d runs of the bursts are running beside the first, want none", running)
	}
}
