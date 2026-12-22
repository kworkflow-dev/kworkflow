package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"google.golang.org/protobuf/proto"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// testQueue is the task queue of the SDK's test environments.
const testQueue = "default-test-taskqueue"

func dispatch(t *testing.T, env *testsuite.TestWorkflowEnvironment, in engine.DispatchInput) (*engine.DispatchResult, error) {
	t.Helper()
	env.ExecuteWorkflow(engine.DispatchWorkflowName, in)
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		return nil, err
	}
	var res engine.DispatchResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatal(err)
	}
	return &res, nil
}

// dispatchEnv runs the real activities against c.
func dispatchEnv(c client.Client) *testsuite.TestWorkflowEnvironment {
	env := newSuite().NewTestWorkflowEnvironment()
	engine.Register(env, &engine.Activities{Temporal: c}, inboxkey.Keys)
	return env
}

func startOf(id string) any {
	return mock.MatchedBy(func(o client.StartWorkflowOptions) bool { return o.ID == id })
}

func TestEventDispatchReportsEachTargetOnItsOwn(t *testing.T) {
	c := &mocks.Client{}
	c.On("ExecuteWorkflow", mock.Anything, startOf("run/already"), engine.RunWorkflowName, mock.Anything).
		Return(nil, &serviceerror.WorkflowExecutionAlreadyStarted{Message: "already started"})
	c.On("ExecuteWorkflow", mock.Anything, startOf("run/broken"), engine.RunWorkflowName, mock.Anything).
		Return(nil, errors.New("namespace is gone"))
	c.On("ExecuteWorkflow", mock.Anything, startOf("run/fresh"), engine.RunWorkflowName, mock.Anything).Return(nil, nil)
	in := engine.DispatchInput{EventID: "evt"}
	for _, name := range []string{"broken", "fresh", "already"} {
		in.Add(engine.Target{Trigger: "t-" + name, WorkflowID: "run/" + name}, definition())
	}

	res, err := dispatch(t, dispatchEnv(c), in)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Started) != 2 || res.Started[0] != "run/already" || res.Started[1] != "run/fresh" {
		t.Errorf("started = %v", res.Started)
	}
	if len(res.Failed) != 1 || !strings.Contains(res.Failed["t-broken"], "namespace is gone") {
		t.Errorf("failed = %v", res.Failed)
	}
}

// Each run gets the RunInput it would get had its target carried a whole copy, and a
// keyed target reaches its lane whole.
func TestEventDispatchStartsEveryRunWithItsWholeInput(t *testing.T) {
	const n = 150
	event := map[string]any{"id": "evt", "data": map[string]any{"body": "text"}}
	defs := []ir.Definition{definition(), definition(agentStep("review", "go"))}
	defs[1].Name = "other"
	in := engine.DispatchInput{EventID: "evt", Event: event, Initiator: "bob", InitiatorSystem: "github", InitiatorUnmapped: true}
	want := map[string]engine.DispatchTarget{}
	for i := range n {
		target := engine.Target{Trigger: fmt.Sprintf("t-%d", i), WorkflowID: fmt.Sprintf("run/%d", i), Input: map[string]any{"i": float64(i)}}
		if i%10 == 0 {
			target.Lane = &engine.Lane{Namespace: "ns", Group: "g", Key: target.WorkflowID, Policy: ir.Queue}
		}
		def := defs[i%2]
		in.Add(target, def)
		want[target.WorkflowID] = engine.DispatchTarget{Trigger: target.Trigger, WorkflowID: target.WorkflowID, Lane: target.Lane, Run: engine.RunInput{
			Definition: def, Input: target.Input, Event: event, Initiator: "bob", InitiatorSystem: "github", InitiatorUnmapped: true,
		}}
	}
	if len(in.Definitions) != 2 {
		t.Fatalf("%d Definitions for 2 distinct ones", len(in.Definitions))
	}

	var mu sync.Mutex
	got := map[string]engine.DispatchTarget{}
	c := &mocks.Client{}
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, engine.RunWorkflowName, mock.Anything).Return(nil, nil).Run(func(args mock.Arguments) {
		id := args.Get(1).(client.StartWorkflowOptions).ID
		mu.Lock()
		defer mu.Unlock()
		got[id] = engine.DispatchTarget{Trigger: want[id].Trigger, WorkflowID: id, Run: args.Get(3).(engine.RunInput)}
	})
	c.On("SignalWithStartWorkflow", mock.Anything, mock.Anything, engine.StartSignal, mock.Anything, mock.Anything, engine.LaneWorkflowName, mock.Anything).Return(nil, nil).Run(func(args mock.Arguments) {
		target := args.Get(3).(engine.DispatchTarget)
		mu.Lock()
		defer mu.Unlock()
		got[target.WorkflowID] = target
	})
	env := dispatchEnv(c)
	var batches int
	env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
		if info.ActivityType.Name == "StartRuns" {
			batches++
		}
	})

	res, err := dispatch(t, env, in)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Started) != n || len(res.Failed) != 0 {
		t.Fatalf("started %d of %d, failed %v", len(res.Started), n, res.Failed)
	}
	if !reflect.DeepEqual(got, want) {
		t.Error("a run did not get its whole input")
	}
	// One activity starts many runs, so the dispatch history grows by batch, not by target.
	if batches != 3 {
		t.Errorf("%d StartRuns activities for %d targets, want 3", batches, n)
	}
}

// Temporal's limits that a dispatch must stay under: the server rejects a payload over
// blobLimit, a gRPC request, such as one workflow task's completion, over grpcLimit, and
// a history over historyLimit.
const (
	blobLimit    = 2 << 20
	grpcLimit    = 4 << 20
	historyLimit = 50 << 20
)

// fanOut is a dispatch in the shape of internal/gateway's TestFanOutCost: n triggers, each
// with an input that copies a 1.5 KB event field. They share one Workflow, or with
// distinct each has its own.
func fanOut(id string, n int, distinct bool) engine.DispatchInput {
	body := strings.Repeat("Fixes a regression in the rollout controller where a canary stayed paused. ", 20)
	in := engine.DispatchInput{EventID: id, Event: map[string]any{"id": id, "data": map[string]any{"body": body}}}
	def := definition(agentStep("assess", "Assess ${{ input.service }} ${{ input.version }}"))
	for i := range n {
		if distinct {
			def.Name = fmt.Sprintf("wf-%04d", i)
		}
		in.Add(engine.Target{
			Trigger:    fmt.Sprintf("wf-%04d", i),
			WorkflowID: fmt.Sprintf("run/%s/wf-%04d", id, i),
			Input:      map[string]any{"service": "acme/api", "version": "3f2c1a9e5b7d4c6e8f0a1b2c3d4e5f6a7b8c9d0e", "changelog": body},
		}, def)
	}
	return in
}

func TestDispatchInputOfAThousandTargetsFitsOneStart(t *testing.T) {
	payloads, err := converter.GetDefaultDataConverter().ToPayloads(fanOut("evt", 1000, false))
	if err != nil {
		t.Fatal(err)
	}
	if size := proto.Size(payloads); size > blobLimit {
		t.Errorf("1000 targets encode to %d bytes, over Temporal's %d", size, blobLimit)
	}
}

// LaneBytes counts each lane's signals at their encoded size, give or take a few bytes a
// target, and leaves out targets without a lane.
func TestLaneBytesSumsTheSignalsOfEachLane(t *testing.T) {
	in := fanOut("evt", 6, true)
	lanes := []*engine.Lane{{Namespace: "ns", Group: "g", Key: "a"}, {Namespace: "ns", Group: "g", Key: "b"}}
	want := map[engine.LaneKey]int{}
	for i := range in.Targets[:4] {
		lane := lanes[i%2]
		in.Targets[i].Lane = lane
		payloads, err := converter.GetDefaultDataConverter().ToPayloads(in.Target(i))
		if err != nil {
			t.Fatal(err)
		}
		want[lane.LaneKey] += len(payloads.Payloads[0].Data)
	}
	got := in.LaneBytes()
	if len(got) != len(want) {
		t.Fatalf("lanes = %v, want %v", got, want)
	}
	for k, n := range want {
		if got[k] < n || got[k] > n+2*128 {
			t.Errorf("%s: %d bytes, want %d to %d", k.Key, got[k], n, n+2*128)
		}
	}
}

// EventDispatch_v1 stays registered for the dispatches started before EventDispatch_v2.
func TestEventDispatchV1StillStartsEachTarget(t *testing.T) {
	already := engine.DispatchTarget{Trigger: "t-already", WorkflowID: "run/already"}
	broken := engine.DispatchTarget{Trigger: "t-broken", WorkflowID: "run/broken"}
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.StartRun, mock.Anything, already).Return(nil)
	env.OnActivity(a.StartRun, mock.Anything, broken).Return(temporal.NewNonRetryableApplicationError("namespace is gone", "Gone", nil))
	env.ExecuteWorkflow(engine.DispatchV1WorkflowName, struct {
		EventID string
		Targets []engine.DispatchTarget
	}{"evt", []engine.DispatchTarget{broken, already}})
	var res engine.DispatchResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatal(err)
	}
	if len(res.Started) != 1 || res.Started[0] != "run/already" || res.Failed["t-broken"] == "" {
		t.Errorf("result = %+v", res)
	}
}

func TestStartRunHandsAKeyedTargetToItsLane(t *testing.T) {
	key := engine.LaneKey{Namespace: "ns", Group: "pr", Key: "o/r#7"}
	keyed := engine.DispatchTarget{Trigger: "pr-review", WorkflowID: "run/keyed", Lane: &engine.Lane{LaneKey: key, Policy: ir.Queue}}
	temporalClient := &mocks.Client{}
	temporalClient.On("SignalWithStartWorkflow", mock.Anything, key.ID(), engine.StartSignal, keyed, mock.Anything, engine.LaneWorkflowName, mock.Anything).Return(nil, nil)
	a := &engine.Activities{Temporal: temporalClient}
	if _, err := activityEnv(a).ExecuteActivity(a.StartRun, keyed); err != nil {
		t.Fatal(err)
	}
	call := temporalClient.Calls[0]
	opts := call.Arguments.Get(4).(client.StartWorkflowOptions)
	state := call.Arguments.Get(6).(engine.LaneState)
	if opts.ID != key.ID() || opts.TaskQueue != testQueue || state.Key != "o/r#7" || state.Group != "pr" || state.Namespace != "ns" {
		t.Errorf("options %+v, state %+v", opts, state)
	}
	temporalClient.AssertNotCalled(t, "ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

func TestLaneActivities(t *testing.T) {
	t.Run("DescribeRun reads the latest execution", func(t *testing.T) {
		describe := func(status enumspb.WorkflowExecutionStatus) *client.WorkflowExecutionDescription {
			return &client.WorkflowExecutionDescription{Status: status}
		}
		for name, tc := range map[string]struct {
			desc  *client.WorkflowExecutionDescription
			err   error
			state engine.RunState
			fails bool
		}{
			"running":     {desc: describe(enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING), state: engine.RunRunning},
			"completed":   {desc: describe(enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED), state: engine.RunClosed},
			"canceled":    {desc: describe(enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED), state: engine.RunClosed},
			"terminated":  {desc: describe(enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED), state: engine.RunClosed},
			"gone":        {err: &serviceerror.NotFound{}, state: engine.RunAbsent},
			"unavailable": {err: &serviceerror.Unavailable{}, fails: true},
		} {
			t.Run(name, func(t *testing.T) {
				temporalClient := &mocks.Client{}
				// An empty run ID is the latest execution, the one a reset started.
				temporalClient.On("DescribeWorkflow", mock.Anything, "run/keyed", "").Return(tc.desc, tc.err)
				a := &engine.Activities{Temporal: temporalClient}
				res, err := activityEnv(a).ExecuteActivity(a.DescribeRun, "run/keyed")
				if (err != nil) != tc.fails {
					t.Fatalf("err = %v, want failure %v", err, tc.fails)
				}
				var state engine.RunState
				if err == nil {
					if err := res.Get(&state); err != nil {
						t.Fatal(err)
					}
				}
				if state != tc.state {
					t.Errorf("state = %q, want %q", state, tc.state)
				}
			})
		}
	})
	t.Run("CancelRun treats a run that is gone as cancelled", func(t *testing.T) {
		temporalClient := &mocks.Client{}
		temporalClient.On("CancelWorkflow", mock.Anything, "run/keyed", "").Return(&serviceerror.NotFound{}).Once()
		temporalClient.On("CancelWorkflow", mock.Anything, "run/keyed", "").Return(&serviceerror.Unavailable{}).Once()
		a := &engine.Activities{Temporal: temporalClient}
		if _, err := activityEnv(a).ExecuteActivity(a.CancelRun, "run/keyed"); err != nil {
			t.Fatalf("a run that is gone counts as cancelled: %v", err)
		}
		if _, err := activityEnv(a).ExecuteActivity(a.CancelRun, "run/keyed"); err == nil {
			t.Fatal("other failures must surface")
		}
	})
}

// A retried batch starts only the targets the attempt before it did not.
func TestStartRunsRetriesOnlyWhatDidNotStart(t *testing.T) {
	var mu sync.Mutex
	calls := map[string]int{}
	c := &mocks.Client{}
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, engine.RunWorkflowName, mock.Anything).Return(
		func(_ context.Context, o client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
			mu.Lock()
			defer mu.Unlock()
			calls[o.ID]++
			if o.ID == "run/flaky" && calls[o.ID] == 1 {
				return nil, errors.New("unavailable")
			}
			return nil, nil
		})
	in := engine.DispatchInput{EventID: "evt"}
	for _, name := range []string{"a", "flaky", "b"} {
		in.Add(engine.Target{Trigger: "t-" + name, WorkflowID: "run/" + name}, definition())
	}

	res, err := dispatch(t, dispatchEnv(c), in)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Started) != 3 || len(res.Failed) != 0 {
		t.Errorf("result = %+v", res)
	}
	if want := map[string]int{"run/a": 1, "run/flaky": 2, "run/b": 1}; !reflect.DeepEqual(calls, want) {
		t.Errorf("starts = %v, want %v", calls, want)
	}
}

// Two batches on one worker send each lane one signal at a time, and start other targets at once.
func TestAWorkerSendsEachLaneOneSignalAtATime(t *testing.T) {
	var mu sync.Mutex
	inFlight := map[string]int{}
	most := map[string]int{}
	total, mostTotal := 0, 0
	call := func(id string) {
		mu.Lock()
		inFlight[id]++
		most[id] = max(most[id], inFlight[id])
		total++
		mostTotal = max(mostTotal, total)
		mu.Unlock()
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		inFlight[id]--
		total--
		mu.Unlock()
	}
	c := &mocks.Client{}
	c.On("SignalWithStartWorkflow", mock.Anything, mock.Anything, engine.StartSignal, mock.Anything, mock.Anything, engine.LaneWorkflowName, mock.Anything).Return(
		func(_ context.Context, id string, _ string, _ any, _ client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
			call(id)
			return nil, nil
		})
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, engine.RunWorkflowName, mock.Anything).Return(
		func(_ context.Context, _ client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
			call("unkeyed")
			return nil, nil
		})
	a, b := engine.LaneKey{Namespace: "ns", Group: "g", Key: "a"}, engine.LaneKey{Namespace: "ns", Group: "g", Key: "b"}
	in := engine.DispatchInput{EventID: "evt"}
	for i, lane := range []*engine.LaneKey{&a, &a, &a, &b, &b, nil, nil} {
		target := engine.Target{Trigger: fmt.Sprint("t", i), WorkflowID: fmt.Sprint("run/", i)}
		if lane != nil {
			target.Lane = &engine.Lane{LaneKey: *lane, Policy: ir.Queue}
		}
		in.Add(target, definition())
	}

	act := &engine.Activities{Temporal: c}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			if _, err := activityEnv(act).ExecuteActivity(act.StartRuns, in); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if most[a.ID()] != 1 || most[b.ID()] != 1 {
		t.Errorf("signals in flight at once: lane a %d, lane b %d, want 1 each", most[a.ID()], most[b.ID()])
	}
	if most["unkeyed"] < 2 || mostTotal < 4 {
		t.Errorf("unkeyed starts in flight at once %d, want at least 2; all calls %d, want at least 4", most["unkeyed"], mostTotal)
	}
	c.AssertNumberOfCalls(t, "SignalWithStartWorkflow", 10)
}

// A batch whose last attempt timed out reports as started the targets its heartbeat named.
func TestEventDispatchReportsATimedOutBatchByItsHeartbeat(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.StartRuns, mock.Anything, mock.Anything).Return(temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil, []int{1}))
	in := engine.DispatchInput{EventID: "evt"}
	for _, name := range []string{"a", "b", "c"} {
		in.Add(engine.Target{Trigger: "t-" + name, WorkflowID: "run/" + name}, definition())
	}
	dropped := growth(t, "kw_dispatch_dropped_total", map[string]string{"kind": "start"})
	res, err := dispatch(t, env, in)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Started) != 1 || res.Started[0] != "run/b" || len(res.Failed) != 2 || res.Failed["t-b"] != "" {
		t.Errorf("result = %+v", res)
	}
	if n := dropped(); n != 2 {
		t.Errorf("dropped starts = %v, want 2: a dispatch that completes still counts what it gave up on", n)
	}
}

// A dropped start's log line names the event, the target and, through the dispatch's ID,
// the EventSource.
func TestEventDispatchLogsADroppedStart(t *testing.T) {
	var out bytes.Buffer
	suite := newSuite()
	suite.SetLogger(sdklog.NewStructuredLogger(slog.New(slog.NewJSONHandler(&out, nil))))
	env := suite.NewTestWorkflowEnvironment()
	engine.Register(env, &engine.Activities{}, inboxkey.Keys)
	var a *engine.Activities
	env.OnActivity(a.StartRuns, mock.Anything, mock.Anything).Return(temporal.NewNonRetryableApplicationError("down", "Down", nil))
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: "evt/ns/github/abc"})
	in := engine.DispatchInput{EventID: "evt-1"}
	in.Add(engine.Target{Trigger: "t", WorkflowID: "run/x"}, definition())
	if _, err := dispatch(t, env, in); err == nil {
		t.Fatal("expected the dispatch to fail")
	}
	for raw := range bytes.SplitSeq(bytes.TrimSpace(out.Bytes()), []byte("\n")) {
		var line map[string]any
		if json.Unmarshal(raw, &line) != nil || !strings.HasPrefix(fmt.Sprint(line["msg"]), "event dropped") {
			continue
		}
		if line["level"] != "ERROR" || line["event"] != "evt-1" || line["target"] != "t" || line["namespace"] != "ns" || line["dispatch"] != "evt/ns/github/abc" {
			t.Errorf("dropped line = %s", raw)
		}
		return
	}
	t.Fatalf("no event dropped line in %s", out.String())
}

func TestEventDispatchFailsOnlyWhenNoTargetStarted(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.StartRuns, mock.Anything, mock.Anything).Return(temporal.NewNonRetryableApplicationError("down", "Down", nil))
	in := engine.DispatchInput{EventID: "evt"}
	in.Add(engine.Target{Trigger: "t", WorkflowID: "run/x"}, definition())
	dropped := growth(t, "kw_dispatch_dropped_total", map[string]string{"kind": "start"})
	_, err := dispatch(t, env, in)
	if err == nil {
		t.Fatal("expected the dispatch to fail")
	}
	if n := dropped(); n != 1 {
		t.Errorf("dropped starts = %v, want 1", n)
	}
}

func TestStartRunTreatsAnExistingRunAsStarted(t *testing.T) {
	temporalClient := &mocks.Client{}
	temporalClient.On("ExecuteWorkflow", mock.Anything, mock.Anything, engine.RunWorkflowName, mock.Anything).
		Return(nil, &serviceerror.WorkflowExecutionAlreadyStarted{Message: "already started"}).Once()
	temporalClient.On("ExecuteWorkflow", mock.Anything, mock.Anything, engine.RunWorkflowName, mock.Anything).
		Return(nil, errors.New("namespace not found")).Once()
	a := &engine.Activities{Temporal: temporalClient}
	env := activityEnv(a)
	target := engine.DispatchTarget{Trigger: "t", WorkflowID: "run/x"}
	if _, err := env.ExecuteActivity(a.StartRun, target); err != nil {
		t.Fatalf("an existing run must count as started: %v", err)
	}
	if _, err := env.ExecuteActivity(a.StartRun, target); err == nil {
		t.Fatal("other start failures must surface")
	}
	var opts client.StartWorkflowOptions
	for _, call := range temporalClient.Calls {
		opts = call.Arguments.Get(1).(client.StartWorkflowOptions)
	}
	// A run starts on the queue the dispatch runs on, which is engine.TaskQueue in a deployment.
	if opts.ID != "run/x" || opts.TaskQueue != testQueue {
		t.Errorf("start options = %+v", opts)
	}
}

func TestEventDispatchDeliversToEachMailbox(t *testing.T) {
	commit := engine.MailboxKey{Namespace: "ns", Source: "github", Key: "commit", Value: "o/r@abc"}
	pr := engine.MailboxKey{Namespace: "ns", Source: "github", Key: "pr", Value: "7"}
	event := map[string]any{"id": "evt"}
	c := &mocks.Client{}
	c.On("SignalWithStartWorkflow", mock.Anything, commit.ID(), engine.EventSignal, engine.MailboxEvent{Event: event, Retention: time.Hour}, mock.Anything, engine.MailboxWorkflowName, mock.Anything).
		Return(nil, nil).Once()
	c.On("SignalWithStartWorkflow", mock.Anything, pr.ID(), mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(nil, errors.New("mailbox is gone"))
	dropped := growth(t, "kw_dispatch_dropped_total", map[string]string{"kind": "delivery"})
	res, err := dispatch(t, dispatchEnv(c), engine.DispatchInput{EventID: "evt", Event: event, Retention: time.Hour, Mailboxes: []engine.MailboxKey{commit, pr}})
	if err != nil {
		t.Fatalf("an event with only keys succeeds when one delivery does: %v", err)
	}
	if len(res.Delivered) != 1 || res.Delivered[0] != commit.ID() || !strings.Contains(res.Failed[pr.ID()], "mailbox is gone") {
		t.Errorf("result = %+v", res)
	}
	if n := dropped(); n != 1 {
		t.Errorf("dropped deliveries = %v, want 1", n)
	}
}

func TestEventDispatchSucceedsWhenOnlyADeliveryDoes(t *testing.T) {
	env := newEnv(t, nil)
	var a *engine.Activities
	env.OnActivity(a.StartRuns, mock.Anything, mock.Anything).Return(temporal.NewNonRetryableApplicationError("down", "Down", nil))
	env.OnActivity(a.DeliverAll, mock.Anything, mock.Anything).Return(nil)
	in := engine.DispatchInput{EventID: "evt", Mailboxes: []engine.MailboxKey{{Namespace: "ns", Source: "github", Key: "commit", Value: "v"}}}
	in.Add(engine.Target{Trigger: "t", WorkflowID: "run/x"}, definition())
	env.ExecuteWorkflow(engine.DispatchWorkflowName, in)
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

func TestMailboxActivitiesSignalWithStart(t *testing.T) {
	temporalClient := &mocks.Client{}
	temporalClient.On("SignalWithStartWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, engine.MailboxWorkflowName, mock.Anything).
		Return(nil, nil)
	a := &engine.Activities{Temporal: temporalClient}
	env := activityEnv(a)
	key := engine.MailboxKey{Namespace: "ns", Source: "github", Key: "commit", Value: "o/r@abc"}
	event := map[string]any{"id": "e1"}
	if _, err := env.ExecuteActivity(a.Deliver, engine.Delivery{MailboxKey: key, Retention: time.Hour, Event: event}); err != nil {
		t.Fatal(err)
	}
	sub := engine.Subscriber{Run: "run/x", Step: "ci"}
	if _, err := env.ExecuteActivity(a.Subscribe, engine.SubscribeInput{MailboxKey: key, Subscriber: sub}); err != nil {
		t.Fatal(err)
	}
	want := []struct {
		signal    string
		arg       any
		retention time.Duration
	}{
		{engine.EventSignal, engine.MailboxEvent{Event: event, Retention: time.Hour}, time.Hour},
		{engine.SubscribeSignal, sub, ir.MaxRetention},
	}
	if len(temporalClient.Calls) != len(want) {
		t.Fatalf("calls = %d", len(temporalClient.Calls))
	}
	for i, call := range temporalClient.Calls {
		opts := call.Arguments.Get(4).(client.StartWorkflowOptions)
		state := call.Arguments.Get(6).(engine.MailboxState)
		if call.Arguments.Get(1) != key.ID() || opts.ID != key.ID() || opts.TaskQueue != testQueue {
			t.Errorf("call %d: id %v, options %+v", i, call.Arguments.Get(1), opts)
		}
		if call.Arguments.Get(2) != want[i].signal || !reflect.DeepEqual(call.Arguments.Get(3), want[i].arg) {
			t.Errorf("call %d: signal %v %+v", i, call.Arguments.Get(2), call.Arguments.Get(3))
		}
		if state.Namespace != "ns" || state.Source != "github" || state.Key != "commit" || state.Retention != want[i].retention {
			t.Errorf("call %d: start state %+v", i, state)
		}
	}
}

// droppedSeries maps each kw_dispatch_dropped_total series' labels to its value.
func droppedSeries(t *testing.T) map[string]float64 {
	t.Helper()
	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	series := map[string]float64{}
	for _, f := range families {
		if f.GetName() != "kw_dispatch_dropped_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			series[strings.Join(labels, ",")] = m.GetCounter().GetValue()
		}
	}
	return series
}

// A worker exports a series for each kind of drop from the start, so a restarted worker
// reads 0 before its next drop and the drop is an increase. The drop adds to that series
// rather than start another.
func TestAWorkerExportsDropsAtZero(t *testing.T) {
	env := newEnv(t, nil)
	before := droppedSeries(t)
	if len(before) != 2 {
		t.Fatalf("series before a drop = %v, want kind=start and kind=delivery", before)
	}
	for _, kind := range []string{"kind=start", "kind=delivery"} {
		if _, ok := before[kind]; !ok {
			t.Fatalf("series before a drop = %v, want %s", before, kind)
		}
	}
	var a *engine.Activities
	env.OnActivity(a.StartRuns, mock.Anything, mock.Anything).Return(temporal.NewNonRetryableApplicationError("down", "Down", nil))
	in := engine.DispatchInput{EventID: "evt"}
	in.Add(engine.Target{Trigger: "t", WorkflowID: "run/x"}, definition())
	if _, err := dispatch(t, env, in); err == nil {
		t.Fatal("expected the dispatch to fail")
	}
	after := droppedSeries(t)
	if len(after) != 2 || after["kind=start"] != before["kind=start"]+1 || after["kind=delivery"] != before["kind=delivery"] {
		t.Errorf("series went from %v to %v, want kind=start one higher", before, after)
	}
}
