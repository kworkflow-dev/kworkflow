package engine_test

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// statusWhileApproving runs def with every human task held open for an hour, and returns
// what StatusQuery answers a minute in.
func statusWhileApproving(t *testing.T, env *testsuite.TestWorkflowEnvironment, def ir.Definition) engine.RunStatus {
	t.Helper()
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	var got engine.RunStatus
	var qerr error
	env.RegisterDelayedCallback(func() {
		v, err := env.QueryWorkflow(engine.StatusQuery)
		if qerr = err; err == nil {
			qerr = v.Get(&got)
		}
	}, time.Minute)
	if _, err := run(t, env, def, map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	if qerr != nil {
		t.Fatal(qerr)
	}
	return got
}

func TestTheStatusQueryNamesTheStageItsVisitsAndTransitions(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	ship := approvalStep(false)
	def := graph("implement",
		stage(agentStep("implement", "Implement it."), 2, to("review")),
		stage(agentStep("review", "Review it."), 2, when("steps.review.visits < 2", "implement"), to("ok")),
		stage(ship, 1, to(ir.End)),
	)
	got := statusWhileApproving(t, env, def)
	want := engine.RunStatus{
		Stage:  "ok",
		Visits: map[string]int{"implement": 2, "review": 2, "ok": 1},
		Transitions: []engine.Transition{
			{From: "implement", To: "review"}, {From: "review", To: "implement"},
			{From: "implement", To: "review"}, {From: "review", To: "ok"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("status = %+v, want %+v", got, want)
	}
}

func TestTheStatusQueryKeepsTheLatestTransitions(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	loops := engine.MaxTransitions + 5
	def := graph("a",
		stage(agentStep("a", "Go."), loops, when(fmt.Sprint("steps.a.visits < ", loops), "a"), to("ok")),
		stage(approvalStep(false), 1, to(ir.End)),
	)
	got := statusWhileApproving(t, env, def)
	if len(got.Transitions) != engine.MaxTransitions || got.Transitions[engine.MaxTransitions-1] != (engine.Transition{From: "a", To: "ok"}) {
		t.Errorf("transitions = %v, want the last %d, ending a to ok", got.Transitions, engine.MaxTransitions)
	}
}

func TestTheStatusQueryNamesALinearRunsStep(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	got := statusWhileApproving(t, env, definition(agentStep("a", "Go."), approvalStep(false)))
	if want := (engine.RunStatus{Step: "ok"}); !reflect.DeepEqual(got, want) {
		t.Errorf("status = %+v, want %+v", got, want)
	}
}

// Querying an open run, here one waiting on a human task, adds nothing to its history.
func TestTheStatusQueryAddsNoHistoryEvents(t *testing.T) {
	c := dialTemporal(t)
	if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
		t.Fatal(err)
	}
	queue := testutil.Queue(t)
	defer c.startWorker(queue).Stop()
	id := "run/" + queue
	def := graph("ok", stage(approvalStep(false), 1, to(ir.End)))
	r, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def, Input: map[string]any{"v": "1"}})
	if err != nil {
		t.Fatal(err)
	}
	// The run is idle once it has recorded the task's start and completed the workflow task after it.
	deadline := time.Now().Add(testutil.Scale(30 * time.Second))
	for {
		events := c.history(id).Events
		started := slices.ContainsFunc(events, func(e *historypb.HistoryEvent) bool {
			return e.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED
		})
		if started && events[len(events)-1].GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the run didn't settle waiting on its task: %v", events)
		}
		time.Sleep(50 * time.Millisecond)
	}
	length := func() int {
		d, err := c.DescribeWorkflow(t.Context(), id, "")
		if err != nil {
			t.Fatal(err)
		}
		return d.HistoryLength
	}
	before := length()
	for range 3 {
		v, err := c.QueryWorkflow(t.Context(), id, "", engine.StatusQuery)
		if err != nil {
			t.Fatal(err)
		}
		var got engine.RunStatus
		if err := v.Get(&got); err != nil {
			t.Fatal(err)
		}
		if want := (engine.RunStatus{Stage: "ok", Visits: map[string]int{"ok": 1}}); !reflect.DeepEqual(got, want) {
			t.Errorf("status = %+v, want %+v", got, want)
		}
	}
	if after := length(); after != before {
		t.Errorf("three queries took the history from %d events to %d", before, after)
	}
	if err := <-c.respond(id+"/s/ok/v1/h", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
}
