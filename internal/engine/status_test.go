package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

func queryStatus(t *testing.T, env *testsuite.TestWorkflowEnvironment) engine.RunStatus {
	t.Helper()
	v, err := env.QueryWorkflow(engine.StatusQuery)
	var got engine.RunStatus
	if err == nil {
		err = v.Get(&got)
	}
	if err != nil {
		t.Error(err)
	}
	return got
}

// statusAt is what StatusQuery answers at d after the run starts.
func statusAt(t *testing.T, env *testsuite.TestWorkflowEnvironment, d time.Duration) *engine.RunStatus {
	got := new(engine.RunStatus)
	env.RegisterDelayedCallback(func() { *got = queryStatus(t, env) }, d)
	return got
}

// statusWhileApproving runs def with every human task held open for an hour, and returns
// what StatusQuery answers a minute in.
func statusWhileApproving(t *testing.T, env *testsuite.TestWorkflowEnvironment, def ir.Definition) engine.RunStatus {
	t.Helper()
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	got := statusAt(t, env, time.Minute)
	if _, err := run(t, env, def, map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	return *got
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
		Workflow: def.Name,
		Stage:    "ok",
		Kind:     ir.KindApproval,
		Visits:   map[string]int{"implement": 2, "review": 2, "ok": 1},
		Transitions: []engine.Transition{
			{From: "implement", To: "review"}, {From: "review", To: "implement"},
			{From: "implement", To: "review"}, {From: "review", To: "ok"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("status = %+v, want %+v", got, want)
	}
}

// TestAStatusHasTheDescriptions wants the text of steps the run hasn't reached and of steps
// inside a parallel and a forEach, in the query and in the result.
func TestAStatusHasTheDescriptions(t *testing.T) {
	does := func(what string, s ir.Step) ir.Step {
		s.Description = what
		return s
	}
	inParallel := does("Lint the change", named("lint", agentStep("lint", "Go.")))
	inForEach := does("Review one file", named("each", agentStep("each", "Go.")))
	fan := does("Check the change", named("checks", parallelStep(false, []ir.Step{inParallel}, []ir.Step{named("bare", agentStep("bare", "Go."))})))
	want := map[string]string{"ok": "Approve the plan", "checks": "Check the change", "lint": "Lint the change", "files": "Review each file", "each": "Review one file"}
	files := does("Review each file", ir.Step{Name: "files", Kind: ir.KindForEach, Timeout: time.Hour, ForEach: &ir.ForEachStep{Items: "${{ ['a'] }}", Concurrency: 1, Steps: []ir.Step{inForEach}}})
	gate := does("Approve the plan", approvalStep(false))
	for name, def := range map[string]ir.Definition{
		"steps":  definition(gate, fan, files),
		"stages": graph("ok", stage(gate, 1, to("checks")), stage(fan, 1, to("files")), stage(files, 1, to(ir.End))),
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
			got := statusWhileApproving(t, env, def)
			if !reflect.DeepEqual(got.Descriptions, want) {
				t.Errorf("the query has %v, want %v", got.Descriptions, want)
			}
			var res engine.RunResult
			if err := env.GetWorkflowResult(&res); err != nil || !reflect.DeepEqual(res.Descriptions, want) {
				t.Errorf("the result has %v, %v, want %v", res.Descriptions, err, want)
			}
		})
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
	def := definition(agentStep("a", "Go."), approvalStep(false))
	got := statusWhileApproving(t, env, def)
	if want := (engine.RunStatus{Workflow: def.Name, Step: "ok", Kind: ir.KindApproval}); !reflect.DeepEqual(got, want) {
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
		if want := (engine.RunStatus{Workflow: def.Name, Stage: "ok", Kind: ir.KindApproval, Visits: map[string]int{"ok": 1}}); !reflect.DeepEqual(got, want) {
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

// TestDecisionsSayHowApprovalsEnded reads the outcomes from StatusQuery while a later step
// runs, and from the run's result.
func TestDecisionsSayHowApprovalsEnded(t *testing.T) {
	gate := func(name string) ir.Step { return named(name, approvalStep(true)) }
	skipped := agentStep("build", "Build.")
	skipped.If = "steps.last.output.approved"
	last := func(outcome string, bridged bool) []engine.TaskDecision {
		return []engine.TaskDecision{{Task: "default-test-workflow-id/s/last/h", Step: "last", Outcome: outcome, Bridged: bridged}}
	}
	for _, tt := range []struct {
		name     string
		steps    []ir.Step
		decision engine.Decision
		want     []engine.TaskDecision
		declined bool
	}{
		{"approved", []ir.Step{gate("last")}, engine.Decision{Responder: "alice", Approved: true}, last(engine.OutcomeApproved, false), false},
		{"rejected through a bridge", []ir.Step{gate("last")}, engine.Decision{Responder: "alice", Via: "slack", Reason: "secret"}, last(engine.OutcomeRejected, true), true},
		{"timed out", []ir.Step{gate("last")}, engine.Decision{TimedOut: true}, last(engine.OutcomeTimedOut, false), true},
		{"a skipped step after a rejection", []ir.Step{gate("last"), skipped}, engine.Decision{Responder: "alice"}, last(engine.OutcomeRejected, false), true},
		{"a step after a rejection", []ir.Step{gate("last"), agentStep("build", "Build.")}, engine.Decision{Responder: "alice"}, last(engine.OutcomeRejected, false), false},
		{"no approval", []ir.Step{agentStep("build", "Build.")}, engine.Decision{}, nil, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
			decide(env, tt.decision)
			res, err := run(t, env, definition(tt.steps...), map[string]any{"v": "1"})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(res.Decisions, tt.want) || res.Declined != tt.declined {
				t.Errorf("decisions = %+v, declined = %t, want %+v, %t", res.Decisions, res.Declined, tt.want, tt.declined)
			}
		})
	}
}

// TestTheStatusQueryKeepsTheLatestDecisions visits an approval more often than RunStatus holds.
func TestTheStatusQueryKeepsTheLatestDecisions(t *testing.T) {
	env := newEnv(t, nil)
	decide(env, engine.Decision{Responder: "alice"})
	loops := engine.MaxDecisions + 5
	def := graph("ok", stage(approvalStep(true), loops, when(fmt.Sprint("steps.ok.visits < ", loops), "ok"), to(ir.End)))
	res, err := run(t, env, def, map[string]any{"v": "1"})
	if err != nil {
		t.Fatal(err)
	}
	got := queryStatus(t, env)
	if !reflect.DeepEqual(res.Decisions, got.Decisions) {
		t.Errorf("the result has decisions %+v, want the query's %+v", res.Decisions, got.Decisions)
	}
	want := engine.TaskDecision{Task: fmt.Sprintf("default-test-workflow-id/s/ok/v%d/h", loops), Step: "ok", Outcome: engine.OutcomeRejected}
	if len(got.Decisions) != engine.MaxDecisions || got.Decisions[engine.MaxDecisions-1] != want {
		t.Errorf("decisions = %+v, want the last %d, ending with %+v", got.Decisions, engine.MaxDecisions, want)
	}
}

// TestAFailedRunKeepsItsDecisions approves the first of two gates, skips a step and rejects
// the second gate. A caller with little room gets the failure without them.
func TestAFailedRunKeepsItsDecisions(t *testing.T) {
	skipped := agentStep("build", "Build.")
	skipped.If = "false"
	ship := named("ship", approvalStep(false))
	ship.Description = "Approve the release"
	def := definition(named("plan", approvalStep(false)), skipped, ship)
	decision := func(step, outcome string) engine.TaskDecision {
		return engine.TaskDecision{Task: "default-test-workflow-id/s/" + step + "/h", Step: step, Outcome: outcome}
	}
	for name, tt := range map[string]struct {
		call  *engine.Call
		want  []engine.TaskDecision
		skips []engine.Skip
		does  map[string]string
	}{
		"a run":        {nil, []engine.TaskDecision{decision("plan", engine.OutcomeApproved), decision("ship", engine.OutcomeRejected)}, []engine.Skip{{Step: "build"}}, map[string]string{"ship": "Approve the release"}},
		"a called run": {&engine.Call{Ancestors: []string{"above"}, Timeout: time.Hour, MaxOutput: 100}, nil, nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, nil)
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
				return &engine.Decision{Responder: "alice", Approved: in.Step == "plan"}, nil
			})
			env.OnActivity("LoadDefinition", mock.Anything, mock.Anything).Return(&def, nil).Maybe()
			env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: def, Input: map[string]any{"v": "1"}, Call: tt.call})
			app, ok := errors.AsType[*temporal.ApplicationError](env.GetWorkflowError())
			if !ok || app.Type() != engine.ErrRejected {
				t.Fatalf("the run ended with %v, want ApprovalRejected", env.GetWorkflowError())
			}
			var calls []engine.CallEnd
			var got []engine.TaskDecision
			var skips []engine.Skip
			var does map[string]string
			if app.HasDetails() {
				if err := app.Details(&calls, &got, &skips, new(int), &does); err != nil {
					t.Fatal(err)
				}
			}
			if !reflect.DeepEqual(got, tt.want) || !reflect.DeepEqual(skips, tt.skips) || !reflect.DeepEqual(does, tt.does) {
				t.Errorf("the failure lists %+v, %+v and %v, want %+v, %+v and %v", got, skips, does, tt.want, tt.skips, tt.does)
			}
		})
	}
}

// TestDecisionsNeverFailARun fills a run's result, with room for its decision and its skip,
// for the decision alone, and for neither.
func TestDecisionsNeverFailARun(t *testing.T) {
	skipped := agentStep("build", "Build.")
	skipped.If, skipped.Description = "false", "Build the release"
	def := definition(skipped, approvalStep(false))
	def.Output = map[string]string{"pad": "${{ input.pad }}"}
	padded := func(n int) *engine.RunResult {
		env := newEnv(t, nil)
		decide(env, engine.Decision{Responder: "alice", Approved: true})
		res, err := run(t, env, def, map[string]any{"v": "1", "pad": strings.Repeat("x", n)})
		if err != nil {
			t.Fatalf("with an output of %d bytes: %v", n, err)
		}
		return res
	}
	bare := padded(0)
	size := func() int {
		b, err := json.Marshal(bare)
		if err != nil {
			t.Fatal(err)
		}
		return len(b)
	}
	bare.Descriptions = nil
	withSkip := size()
	bare.Skipped = nil
	withDecision := size()
	bare.Decisions = nil
	without := size()
	for _, tt := range []struct{ size, decisions, skips, descriptions int }{{without + 1000, 1, 1, 1}, {withSkip, 1, 1, 0}, {withDecision, 1, 0, 0}, {without, 0, 0, 0}} {
		if got := padded(engine.MaxValueBytes - tt.size); len(got.Decisions) != tt.decisions || len(got.Skipped) != tt.skips || len(got.Descriptions) != tt.descriptions {
			t.Errorf("with %d bytes for them, the result has decisions %+v, skips %+v and descriptions %v, want %d, %d and %d", tt.size-without, got.Decisions, got.Skipped, got.Descriptions, tt.decisions, tt.skips, tt.descriptions)
		}
	}
}

// TestTheStatusQueryListsSkippedSteps skips steps and stage visits, and wants them in the
// query and in the result. A step skipped in a parallel isn't the run's.
func TestTheStatusQueryListsSkippedSteps(t *testing.T) {
	skipped := func(name string) ir.Step {
		s := named(name, agentStep(name, "Go."))
		s.If = "false"
		return s
	}
	loops := engine.MaxSkipped + 5
	var latest []engine.Skip
	for visit := 6; visit <= loops; visit++ {
		latest = append(latest, engine.Skip{Step: "plan", Visit: visit})
	}
	for name, tt := range map[string]struct {
		def  ir.Definition
		want []engine.Skip
	}{
		"steps":         {definition(skipped("plan"), agentStep("build", "Go."), skipped("notify")), []engine.Skip{{Step: "plan"}, {Step: "notify"}}},
		"in a parallel": {definition(parallelStep(false, []ir.Step{skipped("lint")}, []ir.Step{agentStep("test", "Go.")})), nil},
		"visits":        {graph("plan", stage(skipped("plan"), loops, when(fmt.Sprint("steps.plan.visits < ", loops), "plan"), to(ir.End))), latest},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
			res, err := run(t, env, tt.def, map[string]any{"v": "1"})
			if err != nil {
				t.Fatal(err)
			}
			if got := queryStatus(t, env).Skipped; !reflect.DeepEqual(got, tt.want) || !reflect.DeepEqual(res.Skipped, tt.want) {
				t.Errorf("the query lists %+v and the result %+v, want %+v", got, res.Skipped, tt.want)
			}
		})
	}
}
