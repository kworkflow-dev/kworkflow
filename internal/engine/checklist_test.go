package engine_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// rows writes each step as "name status", with its times, its counts and what it came back from.
func rows(s engine.RunStatus) []string {
	var out []string
	for _, st := range s.Steps {
		row := st.Name + " " + string(st.Status)
		if st.Times > 0 {
			row += fmt.Sprintf(" x%d", st.Times)
		}
		if st.Of > 0 {
			row += fmt.Sprintf(" %d+%d/%d", st.Done, st.Failed, st.Of)
		}
		if st.Back != nil {
			row += fmt.Sprintf(" after %s %s", st.Back.From, st.Back.Status)
			if st.Back.Failed > 0 {
				row += fmt.Sprintf(" %d/%d", st.Back.Failed, st.Back.Of)
			}
		}
		if st.MessagesTo != "" {
			row += " asks " + st.MessagesTo
		}
		if st.Unlisted {
			row += " unlisted"
		}
		out = append(out, row)
	}
	return out
}

func wantRows(t *testing.T, s engine.RunStatus, want ...string) {
	t.Helper()
	if got := rows(s); !slices.Equal(got, want) {
		t.Errorf("steps = %q, want %q", got, want)
	}
}

// In the second round, a step that sends the run on to one listed before it stays done.
func TestAStepListedOutOfOrderIsNoReturn(t *testing.T) {
	def := graph("a",
		stage(agentStep("a", "Go."), 3, to("c")),
		stage(agentStep("b", "Go."), 3, when("steps.b.visits < 2", "a"), to(ir.End)),
		stage(agentStep("c", "Go."), 3, to("b")),
	)
	def.Checklist = []string{"a", "b", "c"}
	env := newEnv(t, okAgent())
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	wantRows(t, queryStatus(t, env), "a succeeded x2 after b succeeded", "b succeeded x2", "c succeeded x2")
}

func okAgent() *fakea2a.Server {
	return fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"}))
}

func TestStageOrder(t *testing.T) {
	go1 := func(name string, next ...string) ir.Stage {
		var ts []ir.Transition
		for _, n := range next {
			ts = append(ts, to(n))
		}
		return stage(agentStep(name, "Go."), 1, ts...)
	}
	// An issue-to-pull-request workflow, whose loops go back from CI and the review.
	issue := []ir.Stage{
		go1("approve", "implement", "plan", ir.End),
		go1("ci", "stuck", "newer"),
		go1("implement", "pushed", "stuck", ir.End),
		go1("newer", "ci", "review", "implement", "stuck"),
		go1("plan", "implement", "plan", "approve"),
		go1("pushed", "implement", "ci"),
		go1("review", "implement", ir.End, "review", "stuck"),
		go1("stuck", ir.End, "implement", "ci", "review"),
	}
	for name, tt := range map[string]struct {
		def  ir.Definition
		want []string
	}{
		"loops":         {graph("plan", issue...), []string{"plan", "approve", "implement", "pushed", "ci", "newer", "stuck", "review"}},
		"branches":      {graph("a", go1("a", "b", "c"), go1("b", "d"), go1("c", "d"), go1("d", ir.End)), []string{"a", "b", "c", "d"}},
		"a long branch": {graph("a", go1("a", "d", "b"), go1("b", "c"), go1("c", "d"), go1("d", ir.End)), []string{"a", "b", "c", "d"}},
		"unreachable":   {graph("b", go1("a", "b"), go1("b", ir.End)), []string{"a", "b"}},
	} {
		t.Run(name, func(t *testing.T) {
			var got []string
			for _, s := range engine.Checklist(&tt.def) {
				got = append(got, s.Name)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("order = %q, want %q", got, tt.want)
			}
		})
	}
	def := graph("plan", issue...)
	def.Checklist = []string{"implement", "ci", "review"}
	wantRows(t, engine.RunStatus{Steps: engine.Checklist(&def)}, "implement pending", "ci pending", "review pending",
		"plan pending unlisted", "approve pending unlisted", "pushed pending unlisted", "newer pending unlisted", "stuck pending unlisted")
}

// A run that goes back to a stage has the later stages to do again. The author left check out,
// so the step it came back from is review.
func TestAReturnMakesTheLaterStepsPending(t *testing.T) {
	def := graph("implement",
		stage(agentStep("implement", "Go."), 3, to("review")),
		stage(agentStep("review", "Go."), 3, to("check")),
		stage(agentStep("check", "Go."), 3, when("steps.check.visits < 3", "implement"), to("ok")),
		stage(approvalStep(true), 3, when("steps.ok.visits < 2", "implement"), to(ir.End)),
	)
	def.Stages[0].MaxVisits, def.Stages[1].MaxVisits, def.Stages[2].MaxVisits = 9, 9, 9
	def.Checklist = []string{"implement", "review", "ok"}
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 9 {
			return []fakea2a.Stage{{State: working, Polls: 4}, {State: completed, Text: "ok"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	}))
	asks, back := statusAt(t, env, time.Minute), statusAt(t, env, time.Hour+5*time.Second)
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Responder: "alice"}, nil)
	if _, err := run(t, env, def, map[string]any{"v": "1"}); err != nil {
		t.Fatal(err)
	}
	wantRows(t, *asks, "implement succeeded x3 after review succeeded", "review succeeded x3", "ok running x1", "check succeeded x3 unlisted")
	wantRows(t, *back, "implement running x4 after ok rejected", "review pending x3", "ok pending x1", "check pending x3 unlisted")
	now := back.Current()
	if now == nil || now.Name != "implement" || now.Agents != 1 || now.Since == nil || now.Until != nil {
		t.Errorf("the current step is %+v, want implement with an agent at work", now)
	}
	if now := asks.Current(); now == nil || now.Until == nil || now.Until.Sub(*now.Since) != time.Hour || now.Agents != 0 {
		t.Errorf("the current step is %+v, want an approval that ends in an hour", now)
	}
	if first := asks.Steps[0]; first.Ended == nil || first.Ended.Before(*first.Since) || now.Ended != nil {
		t.Errorf("implement ended at %v, and its next round at %v, want only the first", first.Ended, now.Ended)
	}
	wantRows(t, queryStatus(t, env), "implement succeeded x4 after ok rejected", "review succeeded x4", "ok rejected x2", "check succeeded x4 unlisted")
}

// A fan-out that partly failed sends the run back, and is counted, listed or not. An unlisted step
// after it that ends well doesn't hide it.
func TestAReturnFromAFanOutThatPartlyFailed(t *testing.T) {
	for unlisted, list := range map[string][]string{"": {"fix", "checks"}, " unlisted": {"fix"}} {
		fake := okAgent()
		fake.PlanText = func(text string) []fakea2a.Stage {
			if text == "Lint." {
				return []fakea2a.Stage{{State: failed}}
			}
			return []fakea2a.Stage{{State: completed, Text: "ok"}}
		}
		def := graph("fix",
			stage(agentStep("fix", "Fix."), 3, when("steps.fix.visits < 2", "checks"), to(ir.End)),
			stage(parallelStep(true, []ir.Step{agentStep("lint", "Lint.")}, []ir.Step{agentStep("test", "Test.")}), 3, to("note")),
			stage(agentStep("note", "Note."), 3, to("fix")),
		)
		def.Checklist = list
		env := newEnv(t, fake)
		if _, err := run(t, env, def, map[string]any{}); err != nil {
			t.Fatal(err)
		}
		wantRows(t, queryStatus(t, env), "fix succeeded x2 after checks succeeded 1/2", "checks succeeded x1 1+1/2"+unlisted, "note succeeded x1 unlisted")
	}
}

// A wait that its author lets run out is no reason to go back, so the reason is the step before it.
func TestAWaitThatGivesUpIsNoReasonToGoBack(t *testing.T) {
	newer := waitStep("${{ 'x' }}", "true")
	newer.Name, newer.WaitEvent.ContinueOnTimeout = "newer", true
	def := graph("fix",
		stage(agentStep("fix", "Fix."), 3, when("steps.fix.visits < 2", "review"), to(ir.End)),
		stage(agentStep("review", "Review."), 3, to("newer")),
		stage(newer, 3, to("fix")),
	)
	env := newEnv(t, okAgent())
	newMailbox(env)
	if _, err := run(t, env, def, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	wantRows(t, queryStatus(t, env), "fix succeeded x2 after review succeeded", "review succeeded x1", "newer timed_out x1")
}

// A skip isn't a time, and a step the run never reached stays pending.
func TestSkippedStepsInAStatus(t *testing.T) {
	skipped := func(name string) ir.Step {
		s := agentStep(name, "Go.")
		s.If = "false"
		return s
	}
	for name, tt := range map[string]struct {
		def  ir.Definition
		want []string
	}{
		"steps":         {definition(skipped("plan"), agentStep("build", "Go."), skipped("notify")), []string{"plan skipped", "build succeeded x1", "notify skipped"}},
		"in a parallel": {definition(parallelStep(false, []ir.Step{skipped("lint")}, []ir.Step{agentStep("test", "Go.")})), []string{"checks succeeded x1 2+0/2"}},
		"stages": {graph("plan", stage(skipped("plan"), 2, when("steps.plan.visits < 2", "plan"), to("a")), stage(agentStep("a", "Go."), 1, to(ir.End)), stage(agentStep("never", "Go."), 1, to(ir.End))),
			[]string{"plan skipped", "a succeeded x1", "never pending"}},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, okAgent())
			if _, err := run(t, env, tt.def, map[string]any{"v": "1"}); err != nil {
				t.Fatal(err)
			}
			wantRows(t, queryStatus(t, env), tt.want...)
		})
	}
}

// Of four items, one fails and one still runs.
func TestAFanOutCountsItsItems(t *testing.T) {
	each := agentStep("each", "${{ item.number }}")
	each.If = "item.number != 3"
	each.Agent.Policy = nil
	files := ir.Step{Name: "files", Kind: ir.KindForEach, Timeout: time.Hour, ForEach: &ir.ForEachStep{
		Items: "${{ input.prs }}", Concurrency: 4, ContinueOnFailure: true, Steps: []ir.Step{each}}}
	fake := okAgent()
	fake.PlanText = func(text string) []fakea2a.Stage {
		switch text {
		case "0":
			return []fakea2a.Stage{{State: failed}}
		case "1":
			return []fakea2a.Stage{{State: working, Polls: 4}, {State: completed, Text: "ok"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	}
	env := newEnv(t, fake)
	got := statusAt(t, env, 5*time.Second)
	if _, err := run(t, env, definition(files), prs(4)); err != nil {
		t.Fatal(err)
	}
	wantRows(t, *got, "files running x1 2+1/4")
	if now := got.Current(); now == nil || now.Agents != 1 {
		t.Errorf("the current step is %+v, want one agent at work", now)
	}
	wantRows(t, queryStatus(t, env), "files succeeded x1 3+1/4")
}

func TestAStatusLeavesOutAgentsThatAskedAPerson(t *testing.T) {
	s := engine.RunStatus{Steps: []engine.StepState{{Name: "both", Status: engine.StatusRunning, Agents: 2}}}
	for _, tt := range []struct {
		task string
		left int
	}{{"run/ns/wf/1/s/ok/v1/h", 2}, {"run/ns/wf/1/s/a/v1/a1/h/0123456789abcdef", 1}, {"run/ns/wf/1/s/b/v1/a1/h/0123456789abcdef", 0}, {"run/ns/wf/1/s/c/v1/a1/h/0123456789abcdef", 0}} {
		if s.Asked(tt.task); s.Current().Agents != tt.left {
			t.Errorf("after %s, %d agents work, want %d", tt.task, s.Current().Agents, tt.left)
		}
	}
}

// A closed run answers with its steps however it ended, and none of them still runs.
func TestAClosedRunKeepsItsSteps(t *testing.T) {
	c := dialTemporal(t)
	if err := engine.RegisterSearchAttributes(t.Context(), c.OperatorService(), liveNamespace()); err != nil {
		t.Fatal(err)
	}
	queue := testutil.Queue(t)
	defer c.startWorker(queue).Stop()
	skipped := agentStep("plan", "Go.")
	skipped.If = "false"
	def := definition(skipped, approvalStep(false), named("later", approvalStep(false)))
	for how, want := range map[string]string{"Failed": "ok rejected x1", "Canceled": "ok canceled x1", "Terminated": "ok canceled x1"} {
		t.Run(how, func(t *testing.T) {
			id := "run/" + queue + "/" + how
			r, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def, Input: map[string]any{"v": "1"}})
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, "the approval", func() bool {
				return slices.ContainsFunc(c.history(id).Events, func(e *historypb.HistoryEvent) bool {
					return e.GetEventType() == enumspb.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED
				})
			})
			switch how {
			case "Failed":
				err = <-c.answer(id+"/s/ok/h", engine.Response{Responder: "alice", At: time.Now()})
			case "Canceled":
				err = c.CancelWorkflow(t.Context(), id, "")
			case "Terminated":
				err = c.TerminateWorkflow(t.Context(), id, "", "test")
			}
			if err != nil {
				t.Fatal(err)
			}
			_ = r.Get(t.Context(), nil)
			v, err := engine.ReadRun(t.Context(), c.Client, id, time.Time{})
			if err != nil || v.Status != how || v.Current() != nil || v.Stopping {
				t.Errorf("the run reads %+v, %v", v, err)
			}
			wantRows(t, v.RunStatus, "plan skipped", want, "later pending")
		})
	}
}
