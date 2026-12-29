package engine_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

const (
	thePlan = `{"plan": "Rename it."}`
	// sideTurn starts what a colleague is told.
	sideTurn = "A later step of this"
	// fromPlan starts an answer from the agent of plan.
	fromPlan = `The step "Write the plan" answered this, not a person: `
)

func asks(id string, choices ...string) fakea2a.Stage {
	return fakea2a.Stage{State: paused, Request: fakea2a.AskUser(id, "Which name?", choices...)}
}

func planStep() ir.Step {
	plan := agentStep("plan", "Plan.")
	plan.Description = "Write the plan"
	return plan
}

func askingStep(name, colleague string) ir.Step {
	step := agentStep(name, "Work.")
	step.Agent.AskFirst = &ir.AskFirst{Step: colleague, Timeout: 5 * time.Minute}
	return step
}

// talks plans the plan, the work, and what the planner does with each question.
func talks(fake *fakea2a.Server, work, side []fakea2a.Stage) {
	fake.Plan, fake.PlanText = nil, func(text string) []fakea2a.Stage {
		switch {
		case strings.HasPrefix(text, sideTurn):
			return side
		case strings.HasPrefix(text, "Plan."):
			return []fakea2a.Stage{reply(thePlan)}
		}
		return work
	}
}

// people answers every question with A, and returns the tasks they got.
func people(env *testsuite.TestWorkflowEnvironment) *[]engine.TaskInput {
	var got []engine.TaskInput
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		got = append(got, in)
		return &engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}}, nil
	})
	return &got
}

// answers is what each question of an agent got, as "<task> <answers>".
func answers(t *testing.T, fake *fakea2a.Server) []string {
	t.Helper()
	var out []string
	for _, a := range fake.Answers() {
		b, err := json.Marshal(a.Payload["answers"])
		if err != nil {
			t.Fatal(err)
		}
		var list []struct{ Answer []string }
		if err := json.Unmarshal(b, &list); err != nil {
			t.Fatal(err)
		}
		line := a.TaskID
		for _, l := range list {
			line += " " + strings.Join(l.Answer, "|")
		}
		out = append(out, line)
	}
	return out
}

// sideTurns is the session of each turn that a colleague had for a question.
func sideTurns(fake *fakea2a.Server) []any {
	var out []any
	for i, text := range messages(fake) {
		if strings.HasPrefix(text, sideTurn) {
			out = append(out, continued(fake)[i])
		}
	}
	return out
}

func agentAnswers(status engine.RunStatus) []string {
	var out []string
	for _, a := range status.AgentAnswers {
		out = append(out, fmt.Sprintf("%s: %s answered %d for %s", a.Visit, a.By, a.Count, a.Step))
	}
	return out
}

// TestWhoAnswersAnAgentsQuestion has a run on the dev server for each way that a colleague answers
// or doesn't. A person gets the question whenever it doesn't, once.
func TestWhoAnswersAnAgentsQuestion(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		side    []fakea2a.Stage
		outcome string
		// answered is the answer when the colleague gives one. stops says that its turn is cancelled, as
		// each turn that ends in an error is.
		answered string
		stops    bool
		edit     func(l *callLab, plan, work *ir.Step)
		// none says that the colleague gets no turn.
		none bool
	}{
		"an answer":             {side: []fakea2a.Stage{reply(`{"answer": "B"}`)}, outcome: "answered", answered: fromPlan + "B"},
		"prose":                 {side: []fakea2a.Stage{reply("Use B.")}, outcome: "no_answer"},
		"a blank reply":         {side: []fakea2a.Stage{reply("")}, outcome: "no_answer"},
		"a blank answer":        {side: []fakea2a.Stage{reply(`{"answer": " "}`)}, outcome: "no_answer"},
		"no choice of the list": {side: []fakea2a.Stage{reply(`{"answer": "C"}`)}, outcome: "no_answer"},
		"a failure":             {side: []fakea2a.Stage{{State: failed}}, outcome: "failed", stops: true},
		"a question of its own": {side: []fakea2a.Stage{asks("own", "x")}, outcome: "failed", stops: true},
		"a tool approval of its own": {side: []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("t1", "rm")}},
			outcome: "failed", stops: true},
		"too slow": {side: []fakea2a.Stage{{State: working}}, outcome: "timed_out", stops: true, edit: func(_ *callLab, _, work *ir.Step) {
			work.Agent.AskFirst.Timeout = testutil.Scale(2 * time.Second)
		}},
		// The person has the other half of the step's time.
		"as slow as the step": {side: []fakea2a.Stage{{State: working}}, outcome: "timed_out", stops: true, edit: func(_ *callLab, _, work *ir.Step) {
			work.Agent.AskFirst.Timeout, work.Timeout = time.Hour, testutil.Scale(10*time.Second)
		}},
		"its session is gone": {outcome: "failed", none: true, edit: func(l *callLab, _, _ *ir.Step) {
			plan := l.fake.PlanText
			l.fake.PlanText = func(text string) []fakea2a.Stage {
				if strings.HasPrefix(text, "Work.") {
					go l.fake.DeleteSession("ctx-0")
					return append([]fakea2a.Stage{{State: working, Polls: 1}}, plan(text)...)
				}
				return plan(text)
			}
		}},
		"the step was skipped": {outcome: "unavailable", none: true, edit: func(_ *callLab, plan, _ *ir.Step) { plan.If = "false" }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newCallLab(t, nil)
			talks(l.fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, tt.side)
			plan, work := planStep(), askingStep("work", "plan")
			if tt.edit != nil {
				tt.edit(l, &plan, &work)
			}
			def := definition(plan, work)
			def.Name = l.queue
			counted := growth(t, "kw_agent_questions_total", map[string]string{"namespace": "ns", "workflow": l.queue, "step": "work", "asked": "plan", "outcome": tt.outcome})
			l.worker()
			run := l.start(showSteps(def), nil)
			step := run.GetID() + "/s/work/a1"
			want := tt.answered
			if want == "" {
				want = "A"
				eventually(t, "the step", func() bool { return l.running(step) })
				var tasks []string
				eventually(t, "the person's task", func() bool { tasks = l.children(step, engine.HumanTaskWorkflowName); return len(tasks) == 1 })
				if err := <-l.answer(tasks[0], engine.Response{Responder: "alice", Answers: [][]string{{"A"}}, At: time.Now()}); err != nil {
					t.Fatal(err)
				}
			}
			res := l.result(run)
			if got := answers(t, l.fake); len(got) != 1 || !strings.HasSuffix(got[0], " "+want) || strings.Contains(got[0], fromPlan) != (tt.answered != "") {
				t.Errorf("the agent got %q, want %q once", got, want)
			}
			people, asked, agents := 1, 1, 0
			if tt.answered != "" {
				people, agents = 0, 1
			}
			if tt.none {
				asked = 0
			}
			if got := len(l.children(step, engine.HumanTaskWorkflowName)); got != people {
				t.Errorf("%d people were asked, want %d", got, people)
			}
			if got := len(sideTurns(l.fake)); got != asked {
				t.Errorf("the colleague had %d turns, want %d", got, asked)
			}
			if got := counted(); got != 1 {
				t.Errorf("kw_agent_questions_total grew by %v for %s, want 1", got, tt.outcome)
			}
			if got := len(l.fake.Cancels()); (got == 1) != tt.stops {
				t.Errorf("cancelled %q, want the colleague's turn = %t", l.fake.Cancels(), tt.stops)
			}
			if out := res.Steps["plan"].Output; plan.If == "" && (out["text"] != thePlan || out["taskId"] != "task-0" || out["contextId"] != "ctx-0") {
				t.Errorf("the colleague's result = %v, want it as it was", out)
			}
			v, err := engine.ReadRun(t.Context(), l.Client, run.GetID(), time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			if got := agentAnswers(v.RunStatus); len(got) != agents {
				t.Errorf("the run says %q, want %d", got, agents)
			}
			l.replay(step)
		})
	}
}

// children are the IDs of the workflows of a type that id started.
func (l *callLab) children(id, kind string) []string {
	var out []string
	for _, e := range l.history(id).Events {
		if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a.GetWorkflowType().GetName() == kind {
			out = append(out, a.WorkflowExecution.WorkflowId)
		}
	}
	return out
}

// The worker stops while the colleague works on the question, and nobody is asked twice.
func TestACrashDuringAQuestionToAColleague(t *testing.T) {
	// Not parallel, because PurgeStickyWorkflowCache takes the runs of every test out of the cache.
	l := newCallLab(t, nil)
	var said atomic.Bool
	talks(l.fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{{State: working, Until: said.Load}, reply(`{"answer": "B"}`)})
	stop := l.worker()
	run := l.start(definition(planStep(), askingStep("work", "plan")), nil)
	eventually(t, "the question", func() bool { return len(sideTurns(l.fake)) == 1 })
	stop()
	worker.PurgeStickyWorkflowCache()
	said.Store(true)
	l.worker()
	l.result(run)
	wantEqual(t, "answers", answers(t, l.fake), []string{"task-1 " + fromPlan + "B"})
	wantEqual(t, "sessions of the questions", sideTurns(l.fake), []any{"ctx-0"})
	step := run.GetID() + "/s/work/a1"
	side := l.children(step, engine.AgentStepWorkflowName)
	if len(side) != 1 || len(l.children(step, engine.HumanTaskWorkflowName)) != 0 {
		t.Fatalf("the step started %q and asked a person, want one question to the colleague", side)
	}
	// The history of the run bounds how large a graph may be, so a question must not add to it.
	if got := l.children(run.GetID(), engine.AgentStepWorkflowName); len(got) != 2 {
		t.Errorf("the run started %q, want its two steps only", got)
	}
	l.replay(step)
	l.replay(side[0])
	l.record(step, "agent_step_asked_first_v1")
	from := l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, map[string]string{"kworkflow.step": "work", "kworkflow.attempt": "1"})
	turn := l.ended("RunWorkflow:"+engine.AgentStepWorkflowName, map[string]string{"kworkflow.step": "plan", "kworkflow.asked_by": "work", "kworkflow.agent.context_id": "ctx-0"})
	if turn.SpanContext().TraceID() != from.SpanContext().TraceID() {
		t.Error("the colleague's turn is in another trace")
	}
}

func TestAToolApprovalNeverGoesToAColleague(t *testing.T) {
	fake := fakea2a.New(nil)
	talks(fake, []fakea2a.Stage{{State: paused, Request: fakea2a.ToolApproval("t1", "rm")}, reply("done")}, []fakea2a.Stage{reply(`{"answer": "yes"}`)})
	env := newEnv(t, fake)
	got := people(env)
	if _, err := run(t, env, definition(planStep(), askingStep("work", "plan")), nil); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 1 || (*got)[0].Kind != engine.KindToolApproval || (*got)[0].Title != "May I run this tool?" || len(sideTurns(fake)) != 0 {
		t.Errorf("a person got %+v and the colleague %d questions, want the approval and none", *got, len(sideTurns(fake)))
	}
}

func TestWhatAColleagueIsTold(t *testing.T) {
	fake := fakea2a.New(nil)
	fake.Harness = true
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{reply(`{"answer": "B"}`)})
	env := newEnv(t, fake)
	work := askingStep("work", "plan")
	work.Description = "Change the package"
	if _, err := run(t, env, definition(planStep(), work), nil); err != nil {
		t.Fatal(err)
	}
	data := openingData(t, fake.Opens()[2])
	if q, _ := json.Marshal(data["questions"]); data["step"] != "work" || data["description"] != "Change the package" || string(q) != `[{"choices":["A","B"],"multiple":false,"question":"Which name?"}]` {
		t.Errorf("the colleague got %v", data)
	}
	if got := queryStatus(t, env).AgentAnswers; len(got) != 1 || got[0].At.IsZero() {
		t.Errorf("answers = %+v, want one with its time", got)
	}
	wantEqual(t, "the run's record", agentAnswers(queryStatus(t, env)), []string{"work/1: plan answered 1 for work"})
}

// Three questions of an attempt go to the colleague, those in its turns for messages included. A
// retry has three more.
func TestAColleagueGetsThreeQuestionsAnAttempt(t *testing.T) {
	side := []fakea2a.Stage{reply(`{"answer": "B"}`)}
	t.Run("in one turn", func(t *testing.T) {
		fake := fakea2a.New(nil)
		talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), asks("r2", "A", "B"), asks("r3", "A", "B"), asks("r4", "A", "B"), {State: failed}}, side)
		env := newEnv(t, fake)
		got := people(env)
		work := askingStep("work", "plan")
		work.MaxAttempts = 2
		if _, err := run(t, env, definition(planStep(), work), nil); err == nil {
			t.Fatal("the run completed")
		}
		if a, p := len(sideTurns(fake)), len(*got); a != 6 || p != 2 {
			t.Errorf("the colleague got %d questions and people %d, want 6 and 2 in two attempts", a, p)
		}
	})
	t.Run("over two turns for messages", func(t *testing.T) {
		fake := fakea2a.New(nil)
		talks(fake, nil, side)
		plan := fake.PlanText
		fake.PlanText = func(text string) []fakea2a.Stage {
			switch {
			case strings.HasPrefix(text, "Work."):
				return []fakea2a.Stage{{State: working, Polls: 3}, reply("done")}
			case strings.HasPrefix(text, "People sent you"):
				return []fakea2a.Stage{{State: working, Polls: 3}, asks("r1", "A", "B"), asks("r2", "A", "B"), reply("done")}
			}
			return plan(text)
		}
		env := newEnv(t, fake)
		got := people(env)
		first := true
		env.SetOnChildWorkflowStartedListener(func(info *workflow.Info, _ workflow.Context, _ converter.EncodedValues) {
			if strings.HasSuffix(info.WorkflowExecution.ID, "/t2") && first {
				first = false
				tell(env, time.Second, "and the docs")
			}
		})
		tell(env, 3*time.Second, "use the helper")
		if _, err := run(t, env, definition(planStep(), askingStep("work", "plan")), nil); err != nil {
			t.Fatal(err)
		}
		if a, p := len(sideTurns(fake)), len(*got); a != 3 || p != 1 {
			t.Errorf("the colleague got %d questions and people %d, want 3 and 1; the agents got %q", a, p, messages(fake))
		}
	})
	t.Run("over two turns", func(t *testing.T) {
		fake := fakea2a.New(nil)
		talks(fake, []fakea2a.Stage{{State: working, Polls: 3}, asks("r1", "A", "B"), asks("r2", "A", "B"), reply("done")}, side)
		env := newEnv(t, fake)
		got := people(env)
		tell(env, 3*time.Second, "use the helper")
		if _, err := run(t, env, definition(planStep(), askingStep("work", "plan")), nil); err != nil {
			t.Fatal(err)
		}
		if a, p := len(sideTurns(fake)), len(*got); a != 3 || p != 1 {
			t.Errorf("the colleague got %d questions and people %d, want 3 and 1", a, p)
		}
		wantEqual(t, "the run's record", agentAnswers(queryStatus(t, env)), []string{"work/1: plan answered 3 for work"})
	})
}

// The colleague stays busy, so a person gets the question after half of the step's 20 minutes.
func TestAPersonHasHalfOfTheStepsTime(t *testing.T) {
	fake := fakea2a.New(nil)
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, nil)
	fake.Config.Handler = busyFor(fake.Config.Handler, sideTurn)
	env := newEnv(t, fake)
	got := people(env)
	work := askingStep("work", "plan")
	work.Timeout, work.Agent.AskFirst.Timeout = 20*time.Minute, time.Hour
	if _, err := run(t, env, definition(planStep(), work), nil); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 1 || (*got)[0].Deadline < 9*time.Minute || (*got)[0].Deadline > 11*time.Minute {
		t.Errorf("people got %+v, want the question with about 10 minutes", *got)
	}
}

// busyFor refuses each message that contains text, as kagent does while the session has another turn.
func busyFor(gateway http.Handler, text string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"SendMessage"`)) && bytes.Contains(body, []byte(text)) {
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","error":{"code":-32004,"message":"resource conflict"}}`)
			return
		}
		gateway.ServeHTTP(w, r)
	})
}

func TestAQuestionGoesAsTheIdentityOfTheColleaguesSession(t *testing.T) {
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{reply(`{"answer": "B"}`)})
	var users []string
	gateway := fake.Config.Handler
	fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(sideTurn)) {
			users = append(users, r.Header.Get("X-User-Id"))
		}
		gateway.ServeHTTP(w, r)
	})
	env := testutil.WorkflowEnv(newSuite())
	engine.Register(env, &engine.Activities{
		Kagent:       &kagent.Client{BaseURL: fake.URL, UserID: "worker"},
		TenantKagent: &kagent.Client{BaseURL: fake.URL, UserID: "invoker"},
	}, inboxkey.Keys)
	if _, err := run(t, env, definition(planStep(), askingStep("work", "plan")), nil); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "identities of the question", users, []string{"invoker"})
}

// Each visit of a step has its own record, and the run keeps the latest 20. An attempt that failed
// isn't in it.
func TestTheRecordOfAgentsAnswers(t *testing.T) {
	const visits = 22
	fake := fakea2a.New(nil)
	works := 0
	talks(fake, nil, []fakea2a.Stage{reply(`{"answer": "B"}`)})
	plan := fake.PlanText
	fake.PlanText = func(text string) []fakea2a.Stage {
		if !strings.HasPrefix(text, "Work.") {
			return plan(text)
		}
		if works++; works == visits {
			return []fakea2a.Stage{asks("r1", "A", "B"), asks("r2", "A", "B"), {State: failed}}
		}
		return []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}
	}
	env := newEnv(t, fake)
	work := askingStep("work", "plan")
	work.MaxAttempts = 2
	if _, err := run(t, env, graph("plan", stage(planStep(), 1, to("work")), stage(work, visits, when(fmt.Sprintf("steps.work.visits < %d", visits), "work"), to(ir.End))), nil); err != nil {
		t.Fatal(err)
	}
	var want []string
	for v := visits - 19; v <= visits; v++ {
		want = append(want, fmt.Sprintf("work/%d: plan answered 1 for work", v))
	}
	wantEqual(t, "the run's record", agentAnswers(queryStatus(t, env)), want)
}

// A colleague's session takes one turn at a time, and none of the questions is lost for that.
func TestAgentsThatAskAtOnceTakeTurns(t *testing.T) {
	fake := fakea2a.New(nil)
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, busy(reply(`{"answer": "B"}`)))
	env := newEnv(t, fake)
	got := people(env)
	if _, err := run(t, env, definition(planStep(), forEachStep(5, false, askingStep("work", "plan"))), prs(5)); err != nil {
		t.Fatal(err)
	}
	if len(*got) != 0 || len(sideTurns(fake)) != 5 {
		t.Errorf("people got %d questions and the colleague %d, want 0 and 5", len(*got), len(sideTurns(fake)))
	}
	for _, a := range answers(t, fake) {
		if !strings.HasSuffix(a, fromPlan+"B") {
			t.Errorf("an agent got %q", a)
		}
	}
	wantEqual(t, "the run's record", agentAnswers(queryStatus(t, env)), []string{"each/1: plan answered 5 for work"})
}

// An item's agent asks the session of its own item, and a step after a parallel one of its steps.
func TestAnAgentAsksTheColleagueInItsOwnScope(t *testing.T) {
	fake := fakea2a.New(nil)
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{reply(`{"answer": "B"}`)})
	session := func(out any) string { return out.(map[string]any)["contextId"].(string) }
	t.Run("a forEach", func(t *testing.T) {
		env := newEnv(t, fake)
		res, err := run(t, env, definition(forEachStep(3, false, planStep(), askingStep("work", "plan"))), prs(3))
		if err != nil {
			t.Fatal(err)
		}
		var want []any
		for _, it := range items(t, res) {
			want = append(want, session(inner(it, "plan")["output"]))
		}
		got := sideTurns(fake)
		slices.SortFunc(got, func(a, b any) int { return strings.Compare(a.(string), b.(string)) })
		slices.SortFunc(want, func(a, b any) int { return strings.Compare(a.(string), b.(string)) })
		wantEqual(t, "sessions of the questions", got, want)
	})
	t.Run("a parallel", func(t *testing.T) {
		fake := fakea2a.New(nil)
		talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{reply(`{"answer": "B"}`)})
		env := newEnv(t, fake)
		res, err := run(t, env, definition(parallelStep(false, []ir.Step{agentStep("other", "Plan.")}, []ir.Step{planStep()}), askingStep("work", "plan")), nil)
		if err != nil {
			t.Fatal(err)
		}
		wantEqual(t, "sessions of the questions", sideTurns(fake), []any{session(res.Steps["plan"].Output)})
	})
}

// The fix stage continues the session that plan opened, through review, so it can't ask there.
func TestAnAgentDoesNotAskItself(t *testing.T) {
	fake := fakea2a.New(nil)
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{reply(`{"answer": "B"}`)})
	env := newEnv(t, fake)
	got := people(env)
	unavailable := growth(t, "kw_agent_questions_total", map[string]string{"namespace": "ns", "workflow": "wf", "step": "fix", "asked": "plan", "outcome": "unavailable"})
	review, fix := agentStep("review", "Plan."), askingStep("fix", "plan")
	review.Agent.ContinueFrom, fix.Agent.ContinueFrom = "plan", "review"
	if _, err := run(t, env, graph("plan", stage(planStep(), 1, to("review")), stage(review, 1, to("fix")), stage(fix, 1, to(ir.End))), nil); err != nil {
		t.Fatal(err)
	}
	if n := unavailable(); len(*got) != 1 || len(sideTurns(fake)) != 0 || n != 1 {
		t.Errorf("a person got %d questions, the agent itself %d, and %v waited for nobody, want 1, 0 and 1", len(*got), len(sideTurns(fake)), n)
	}
}

// A stop cancels the turn of the colleague and the task of the agent that asked, and asks nobody.
func TestAStopDuringAQuestionToAColleague(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, nil)
	talks(l.fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{{State: working}})
	l.worker()
	def := definition(planStep(), askingStep("work", "plan"))
	def.Name = l.queue
	counted := growth(t, "kw_agent_questions_total", map[string]string{"namespace": "ns", "workflow": l.queue, "step": "work", "asked": "plan", "outcome": "failed"})
	run := l.start(def, nil)
	eventually(t, "the question", func() bool { return len(sideTurns(l.fake)) == 1 })
	l.cancel(run.GetID())
	if err := run.Get(t.Context(), nil); !temporal.IsCanceledError(err) {
		t.Fatalf("the run ended with %v, want canceled", err)
	}
	cancels := l.fake.Cancels()
	slices.Sort(cancels)
	wantEqual(t, "cancelled tasks", cancels, []string{"task-1", "task-2"})
	step := run.GetID() + "/s/work/a1"
	if got := l.children(step, engine.HumanTaskWorkflowName); len(got) != 0 {
		t.Errorf("a person got %q after the stop", got)
	}
	for _, id := range l.children(step, engine.AgentStepWorkflowName) {
		if got := l.status(id); got != enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED {
			t.Errorf("the colleague's turn is %s after the run closed", got)
		}
	}
	if n := counted(); n != 0 {
		t.Errorf("kw_agent_questions_total counts %v failed questions for a stop, want none", n)
	}
	l.replay(step)
}

// Eight agents ask at once. A stop ends the turn that the colleague has, and the seven that wait leave
// no task running in the session that this frees. A waiter whose retry fires after the turn ends and
// before its own cancel arrives can still start a turn, and the step then cancels its task, so the
// test checks the tasks and doesn't count the turns.
func TestAStopWhileAgentsWaitForAColleague(t *testing.T) {
	t.Parallel()
	const items = 8
	l := newCallLab(t, nil)
	talks(l.fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{{State: working}})
	var sends atomic.Int32
	onSend(l.fake, func(n int32, _ http.ResponseWriter, _ *http.Request) bool { sends.Store(n); return false })
	l.worker()
	run := l.start(definition(planStep(), forEachStep(items, false, askingStep("work", "plan"))), prs(items))
	eventually(t, "every question to be sent", func() bool { return sends.Load() >= 1+2*items })
	stopped := time.Now()
	l.cancel(run.GetID())
	if err := run.Get(t.Context(), nil); !temporal.IsCanceledError(err) {
		t.Fatalf("the run ended with %v, want canceled", err)
	}
	if took := time.Since(stopped); took > testutil.Scale(10*time.Second) {
		t.Errorf("the run closed %s after the stop", took)
	}
	if len(sideTurns(l.fake)) == 0 {
		t.Error("the colleague had no turn before the stop")
	}
	for i := 1; i < len(l.fake.Opens()); i++ {
		if got := l.fake.TaskState(fmt.Sprintf("task-%d", i)); got != "TASK_STATE_CANCELED" {
			t.Errorf("task-%d is %s after the stop, want canceled", i, got)
		}
	}
}

// Agent a keeps the colleague busy, and kagent holds the question of b past its timeout before it
// refuses. The person of b doesn't wait for that, and b leaves no turn in the session.
func TestAnAgentOutOfTimeForAColleagueGoesToAPerson(t *testing.T) {
	t.Parallel()
	timeout, held := testutil.Scale(3*time.Second), testutil.Scale(12*time.Second)
	l := newCallLab(t, nil)
	var said, taken atomic.Bool
	var waits atomic.Int32
	work := []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}
	talks(l.fake, work, []fakea2a.Stage{{State: working, Until: said.Load}, reply(`{"answer": "B"}`)})
	plan := l.fake.PlanText
	l.fake.PlanText = func(text string) []fakea2a.Stage {
		switch {
		case strings.HasPrefix(text, "Wait."):
			return slices.Concat([]fakea2a.Stage{{State: working, Until: taken.Load}}, work)
		case strings.HasPrefix(text, sideTurn):
			taken.Store(true)
		}
		return plan(text)
	}
	onSend(l.fake, func(_ int32, w http.ResponseWriter, r *http.Request) bool {
		if !taken.Load() || said.Load() {
			return false
		}
		waits.Add(1)
		select {
		case <-r.Context().Done():
			return true
		case <-time.After(held):
			return false
		}
	})
	l.worker()
	a, b := askingStep("a", "plan"), askingStep("b", "plan")
	b.Agent.Message, b.Agent.AskFirst.Timeout = "Wait.", timeout
	run := l.start(definition(planStep(), parallelStep(false, []ir.Step{a}, []ir.Step{b})), nil)
	eventually(t, "the question of b", func() bool { return waits.Load() > 0 })
	asked, step := time.Now(), run.GetID()+"/s/b/a1"
	var tasks []string
	eventually(t, "the person's task", func() bool { tasks = l.children(step, engine.HumanTaskWorkflowName); return len(tasks) == 1 })
	if took := time.Since(asked); took > held {
		t.Errorf("a person got the question after %s, with a timeout of %s", took, timeout)
	}
	side := l.children(step, engine.AgentStepWorkflowName)[0]
	eventually(t, "the question of b to end", func() bool { return !l.running(side) })
	said.Store(true)
	if err := <-l.answer(tasks[0], engine.Response{Responder: "alice", Answers: [][]string{{"A"}}, At: time.Now()}); err != nil {
		t.Fatal(err)
	}
	l.result(run)
	l.replay(step)
	l.replay(side)
	if got := len(sideTurns(l.fake)); got != 1 {
		t.Errorf("the colleague had %d turns, want only the question of a", got)
	}
}

// lateQuestions starts each question to a colleague late, as when no worker has room for it.
type lateQuestions struct {
	interceptor.WorkerInterceptorBase
	late time.Duration
}

func (q *lateQuestions) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &lateQuestion{interceptor.WorkflowInboundInterceptorBase{Next: next}, q.late}
}

type lateQuestion struct {
	interceptor.WorkflowInboundInterceptorBase
	late time.Duration
}

func (q *lateQuestion) ExecuteWorkflow(ctx workflow.Context, in *interceptor.ExecuteWorkflowInput) (any, error) {
	if strings.Contains(workflow.GetInfo(ctx).WorkflowExecution.ID, "/q/") {
		_ = workflow.Sleep(ctx, q.late)
	}
	return q.Next.ExecuteWorkflow(ctx, in)
}

func TestAQuestionThatStartsAfterItsTimeoutHasNoTurn(t *testing.T) {
	fake := fakea2a.New(nil)
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, []fakea2a.Stage{reply(`{"answer": "B"}`)})
	env := newEnv(t, fake)
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: testutil.DeadlockTimeout, Interceptors: []interceptor.WorkerInterceptor{&lateQuestions{late: 6 * time.Minute}}})
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(ctx workflow.Context, _ engine.TaskInput) (*engine.Decision, error) {
		return &engine.Decision{Responder: "alice", Answers: [][]string{{"A"}}}, workflow.Sleep(ctx, 20*time.Minute)
	})
	if _, err := run(t, env, definition(planStep(), askingStep("work", "plan")), nil); err != nil {
		t.Fatal(err)
	}
	wantEqual(t, "answers", answers(t, fake), []string{"task-1 A"})
	if got := len(sideTurns(fake)); got != 0 {
		t.Errorf("the colleague had %d turns after a person got the question, want none", got)
	}
}

func TestAMessageDuringAQuestionToAColleague(t *testing.T) {
	fake := fakea2a.New(nil)
	talks(fake, []fakea2a.Stage{asks("r1", "A", "B"), reply("done")}, busy(reply(`{"answer": "B"}`)))
	env := newEnv(t, fake)
	got := people(env)
	tell(env, 3*time.Second, "use the helper")
	if _, err := run(t, env, definition(planStep(), askingStep("work", "plan")), nil); err != nil {
		t.Fatal(err)
	}
	// The turn for the message plans as the work, so it asks once more.
	wantOpenings(t, fake, "", "", "ctx-0", "ctx-1 use the helper", "ctx-0")
	if len(*got) != 0 {
		t.Errorf("a person got %+v", *got)
	}
}

func TestColleagueAnswers(t *testing.T) {
	question := func(multiple bool, choices ...string) map[string]any {
		return map[string]any{"question": "Q?", "choices": choices, "multiple": multiple}
	}
	one, two := []map[string]any{question(false)}, []map[string]any{question(false), question(true, "A", "B")}
	for name, tt := range map[string]struct {
		questions []map[string]any
		reply     string
		want      string
	}{
		"free text":                    {one, `{"answer": " Keep it. "}`, " " + fromPlan + "Keep it."},
		"in a code fence":              {one, "```json\n{\"answer\": \"Keep it.\"}\n```", " " + fromPlan + "Keep it."},
		"a list for one":               {one, `{"answer": ["Keep it."]}`, " " + fromPlan + "Keep it."},
		"two for one":                  {one, `{"answer": ["x", "y"]}`, ""},
		"no text":                      {one, `{"answer": 7}`, ""},
		"another key":                  {one, `{"reply": "Keep it."}`, ""},
		"several of the choices":       {[]map[string]any{question(true, "A", "B")}, `{"answer": ["A", "B"]}`, " " + fromPlan + "A|B"},
		"two questions":                {two, `{"answer": ["Keep it.", ["A", "B"]]}`, " " + fromPlan + "Keep it. " + fromPlan + "A|B"},
		"one answer for two questions": {two, `{"answer": "Keep it."}`, ""},
		"too few answers":              {two, `{"answer": ["Keep it."]}`, ""},
		"a blank among them":           {two, `{"answer": ["", "A"]}`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			request := fakea2a.AskUser("r1", "")
			request["questions"] = tt.questions
			fake := fakea2a.New(nil)
			talks(fake, []fakea2a.Stage{{State: paused, Request: request}, reply("done")}, []fakea2a.Stage{reply(tt.reply)})
			env := newEnv(t, fake)
			got := people(env)
			if _, err := run(t, env, definition(planStep(), askingStep("work", "plan")), nil); err != nil {
				t.Fatal(err)
			}
			if tt.want == "" {
				if len(*got) != 1 {
					t.Errorf("a person got %d questions, want 1", len(*got))
				}
				return
			}
			wantEqual(t, "answers", answers(t, fake), []string{"task-1" + tt.want})
		})
	}
}
