package engine_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

const planText = "${{ steps.plan.output.data.?plan.orValue('') }}"

// documented is a run whose planner replies with each of replies in turn, and then the coder reads the
// document. text is the document's template.
func documented(text string, rounds int) ir.Definition {
	plan := agentStep("plan", "Plan it.")
	plan.Document = &ir.Document{Name: "Plan", Text: text, Read: true}
	code := agentStep("code", "Code ${{ steps.plan.document.version }}: ${{ steps.plan.document.text }}")
	return graph("plan",
		stage(plan, rounds, when(fmt.Sprintf("steps.plan.visits < %d", rounds), "plan"), to("code")),
		stage(code, 1, to(ir.End)),
	)
}

func TestADocumentCountsAVersionWhenItsWordsChange(t *testing.T) {
	const a, spaced, b = `{"plan": "Step one.\n- a\n- b"}`, `{"plan": "Step one.\r\n\n- a\n\n- b  "}`, `{"plan": "Step one.\n- a\n- c"}`
	for name, tt := range map[string]struct {
		text    string
		replies []string
		want    string
	}{
		"one plan":                     {planText, []string{a}, "Code 1: Step one.\n- a\n- b"},
		"other words":                  {planText, []string{a, b}, "Code 2: Step one.\n- a\n- c"},
		"the same words, spaced":       {planText, []string{a, spaced}, "Code 1: Step one.\n- a\n- b"},
		"the same plan again":          {planText, []string{a, a, b, b}, "Code 2: Step one.\n- a\n- c"},
		"an answer without a plan":     {planText, []string{a, `{"answer": "In the cache."}`}, "Code 1: Step one.\n- a\n- b"},
		"broken JSON":                  {planText, []string{a, `{"plan": "Step`}, "Code 1: Step one.\n- a\n- b"},
		"prose":                        {planText, []string{a, "The plan is fine."}, "Code 1: Step one.\n- a\n- b"},
		"no plan at all":               {planText, []string{`{"answer": "x"}`, `nothing`}, "Code 0: "},
		"a text that fails":            {"${{ steps.plan.output.data.plan }}", []string{a, `{"answer": "x"}`}, "Code 1: Step one.\n- a\n- b"},
		"a text that is not a string":  {"${{ steps.plan.output.data.?steps.orValue([]) }}", []string{`{"steps": ["a", "b"]}`}, `Code 1: ["a","b"]`},
		"a later plan after a failure": {"${{ steps.plan.output.data.plan }}", []string{a, `{}`, b}, "Code 2: Step one.\n- a\n- c"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				if i < len(tt.replies) {
					return []fakea2a.Stage{reply(tt.replies[i])}
				}
				return []fakea2a.Stage{reply("done")}
			})
			env := newEnv(t, fake)
			_, err := run(t, env, documented(tt.text, len(tt.replies)), nil)
			require.NoError(t, err)
			require.Equal(t, tt.want, messages(fake)[len(tt.replies)])
		})
	}
}

func TestALongDocumentReachesTheCoderCut(t *testing.T) {
	plan := fmt.Sprintf(`{"plan": %q}`, strings.Repeat("a line of the plan\n", 6000))
	fake := fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{reply(plan)} })
	env := newEnv(t, fake)
	_, err := run(t, env, documented(planText, 1), nil)
	require.NoError(t, err)
	got := strings.TrimPrefix(messages(fake)[1], "Code 1: ")
	require.Less(t, len(got), 64<<10+100)
	require.True(t, strings.HasSuffix(got, "The text is cut here, because it is longer than 64 KiB."), got[len(got)-80:])
}

func TestAnApprovalShowsTheDocumentItDiscusses(t *testing.T) {
	for name, tt := range map[string]struct{ body, want string }{
		"no body":       {"", "Step one."},
		"a body":        {"Please look at the plan.", "Please look at the plan.\n\nPlan, version 1"},
		"an empty body": {"${{ '' }}", "Step one."},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"plan": "Step one."}`)} }))
			g := watchGates(env)
			g.answer(time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
			def := planned(10)
			def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
			def.Stages[1].Approval.Body = tt.body
			_, err := run(t, env, def, nil)
			require.NoError(t, err)
			require.Equal(t, tt.want, g.opened[gateID(1)].Body)
		})
	}
}

func TestAnApprovalOfAnotherStageKeepsItsBody(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"plan": "Step one."}`)} }))
	g := watchGates(env)
	g.answer(time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	def := planned(10)
	def.MessagesTo = []string{"code"}
	def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	def.Stages[1].Approval.Body = "Why."
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, "Why.", g.opened[gateID(1)].Body)
}

func TestADocumentsNewVersionIsInTheRunsTrace(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tracer, err := engine.NewTracingInterceptor(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test"))
	require.NoError(t, err)
	replies := []string{`{"plan": "A"}`, `{"plan": " A "}`, `{"plan": "B"}`, `{}`}
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{reply(replies[min(i, len(replies)-1)])} }))
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: testutil.DeadlockTimeout, Interceptors: []interceptor.WorkerInterceptor{tracer}})
	_, err = run(t, env, documented("${{ steps.plan.output.data.plan }}", 4), nil)
	require.NoError(t, err)
	var events []string
	for _, s := range spans.Ended() {
		for _, e := range s.Events() {
			switch e.Name {
			case "a document got a new version", "a text failed to evaluate and is left out":
				line := e.Name
				for _, a := range e.Attributes {
					line += fmt.Sprintf(" %s=%v", a.Key, a.Value.AsInterface())
				}
				events = append(events, line)
			}
		}
	}
	require.Equal(t, []string{
		"a document got a new version kworkflow.step=plan kworkflow.document.version=1",
		"a document got a new version kworkflow.step=plan kworkflow.document.version=2",
		"a text failed to evaluate and is left out kworkflow.field=step plan: document.text",
	}, events)
}

func TestAnApprovalOfAFullHistoryStillShowsTheDocument(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"plan": "Step one."}`)} }))
	env.SetCurrentHistorySize(25<<20 + 1)
	g := watchGates(env)
	g.answer(time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	def := planned(10)
	def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, "Step one.", g.opened[gateID(1)].Body)
	require.Empty(t, g.opened[gateID(1)].DiscussWith, "a message can't close it, as before")
}

func TestAnApprovalInAFanOutKeepsItsBody(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"plan": "Step one."}`)} }))
	var bodies []string
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		bodies = append(bodies, in.Body)
		return &engine.Decision{Approved: true, Responder: "alice"}, nil
	})
	plan := agentStep("plan", "Plan it.")
	plan.Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	def := graph("plan",
		stage(plan, 1, to("each")),
		stage(forEachStep(2, false, named("ask", approvalStep(false))), 1, to(ir.End)),
	)
	def.MessagesTo = []string{"plan"}
	input := prs(2)
	input["v"] = "1"
	_, err := run(t, env, def, input)
	require.NoError(t, err)
	require.Equal(t, []string{"", ""}, bodies)
}

func TestADocumentIgnoresASkippedVisit(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"plan": "A"}`)} }))
	def := documented("The plan after visit ${{ steps.plan.visits }}", 3)
	def.Stages[0].If = "steps.plan.visits < 2"
	def.Result = &ir.Result{Text: "version ${{ steps.plan.document.version }}"}
	res, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, 3, res.Steps["plan"].Visits)
	require.Equal(t, "version 1", queryStatus(t, env).Result.Text)
}

func TestAReportReadsTheVersionOfItsOwnVisit(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"plan": "A"}`)} }))
	step := reporting(agentStep("plan", "Plan it."), "version ${{ steps.plan.document.version }}")
	step.Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	_, err := run(t, env, definition(step), nil)
	require.NoError(t, err)
	require.Equal(t, "version 1", queryStatus(t, env).Steps[0].Report)
}

// A question at the open approval of the example's plan is answered by the planner, and the answer must not become the
// plan. The approval that follows shows the plan again.
func TestAnAnswerAtThePlanApprovalIsNotThePlan(t *testing.T) {
	const plan = "Step 1. Add the policy."
	all := `{"summary": "A policy.", "plan": "` + plan + `"}`
	for name, tt := range map[string]struct {
		first, answer, said, plan string
		again                     bool
	}{
		"in JSON":                  {all, `{"answer": "Yes, it is safe."}`, "Yes, it is safe.", plan, false},
		"in prose":                 {all, "Yes, it is safe.", "Yes, it is safe.", plan, false},
		"in JSON, with a new plan": {all, `{"answer": "Yes.", "plan": "Step 1. Add the policy, and test it."}`, "Yes.", "Step 1. Add the policy, and test it.", false},
		"a plan in prose, and an answer in prose":         {"Step 1. Add the policy.", "Yes, it is safe.", "Yes, it is safe.", plan, false},
		"a plan in prose, and a new visit of the planner": {"Step 1. Add the policy.", "A better plan.", "A better plan.", plan, true},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(func(i int) []fakea2a.Stage {
				return []fakea2a.Stage{reply([]string{`{"summary": "An issue."}`, tt.first, tt.answer}[min(i, 2)])}
			})
			env := newEnv(t, fake)
			if !tt.again {
				send(env, time.Minute, engine.Message{From: "alice", Text: "is it safe?"})
			}
			g := watchGates(env)
			for visit := range 2 {
				id := fmt.Sprintf("%s/s/approvePlan/v%d/h", testTask.ID, visit+1)
				env.RegisterDelayedCallback(func() {
					g.mu.Lock()
					task := g.runs[id]
					g.mu.Unlock()
					_ = env.UpdateWorkflowByID(task.ID, engine.RespondUpdate, task.ID, capture{&outcome{}}, inboxkey.Sign(task, engine.Response{Responder: "alice", Approved: true}))
				}, time.Duration(visit+2)*time.Hour)
			}
			def := *example(t, "pull-request-feedback")
			for i, st := range def.Stages {
				if st.Name == "implement" {
					def.Stages[i].Next = []ir.Transition{{To: ir.End}}
				}
				if st.Name == "approvePlan" && tt.again {
					def.Stages[i].Next = []ir.Transition{{When: "steps.plan.visits < 2", To: "plan"}, {To: "implement"}}
				}
			}
			_, err := run(t, env, def, map[string]any{"issue": 114, "repo": "o/r", "title": "Fix it"})
			require.NoError(t, err)
			var bodies []string
			for _, in := range g.inputs {
				bodies = append(bodies, in.Body)
			}
			want := tt.plan
			require.Equal(t, []string{plan, want}, bodies, "the approvals before and after the question")
			opens := fake.Opens()
			require.Equal(t, want, openingData(t, opens[len(opens)-1])["plan"])
			st := queryStatus(t, env)
			var said string
			for _, r := range append(st.Earlier, st.Steps...) {
				if r.Visit() == "plan/2" {
					said = r.Report
				}
			}
			require.Equal(t, tt.said, said, "the report of the visit that answered is what the thread shows")
		})
	}
}

func TestAResultReadsADocumentOfAStepThatNeverRan(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: failed}} }))
	plan := agentStep("plan", "Plan it.")
	plan.Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	def := definition(agentStep("first", "Fail."), plan)
	def.Result = &ir.Result{Text: "version ${{ steps.plan.document.version }}: '${{ steps.plan.document.text }}'"}
	_, err := run(t, env, def, nil)
	require.Error(t, err)
	require.Equal(t, "version 0: ''", queryStatus(t, env).Result.Text)
}

func TestADocumentThatAppendsToItselfStopsAtTheCut(t *testing.T) {
	const rounds = 5
	chunk := strings.Repeat("a line of the plan\n", 1000)
	fake := fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(chunk)} })
	env := newEnv(t, fake)
	_, err := run(t, env, documented("${{ steps.plan.document.text + steps.plan.output.text + '\\n' }}", rounds), nil)
	require.NoError(t, err)
	got := messages(fake)[rounds]
	version, text, _ := strings.Cut(strings.TrimPrefix(got, "Code "), ": ")
	require.Equal(t, fmt.Sprint(rounds), version, "each visit adds words, also past the cut")
	require.Less(t, len(text), 64<<10+100)
	require.True(t, strings.HasSuffix(text, "The text is cut here, because it is longer than 64 KiB."))
}

func TestTheRunListsItsDocumentsAndKeepsTheTextsForTheQuery(t *testing.T) {
	replies := []string{`{"plan": "Step one."}`, `{"plan": "Step two."}`}
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{reply(replies[min(i, 1)])} }))
	_, err := run(t, env, documented(planText, 2), nil)
	require.NoError(t, err)

	v, err := env.QueryWorkflow(engine.StatusQuery)
	require.NoError(t, err)
	var status engine.RunStatus
	require.NoError(t, v.Get(&status))
	require.Len(t, status.Documents, 1)
	got := status.Documents[0]
	require.Equal(t, [3]any{"plan", "Plan", 2}, [3]any{got.Step, got.Name, got.Version})
	require.NotZero(t, got.At)
	require.Empty(t, got.Versions, "the status leaves the texts out")

	v, err = env.QueryWorkflow(engine.DocumentsQuery)
	require.NoError(t, err)
	var docs []engine.RunDocument
	require.NoError(t, v.Get(&docs))
	require.Len(t, docs, 1)
	require.Equal(t, []string{"Step one.", "Step two."}, []string{docs[0].Versions[0].Text, docs[0].Versions[1].Text})
	require.Equal(t, []int{1, 2}, []int{docs[0].Versions[0].Version, docs[0].Versions[1].Version})
}

func TestAnApprovalBeforeTheFirstVersionNamesNoDocument(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"answer": "x"}`)} }))
	g := watchGates(env)
	g.answer(time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	def := planned(10)
	def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, "There's no Plan yet.", g.opened[gateID(1)].Body)
	require.Nil(t, g.opened[gateID(1)].Document, "no version 0")
	status := queryStatus(t, env)
	require.Empty(t, status.Documents, "a document with no version isn't listed")
	require.Len(t, status.Decisions, 1)
	require.Zero(t, status.Decisions[0].Version)
}

func TestAnApprovalNamesTheDocumentItShows(t *testing.T) {
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply(`{"plan": "Step one."}`)} }))
	g := watchGates(env)
	g.answer(time.Hour, 1, engine.Response{Responder: "alice", Approved: true})
	def := planned(10)
	def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText, Read: true}
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.Equal(t, &engine.TaskDocument{Step: "plan", Name: "Plan", Version: 1}, g.opened[gateID(1)].Document)
	decisions := queryStatus(t, env).Decisions
	require.Len(t, decisions, 1)
	require.Equal(t, 1, decisions[0].Version, "the decision is for the version that the approval showed")
}

func TestTheDocumentsAnswerFitsTemporalsLimitForTextThatEscapesBadly(t *testing.T) {
	const rounds = 16
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		plan := fmt.Sprintf("%s version %d", strings.Repeat("<a>&", 15<<10), i)
		return []fakea2a.Stage{reply(fmt.Sprintf(`{"plan": %q}`, plan))}
	})
	env := newEnv(t, fake)
	env.ExecuteWorkflow(engine.RunWorkflowName, engine.RunInput{Definition: documented(planText, rounds), Initiator: "bob"})
	require.NoError(t, env.GetWorkflowError())
	v, err := env.QueryWorkflow(engine.DocumentsQuery)
	require.NoError(t, err)
	var docs []engine.RunDocument
	require.NoError(t, v.Get(&docs))
	encoded, err := json.Marshal(docs)
	require.NoError(t, err)
	require.LessOrEqual(t, len(encoded), engine.MaxDocumentsAnswer)
	versions := docs[0].Versions
	require.NotEmpty(t, versions)
	require.Less(t, len(versions), rounds, "the oldest texts are left out")
	require.Equal(t, rounds, versions[len(versions)-1].Version, "the latest stays")
}
