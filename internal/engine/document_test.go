package engine_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const planText = "${{ steps.plan.output.data.?plan.orValue('') }}"

// documented is a run whose planner replies with each of replies in turn, and then the coder reads the
// document. text is the document's template.
func documented(text string, rounds int) ir.Definition {
	plan := agentStep("plan", "Plan it.")
	plan.Document = &ir.Document{Name: "Plan", Text: text}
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
			def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText}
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
	def.Stages[0].Document = &ir.Document{Name: "Plan", Text: planText}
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
