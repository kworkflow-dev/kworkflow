package engine_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

func reporting(step ir.Step, report string) ir.Step {
	step.Report = report
	return step
}

func says(text string) *fakea2a.Server {
	return fakea2a.New(always(fakea2a.Stage{State: completed, Text: text}))
}

func TestAStepsReport(t *testing.T) {
	for name, tt := range map[string]struct{ says, report, want string }{
		"the reply":               {"I fixed it.", "${{ steps.a.output.text }}", "I fixed it."},
		"words around the data":   {`{"n": 2}`, "${{ steps.a.output.data.n }} findings in ${{ input.repo }}", "2 findings in o/r"},
		"one line":                {"Done.\n\n@alice approved.\u202e", "${{ steps.a.output.text }}", "Done. @alice approved."},
		"cut to 500 characters":   {strings.Repeat("é", 501), "${{ steps.a.output.text }}", strings.Repeat("é", 499) + "…"},
		"nothing worth reporting": {"ok", "${{ steps.a.output.text == 'ok' ? '' : 'odd' }}", ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, says(tt.says))
			_, err := run(t, env, definition(reporting(agentStep("a", "Go."), tt.report)), map[string]any{"repo": "o/r"})
			require.NoError(t, err)
			require.Equal(t, tt.want, queryStatus(t, env).Steps[0].Report)
		})
	}
}

func TestABadReportDoesNotFailTheRun(t *testing.T) {
	env := newEnv(t, okAgent())
	def := definition(reporting(agentStep("a", "Go."), "${{ steps.a.output.data.missing }}"))
	def.Result = &ir.Result{Text: "${{ input.missing }}", Links: []ir.Link{{Text: "Open", URL: "${{ input.missing }}"}, {Text: "View", URL: "https://example.com/"}}}
	_, err := run(t, env, def, map[string]any{})
	require.NoError(t, err)
	got := queryStatus(t, env)
	require.Empty(t, got.Steps[0].Report)
	require.Equal(t, &ir.Result{Links: []ir.Link{{Text: "View", URL: "https://example.com/"}}}, got.Result, "one bad template takes nothing else away")
}

// A run that goes back has the report of the step it came from, and no other from the last round.
// A skipped visit leaves the last report.
func TestReportsFollowTheRounds(t *testing.T) {
	implement := reporting(agentStep("implement", "Go."), "try ${{ steps.implement.visits }}")
	implement.If = "steps.implement.visits < 3"
	def := graph("implement",
		stage(implement, 3, when("steps.implement.visits < 3", "ok"), to(ir.End)),
		stage(reporting(approvalStep(true), "no: ${{ steps.ok.output.reason }}"), 3, to("implement")),
	)
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 1 {
			return []fakea2a.Stage{{State: working, Polls: 4}, {State: completed, Text: "ok"}}
		}
		return []fakea2a.Stage{{State: completed, Text: "ok"}}
	}))
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Responder: "alice", Reason: "too long"}, nil)
	var second engine.RunStatus
	env.RegisterDelayedCallback(func() { second = queryStatus(t, env) }, time.Hour+5*time.Second)
	_, err := run(t, env, def, map[string]any{"v": "1"})
	require.NoError(t, err)
	back := &engine.Return{From: "ok", Status: engine.StatusRejected, Report: "no: too long"}
	wantRows(t, second, "implement running x2 after ok rejected", "ok pending x1")
	require.Equal(t, back, second.Steps[0].Back)
	require.Empty(t, second.Steps[0].Report+second.Steps[1].Report)
	got := queryStatus(t, env)
	wantRows(t, got, "implement skipped x2 after ok rejected", "ok rejected x2")
	require.Equal(t, "try 2", got.Steps[0].Report)
}

// Each run ends another way, and says what it leaves.
func TestEveryEndHasItsResult(t *testing.T) {
	const text = "implement ${{ steps.implement.status }}, ok ${{ steps.ok.status }}, later ${{ steps.later.status }}"
	implement := agentStep("implement", "Go.")
	for name, tt := range map[string]struct {
		agent    fakea2a.Stage
		decision engine.Decision
		cancel   bool
		want     string
		fails    bool
	}{
		"done":     {fakea2a.Stage{State: completed, Text: "ok"}, engine.Decision{Approved: true}, false, "implement succeeded, ok succeeded, later succeeded", false},
		"failed":   {fakea2a.Stage{State: failed}, engine.Decision{}, false, "implement failed, ok pending, later pending", true},
		"rejected": {fakea2a.Stage{State: completed, Text: "ok"}, engine.Decision{}, false, "implement succeeded, ok rejected, later pending", true},
		"canceled": {fakea2a.Stage{State: completed, Text: "ok"}, engine.Decision{Approved: true}, true, "implement succeeded, ok succeeded, later canceled", true},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(tt.agent)))
			env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&tt.decision, nil)
			if tt.cancel {
				env.RegisterDelayedCallback(env.CancelWorkflow, time.Minute)
			}
			def := definition(implement, approvalStep(false), agentStep("later", "Go."))
			def.Result = &ir.Result{Text: text, Quote: "implement", Links: []ir.Link{{Text: "View the pull request", URL: "https://github.com/${{ input.repo }}/pull/4"}}}
			_, err := run(t, env, def, map[string]any{"repo": "o/r", "v": "1"})
			require.Equal(t, tt.fails, err != nil, "%v", err)
			require.Equal(t, &ir.Result{Text: tt.want, Quote: "implement", Links: []ir.Link{{Text: "View the pull request", URL: "https://github.com/o/r/pull/4"}}}, queryStatus(t, env).Result)
		})
	}
}

func TestALinksAddress(t *testing.T) {
	for in, want := range map[string]string{
		"https://github.com/o/r/pull/4?a=b#c":            "https://github.com/o/r/pull/4?a=b#c",
		" HTTP://ci.example:8080/x y\n":                  "http://ci.example:8080/x%20y",
		"https://example.com/é\u202e":                    "https://example.com/%C3%A9",
		"":                                               "",
		"javascript:alert(1)":                            "",
		"slack://channel?id=C1":                          "",
		"/o/r/pull/4":                                    "",
		"//evil.example/":                                "",
		"https:evil.example":                             "",
		"https://":                                       "",
		"https://github.com@evil.example/":               "",
		`https://evil.example\@github.com/`:              "",
		"https://gіthub.com/":                            "",
		"https://github.com%2eevil.example/":             "",
		"https://evil.example<|github.com>/":             "",
		"https://x.example/" + strings.Repeat("a", 1000): "",
	} {
		got, err := engine.Address(in)
		require.Equal(t, want, got, in)
		require.Equal(t, want == "" && in != "", err != nil, in)
	}
}

// A called agent may read a run's status, and not what its texts quote.
func TestAStatusWithoutQuotes(t *testing.T) {
	const secret = "secret"
	s := engine.RunStatus{Title: secret, Workflow: "w", Result: &ir.Result{Text: secret}, Steps: []engine.StepState{
		{Name: "a", Report: secret, Back: &engine.Return{From: "b", Status: engine.StatusFailed, Failed: 1, Of: 2, Report: secret}}, {Name: "b"}}}
	require.Equal(t, engine.RunStatus{Workflow: "w", Steps: []engine.StepState{{Name: "a", Back: &engine.Return{From: "b", Status: engine.StatusFailed, Failed: 1, Of: 2}}, {Name: "b"}}}, s.WithoutQuotes())
	require.Equal(t, secret, s.Steps[0].Back.Report, "the status itself is as it was")
}
