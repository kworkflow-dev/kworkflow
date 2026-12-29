package engine_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func TestARunsTitle(t *testing.T) {
	for _, tt := range []struct{ name, template, want string }{
		{"rendered", "#${{ input.n }} ${{ event.type }} by ${{ run.initiator }}", "#12 pull_request.opened by bob"},
		{"one line", "a\n\n b\t${{ input.lines }}", "a b c d"},
		{"no invisible characters", "${{ input.hidden }}", "ok gnp.exe zerowidth"},
		{"cut to 200 characters", "${{ input.long }}", strings.Repeat("é", 199) + "…"},
		{"200 characters", "${{ input.fits }}", strings.Repeat("é", 200)},
		{"empty", "${{ input.empty }}", ""},
		{"fails", "${{ input.missing }}", ""},
		{"none", "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
			def := definition(agentStep("a", "Go."))
			def.Title = tt.template
			_, err := run(t, env, def, map[string]any{
				"n": 12, "lines": "c\r\nd", "hidden": "ok\u202e gnp.exe zero\u200bwidth\u2066", "empty": "\u200b\n",
				"long": strings.Repeat("é", 201), "fits": strings.Repeat("é", 200),
			})
			require.NoError(t, err)
			require.Equal(t, tt.want, queryStatus(t, env).Title)
		})
	}
}

func TestABadTitleDoesNotFailTheRun(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	def := definition(agentStep("a", "Go."))
	def.Title = "${{ input.missing }}"
	res, err := run(t, env, def, map[string]any{})
	require.NoError(t, err)
	require.Contains(t, res.Steps, "a")
}

// An open run that is in a step has its title, and so has one that it called.
func TestReadRunReadsTheTitle(t *testing.T) {
	t.Parallel()
	child := callable("child", graph("ok", stage(approvalStep(false), 1, to(ir.End))), "wave")
	child.Title = "PR ${{ input.v }}"
	l := newCallLab(t, succeeds, child)
	l.worker()
	parent := renamed("wave", definition(callStep("change", "child", true, map[string]string{"v": "7"})))
	parent.Title = "wave"
	run := l.start(parent, map[string]any{})
	read := func(id string) engine.RunView {
		v, err := engine.ReadRun(t.Context(), l.Client, id, time.Time{})
		require.NoError(t, err)
		return v
	}
	titled := func(id, title string) {
		var v engine.RunView
		eventually(t, "the first step of "+id, func() bool { v = read(id); return v.Current() != nil })
		require.Equal(t, title, v.Title)
	}
	titled(run.GetID(), "wave")
	eventually(t, "the call to start", func() bool { return len(l.calls(run.GetID())) == 1 })
	called := l.calls(run.GetID())[0]
	titled(called, "PR 7")
	require.Equal(t, "child", read(called).Workflow)
	require.NoError(t, l.TerminateWorkflow(t.Context(), called, "", "test"))
	_ = run.Get(t.Context(), nil)
	l.replay(run.GetID())
}

func about(text string, reads ...string) *ir.About { return &ir.About{Text: text, Reads: reads} }

func TestWhatARunIsAbout(t *testing.T) {
	const read = "${{ steps.a.output.text }}"
	broken := agentStep("b", "Fail.")
	skipped := agentStep("a", "Go.")
	skipped.If = "false"
	for name, tt := range map[string]struct {
		about *ir.About
		steps []ir.Step
		want  string
	}{
		"its lines":             {about("**#${{ input.n }}**\n\n"+read, "a"), []ir.Step{agentStep("a", "Go.")}, "**#12**\n\nok"},
		"no step":               {about("Issue ${{ input.n }}"), []ir.Step{agentStep("a", "Go.")}, "Issue 12"},
		"a skipped step":        {about("It says "+read, "a"), []ir.Step{skipped}, ""},
		"a failed branch":       {about("It says ${{ steps.b.output.text }}", "b"), []ir.Step{parallelStep(true, []ir.Step{broken})}, ""},
		"a branch":              {about(read, "a"), []ir.Step{parallelStep(true, []ir.Step{agentStep("a", "Go.")}, []ir.Step{broken})}, "ok"},
		"one of two steps":      {about(read+"${{ steps.b.status == 'succeeded' ? ' and more' : '' }}", "a", "b"), []ir.Step{agentStep("a", "Go."), parallelStep(true, []ir.Step{broken})}, "ok"},
		"a later step fails it": {about(read+"${{ steps.c.status == 'succeeded' ? steps.c.output.data.missing : 1 }}", "a", "c"), []ir.Step{agentStep("a", "Go."), agentStep("c", "Go.")}, "ok1"},
		"an expression fails":   {about("${{ steps.a.output.data.missing }}", "a"), []ir.Step{agentStep("a", "Go.")}, ""},
		"null":                  {about("${{ input.none }}"), []ir.Step{agentStep("a", "Go.")}, ""},
		"invisible characters":  {about("a\u202eb\u200b", "a"), []ir.Step{agentStep("a", "Go.")}, "ab"},
		"500 characters":        {about(strings.Repeat("é", 500), "a"), []ir.Step{agentStep("a", "Go.")}, strings.Repeat("é", 500)},
		"more":                  {about(strings.Repeat("é", 501), "a"), []ir.Step{agentStep("a", "Go.")}, strings.Repeat("é", 344) + " …"},
		"a Workflow without it": {nil, []ir.Step{agentStep("a", "Go.")}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			fake := fakea2a.New(nil)
			fake.PlanText = func(text string) []fakea2a.Stage {
				if strings.HasPrefix(text, "Fail.") {
					return []fakea2a.Stage{{State: failed}}
				}
				return []fakea2a.Stage{{State: completed, Text: "ok"}}
			}
			env := newEnv(t, fake)
			def := definition(tt.steps...)
			def.About = tt.about
			_, err := run(t, env, def, map[string]any{"n": 12, "none": nil})
			require.NoError(t, err)
			require.Equal(t, tt.want, queryStatus(t, env).About)
		})
	}
}

// The stage runs four times, and its second reply is empty.
func TestWhatARunIsAboutFollowsTheRounds(t *testing.T) {
	texts := []string{"one", "", "three", "four"}
	env := newEnv(t, fakea2a.New(func(i int) []fakea2a.Stage { return []fakea2a.Stage{{State: completed, Text: texts[i]}} }))
	var got []string
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Return(func(workflow.Context, engine.TaskInput) (*engine.Decision, error) {
		got = append(got, queryStatus(t, env).About)
		return &engine.Decision{Approved: true}, nil
	})
	def := graph("a", stage(agentStep("a", "Go."), 4, to("ok")), stage(approvalStep(false), 4, when("steps.a.visits < 4", "a"), to(ir.End)))
	def.About = about("${{ steps.a.output.text }}", "a")
	_, err := run(t, env, def, map[string]any{"v": "1"})
	require.NoError(t, err)
	require.Equal(t, []string{"one", "one", "three", "four"}, got)
}

// The text shows while the next step waits, and a replay issues the same commands.
func TestAnOpenRunSaysWhatItIsAbout(t *testing.T) {
	t.Parallel()
	l := newCallLab(t, succeeds)
	l.worker()
	def := definition(agentStep("a", "PR 1"), approvalStep(false))
	def.About = about("It says ${{ steps.a.status }}.", "a")
	run := l.start(def, map[string]any{"v": "1"})
	eventually(t, "the approval", func() bool {
		v, err := engine.ReadRun(t.Context(), l.Client, run.GetID(), time.Time{})
		require.NoError(t, err)
		if now := v.Current(); now == nil || now.Name != "ok" {
			return false
		}
		require.Equal(t, "It says succeeded.", v.About)
		return true
	})
	require.NoError(t, l.TerminateWorkflow(t.Context(), run.GetID(), "", "test"))
	_ = run.Get(t.Context(), nil)
	l.replay(run.GetID())
}
