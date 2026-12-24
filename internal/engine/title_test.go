package engine_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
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
			v, err := env.QueryWorkflow(engine.StatusQuery)
			require.NoError(t, err)
			var got engine.RunStatus
			require.NoError(t, v.Get(&got))
			require.Equal(t, tt.want, got.Title)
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
		eventually(t, "the first step of "+id, func() bool { v = read(id); return v.Step+v.Stage != "" })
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
