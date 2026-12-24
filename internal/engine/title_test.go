package engine_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

func TestARunsTitle(t *testing.T) {
	for _, tt := range []struct{ name, template, want string }{
		{"rendered", "#${{ input.n }} ${{ event.type }} by ${{ run.initiator }}", "#12 pull_request.opened by bob"},
		{"one line", "a\n\n b\t${{ input.lines }}", "a b c d"},
		{"cut to 200 characters", "${{ input.long }}", strings.Repeat("é", 199) + "…"},
		{"200 characters", "${{ input.fits }}", strings.Repeat("é", 200)},
		{"empty", "${{ input.empty }}", ""},
		{"none", "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
			var got string
			env.OnUpsertMemo(mock.Anything).Run(func(args mock.Arguments) {
				got = args.Get(0).(map[string]any)[engine.TitleMemoField].(string)
			}).Return(nil).Maybe()
			def := definition(agentStep("a", "Go."))
			def.Title = tt.template
			_, err := run(t, env, def, map[string]any{
				"n": 12, "lines": "c\r\nd", "empty": "\n", "long": strings.Repeat("é", 201), "fits": strings.Repeat("é", 200),
			})
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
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

// An older worker ignores a definition's title, so its history has no version marker.
func TestARunAnOlderWorkerBeganSetsNoTitle(t *testing.T) {
	env := newEnv(t, fakea2a.New(always(fakea2a.Stage{State: completed, Text: "ok"})))
	env.OnGetVersion("title", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
	called := false
	env.OnUpsertMemo(mock.Anything).Run(func(mock.Arguments) { called = true }).Return(nil).Maybe()
	def := definition(agentStep("a", "Go."))
	def.Title = "a title"
	_, err := run(t, env, def, nil)
	require.NoError(t, err)
	require.False(t, called)
}

// A root run and the run it calls each have their own title, while open and after they close.
func TestReadRunReadsTheTitle(t *testing.T) {
	t.Parallel()
	child := callable("child", graph("ok", stage(approvalStep(false), 1, to(ir.End))), "wave")
	child.Title = "PR ${{ input.v }}"
	l := newCallLab(t, succeeds, child)
	l.worker()
	parent := renamed("wave", definition(callStep("change", "child", true, map[string]string{"v": "7"})))
	parent.Title = "wave"
	run := l.start(parent, map[string]any{})
	eventually(t, "the call to start", func() bool { return len(l.calls(run.GetID())) == 1 })
	id := l.calls(run.GetID())[0]
	read := func(id string) engine.RunView {
		v, err := engine.ReadRun(t.Context(), l.Client, id, time.Time{})
		require.NoError(t, err)
		return v
	}
	eventually(t, "the called run's title", func() bool { v := read(id); return v.Title == "PR 7" && v.Workflow == "child" })
	require.Equal(t, "wave", read(run.GetID()).Title)
	require.NoError(t, l.TerminateWorkflow(t.Context(), id, "", "test"))
	require.Equal(t, "PR 7", read(id).Title)
	_ = run.Get(t.Context(), nil)
	require.Equal(t, "wave", read(run.GetID()).Title)
	l.replay(run.GetID())
}
