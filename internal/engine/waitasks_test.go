package engine_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// TestAWaitSaysWhatAPersonCanDo each time that it begins, or nothing when its text is empty or fails.
func TestAWaitSaysWhatAPersonCanDo(t *testing.T) {
	for name, tt := range map[string]struct{ asks, first, second string }{
		"each visit":        {"Look at ${{ steps.feedback.visits == 1 ? 'it' : 'the new one' }}", "Look at it", "Look at the new one"},
		"one line":          {"Look\n<!here>\u202e  at it", "Look <!here> at it", "Look <!here> at it"},
		"a long one":        {strings.Repeat("é", 130), strings.Repeat("é", 119) + "…", strings.Repeat("é", 119) + "…"},
		"null":              {"${{ input.none }}", "", ""},
		"it fails":          {"${{ input.nope }}", "", ""},
		"a wait without it": {"", "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, crew())
			mb := newMailbox(env)
			def := feedback("", 5)
			def.Stages[0].WaitEvent.Asks = tt.asks
			first, second := statusAt(t, env, 30*time.Second), statusAt(t, env, 30*time.Minute)
			mb.arrive(time.Minute, "7", comment("e1"))
			mb.arrive(time.Hour, "7", comment("merged"))
			_, err := run(t, env, def, map[string]any{"none": nil})
			require.NoError(t, err)
			require.Equal(t, tt.first, first.Current().Asks)
			require.Equal(t, tt.second, second.Current().Asks)
			require.Equal(t, tt.first != "", first.Current().AsksSomeone())
			require.Equal(t, engine.StatusSucceeded, queryStatus(t, env).Steps[0].Status)
		})
	}
}

// TestARoundThatTakesAShorterWay goes past steps of the round before. They stay as they were, and aren't still to
// do, however the list is ordered. In the third round they are to do again.
func TestARoundThatTakesAShorterWay(t *testing.T) {
	checks := parallelStep(true, []ir.Step{agentStep("lint", "Lint.")}, []ir.Step{agentStep("test", "Test.")})
	skipped := agentStep("note", "Note.")
	skipped.If = "false"
	def := graph("fix",
		stage(agentStep("fix", "Fix."), 9, when("steps.fix.visits == 2", "review"), to("open")),
		stage(agentStep("open", "Open."), 9, to("checks")),
		stage(checks, 9, to("note")),
		stage(skipped, 9, to("review")),
		stage(agentStep("review", "Review."), 9, when("steps.review.visits < 4", "fix"), to(ir.End)),
	)
	def.Checklist = []string{"review", "note", "checks", "open", "fix"}
	env := newEnv(t, okAgent())
	var seen [][]string
	env.SetOnChildWorkflowStartedListener(func(*workflow.Info, workflow.Context, converter.EncodedValues) {
		seen = append(seen, rows(queryStatus(t, env)))
	})
	_, err := run(t, env, def, map[string]any{})
	require.NoError(t, err)
	at := func(want ...string) { require.Contains(t, seen, want) }
	at("review pending x1", "note pending", "checks pending x1", "open pending x1", "fix running x2 after review succeeded")
	at("review running x2", "note skipped", "checks succeeded x1 2+0/2", "open succeeded x1", "fix succeeded x2 after review succeeded")
	at("review pending x2", "note pending", "checks pending x1", "open pending x1", "fix running x3 after review succeeded")
	at("review pending x2", "note pending", "checks pending x1", "open running x2", "fix succeeded x3 after review succeeded")
	at("review running x3", "note skipped", "checks succeeded x2 2+0/2", "open succeeded x2", "fix succeeded x3 after review succeeded")
}

// TestARunThatEndsBeforeItsLaterSteps ran them in an earlier round. It says how they ended there, however it ends,
// and also when its last round took another way.
func TestARunThatEndsBeforeItsLaterSteps(t *testing.T) {
	fails := feedback("", 5).Stages[0]
	fails.Name, fails.Next = "other", []ir.Transition{to(ir.End)}
	for name, tt := range map[string]struct {
		next   string
		failed bool
		want   []string
	}{
		"it ends well":       {ir.End, false, []string{"fix succeeded x2 after review succeeded", "review succeeded x1", "other pending"}},
		"a new branch fails": {"other", true, []string{"fix succeeded x2 after review succeeded", "other timed_out x1", "review succeeded x1"}},
	} {
		t.Run(name, func(t *testing.T) {
			def := graph("fix",
				stage(agentStep("fix", "Fix."), 9, when("steps.fix.visits == 2", tt.next), to("review")),
				stage(agentStep("review", "Review."), 9, to("fix")),
				fails,
			)
			env := newEnv(t, okAgent())
			newMailbox(env)
			_, err := run(t, env, def, map[string]any{})
			require.Equal(t, tt.failed, err != nil, err)
			wantRows(t, queryStatus(t, env), tt.want...)
		})
	}
}

// TestAWaitThatAskedAndGaveUp counts as the reason why the run went back. One that asked nobody doesn't.
func TestAWaitThatAskedAndGaveUp(t *testing.T) {
	for asks, want := range map[string]string{"Review it": "code succeeded x2 after feedback timed_out", "": "code succeeded x2"} {
		env := newEnv(t, crew())
		newMailbox(env)
		def := graph("code", stage(agentStep("code", "Go."), 9, when("steps.code.visits == 2", ir.End), to("feedback")), feedback("", 5).Stages[0])
		def.Stages[1].WaitEvent.Asks, def.Stages[1].WaitEvent.ContinueOnTimeout, def.Stages[1].Next = asks, true, []ir.Transition{to("code")}
		_, err := run(t, env, def, map[string]any{})
		require.NoError(t, err)
		require.Equal(t, want, rows(queryStatus(t, env))[0])
	}
}

// TestEarlierVisitsAreBounded and each of them is there once, also one that a later round went past.
func TestEarlierVisitsAreBounded(t *testing.T) {
	fix := agentStep("fix", "Fix.")
	fix.Report = "${{ 'round ' + string(steps.fix.visits) }}"
	open := agentStep("open", "Open.")
	open.Report = "opened"
	def := graph("fix",
		stage(fix, 14, when("steps.fix.visits == 1", "open"), to("review")),
		stage(open, 14, to("review")),
		stage(agentStep("review", "Review."), 14, when("steps.review.visits < 13", "fix"), to(ir.End)),
	)
	earlier := func(rounds int) (out []string) {
		env := newEnv(t, okAgent())
		def.Stages[2].Next[0].When = fmt.Sprintf("steps.review.visits < %d", rounds)
		_, err := run(t, env, def, map[string]any{})
		require.NoError(t, err)
		for _, s := range queryStatus(t, env).Earlier {
			out = append(out, s.Visit()+" "+s.Report)
		}
		return out
	}
	require.Empty(t, earlier(1))
	require.Equal(t, []string{"fix/1 round 1", "open/1 opened", "fix/2 round 2", "fix/3 round 3"}, earlier(4))
	long := earlier(13)
	require.Len(t, long, 10)
	require.Equal(t, "fix/12 round 12", long[9])
}
