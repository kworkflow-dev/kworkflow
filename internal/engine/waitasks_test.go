package engine_test

import (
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
// do, however the list is ordered. The third round takes the long way again.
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
	at("review pending x2", "note skipped", "checks succeeded x1 2+0/2", "open succeeded x1", "fix running x3 after review succeeded")
	at("review pending x2", "note skipped", "checks succeeded x1 2+0/2", "open running x2", "fix succeeded x3 after review succeeded")
	at("review running x3", "note skipped", "checks succeeded x2 2+0/2", "open succeeded x2", "fix succeeded x3 after review succeeded")
}

// TestARunThatEndsBeforeItsLaterSteps ran them in an earlier round.
func TestARunThatEndsBeforeItsLaterSteps(t *testing.T) {
	def := graph("fix",
		stage(agentStep("fix", "Fix."), 9, when("steps.fix.visits == 2", ir.End), to("review")),
		stage(agentStep("review", "Review."), 9, to("fix")),
	)
	env := newEnv(t, okAgent())
	_, err := run(t, env, def, map[string]any{})
	require.NoError(t, err)
	wantRows(t, queryStatus(t, env), "fix succeeded x2 after review succeeded", "review succeeded x1")
}
