package slackbridge

import (
	"fmt"
	"strings"
	"testing"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// kw is the answer to a person of team who writes /kw text.
func kw(t *testing.T, b *Bridge, fs *fakeSlack, team, user, text string) string {
	t.Helper()
	b.HandleCommand(t.Context(), slack.SlashCommand{TeamID: team, UserID: user, Text: text, Command: "/kw", TriggerID: "trigger", ResponseURL: fs.URL + "/response"})
	replies := fs.CommandReplies()
	require.NotEmpty(t, replies)
	return replies[len(replies)-1]
}

func TestRunsListsCalledRunsLast(t *testing.T) {
	s, b, fs, _ := newStub(t)
	runs := func(called int, truncated bool) []string {
		s.update(func() {
			s.list, s.truncated = nil, truncated
			for i := range called {
				s.list = append(s.list, inbox.RunItem{ID: fmt.Sprintf("run/team-a/change/call%d", i), Parent: "run/team-a/wave/1", Status: engine.ExecutionRunning, Start: "now"})
			}
			s.list = append(s.list, inbox.RunItem{ID: "run/team-a/wave/1", Status: engine.ExecutionRunning, Start: "now"}, inbox.RunItem{ID: "run/team-a/other/1", Status: engine.ExecutionRunning, Start: "now"})
		})
		return strings.Split(kw(t, b, fs, "T1", "UALICE", "runs"), "\n")
	}
	got := runs(50, false)
	require.Len(t, got, 21)
	require.Equal(t, []string{
		"52 runs, newest first, with the 50 that another run called at the end:",
		"`run/team-a/wave/1` running, started now",
		"`run/team-a/other/1` running, started now",
		"`run/team-a/change/call0` running, started now",
	}, got[:4])
	require.Equal(t, "2 runs, newest first:", runs(0, false)[0])
	require.Equal(t, "At least 52 runs, newest first, with the 50 or more that another run called at the end:", runs(50, true)[0])
}

// TestACommandStartsOneRun sends one command twice, as Slack does when it lost the acknowledgement. The answer says
// where the run shows.
func TestACommandStartsOneRun(t *testing.T) {
	for place, want := range map[ir.Place]string{
		"":                 "Started run `ID`.",
		ir.PlaceWhenNeeded: "Started run `ID`. It gets a thread only if it needs a person or fails.",
		ir.PlaceNone:       "Started run `ID`. It gets no thread. If it needs a person, the task is in the inbox.",
	} {
		s, b, fs, _ := newStub(t)
		s.requests, s.place = map[string][]inbox.RequestItem{"alice": {{Workflow: "w"}}}, place
		got := kw(t, b, fs, "T1", "UALICE", `start team-a/w {"issue": "a &lt; b"}`)
		require.Len(t, s.starts, 1)
		for id, body := range s.starts {
			require.Equal(t, want, strings.Replace(got, id, "ID", 1))
			require.Equal(t, map[string]any{"issue": "a < b"}, body.Input)
			require.Contains(t, kw(t, b, fs, "T1", "UALICE", `start team-a/w {"issue": "a &lt; b"}`), id)
		}
		require.Len(t, s.starts, 1)
	}
}

func TestACommandThatStartsNothing(t *testing.T) {
	s, b, fs, _ := newStub(t)
	for _, text := range []string{"start", "start w", "start team-a/w/runs", "start ../runs", "help"} {
		require.Contains(t, kw(t, b, fs, "T1", "UALICE", text), "Usage", text)
	}
	require.Contains(t, kw(t, b, fs, "T1", "UEVE", "start team-a/w"), "can't match your Slack account")
	require.Contains(t, kw(t, b, fs, "T9", "UALICE", "start team-a/w"), "can't match your Slack account", "alice's ID in another workspace")
	require.Empty(t, s.starts)
}
