package engine_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

const (
	review    = "Review pull request #7 and merge it, or comment there if you want changes"
	greenOpen = "Waiting for a green CI and Lint on the newest commit"
)

func pullRequestEvent(id, kind string, data map[string]any) map[string]any {
	return map[string]any{"id": id, "type": kind, "data": data}
}

func pushed(id, sha string) map[string]any {
	return pullRequestEvent(id, "pull_request.synchronize", map[string]any{"pull_request": map[string]any{"head": map[string]any{"sha": sha}}})
}

func checkRun(id, name, sha, conclusion string) map[string]any {
	return pullRequestEvent(id, "workflow_run.completed", map[string]any{"workflow_run": map[string]any{"name": name, "head_sha": sha, "conclusion": conclusion, "html_url": "https://github.com/" + id}})
}

func commented(id, login string) map[string]any {
	return pullRequestEvent(id, "issue_comment.created", map[string]any{"sender": map[string]any{"login": login}, "comment": map[string]any{"body": id, "html_url": "https://github.com/" + id}})
}

// feedbackExample is examples/pull-request-feedback with its plan approved after an hour, and its pull request 7 open
// at the commit s1.
func feedbackExample(t *testing.T) (*mailbox, func() (*runResult, error), func(time.Duration) *engine.RunStatus) {
	t.Helper()
	env := newEnv(t, fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{reply("ok")} }))
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Hour).Return(&engine.Decision{Approved: true}, nil)
	mb := newMailbox(env)
	mb.buffer["o/r:kw/issue-3"] = []map[string]any{pullRequestEvent("opened", "pull_request.opened", map[string]any{
		"repository":   map[string]any{"full_name": "o/r"},
		"pull_request": map[string]any{"number": 7, "merged": false, "head": map[string]any{"sha": "s1", "repo": map[string]any{"full_name": "o/r"}}},
	})}
	start := func() (*runResult, error) {
		return run(t, env, *example(t, "pull-request-feedback"), map[string]any{"issue": 3, "repo": "o/r", "title": "Fix it"})
	}
	return mb, start, func(d time.Duration) *engine.RunStatus { return statusAt(t, env, d) }
}

// TestAWaitsTextsFollowWhatArrived runs examples/pull-request-feedback. The wait says which checks have no green run
// on the newest commit, and asks for the review once none is left, whatever the order of the events and of the visits.
func TestAWaitsTextsFollowWhatArrived(t *testing.T) {
	mb, start, at := feedbackExample(t)
	type moment struct {
		what, now, asks string
		rounds          int
		status          *engine.RunStatus
	}
	var moments []*moment
	clock := 2 * time.Hour
	then := func(what, now, asks string, rounds int, events ...map[string]any) {
		clock += 10 * time.Minute
		for _, ev := range events {
			mb.arrive(clock, "o/r#7", ev)
		}
		moments = append(moments, &moment{what, now, asks, rounds, at(clock + 5*time.Minute)})
	}
	then("nothing came", greenOpen, "", 1)
	then("one check is green", "Waiting for a green CI on the newest commit", "", 1, checkRun("l1", "Lint", "s1", "success"))
	then("the other is green", "", review, 1, checkRun("c1", "CI", "s1", "success"))
	then("a stranger's comment, which the filter refuses", "", review, 1, commented("m0", "mallory"))
	then("a comment that needs no push", "", review, 2, commented("m1", "alice"))
	then("GitHub sends an event again", "", review, 2, checkRun("c1", "CI", "s1", "success"))
	then("a push", greenOpen, "", 2, pushed("p2", "s2"))
	then("a late green run of the old commit", greenOpen, "", 2, checkRun("c1b", "CI", "s1", "success"))
	then("a cancelled run", greenOpen, "", 2, checkRun("c2", "CI", "s2", "cancelled"))
	then("the run again, green", "Waiting for a green Lint on the newest commit", "", 2, checkRun("c2b", "CI", "s2", "success"))
	then("a failed check, and the coder pushes nothing", "Waiting for a green Lint on the newest commit", "", 3, checkRun("l2", "Lint", "s2", "failure"))
	then("the coder's push", greenOpen, "", 3, pushed("p3", "s3"))
	then("the checks in the other order", "Waiting for a green Lint on the newest commit", "", 3, checkRun("c3", "CI", "s3", "success"))
	then("all green again", "", review, 3, checkRun("l3", "Lint", "s3", "skipped"))
	mb.arrive(clock+time.Hour, "o/r#7", pullRequestEvent("merged", "pull_request.closed", map[string]any{"pull_request": map[string]any{"number": 7, "merged": true}}))

	res, err := start()
	require.NoError(t, err)
	require.Equal(t, true, res.Output["merged"])
	for _, m := range moments {
		now := m.status.Current()
		require.NotNil(t, now, m.what)
		require.Equal(t, "feedback", now.Name, m.what)
		require.Equal(t, [2]string{m.now, m.asks}, [2]string{now.Now, now.Asks}, m.what)
		require.Equal(t, m.rounds, now.Times, m.what)
		require.Equal(t, m.asks != "", now.AsksSomeone(), m.what)
	}
	// The wait began to ask in its first visit and in its third, and its second began with the question.
	asked := func(i int) bool { return moments[i].status.Current().Asked != nil }
	require.Equal(t, []bool{true, false, true}, []bool{asked(2), asked(4), asked(13)})
}

// TestAMergeEndsAWaitWhoseChecksNeverReport. Until then the wait names the checks that it has no result of.
func TestAMergeEndsAWaitWhoseChecksNeverReport(t *testing.T) {
	mb, start, at := feedbackExample(t)
	late := at(200 * time.Hour)
	mb.arrive(201*time.Hour, "o/r#7", pullRequestEvent("merged", "pull_request.closed", map[string]any{"pull_request": map[string]any{"number": 7, "merged": true}}))
	res, err := start()
	require.NoError(t, err)
	require.Equal(t, true, res.Output["merged"])
	require.Equal(t, greenOpen, late.Current().Now)
	require.Empty(t, late.Current().Asks)
}

// TestAWaitsTextThatFailsLosesNoEvent. The thread shows the description, and the wait takes its events as before.
func TestAWaitsTextThatFailsLosesNoEvent(t *testing.T) {
	for name, tt := range map[string]struct{ now, asks, wantNow, wantAsks string }{
		"now fails":          {"${{ arrived[5].id }}", "Look at it", "", "Look at it"},
		"asks fails":         {"", "${{ arrived[5].id }}", "", ""},
		"both fail":          {"${{ arrived[5].id }}", "${{ arrived.nope }}", "", ""},
		"now hides asks":     {"${{ string(arrived.size()) }} came", "Look at it", "1 came", ""},
		"an empty now":       {"${{ arrived.size() > 0 ? '' : 'Nothing came' }}", "Look at ${{ arrived[0].id }}", "", "Look at e1"},
		"now without a hole": {"Waiting", "Look at it", "Waiting", ""},
	} {
		t.Run(name, func(t *testing.T) {
			env := newEnv(t, crew())
			mb := newMailbox(env)
			def := feedback("event.id == 'merged'", 5)
			w := def.Stages[0].WaitEvent
			w.Now, w.Asks, w.Live = tt.now, tt.asks, true
			mb.arrive(time.Minute, "7", comment("e1"))
			waiting := statusAt(t, env, 30*time.Minute)
			mb.arrive(time.Hour, "7", comment("merged"))
			res, err := run(t, env, def, nil)
			require.NoError(t, err)
			require.Equal(t, [2]string{tt.wantNow, tt.wantAsks}, [2]string{waiting.Current().Now, waiting.Current().Asks})
			require.Equal(t, "merged", eventID(res, "feedback"))
		})
	}
}
