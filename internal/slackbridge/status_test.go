package slackbridge

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// clocked gives b's statuses a clock that moves only when the test calls the returned func.
func clocked(b *Bridge) (pass func(time.Duration)) {
	now := time.Now()
	b.statuses.now = func() time.Time { return now }
	return func(d time.Duration) { now = now.Add(d) }
}

// atWork is an open graph run whose agent works in its nth visit of stage.
func atWork(stage string, visit int, skipped ...engine.Skip) inbox.RunDetail {
	d := atStage(stage, ir.KindAgent, visit)
	d.Working, d.Skipped = true, skipped
	return d
}

// statusStub is newStub with one run, and see, which polls while the run is as d and makes the
// status calls that are due.
func statusStub(t *testing.T) (b *Bridge, fs *fakeSlack, pass func(time.Duration), see func(d inbox.RunDetail)) {
	s, b, fs, _ := newStub(t)
	s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}} })
	return b, fs, clocked(b), func(d inbox.RunDetail) {
		s.update(func() { s.details[stubRun] = d })
		b.pollOnce(t.Context())
		b.statuses.settle(t.Context())
	}
}

const implementing = "is working: implement"

// TestAThreadSaysWhatItWorksOn starts a run whose plan is skipped, follows it to its end, and
// wants a status exactly while an agent works.
func TestAThreadSaysWhatItWorksOn(t *testing.T) {
	_, fs, _, see := statusStub(t)
	skip := engine.Skip{Step: "plan", Visit: 1}
	end := closedAt(time.Now())
	paused := atWork("implement", 1, skip)
	paused.Working, paused.Tasks = false, []inbox.TaskItem{approval("task/1", "Which one?")}
	hidden := atWork("implement", 1, skip)
	hidden.Working = false
	fanOut := atStage("checks", ir.KindParallel, 1)
	fanOut.Working = true
	for _, step := range []struct {
		name string
		run  inbox.RunDetail
		want []string
	}{
		{"an agent works", atWork("implement", 1, skip), []string{implementing}},
		{"it asks a person", paused, nil},
		{"it works on", atWork("implement", 1, skip), []string{implementing}},
		{"it asks someone the channel can't see", hidden, nil},
		{"agents work in a parallel", fanOut, []string{"is working: checks"}},
		{"the run waits for an event", atStage("ci", ir.KindWaitEvent, 1), nil},
		{"it works again", atWork("implement", 2, skip), []string{implementing}},
		{"it waits for a decision", atStage("approve", ir.KindApproval, 1, approval("task/2", "Ship?")), nil},
		{"it works a third time", atWork("implement", 3, skip), []string{implementing}},
		{"it ends", end, nil},
	} {
		see(step.run)
		require.ElementsMatch(t, step.want, fs.shownStatuses(), step.name)
	}
	require.Equal(t, []string{"Skipped *plan*.", "Now: *implement*."}, visible(fs)[:2])
}

// TestAStatusOutlastsSlacksTimeout polls for ten minutes of an agent's work, and wants no two
// calls two minutes apart. A failed one is tried again in time.
func TestAStatusOutlastsSlacksTimeout(t *testing.T) {
	b, fs, pass, see := statusStub(t)
	since, broken := time.Duration(0), false
	for tick := range 120 {
		// Slack fails for 40 seconds, starting before the refresh that is due after 5 minutes.
		broken = tick >= 58 && tick < 66
		fs.refuse(func(p post) bool { return broken && p.method == setStatus })
		before := fs.calledStatus()
		see(atWork("implement", 1))
		if fs.calledStatus() > before {
			since = 0
		}
		require.Less(t, since, statusLasts)
		pass(5 * time.Second)
		since += 5 * time.Second
	}
	require.LessOrEqual(t, fs.calledStatus(), 14, "a refresh a minute, and one after the first post")
	require.Equal(t, []string{implementing}, fs.shownStatuses())
	require.Zero(t, b.statuses.threads[talkKey("C1", bridgeThreads(fs)[0].ts)].fails)
}

// TestAPostKeepsTheStatus posts in the thread of an agent at work. Slack takes the status away,
// and the bridge sets it again.
func TestAPostKeepsTheStatus(t *testing.T) {
	_, fs, _, see := statusStub(t)
	see(atWork("implement", 1))
	see(atWork("review", 1))
	require.Equal(t, []string{"is working: review"}, fs.shownStatuses())
	require.Contains(t, visible(fs), "Now: *review*.")
}

// TestAStatusEndsWhenTheInboxIsGone fails each read of the run while its agent works. The
// bridge can't tell how the run goes on, so it takes the status away.
func TestAStatusEndsWhenTheInboxIsGone(t *testing.T) {
	b, fs, pass, see := statusStub(t)
	see(atWork("implement", 1))
	wrapInbox(t, b, func(_ *http.Request) int { return http.StatusServiceUnavailable })
	b.pollOnce(t.Context())
	b.statuses.settle(t.Context())
	require.Equal(t, []string{implementing}, fs.shownStatuses(), "one failed read is no reason")
	pass(b.statuses.lease)
	b.pollOnce(t.Context())
	b.statuses.settle(t.Context())
	require.Empty(t, fs.shownStatuses())
	require.Empty(t, b.statuses.threads)
}

// TestAStuckStatusHoldsUpNothing hangs a status call while the run reaches an approval and a
// person clicks. Slack takes the status only after the post that would have cleared it, so the
// bridge clears it.
func TestAStuckStatusHoldsUpNothing(t *testing.T) {
	s, b, fs, _ := newStub(t)
	stuck, release := make(chan struct{}), make(chan struct{})
	hang := true
	fs.stuckStatus = func() {
		if hang {
			hang = false
			close(stuck)
			<-release
		}
	}
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atWork("implement", 1)
	})
	b.pollOnce(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- b.statuses.run(ctx) }()
	<-stuck

	s.update(func() {
		s.details[stubRun] = atStage("approve_plan", ir.KindApproval, 1, approval(gateTask(1), "Plan A"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "Plan A")
	require.Equal(t, []string{"Now: *implement*.", "*Plan A* <@UALICE> approved."}, visible(fs))
	close(release)
	require.Eventually(t, func() bool { return fs.calledStatus() == 2 && len(fs.shownStatuses()) == 0 }, testutil.Scale(10*time.Second), time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

// TestAStatusThatCrossesAnotherChange has the bridge post, or the work end, during the status
// call. Slack may have shown the status before or after that, so the bridge calls again.
func TestAStatusThatCrossesAnotherChange(t *testing.T) {
	for name, tt := range map[string]struct {
		change func(b *Bridge, th *thread)
		want   []string
	}{
		"a post":       {func(b *Bridge, th *thread) { b.statuses.posted(t.Context(), th) }, []string{implementing}},
		"the work end": {func(b *Bridge, th *thread) { b.statuses.want(t.Context(), th, "") }, nil},
	} {
		t.Run(name, func(t *testing.T) {
			_, b, fs, _ := newStub(t)
			clocked(b)
			th := newThread(stubRun, "C1", "1700000000.000001")
			fs.stuckStatus = func() {
				fs.stuckStatus = nil
				tt.change(b, th)
			}
			b.statuses.want(t.Context(), th, implementing)
			b.statuses.settle(t.Context())
			require.Equal(t, 2, fs.calledStatus())
			require.ElementsMatch(t, tt.want, fs.shownStatuses())
		})
	}
}

// TestARefusedStatus refuses every status call. The thread has its messages, and the bridge
// calls ever less often.
func TestARefusedStatus(t *testing.T) {
	_, fs, pass, see := statusStub(t)
	tries := 0
	fs.refuse(func(p post) bool {
		if p.method == setStatus {
			tries++
		}
		return p.method == setStatus
	})
	for range 12 * 60 {
		see(atWork("implement", 1))
		pass(5 * time.Second)
	}
	see(closedAt(time.Now()))
	require.Equal(t, []string{"Now: *implement*.", "That was my last step, so I'm done."}, visible(fs))
	require.LessOrEqual(t, tries, 12, "in an hour")
}

// TestALimitedStatusWaits answers one status call with 429, after which no thread gets another
// until Slack's time is over.
func TestALimitedStatusWaits(t *testing.T) {
	b, fs, pass, see := statusStub(t)
	limited := 0
	fs.limited = func(p post) bool {
		if p.method == setStatus {
			limited++
		}
		return p.method == setStatus && limited == 1
	}
	see(atWork("implement", 1))
	other := newThread("run/team-a/w/2", "C1", "1700000000.000001")
	b.statuses.want(t.Context(), other, workingOn("build"))
	require.Equal(t, time.Second, b.statuses.settle(t.Context()))
	require.Equal(t, 1, limited)
	pass(time.Second)
	b.statuses.settle(t.Context())
	require.Equal(t, []string{"is working: build", implementing}, fs.shownStatuses())
}

// TestARestartBringsTheStatusBack restarts the bridge while a run's agent and a conversation's
// agent work, after Slack dropped both statuses.
func TestARestartBringsTheStatusBack(t *testing.T) {
	_, runs, b, fs, _ := newTalkStub(t)
	runs.update(func() {
		runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		runs.details[stubRun] = atWork("implement", 1)
	})
	write(t, b, fs, "D1", "", "UALICE", "hello")
	b.pollOnce(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- restart(b).Run(ctx, fs.client()) }()
	require.Eventually(t, func() bool { return slices.Equal([]string{answering, implementing}, fs.shownStatuses()) }, testutil.Scale(10*time.Second), time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

// TestAConversationsStatus shows a status from the message to the reply, and none while the
// agent waits for a person's answer.
func TestAConversationsStatus(t *testing.T) {
	s, _, b, fs, _ := newTalkStub(t)
	follow := func() []string {
		b.followOnce(t.Context())
		b.statuses.settle(t.Context())
		return fs.shownStatuses()
	}
	root := write(t, b, fs, "D1", "", "UALICE", "hello")
	b.statuses.settle(t.Context())
	require.Equal(t, []string{answering}, fs.shownStatuses(), "before the first read")
	require.Equal(t, []string{answering}, follow())

	s.update(func() { s.tasks["alice"] = []inbox.TaskItem{approval("conv/t1/h/1", "Run it?")} })
	require.Empty(t, follow())
	write(t, b, fs, "D1", root, "UALICE", "well?")
	b.statuses.settle(t.Context())
	require.Empty(t, fs.shownStatuses(), "the agent still waits")
	s.update(func() { s.tasks = map[string][]inbox.TaskItem{} })
	require.Equal(t, []string{answering}, follow())

	s.end(says("Hi."))
	require.Empty(t, follow())
	settle(t, b)
	b.statuses.settle(t.Context())
	require.Empty(t, fs.shownStatuses())
	require.Empty(t, b.statuses.threads)
}

// TestAStatusRefreshLeavesNoTrace sets a status, refreshes it and fails a refresh. The first is
// in the trace of the post before it, the second nowhere, and the third says why.
func TestAStatusRefreshLeavesNoTrace(t *testing.T) {
	e := newTraced(t)
	pass := clocked(e.Bridge)
	e.runs.update(func() {
		e.runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		e.runs.details[stubRun] = atWork("implement", 1)
	})
	spans := func() []string {
		before := len(e.rec.Ended())
		e.statuses.settle(t.Context())
		var out []string
		for _, facts := range e.facts()[before:] {
			out = append(out, strings.Join(facts[:2], " "))
		}
		return out
	}
	e.pollOnce(t.Context())
	require.Equal(t, []string{"POST in slack status", "slack status in slack post"}, spans())
	require.True(t, slices.ContainsFunc(e.facts(), func(f []string) bool {
		return f[0] == "slack status" && slices.Contains(f, "slack.status="+implementing) && slices.Contains(f, "kworkflow.run="+stubRun)
	}))
	pass(statusRefresh)
	require.Empty(t, spans())
	require.Equal(t, 2, e.slack.calledStatus())
	e.refuse(setStatus)
	pass(statusRefresh)
	e.pollOnce(t.Context())
	require.Equal(t, []string{"slack status in slack post"}, spans())
}

func TestTheStatusText(t *testing.T) {
	require.Equal(t, implementing, workingOn("implement"))
	require.Equal(t, "is working: Wait for the coder's new commit", workingOn("Wait for the coder's new commit"))
	require.Equal(t, "is working: Write the fix, run the tests and open…", workingOn("Write the fix, run the tests and open the pull request"))
	require.Equal(t, "is working: R&D for ‹!here›", workingOn("R&D for <!here>"))
	require.Equal(t, maxStatus, utf8.RuneCountInString(workingOn(strings.Repeat("<&>", 20))))
}

// TestALostAnswerToAStatus loses Slack's answer to the status call. The status may show,
// so the bridge clears it when the work ends.
func TestALostAnswerToAStatus(t *testing.T) {
	b, fs, pass, see := statusStub(t)
	client := b.statuses.slack
	b.statuses.slack = slack.New("xoxb-test", slack.OptionAPIURL(fs.server.URL+"/api/"), slack.OptionHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(r)
		if err != nil {
			return nil, err
		}
		_ = resp.Body.Close()
		return nil, errors.New("connection lost")
	})}))
	see(atWork("implement", 1))
	require.Equal(t, []string{implementing}, fs.shownStatuses())
	b.statuses.slack = client
	pass(statusRetry)
	hidden := atWork("implement", 1)
	hidden.Working = false
	see(hidden)
	require.Empty(t, fs.shownStatuses())
}

// TestSkippedSteps says once that the run skipped its steps, in one line for each poll, also
// after a restart.
func TestSkippedSteps(t *testing.T) {
	skip := func(name string, visit int) engine.Skip { return engine.Skip{Step: name, Visit: visit} }
	many := []engine.Skip{skip("a", 0), skip("b", 0), skip("c", 0), skip("d", 0), skip("e", 0), skip("f", 0)}
	closed := closedAt(time.Now())
	closed.Skipped = []engine.Skip{skip("plan", 1), skip("notify", 1)}
	last := inbox.RunDetail{Skipped: []engine.Skip{skip("build", 0)}}
	last.Status, last.Step, last.Kind = string(engine.ExecutionRunning), "build", ir.KindAgent
	linear := inbox.RunDetail{Skipped: many}
	linear.Status, linear.Step, linear.Kind = string(engine.ExecutionRunning), "build", ir.KindAgent
	full := slices.Repeat([]engine.Skip{skip("lint", 1)}, engine.MaxSkipped)
	var loop []inbox.RunDetail
	var kept []engine.Skip
	for visit := range engine.MaxSkipped + 5 {
		kept = append(kept, skip("design", visit+1), skip("plan", visit+1))
		kept = kept[max(0, len(kept)-engine.MaxSkipped):]
		loop = append(loop, atWork("implement", 1, slices.Clone(kept)...))
	}
	for name, tt := range map[string]struct {
		runs []inbox.RunDetail
		want []string
	}{
		"more visits than the inbox lists": {loop, []string{"Skipped *design* and *plan*.", "Now: *implement*."}},
		"one":                              {[]inbox.RunDetail{atWork("implement", 1, skip("plan", 1))}, []string{"Skipped *plan*.", "Now: *implement*."}},
		"several":                          {[]inbox.RunDetail{atWork("implement", 1, skip("triage", 1), skip("design", 1), skip("plan", 1))}, []string{"Skipped *triage*, *design* and *plan*.", "Now: *implement*."}},
		"one more after several": {
			[]inbox.RunDetail{atWork("implement", 1, skip("design", 1), skip("plan", 1)), atWork("review", 1, skip("design", 1), skip("plan", 1), skip("lint", 1))},
			[]string{"Skipped *design* and *plan*.", "Now: *implement*.", "Skipped *lint*.", "Now: *review*."},
		},
		"many": {[]inbox.RunDetail{linear}, []string{"Skipped *a*, *b*, *c*, *d*, *e* and *f*.", "Now: *build*."}},
		"each time the run comes back": {
			[]inbox.RunDetail{
				atWork("implement", 1, skip("plan", 1)),
				atWork("implement", 2, skip("plan", 1), skip("plan", 2)),
				atWork("implement", 3, skip("plan", 1), skip("plan", 2), skip("plan", 3), skip("lint", 1)),
			},
			[]string{"Skipped *plan*.", "Now: *implement*.", "Now: *implement* again (2nd time).", "Skipped *lint*.", "Now: *implement* again (3rd time)."},
		},
		"after a visit that ran": {
			[]inbox.RunDetail{atWork("plan", 1), atWork("implement", 1, skip("plan", 2))},
			[]string{"Now: *plan*.", "Skipped *plan*.", "Now: *implement*."},
		},
		"a skipped visit is no time the run worked on it": {
			[]inbox.RunDetail{atWork("plan", 2, skip("plan", 1)), atWork("plan", 3, skip("plan", 1))},
			[]string{"Skipped *plan*.", "Now: *plan*.", "Now: *plan* again (2nd time)."},
		},
		"more skips than the inbox lists":    {[]inbox.RunDetail{atWork("plan", 30, full...)}, []string{"Skipped *lint*.", "Now: *plan*."}},
		"the last steps":                     {[]inbox.RunDetail{atWork("implement", 1, skip("plan", 1)), closed}, []string{"Skipped *plan*.", "Now: *implement*.", "Skipped *notify*.", "That was my last step, so I'm done."}},
		"the step the run is about to leave": {[]inbox.RunDetail{last}, []string{"Skipped *build*."}},
	} {
		for _, restarts := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				s, b, fs, _ := newStub(t)
				s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}} })
				for _, run := range tt.runs {
					s.update(func() { s.details[stubRun] = run })
					for range 2 {
						b.pollOnce(t.Context())
						if restarts {
							b = restart(b)
						}
					}
				}
				require.Equal(t, tt.want, visible(fs))
			})
		}
	}
}
