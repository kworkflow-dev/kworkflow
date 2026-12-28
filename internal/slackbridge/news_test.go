package slackbridge

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	planned = "I'll replace the fixed sleep with a wait for the server."
	fixed   = "The test now waits for the server to answer, up to 10 seconds, and no longer sleeps for a fixed time."
	passed  = "The tests passed (commit 4f2a91c)."
)

// pushing is issueToPR with the step between the fix and its tests, which the checklist leaves out.
func pushing() inbox.RunDetail {
	run := issueToPR()
	run.Descriptions["pushed"] = "Wait for the new commit"
	run.Steps = slices.Insert(run.Steps, 3, engine.StepState{Name: "pushed", Kind: ir.KindWaitEvent, Status: engine.StatusPending, Unlisted: true})
	return run
}

// moves is run after its step from ended well with report and the step to began, a second later.
func moves(run inbox.RunDetail, from, report, to string) inbox.RunDetail {
	run = reports(ends(run, from, engine.StatusSucceeded), from, report)
	ended := run.Steps[slices.IndexFunc(run.Steps, func(s engine.StepState) bool { return s.Name == from })].Ended
	return runs(run, to, new(ended.Add(time.Second)))
}

// TestTheThreadOfAnIssueToPRRun is a run's whole thread after its first message, as people read it.
func TestTheThreadOfAnIssueToPRRun(t *testing.T) {
	planning := runs(pushing(), "plan", clock(9, 0))
	approving := moves(planning, "plan", planned, "approve_plan")
	asked := approving
	asked.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	approved := ends(approving, "approve_plan", engine.StatusSucceeded)
	approved.Decisions = []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved, Bridged: true}}
	fixing := runs(approved, "implement", clock(9, 30))
	pushed := moves(fixing, "implement", fixed, "pushed")
	onCI := moves(pushed, "pushed", "", "ci")
	reviewing := moves(onCI, "ci", passed, "review")
	done := leaves(reports(ends(reviewing, "review", engine.StatusSucceeded), "review", "Nothing to change."), statusCompleted,
		ir.Result{Text: "Read the pull request and merge it on GitHub.", Links: pullRequest, Quote: "implement"})
	want := []string{
		"text {b:Write a plan} is done:\nquote " + planned,
		"*Shall I go ahead?* <@UALICE> approved.",
		"text Approved. I'm on to the next step: {b:Write the fix}.",
		"text {b:Write the fix} is done:\nquote " + fixed + "\ntext I'm on to the next step: {b:Wait for the new commit}. I'll wait until <12:31, or Jan 2 12:31 UTC> at the latest.",
		"text I'm on to the next step: {b:Wait for the tests}. I'll wait until <12:32, or Jan 2 12:32 UTC> at the latest.",
		"text {b:Wait for the tests} is done:\nquote " + passed + "\ntext I'm on to the next step: {b:Review the fix}.",
		"text {b:Review the fix} is done:\nquote Nothing to change.",
		"I'm done. text Read the pull request and merge it on GitHub. [View the pull request · github.com]",
	}
	inThread := func(p fakeslack.Post) bool { return p.Thread != "" }
	for name, tt := range map[string]struct {
		restarts bool
		slack    func(*fakeSlack)
	}{
		"one bridge":                        {},
		"a restart at each poll":            {restarts: true},
		"answers get lost":                  {slack: func(fs *fakeSlack) { fs.loseAnswers(inThread) }},
		"answers get lost before a restart": {restarts: true, slack: func(fs *fakeSlack) { fs.loseAnswers(inThread) }},
		"each post fails once": {slack: func(fs *fakeSlack) {
			tried := map[string]bool{}
			fs.refuse(func(p fakeslack.Post) bool {
				again := tried[p.Text]
				tried[p.Text] = true
				return p.Method == "chat.postMessage" && inThread(p) && !again
			})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			s, b, fs, _ := newStub(t)
			step := func(run inbox.RunDetail) {
				s.open(run)
				for range 3 {
					if tt.restarts {
						b = restart(b)
					}
					b.pollOnce(t.Context())
				}
			}
			s.open(planning)
			b.pollOnce(t.Context())
			if tt.slack != nil {
				tt.slack(fs)
			}
			step(planning)
			require.Empty(t, visible(fs), "the first message has the first step")
			step(approving)
			require.Empty(t, visible(fs), "the decision isn't open yet, and may have the plan")
			step(asked)
			clickApprove(t, b, fs, "Shall I go ahead?")
			step(ends(approved, "approve_plan", engine.StatusSucceeded))
			for _, run := range []inbox.RunDetail{fixing, pushed, onCI, reviewing, done} {
				step(run)
			}
			require.Equal(t, want, visible(fs))
		})
	}
}

// TestQuickStepsMakeOnePost has all that happened between two polls, and while no bridge ran.
func TestQuickStepsMakeOnePost(t *testing.T) {
	s, b, fs, _ := newStub(t)
	planning := runs(pushing(), "plan", clock(9, 0))
	s.open(planning)
	b.pollOnce(t.Context())
	run := moves(moves(moves(moves(planning, "plan", planned, "approve_plan"), "approve_plan", "", "implement"), "implement", "", "pushed"), "pushed", "", "ci")
	s.open(run)
	b = restart(b)
	b.started = time.Now().Add(time.Hour)
	for range 2 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, []string{"Write a plan is done:\n&gt; " + planned +
		"\nApproved. Write the fix is done. I'm on to the next step: Wait for the tests. I'll wait until Jan 2 12:04 UTC at the latest."}, threadTexts(fs))
}

// TestWhatTheThreadSaysOnce has reports that another post of the thread shows too.
func TestWhatTheThreadSaysOnce(t *testing.T) {
	follow := func(t *testing.T, points ...inbox.RunDetail) []string {
		s, b, fs, _ := newStub(t)
		for _, run := range points {
			s.open(run)
			for range 2 {
				b.pollOnce(t.Context())
				b = restart(b)
			}
		}
		return visible(fs)
	}
	planning := runs(issueToPR(), "plan", clock(9, 0))
	t.Run("the decision shows the plan", func(t *testing.T) {
		asking := moves(planning, "plan", planned[:40]+"…", "approve_plan")
		asking.Tasks = []inbox.TaskItem{approval(gateTask(1), planned+"\n\nShall I go ahead?")}
		approved := moves(asking, "approve_plan", "", "implement")
		approved.Decisions = []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved}}
		require.Equal(t, []string{
			"*" + planned + "\n\nShall I go ahead?* Approved in the inbox.",
			"text Approved. I'm on to the next step: {b:Write the fix}.",
		}, follow(t, planning, asking, approved))
	})
	t.Run("the agent told a person", func(t *testing.T) {
		fixing := runs(issueToPR(), "implement", clock(9, 0))
		told := fixing
		told.MessageReports = []engine.MessageReport{{Step: "implement", Number: 1, At: *clock(9, 1), Report: fixed}}
		require.Equal(t, []string{
			"text {b:Write the fix} answered:\nquote " + fixed,
			"text {b:Write the fix} is done. I'm on to the next step: {b:Review the fix}.",
		}, follow(t, fixing, told, moves(told, "implement", fixed, "review")))
	})
	t.Run("the run goes back for it", func(t *testing.T) {
		onCI := runs(issueToPR(), "ci", clock(9, 0))
		newer := moves(onCI, "ci", "The tests failed.", "newer")
		back := runs(newer, "implement", clock(9, 5))
		for _, name := range []string{"ci", "newer"} {
			back = with(back, name, func(s *engine.StepState) {
				*s = engine.StepState{Name: s.Name, Kind: s.Kind, Status: engine.StatusPending, Times: s.Times}
			})
		}
		back = with(back, "implement", func(s *engine.StepState) {
			s.Times, s.Back = 2, &engine.Return{From: "ci", Visit: "ci/1", Status: engine.StatusSucceeded, Report: "The tests failed."}
		})
		again := moves(moves(back, "implement", "", "ci"), "ci", "The tests failed.", "review")
		require.Equal(t, []string{
			"text {b:Wait for the tests} is done:\nquote The tests failed.\ntext I'm on to the next step: {b:Check for a newer commit}. I'll wait until <12:01, or Jan 2 12:01 UTC> at the latest.",
			"text After {b:Wait for the tests}, I've gone back to {b:Write the fix} (2nd time).",
			"text {b:Write the fix} is done. {b:Wait for the tests} is done:\nquote The tests failed.\ntext I'm on to the next step: {b:Review the fix}.",
		}, follow(t, onCI, newer, back, again))
	})
	t.Run("steps without a report", func(t *testing.T) {
		fixing := moves(moves(planning, "plan", "", "approve_plan"), "approve_plan", "", "implement")
		onCI := moves(fixing, "implement", "", "ci")
		require.Equal(t, []string{
			"text Approved. I'm on to the next step: {b:Write the fix}.",
			"text {b:Write the fix} is done. I'm on to the next step: {b:Wait for the tests}. I'll wait until <12:03, or Jan 2 12:03 UTC> at the latest.",
			"text {b:Wait for the tests} is done. I'm on to the next step: {b:Review the fix}.",
		}, follow(t, planning, fixing, onCI, moves(onCI, "ci", "", "review")))
	})
	t.Run("a stage runs again on its own after the run came back", func(t *testing.T) {
		reviewing := moves(runs(issueToPR(), "ci", clock(9, 0)), "ci", "", "review")
		fixing := runs(ends(reviewing, "review", engine.StatusSucceeded), "implement", clock(9, 5))
		fixing = with(fixing, "implement", func(s *engine.StepState) {
			s.Times, s.Back = 2, &engine.Return{From: "review", Visit: "review/1", Status: engine.StatusSucceeded, Report: planned}
		})
		for _, name := range []string{"ci", "review"} {
			fixing = with(fixing, name, func(s *engine.StepState) {
				*s = engine.StepState{Name: s.Name, Kind: s.Kind, Status: engine.StatusPending, Times: s.Times}
			})
		}
		second := moves(moves(fixing, "implement", "", "ci"), "ci", "", "review")
		third := runs(second, "review", clock(9, 20))
		require.Equal(t, []string{
			"text {b:Wait for the tests} is done. I'm on to the next step: {b:Review the fix}.",
			"text {b:Review the fix} is done:\nquote " + planned + "\ntext After {b:Review the fix}, I've gone back to {b:Write the fix} (2nd time).",
			"text {b:Write the fix} is done. {b:Wait for the tests} is done. I'm on to {b:Review the fix} (2nd time).",
			"text I'm on to {b:Review the fix} (3rd time).",
		}, follow(t, reviewing, fixing, second, third))
	})
	t.Run("the end quotes it", func(t *testing.T) {
		reviewing := runs(issueToPR(), "review", clock(9, 0))
		require.Equal(t, []string{"I'm done. text From {b:Review the fix}:\nquote All good."},
			follow(t, reviewing, leaves(reviewed("All good."), statusCompleted, ir.Result{Quote: "review"})))
	})
}

// TestAReplyAsTheRunMovesOn has the bridge answer a message in the poll that shows the next step.
func TestAReplyAsTheRunMovesOn(t *testing.T) {
	s, b, fs, _ := newStub(t)
	fixing := runs(issueToPR(), "implement", clock(9, 0))
	s.open(fixing)
	b.pollOnce(t.Context())
	write(t, b, fs, "C1", bridgeThreads(fs)[0].TS, "UALICE", "how is it going?")
	next := moves(fixing, "implement", "", "review")
	next.Messages, next.Waiting = 1, []int{1}
	s.open(next)
	b.pollOnce(t.Context())
	require.Equal(t, []string{
		"Write the fix is done. I'm on to the next step: Review the fix.",
		"I'll pass your message to the next agent that starts.",
	}, said(fs))
}

// TestWhichStepsMakeNews has steps that a run skips, repeats, fans out or leaves out of the
// checklist, each read once by a bridge that saw the run start.
func TestWhichStepsMakeNews(t *testing.T) {
	skipped := func(run inbox.RunDetail, name string) inbox.RunDetail {
		return with(run, name, func(s *engine.StepState) { s.Status, s.Ended = engine.StatusSkipped, clock(9, 0) })
	}
	fanOut := with(moves(runs(issueToPR(), "implement", clock(9, 0)), "implement", "3 files changed.", "review"), "implement", func(s *engine.StepState) {
		s.Kind, s.Of, s.Done = ir.KindForEach, 3, 3
	})
	stopping := moves(runs(issueToPR(), "implement", clock(9, 0)), "implement", fixed, "review")
	stopping.Stopping = true
	declined := moves(runs(issueToPR(), "approve_plan", clock(9, 0)), "approve_plan", "", "implement")
	declined = with(declined, "approve_plan", func(s *engine.StepState) { s.Status = engine.StatusRejected })
	late := declined
	late.Decisions = []engine.TaskDecision{{Step: "approve_plan", Outcome: engine.OutcomeTimedOut}}
	unnamed := moves(runs(issueToPR(), "implement", clock(9, 0)), "implement", "", "ci")
	unnamed.Descriptions = nil
	hidden := with(moves(runs(pushing(), "pushed", clock(9, 0)), "pushed", "No new commit came.", "newer"), "pushed", func(s *engine.StepState) { s.Status = engine.StatusTimedOut })
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want []string
	}{
		"the first step":                      {runs(issueToPR(), "plan", clock(9, 0)), nil},
		"the first step after a skipped one":  {runs(skipped(issueToPR(), "plan"), "implement", clock(9, 1)), nil},
		"a skipped step":                      {runs(skipped(ends(runs(issueToPR(), "plan", clock(8, 0)), "plan", engine.StatusSucceeded), "approve_plan"), "implement", clock(9, 1)), []string{"Write a plan is done. I'm on to the next step: Write the fix."}},
		"a step again":                        {with(runs(issueToPR(), "review", clock(9, 0)), "review", func(s *engine.StepState) { s.Times = 2 }), []string{"I'm on to Review the fix (2nd time)."}},
		"a fan-out":                           {fanOut, []string{"Write the fix is done:\n&gt; 3 files changed.\nI'm on to the next step: Review the fix."}},
		"a run that stops":                    {stopping, []string{"Write the fix is done:\n&gt; " + fixed}},
		"a no that the run goes on from":      {declined, []string{"The answer to Approve the plan was no. I'm on to the next step: Write the fix."}},
		"no answer that the run goes on from": {late, []string{"Nobody answered Approve the plan. I'm on to the next step: Write the fix."}},
		"a wait without a description":        {unnamed, []string{"implement is done. I'm waiting for ci. I'll wait until Jan 2 12:01 UTC at the latest."}},
		"two steps that the checklist hasn't": {hidden, nil},
	} {
		t.Run(name, func(t *testing.T) {
			_, fs := threadFor(t, tt.run)
			require.Equal(t, tt.want, threadTexts(fs))
		})
	}
}

// TestNewsSlackWontRender has the words of a post whose blocks Slack refuses, and the post's span.
func TestNewsSlackWontRender(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	before := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(before) })
	s, b, fs, _ := newStub(t)
	fixing := runs(issueToPR(), "implement", clock(9, 0))
	s.open(fixing)
	b.pollOnce(t.Context())
	fs.refuseWith("invalid_blocks", hasBlocks)
	s.open(moves(fixing, "implement", "<!here> *done*", "review"))
	for range 2 {
		b.pollOnce(t.Context())
		b = restart(b)
	}
	posts := fs.Sent(func(p fakeslack.Post) bool { return p.Thread != "" })
	require.Len(t, posts, 1)
	require.True(t, posts[0].Plain)
	require.Equal(t, "Write the fix is done:\n&gt; &lt;!here&gt; *done*\nI'm on to the next step: Review the fix.", posts[0].Text)
	i := slices.IndexFunc(rec.Ended(), func(span sdktrace.ReadOnlySpan) bool {
		return span.Name() == "slack post" && slices.Contains(span.Attributes(), attribute.String("slack.message", posts[0].TS))
	})
	require.GreaterOrEqual(t, i, 0)
	require.Subset(t, rec.Ended()[i].Attributes(), []attribute.KeyValue{
		attribute.String("slack.post", "news/out/implement/1"), attribute.StringSlice("slack.says", []string{"out/implement/1", "on/review/1"}),
	})
}

// TestALostAnswerPostsNoNewsTwice can't read the thread after the lost answer, so it waits.
func TestALostAnswerPostsNoNewsTwice(t *testing.T) {
	s, b, fs, _ := newStub(t)
	fixing := runs(issueToPR(), "implement", clock(9, 0))
	s.open(fixing)
	b.pollOnce(t.Context())
	fs.loseAnswers(func(p fakeslack.Post) bool { return strings.HasPrefix(p.Text, "Write the fix is done") })
	s.open(moves(fixing, "implement", "", "review"))
	b.pollOnce(t.Context())
	fs.refuse(func(p fakeslack.Post) bool { return p.Method == "conversations.replies" })
	s.open(leaves(reviewed(""), statusCompleted, ir.Result{}))
	b.pollOnce(t.Context())
	require.Len(t, threadTexts(fs), 1)
	fs.refuse(nil)
	for range 2 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, []string{"Write the fix is done. I'm on to the next step: Review the fix.", "I'm done."}, threadTexts(fs))
}

// TestADecisionSlackRefusedOutlivesALostAnswer has a click whose line Slack refuses to show, while the
// answer to another post is lost.
func TestADecisionSlackRefusedOutlivesALostAnswer(t *testing.T) {
	s, b, fs, _ := newStub(t)
	fixing := runs(issueToPR(), "implement", clock(9, 0))
	fixing.Tasks = []inbox.TaskItem{approval("task/1", "One?")}
	s.open(fixing)
	b.pollOnce(t.Context())
	fs.refuse(func(p fakeslack.Post) bool { return p.Method == "chat.update" })
	clickApprove(t, b, fs, "One?")
	fs.loseAnswers(func(p fakeslack.Post) bool { return strings.HasPrefix(p.Text, "Write the fix is done") })
	b.threads[stubRun].tasks["task/1"].tries = maxUpdates
	lose := fs.Fail
	fs.refuse(func(p fakeslack.Post) bool { return p.Text == ended("One?", "<@UALICE> approved.") || lose(p) })
	s.open(moves(fixing, "implement", "", "review"))
	b.pollOnce(t.Context())
	fs.refuse(nil)
	b.pollOnce(t.Context())
	require.Equal(t, []string{"One?", "Write the fix is done. I'm on to the next step: Review the fix.", ended("One?", "<@UALICE> approved.")}, threadTexts(fs))
}

// One line says which agent answered another, once the step that asked has ended. The first poll
// after it can come late, and a restart doesn't post it again.
func TestAnAgentThatAnsweredAnother(t *testing.T) {
	answered := func(run inbox.RunDetail, n int) inbox.RunDetail {
		run.AgentAnswers = []engine.AgentAnswers{{Step: "implement", By: "plan", Count: n, Visit: "implement/1", At: *clock(9, 0)}}
		return run
	}
	for n, line := range map[int]string{
		1: "text {b:Write a plan} answered a question from {b:Write the fix}.",
		2: "text {b:Write a plan} answered 2 questions from {b:Write the fix}.",
	} {
		s, b, fs, _ := newStub(t)
		fixing := runs(pushing(), "implement", clock(9, 0))
		s.open(fixing)
		b.pollOnce(t.Context())
		s.open(answered(fixing, 1))
		b.pollOnce(t.Context())
		require.Empty(t, visible(fs), "the step can still ask more")
		s.open(answered(moves(fixing, "implement", fixed, "pushed"), n))
		for range 2 {
			b.pollOnce(t.Context())
			b = restart(b)
		}
		got := visible(fs)
		require.Len(t, got, 1)
		require.True(t, strings.HasPrefix(got[0], line), got[0])
		require.Equal(t, 1, strings.Count(got[0], "answered"))
	}
}
