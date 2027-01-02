package thread

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

var (
	channel = chat.Place{Service: "fake", Workspace: "T1", Channel: "C1"}
	alice   = chat.Person{ID: "UALICE", User: "alice"}
	bob     = chat.Person{ID: "UBOB", User: "bob"}
)

// world is a run's thread in Temporal's test environment, whose clock skips ahead. Each step of a test
// comes a minute after the one before.
type world struct {
	*chattest.Fake
	t          *testing.T
	env        *testsuite.TestWorkflowEnvironment
	activities *Activities
	place      chat.Place
	now        time.Duration
}

// newWorld is a thread whose first message shows run.
func newWorld(t *testing.T, run inbox.RunDetail) *world {
	return newWorldIn(t, &testsuite.WorkflowTestSuite{}, run)
}

func newWorldIn(t *testing.T, suite *testsuite.WorkflowTestSuite, run inbox.RunDetail) *world {
	w := &world{t: t}
	fake := chattest.New(func() time.Time { return w.env.Now() })
	fake.OnPost = func(p chat.Post) { inOneVoice(t, p) }
	w.Fake, w.activities = fake, &Activities{Bridges: map[string]*chat.Client{"fake": fake.Serve(t)}, Retention: 24 * time.Hour}
	w.starts(suite, time.Date(2030, 1, 2, 8, 0, 0, 0, time.UTC))
	fake.SetRun(run)
	out := fake.Post(t.Context(), chat.PostCall{Place: channel, Post: firstMessage(run, nil, time.Time{})}, nil)
	w.place = channel
	w.place.Thread = out.Messages[0]
	return w
}

// starts has the next workflow run at the time at, in the same chat service.
func (w *world) starts(suite *testsuite.WorkflowTestSuite, at time.Time) {
	w.env, w.now = testutil.WorkflowEnv(suite), 0
	w.env.SetStartTime(at)
	w.env.SetTestTimeout(time.Minute)
	Register(w.env, w.activities)
	w.waitsForCancelledStatuses()
}

// waitsForCancelledStatuses reports a cancelled ShowStatus once its attempt is over, as a server does with
// WaitForCancellation. The test environment reports it at once, and the attempt could show the old text later.
func (w *world) waitsForCancelledStatuses() {
	var mu sync.Mutex
	cancelled := map[string]bool{}
	w.env.OnActivity(w.activities.ShowStatus, mock.Anything, mock.Anything).Return(func(ctx context.Context, c Call[chat.StatusCall]) error {
		mu.Lock()
		defer mu.Unlock()
		if cancelled[activity.GetInfo(ctx).ActivityID] {
			return temporal.NewCanceledError()
		}
		return w.activities.ShowStatus(ctx, c)
	}).Maybe()
	w.env.SetOnActivityCanceledListener(func(info *activity.Info) {
		mu.Lock()
		defer mu.Unlock()
		cancelled[info.ActivityID] = true
	})
}

// then has do happen a minute after the step before.
func (w *world) then(do func()) { w.after(time.Minute, do) }

func (w *world) after(d time.Duration, do func()) {
	w.now += d
	w.env.RegisterDelayedCallback(do, w.now)
}

func (w *world) deliver(e chat.Event) {
	w.env.SignalWorkflow(eventSignal, Delivered{Event: e})
}

// say has who write text, and the bridge deliver it.
func (w *world) say(who chat.Person, text string) chat.Event {
	e := w.Say(w.place, who, text)
	w.deliver(e)
	return e
}

// show has the inbox show run, and the run signal it.
func (w *world) show(run inbox.RunDetail) {
	w.SetRun(run)
	w.env.SignalWorkflow(engine.RunChangedSignal, nil)
}

// reply has the run's agent answer its turn n, and signal it.
func (w *world) reply(n int, text string) {
	w.Reply(w.place, stubRun, n, text)
	w.env.SignalWorkflow(engine.TurnChangedSignal, nil)
}

func (w *world) click(on chattest.Message, who chat.Person, label string) {
	w.deliver(w.Click(on, who, label))
}

// close ends the run well with nothing to say.
func (w *world) close() {
	run := w.Run(stubRun)
	run.Status, run.Close, run.Tasks = statusCompleted, new(w.env.Now()), nil
	w.show(run)
}

// lives runs the thread to its end.
func (w *world) lives() State {
	w.t.Helper()
	w.env.ExecuteWorkflow(Workflow, Input{Place: w.place})
	require.True(w.t, w.env.IsWorkflowCompleted())
	require.NoError(w.t, w.env.GetWorkflowError())
	var out State
	require.NoError(w.t, w.env.GetWorkflowResult(&out))
	return out
}

// again starts the thread's next execution after d, which knows what the last one did.
func (w *world) again(last State, d time.Duration) {
	w.starts(&testsuite.WorkflowTestSuite{}, w.env.Now().Add(d))
	w.env.OnActivity(w.activities.LoadThread, mock.Anything, mock.Anything, mock.Anything).Return(last, nil)
	w.env.OnActivity(w.activities.OpenRun, mock.Anything, mock.Anything).Return(nil)
}

// begins has the opener give the thread its run.
func (w *world) begins() {
	w.after(0, w.hearsOfItsRun)
}

func (w *world) hearsOfItsRun() {
	w.opened(Shows{Run: stubRun, First: w.place.Thread, Digest: digestOf(firstMessage(w.Run(stubRun), nil, time.Time{}))})
}

// opened has an opener tell the thread of a run.
func (w *world) opened(run Shows) {
	w.env.SignalWorkflow(showSignal, run)
}

// posts are the bot's messages after the first, that everyone sees.
func (w *world) posts() []chattest.Message {
	return slices.DeleteFunc(w.Posts(), func(m chattest.Message) bool { return m.To != "" || m.ID == w.place.Thread })
}

func (w *world) first() string { return drawn(w.Posts()[0].Post) }

func (w *world) shown() []string {
	var out []string
	for _, m := range w.posts() {
		out = append(out, drawn(m.Post))
	}
	return out
}

// shownWithLines is shown with the line of the work that my newest message has while the run works.
func (w *world) shownWithLines() []string {
	var out []string
	for _, m := range w.posts() {
		out = append(out, drawnWithLine(m.Post))
	}
	return out
}

// told are the notes that only who sees.
func (w *world) told(who chat.Person) []string {
	var out []string
	for _, m := range w.Posts() {
		if m.To == who.ID {
			out = append(out, drawn(m.Post))
		}
	}
	return out
}

func (w *world) post(key string) chattest.Message {
	w.t.Helper()
	all := w.Posts()
	i := slices.IndexFunc(all, func(m chattest.Message) bool { return m.Key == key })
	require.GreaterOrEqual(w.t, i, 0, key)
	return all[i]
}

// leaves is run after it ended with status and said what it leaves.
func leaves(run inbox.RunDetail, at *time.Time, status string, result ir.Result) inbox.RunDetail {
	run.Status, run.Close, run.Result = status, at, &result
	return run
}

// atWork is issueToPR while its agent answers people in the thread.
func atWork() inbox.RunDetail {
	run := runs(issueToPR(), "implement", clock(8, 0))
	run.Agent = "lead"
	return run
}

// TestAStepThatNobodyNeeds makes no post when it is done, and neither does the wait after it. The checklist shows both.
func TestAStepThatNobodyNeeds(t *testing.T) {
	for _, hidden := range []bool{false, true} {
		run := pushing()
		run.Steps[2].Unlisted = hidden
		w := newWorld(t, runs(run, "implement", clock(8, 0)))
		w.begins()
		for i := range 3 {
			w.then(func() {
				now := w.env.Now()
				run := runs(ends(w.Run(stubRun), "implement", engine.StatusSucceeded), "pushed", &now)
				run.Current().Times = i + 1
				w.show(run)
			})
			w.after(5*time.Minute, func() {
				now := w.env.Now()
				w.show(runs(ends(w.Run(stubRun), "pushed", engine.StatusSucceeded), "implement", &now))
			})
		}
		w.then(w.close)
		w.lives()
		require.Equal(t, []string{"✓ I'm done."}, w.shown())
	}
}

// TestTheThreadOfAnIssueToPRRun is a run's whole thread, as people read it.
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
	done := leaves(reports(ends(reviewing, "review", engine.StatusSucceeded), "review", "Nothing to change."), clock(8, 30), statusCompleted,
		ir.Result{Text: "Read the pull request and merge it on GitHub.", Links: pullRequest, Quote: "implement"})
	want := []string{
		"> " + planned,
		"{b:Shall I go ahead?}\n~ <@UALICE> approved. I'm on it.",
		"> " + fixed + "\nI'm on to the next step: {b:Wait for the new commit}. I'll wait up to 3 hours.",
		"> " + passed + "\nI'm on to the next step: {b:Review the fix}.",
		"> Nothing to change.",
		"✓ I'm done.\nRead the pull request and merge it on GitHub.\n[View the pull request · github.com]",
	}
	lost, late := chattest.Fault{Lost: true}, chattest.Fault{Late: 20 * time.Second}
	for name, faults := range map[string][]chattest.Fault{
		"no faults":           nil,
		"answers get lost":    {lost, lost, lost, lost, lost, lost, lost, lost, lost, lost, lost, lost, lost, lost, lost, lost},
		"each kind of fault":  {chattest.Limited(20 * time.Second), late, chattest.Unreadable, lost, chattest.Refused, {}, late, chattest.Refused, chattest.Limited(time.Second), late},
		"the service is slow": {late, late, late, late, late, late, late, late},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, planning)
			w.Lag(3 * time.Second)
			w.Fail("Post", faults...)
			w.Fail("Change", faults...)
			w.Fail("ReadThread", faults[:min(2, len(faults))]...)
			w.begins()
			w.then(func() { w.show(planning) })
			w.then(func() { require.Empty(t, w.posts(), "the first message has the first step") })
			w.then(func() { w.show(approving) })
			w.then(func() { require.Empty(t, w.posts(), "the decision isn't open yet, and may have the plan") })
			w.then(func() { w.show(asked) })
			w.after(20*time.Minute, func() {
				require.Contains(t, w.first(), "\n◷ Approve the plan <Answer here: "+w.post(taskKey+gateTask(1)).ID+">")
				w.click(w.post(taskKey+gateTask(1)), alice, "Approve")
				w.show(ends(approved, "approve_plan", engine.StatusSucceeded))
			})
			for _, run := range []inbox.RunDetail{fixing, pushed, onCI, reviewing, done} {
				w.after(20*time.Minute, func() { w.show(run) })
			}
			w.lives()
			require.Equal(t, want, w.shown())
			require.Equal(t, "{b:issue #12: Fix the flaky test}\nDone, Jan 2 08:30 UTC.\n\n✓ Write a plan\n✓ Approve the plan\n"+
				"✓ Write the fix\n✓ Wait for the tests\n✓ Review the fix\n~ Run ID: {c:"+stubRun+"}", w.first())
		})
	}
}

// TestWhatHappensMeanwhileMakesOnePost has the chat service refuse a post while the run goes on.
func TestWhatHappensMeanwhileMakesOnePost(t *testing.T) {
	planning := runs(pushing(), "plan", clock(9, 0))
	fixing := moves(planning, "plan", planned, "implement")
	pushed := moves(fixing, "implement", fixed, "pushed")
	w := newWorld(t, planning)
	w.begins()
	w.then(func() { w.Fail("Post", chattest.Refused); w.show(fixing) })
	w.then(func() { w.show(pushed) })
	w.then(func() { w.show(moves(pushed, "pushed", "", "ci")) })
	w.after(20*time.Minute, w.close)
	w.lives()
	require.Equal(t, []string{
		"> " + planned + "\nI'm on to the next step: {b:Write the fix}.",
		"> " + fixed + "\nI'm on to the next step: {b:Wait for the tests}. I'll wait up to 3 hours.",
		"✓ I'm done.",
	}, w.shown())
}

// follow is what a thread shows of a run that goes through points.
func follow(t *testing.T, points ...inbox.RunDetail) []string {
	t.Helper()
	w := newWorld(t, points[0])
	w.begins()
	for _, run := range points {
		w.then(func() { w.show(run) })
	}
	closes := points[len(points)-1].Close == nil
	if closes {
		w.then(w.close)
	}
	w.lives()
	out := w.shown()
	if closes {
		require.Equal(t, "✓ I'm done.", out[len(out)-1])
		out = out[:len(out)-1]
	}
	return out
}

// TestADecisionWithABody shows what people decide on under the title, and says it once.
func TestADecisionWithABody(t *testing.T) {
	const link = "\n\n[The whole plan](https://github.com/o/r/issues/12#issuecomment-1)"
	planning := runs(issueToPR(), "plan", clock(9, 0))
	paragraph := strings.TrimSpace(strings.Repeat("Then a **test**. ", 12))
	for name, tt := range map[string]struct{ body, shown, warned, kept string }{
		"a summary": {planned + link, "> " + planned + link, "", planned + link},
		"a plan": {planned + "\n\n" + strings.Repeat(paragraph+"\n\n", 9), "> " + planned + strings.Repeat("\n\n"+paragraph, 3) + " …", "\nThis is only the start. Read the rest in the inbox before you decide.",
			planned + "\n\n" + paragraph + " …\n~ That was only the start. The inbox had the rest."},
	} {
		t.Run(name, func(t *testing.T) {
			asking := with(moves(planning, "plan", planned, "approve_plan"), "approve_plan", func(s *engine.StepState) { s.MessagesTo = "plan" })
			task := approval(gateTask(1), "Go ahead with this plan?")
			task.Body, task.DiscussWith = strings.TrimSpace(tt.body), "plan"
			asking.Tasks = []inbox.TaskItem{task}
			w := newWorld(t, planning)
			w.begins()
			w.then(func() { w.show(asking) })
			w.then(func() {
				require.Equal(t, []string{"{b:Go ahead with this plan?}\n" + tt.shown + "\n~ Or reply here with a question or a change." + tt.warned + "\n[Approve]\n[Reject]"}, w.shown(), "and no news of the plan")
				w.click(w.post(taskKey+task.ID), alice, "Approve")
				asking.Decisions = []engine.TaskDecision{{Task: task.ID, Step: "approve_plan", Outcome: engine.OutcomeApproved, Bridged: true}}
				w.show(moves(asking, "approve_plan", "", "implement"))
			})
			w.then(w.close)
			w.lives()
			require.Equal(t, "{b:Go ahead with this plan?}\n> "+tt.kept+"\n~ <@UALICE> approved. I'm on it.", w.shown()[0])
		})
	}
}

// TestWhatTheThreadSaysOnce has reports that another post of the thread shows too.
func TestWhatTheThreadSaysOnce(t *testing.T) {
	planning := runs(issueToPR(), "plan", clock(9, 0))
	t.Run("the decision shows the plan", func(t *testing.T) {
		asking := moves(planning, "plan", planned[:40]+"…", "approve_plan")
		asking.Tasks = []inbox.TaskItem{approval(gateTask(1), planned+"\n\nShall I go ahead?")}
		approved := moves(asking, "approve_plan", "", "implement")
		approved.Decisions = []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved}}
		require.Equal(t, []string{
			"{b:" + planned + "\n\nShall I go ahead?}\n~ Approved in the inbox. I'm on it.",
		}, follow(t, planning, asking, approved))
	})
	t.Run("the agent told a person", func(t *testing.T) {
		fixing := runs(issueToPR(), "implement", clock(9, 0))
		told := fixing
		told.MessageReports = []engine.MessageReport{{Step: "implement", Number: 1, At: *clock(9, 1), Report: fixed}}
		require.Equal(t, []string{
			"> " + fixed,
		}, follow(t, fixing, told, moves(told, "implement", fixed, "review")))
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
		require.Equal(t, []string{
			"> " + planned + "\nAfter {b:Review the fix}, I've gone back to {b:Write the fix}.",
		}, follow(t, reviewing, fixing, second, runs(second, "review", clock(9, 20))))
	})
	t.Run("the end quotes it", func(t *testing.T) {
		require.Equal(t, []string{"✓ I'm done.\nFrom {b:Review the fix}:\n> All good."},
			follow(t, runs(issueToPR(), "review", clock(9, 0)), leaves(reviewed("All good."), clock(9, 9), statusCompleted, ir.Result{Quote: "review"})))
	})
}

// TestAThreadThatOpensLate leaves what the run did before to the first message's checklist.
func TestAThreadThatOpensLate(t *testing.T) {
	asking := moves(runs(issueToPR(), "plan", clock(7, 0)), "plan", "", "approve_plan")
	asking = with(asking, "approve_plan", func(s *engine.StepState) { s.Since = clock(7, 30) })
	asking = with(asking, "plan", func(s *engine.StepState) { s.Ended = clock(7, 30) })
	asking.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	asking.MessageReports = []engine.MessageReport{{Number: 1, Step: "plan", At: *clock(7, 20), Report: "I read it."}}
	w := newWorld(t, asking)
	w.after(0, func() {
		w.env.SignalWorkflow(showSignal, Shows{Run: stubRun, First: w.place.Thread, Began: *clock(8, 0)})
	})
	w.then(func() { require.Equal(t, []string{"{b:Shall I go ahead?}\n[Approve]\n[Reject]"}, w.shown()) })
	w.then(func() {
		approved := moves(asking, "approve_plan", "", "implement")
		approved = with(approved, "approve_plan", func(s *engine.StepState) { s.Ended = clock(8, 2) })
		approved = with(approved, "implement", func(s *engine.StepState) { s.Since = clock(8, 2) })
		approved.Tasks, approved.Decisions = nil, []engine.TaskDecision{{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeApproved}}
		w.show(approved)
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"{b:Shall I go ahead?}\n~ Approved in the inbox. I'm on it.", "✓ I'm done."}, w.shown())
	require.Contains(t, w.first(), "✓ Write a plan")
}

// TestWhichStepsMakeNews has steps that a run skips, repeats, fans out or leaves out of the checklist.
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
	unnamed := moves(runs(issueToPR(), "implement", clock(9, 0)), "implement", "3 files changed.", "ci")
	unnamed.Descriptions = nil
	two := moves(moves(runs(issueToPR(), "implement", clock(9, 0)), "implement", fixed, "ci"), "ci", passed, "review")
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"two reports":                         {two, fixed + "\n" + passed + "\nI'm on to the next step: Review the fix."},
		"the first step":                      {runs(issueToPR(), "plan", clock(9, 0)), ""},
		"the first step after a skipped one":  {runs(skipped(issueToPR(), "plan"), "implement", clock(9, 1)), ""},
		"a skipped step":                      {runs(skipped(ends(runs(issueToPR(), "plan", clock(8, 0)), "plan", engine.StatusSucceeded), "approve_plan"), "implement", clock(9, 1)), ""},
		"a step again":                        {with(runs(issueToPR(), "review", clock(9, 0)), "review", func(s *engine.StepState) { s.Times = 2 }), ""},
		"a fan-out":                           {fanOut, "✓ Write the fix is done:\n3 files changed.\nI'm on to the next step: Review the fix."},
		"a run that stops":                    {stopping, fixed},
		"a no that the run goes on from":      {declined, "– The answer to Approve the plan was no. I'm on to the next step: Write the fix."},
		"no answer that the run goes on from": {late, "✗ Nobody answered Approve the plan. I'm on to the next step: Write the fix."},
		"a wait without a description":        {unnamed, "3 files changed.\nI'm waiting for ci. I'll wait up to 3 hours."},
	} {
		require.Equal(t, tt.want, plain(news(tt.run, time.Time{}, time.Time{}, nil)), name)
	}
}

// TestAReportDoesNotAnswerAComment: a report stands bare under the comment that its step took, and names its step when
// the last comment above it, which the run acts on, was taken by another step. That is the last one of a post, and in
// the second round the one of the second round. A stranger's comment that nobody acts on doesn't count.
func TestAReportDoesNotAnswerAComment(t *testing.T) {
	run := with(moves(runs(issueToPR(), "implement", clock(9, 0)), "implement", fixed, "ci"), "implement", func(s *engine.StepState) { s.Times = 2 })
	visit := run.Steps[slices.IndexFunc(run.Steps, func(s engine.StepState) bool { return s.Name == "implement" })].Visit()
	require.Equal(t, "implement/2", visit)
	remarked := func(author, took string) engine.ShownEvent {
		return engine.ShownEvent{Author: author, Text: "Look.", Took: took}
	}
	posts := func(posts ...[]engine.ShownEvent) inbox.RunDetail {
		now := run
		for i, events := range posts {
			now.Shown = append(now.Shown, engine.ShownPost{Number: i + 1, Events: events})
		}
		return now
	}
	one := func(events ...engine.ShownEvent) [][]engine.ShownEvent {
		var out [][]engine.ShownEvent
		for _, e := range events {
			out = append(out, []engine.ShownEvent{e})
		}
		return out
	}
	stranger := remarked("mallory", "")
	stranger.Fate = engine.ShownRefused
	named := "✓ Write the fix is done:\n" + fixed
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"no comment":                  {run, fixed},
		"the comment that it took":    {posts(one(remarked("alice", visit))...), fixed},
		"another step's comment":      {posts(one(remarked("alice", "ci/7"))...), named},
		"a comment not yet taken":     {posts(one(remarked("alice", ""))...), named},
		"a failed check that it took": {posts(one(remarked("", visit))...), fixed},
		"the second round":            {posts(one(remarked("alice", "implement/1"), remarked("alice", visit))...), fixed},
		"the first round":             {posts(one(remarked("alice", visit), remarked("alice", "implement/1"))...), named},
		"a stranger's comment":        {posts(one(remarked("alice", visit), stranger)...), fixed},
		"the last of a post":          {posts([]engine.ShownEvent{remarked("alice", "ci/7"), remarked("alice", visit)}), fixed},
		"the first of a post":         {posts([]engine.ShownEvent{remarked("alice", visit), remarked("alice", "ci/7")}), named},
	} {
		got := plain(news(tt.run, time.Time{}, time.Time{}, nil))
		require.Contains(t, got, tt.want, name)
		require.Equal(t, strings.HasPrefix(got, "✓ Write the fix is done:"), strings.HasPrefix(tt.want, "✓"), name)
	}
}

// plain is posts without their formats, but with their marks.
func plain(posts []post) string {
	var out []string
	for _, p := range posts {
		for _, part := range p.Parts {
			mark := ""
			if len(part.Line) > 0 {
				mark = signs[part.Line[0].Mark]
			}
			out = append(out, mark+typed(part.Line)+part.Markdown)
		}
	}
	return strings.Join(out, "\n")
}

// TestSetbacks has the post for each way a run went back or went on after a failure.
func TestSetbacks(t *testing.T) {
	for want, back := range map[string]engine.Return{
		"After Review the fix, I've gone back to Write the fix.":                       {From: "review", Status: engine.StatusSucceeded},
		"✗ Review the fix failed, so I've gone back to Write the fix.":                 {From: "review", Status: engine.StatusFailed},
		"✗ Review the fix ran out of time, so I've gone back to Write the fix.":        {From: "review", Status: engine.StatusTimedOut},
		"✗ 1 of 2 failed in Review the fix, so I've gone back to Write the fix.":       {From: "review", Status: engine.StatusSucceeded, Failed: 1, Of: 2},
		"– The answer to Approve the plan was no, so I've gone back to Write the fix.": {From: "approve_plan", Status: engine.StatusRejected},
		"": {From: "approve_plan", Status: engine.StatusReplied},
	} {
		run := with(runs(issueToPR(), "implement", clock(9, 0)), "implement", func(s *engine.StepState) { s.Back = &back })
		require.Equal(t, want, plain(news(run, time.Time{}, time.Time{}, nil)))
	}
	failed := runs(ends(runs(issueToPR(), "review", clock(9, 0)), "review", engine.StatusFailed), "newer", clock(9, 30))
	require.Equal(t, "✗ Review the fix failed. I'm on to the next step: Check for a newer commit. I'll wait up to 3 hours.", plain(news(failed, time.Time{}, time.Time{}, nil)))
}

// TestTheLastMessage has the ways to say what a run leaves.
func TestTheLastMessage(t *testing.T) {
	review := reviewed("All three checks pass.")
	failed := leaves(reviewed(""), clock(9, 0), statusFailed, ir.Result{Text: "The branch kw/issue-12 keeps the work.", Quote: "review", Links: pullRequest})
	failed.FailedStep, failed.FailureType = "review", engine.ErrTimedOut
	const quote = "From {b:Review the fix}:\n> All three checks pass."
	const button = "[View the pull request · github.com]"
	for name, tt := range map[string]struct {
		run  inbox.RunDetail
		want string
	}{
		"done":         {leaves(review, clock(9, 0), statusCompleted, ir.Result{Text: "The fix is ready to merge.", Quote: "review", Links: pullRequest}), "✓ I'm done.\nThe fix is ready to merge.\n" + quote + "\n" + button},
		"only a link":  {leaves(review, clock(9, 0), statusCompleted, ir.Result{Quote: "plan", Links: pullRequest}), "✓ I'm done.\n" + button},
		"nothing said": {leaves(review, clock(9, 0), statusCompleted, ir.Result{}), "✓ I'm done."},
		"failed":       {failed, "✗ " + formatted(ending(failed, nil, "")) + "\nThe branch kw/issue-12 keeps the work.\n" + button},
	} {
		require.Equal(t, tt.want, drawn(closingPost(tt.run, ending(tt.run, nil, ""), nil).Post), name)
	}
	require.Equal(t, []chat.Button{{Action: chat.Open, Label: "View the pull request · github.com", Value: "https://github.com/o/r/pull/4"}}, closingPost(failed, words("Over."), nil).Buttons)
}

// TestADecisionTheThreadCannotTake says where the decision is, since the thread shows no task.
func TestADecisionTheThreadCannotTake(t *testing.T) {
	run := runs(issueToPR(), "approve_plan", clock(9, 0))
	run.Elsewhere = true
	require.Equal(t, []string{"I'm waiting for a decision: {b:Approve the plan}. Nobody can give it in this channel, so give it in the inbox."}, follow(t, run, run))
	run = with(run, "approve_plan", func(s *engine.StepState) { s.MessagesTo = "plan" })
	require.Equal(t, "I'm waiting for a decision: Approve the plan. Nobody can give it in this channel, so give it in the inbox.\nOr reply here with a question or a change.", plain(askedElsewhere(run)))
}

// TestAnAgentThatAnsweredAnother has the line once, and only after the step that asked has ended, because
// the step can still ask more.
func TestAnAgentThatAnsweredAnother(t *testing.T) {
	line := "In Write the fix, I checked what I did in Write a plan."
	answered := func(run inbox.RunDetail) inbox.RunDetail {
		run.AgentAnswers = []engine.AgentAnswers{{Step: "implement", By: "plan", Count: 2, Visit: "implement/1", At: *clock(9, 0)}}
		return run
	}
	asking := answered(runs(pushing(), "implement", clock(9, 0)))
	require.NotContains(t, plain(news(asking, time.Time{}, time.Time{}, nil)), line, "the step can still ask more")
	done := answered(moves(runs(pushing(), "implement", clock(9, 0)), "implement", fixed, "pushed"))
	require.Equal(t, 1, strings.Count(plain(news(done, time.Time{}, time.Time{}, nil)), line))
}
