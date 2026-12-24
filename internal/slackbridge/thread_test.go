package slackbridge

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// ended is the text of a task's message once the thread says how the task ended.
func ended(title, note string) string { return "*" + title + "*\n" + note }

// visible is the run threads as a person sees them. A message with blocks shows those and not
// its text, and a button shows in brackets.
func visible(fs *fakeSlack) []string {
	var out []string
	for _, p := range fs.sent(func(p post) bool { return p.method == "chat.postMessage" && p.thread != "" }) {
		if len(p.blocks.BlockSet) == 0 {
			out = append(out, p.text)
			continue
		}
		var parts []string
		for _, block := range p.blocks.BlockSet {
			switch block := block.(type) {
			case *slack.SectionBlock:
				parts = append(parts, block.Text.Text)
			case *slack.ActionBlock:
				for _, e := range block.Elements.ElementSet {
					parts = append(parts, "["+e.(*slack.ButtonBlockElement).Text.Text+"]")
				}
			case *slack.ContextBlock:
				for _, e := range block.ContextElements.Elements {
					parts = append(parts, e.(*slack.TextBlockObject).Text)
				}
			default:
				parts = append(parts, drawn([]slack.Block{block}))
			}
		}
		out = append(out, strings.Join(parts, " "))
	}
	return out
}

func (f *fakeSlack) updated() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.updates
}

func (f *fakeSlack) refuse(refuse func(post) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = refuse
}

// atStage is an open graph run in its nth visit of stage.
func atStage(stage string, kind ir.StepKind, visit int, tasks ...inbox.TaskItem) inbox.RunDetail {
	d := running(stage, tasks...)
	d.Kind, d.Visits[stage] = kind, visit
	return d
}

func gateTask(visit int) string { return fmt.Sprintf("%s/s/approve_plan/v%d/h", stubRun, visit) }

// clickOn is user clicking the nth button that the message of task had when it was posted.
func clickOn(b *Bridge, t *testing.T, p post, user string, n int) {
	cb := approveOn(p)
	button := p.blocks.BlockSet[1].(*slack.ActionBlock).Elements.ElementSet[n].(*slack.ButtonBlockElement)
	cb.User.ID, cb.ActionCallback.BlockActions[0].Value = user, button.Value
	b.HandleInteraction(t.Context(), cb)
}

func taskMessage(t *testing.T, fs *fakeSlack, title string) post {
	t.Helper()
	all := fs.sent(func(p post) bool { return p.text == title && len(p.blocks.BlockSet) >= 2 })
	require.NotEmpty(t, all, "no open task %q", title)
	return all[len(all)-1]
}

// TestAThreadTellsARunsStory follows a run whose first plan is rejected in the inbox and whose
// second is rejected in Slack, with one bridge and with a new bridge at each step.
func TestAThreadTellsARunsStory(t *testing.T) {
	for _, restarts := range []bool{false, true} {
		t.Run(fmt.Sprintf("restarts=%t", restarts), func(t *testing.T) {
			s, b, fs, _ := newStub(t)
			step := func(d inbox.RunDetail) {
				s.update(func() { s.details[stubRun] = d })
				if restarts {
					b = restart(b)
				}
				b.pollOnce(t.Context())
				b.pollOnce(t.Context())
			}
			s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}} })
			step(atStage("plan", ir.KindAgent, 1))
			step(atStage("approve_plan", ir.KindApproval, 1, approval(gateTask(1), "Plan A")))
			require.Equal(t, []string{"Working on *plan*.", "*Plan A* [Approve] [Reject]"}, visible(fs))

			first := engine.TaskDecision{Task: gateTask(1), Step: "approve_plan", Outcome: engine.OutcomeRejected}
			again := atStage("plan", ir.KindAgent, 2)
			again.Decisions = []engine.TaskDecision{first}
			step(again)
			second := atStage("approve_plan", ir.KindApproval, 2, approval(gateTask(2), "Plan B"))
			second.Decisions = again.Decisions
			step(second)
			clickOn(b, t, taskMessage(t, fs, "Plan B"), "UALICE", 1)
			end := closedAt(time.Now())
			end.Declined, end.Decisions = true, []engine.TaskDecision{{Task: gateTask(2), Step: "approve_plan", Outcome: engine.OutcomeRejected, Bridged: true}}
			step(end)

			want := []string{
				"Working on *plan*.",
				"*Plan A* Rejected in the inbox.",
				"Working on *plan* again (2nd time).",
				"*Plan B* <@UALICE> rejected.",
				"Run ended: <@UALICE> rejected *approve_plan*.",
			}
			require.Equal(t, want, visible(fs))
			step(end)
			require.Equal(t, want, visible(fs))
			require.Equal(t, 2, fs.updated(), "one change for each task")
			require.Len(t, bridgeThreads(fs), 1)
		})
	}
}

// TestAThreadFromAnOlderBridge restarts on a thread that 0.32.0 wrote. Its messages keep
// their words, and the answered task loses its buttons.
func TestAThreadFromAnOlderBridge(t *testing.T) {
	s, b, fs, _ := newStub(t)
	old := func(root, key, title, text string, blocks ...slack.Block) string {
		payload := map[string]any{"run": stubRun, "key": key}
		if title != "" {
			payload["title"] = title
		}
		return fs.add(post{channel: "C1", thread: root, text: text, blocks: slack.Blocks{BlockSet: blocks},
			metadata: slack.SlackMetadata{EventType: metaType, EventPayload: payload}})
	}
	root := old("", openKey, "", "Run `"+stubRun+"` started.")
	old(root, "stage/approve_plan/1", "", "Stage *approve_plan*, visit 1.")
	old(root, "task/"+gateTask(1), "Plan A", "Plan A", taskBlocks(approval(gateTask(1), "Plan A"))...)
	old(root, "answer/"+gateTask(1), "", "<@UALICE> rejected.")
	old(root, "stage/approve_plan/2", "", "Stage *approve_plan*, visit 2.")
	old(root, "task/"+gateTask(2), "Plan B", "Plan B", taskBlocks(approval(gateTask(2), "Plan B"))...)

	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("approve_plan", ir.KindApproval, 2, approval(gateTask(2), "Plan B"))
	})
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	want := []string{
		"Stage *approve_plan*, visit 1.",
		"*Plan A* <@UALICE> rejected.",
		"<@UALICE> rejected.",
		"Stage *approve_plan*, visit 2.",
		"*Plan B* [Approve] [Reject]",
	}
	require.Equal(t, want, visible(fs))
	restart(b).pollOnce(t.Context())
	require.Equal(t, want, visible(fs))
	require.Equal(t, 1, fs.updated(), "a later restart changes nothing")

	clickOn(b, t, taskMessage(t, fs, "Plan B"), "UALICE", 0)
	end := closedAt(time.Now())
	end.Decisions = []engine.TaskDecision{{Task: gateTask(2), Step: "approve_plan", Outcome: engine.OutcomeApproved, Bridged: true}}
	s.update(func() { s.details[stubRun] = end })
	b.pollOnce(t.Context())
	want[4] = "*Plan B* <@UALICE> approved."
	require.Equal(t, append(want, "Run completed."), visible(fs))
}

// TestAnUpdateSlackRefuses keeps a decision's note through refused updates, and posts it as a
// message when Slack never takes one. The rest of the thread goes on.
func TestAnUpdateSlackRefuses(t *testing.T) {
	isUpdate := func(p post) bool { return p.method == "chat.update" }
	open := func(t *testing.T) (*stubInbox, *Bridge, *fakeSlack) {
		s, b, fs, _ := newStub(t)
		s.update(func() {
			s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
			s.details[stubRun] = atStage("review", ir.KindAgent, 1, approval("task/1", "One?"))
		})
		b.pollOnce(t.Context())
		return s, b, fs
	}
	t.Run("once", func(t *testing.T) {
		s, b, fs := open(t)
		fs.refuse(isUpdate)
		clickApprove(t, b, fs, "One?")
		require.Contains(t, visible(fs), "*One?* [Approve] [Reject]")
		s.update(func() { s.details[stubRun] = atStage("ship", ir.KindAgent, 1) })
		fs.refuse(nil)
		b.pollOnce(t.Context())
		require.Equal(t, []string{"Working on *review*.", "*One?* <@UALICE> approved.", "Working on *ship*."}, visible(fs))
	})
	t.Run("always", func(t *testing.T) {
		s, b, fs := open(t)
		fs.refuse(isUpdate)
		clickApprove(t, b, fs, "One?")
		s.update(func() { s.details[stubRun] = atStage("ship", ir.KindAgent, 1) })
		for range maxUpdates + 2 {
			b.pollOnce(t.Context())
		}
		want := []string{"Working on *review*.", "*One?* [Approve] [Reject]", "Working on *ship*.", ended("One?", "<@UALICE> approved.")}
		require.Equal(t, want, visible(fs))
		clickApprove(t, b, fs, "One?")
		require.Equal(t, 1, toldAlice(fs, "This task is already decided."), "a click on the old buttons")

		again := restart(b)
		for range maxUpdates + 2 {
			again.pollOnce(t.Context())
		}
		require.Equal(t, want, visible(fs), "a restart posts no second note")
		fs.refuse(nil)
		restart(b).pollOnce(t.Context())
		want[1] = "*One?* <@UALICE> approved."
		require.Equal(t, want, visible(fs), "a restart tries the message again")
	})
	t.Run("lost in a restart", func(t *testing.T) {
		s, b, fs := open(t)
		fs.refuse(isUpdate)
		clickApprove(t, b, fs, "One?")
		fs.refuse(nil)
		d := atStage("ship", ir.KindAgent, 1)
		d.Decisions = []engine.TaskDecision{{Task: "task/1", Step: "review", Outcome: engine.OutcomeApproved, Bridged: true}}
		s.update(func() { s.details[stubRun] = d })
		restart(b).pollOnce(t.Context())
		require.Contains(t, visible(fs), "*One?* Approved.")
	})
	t.Run("then a click", func(t *testing.T) {
		s, b, fs := open(t)
		fs.refuse(isUpdate)
		s.update(func() { s.details[stubRun] = atStage("ship", ir.KindAgent, 1) })
		b.pollOnce(t.Context())
		fs.refuse(nil)
		clickApprove(t, b, fs, "One?")
		require.Contains(t, visible(fs), "*One?* <@UALICE> approved.", "the click says more than the poll")
	})
	t.Run("a rate limit", func(t *testing.T) {
		s, b, fs := open(t)
		tries := 0
		fs.mu.Lock()
		fs.limited = func(p post) bool {
			if isUpdate(p) {
				tries++
			}
			return isUpdate(p)
		}
		fs.mu.Unlock()
		clickApprove(t, b, fs, "One?")
		s.update(func() { s.details[stubRun] = atStage("ship", ir.KindAgent, 1) })
		for range maxUpdates + 2 {
			b.pollOnce(t.Context())
		}
		fs.mu.Lock()
		require.Equal(t, 1, tries, "the bridge waits as long as Slack asks")
		fs.limited = nil
		fs.mu.Unlock()
		require.Equal(t, []string{"Working on *review*.", "*One?* [Approve] [Reject]", "Working on *ship*."}, visible(fs))
		b.mu.Lock()
		b.updateWait = time.Time{}
		b.mu.Unlock()
		b.pollOnce(t.Context())
		require.Equal(t, []string{"Working on *review*.", "*One?* <@UALICE> approved.", "Working on *ship*."}, visible(fs))
	})
}

// TestTwoPeopleClick has alice approve a task and bob then reject it from the buttons his
// Slack still shows, and alice click hers twice.
func TestTwoPeopleClick(t *testing.T) {
	s, b, fs, _ := newStub(t)
	b.config.People["slack:T1/UBOB"] = Person{User: "bob"}
	decided := false
	wrapInbox(t, b, bobIsLate(&decided))
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("approve_plan", ir.KindApproval, 1, approval(gateTask(1), "Plan A"))
	})
	b.pollOnce(t.Context())
	stale := taskMessage(t, fs, "Plan A")
	clickOn(b, t, stale, "UALICE", 0)
	clickOn(b, t, stale, "UBOB", 1)
	clickOn(b, t, stale, "UALICE", 0)
	b.pollOnce(t.Context())
	require.Equal(t, []string{"*Plan A* <@UALICE> approved."}, visible(fs))
	require.Equal(t, 1, fs.updated())
	require.Len(t, fs.sent(func(p post) bool { return p.method == "chat.postEphemeral" && p.user == "UBOB" }), 1)
	require.Equal(t, 1, toldAlice(fs, "This task is already decided."))
}

// TestALostAnswerToATaskPost has Slack store a task's message twice. Both lose their buttons.
func TestALostAnswerToATaskPost(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("review", ir.KindAgent, 1, approval("task/1", "One?"))
	})
	var lost *post
	fs.refuse(func(p post) bool {
		if lost != nil {
			return p.method == "chat.update" && p.ts == lost.ts
		}
		if p.text != "One?" {
			return false
		}
		fs.posts = append(fs.posts, p)
		lost = &p
		return true
	})
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	clickOn(b, t, *lost, "UALICE", 0)
	require.Equal(t, 1, count(visible(fs), "*One?* <@UALICE> approved."), "%q", visible(fs))
	fs.refuse(nil)
	restart(b).pollOnce(t.Context())
	require.Equal(t, 2, count(visible(fs), "*One?* <@UALICE> approved."), "%q", visible(fs))
}

// TestADeletedCopyOfATask deletes one of a task's two messages. The other says who decided,
// so the thread doesn't say it again.
func TestADeletedCopyOfATask(t *testing.T) {
	s, b, fs, _ := newStub(t)
	d := atStage("review", ir.KindAgent, 1, approval("task/1", "One?"))
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = d
	})
	stored := false
	fs.refuse(func(p post) bool {
		if stored || p.text != "One?" {
			return false
		}
		fs.posts = append(fs.posts, p)
		stored = true
		return true
	})
	b.pollOnce(t.Context())
	b.pollOnce(t.Context())
	first := fs.sent(func(p post) bool { return p.text == "One?" })[0]
	b = restart(b)
	b.pollOnce(t.Context())
	fs.remove(first.ts)
	clickApprove(t, b, fs, "One?")
	s.update(func() { s.details[stubRun] = atStage("ship", ir.KindAgent, 1) })
	for range maxUpdates + 2 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, []string{"Working on *review*.", "*One?* <@UALICE> approved.", "Working on *ship*."}, visible(fs))
	require.Empty(t, b.threads[stubRun].notes)
}

// TestADecisionAPollLate has a poll read the run before a decision and its tasks after it. The
// thread waits for the next poll, which says how the task ended.
func TestADecisionAPollLate(t *testing.T) {
	linear := func(step string, kind ir.StepKind, tasks ...inbox.TaskItem) inbox.RunDetail {
		var d inbox.RunDetail
		d.Status, d.Step, d.Kind, d.Tasks = string(engine.ExecutionRunning), step, kind, tasks
		return d
	}
	graph := func(step string, kind ir.StepKind, tasks ...inbox.TaskItem) inbox.RunDetail {
		return atStage(step, kind, 1, tasks...)
	}
	for name, tt := range map[string]struct {
		at   func(string, ir.StepKind, ...inbox.TaskItem) inbox.RunDetail
		kind ir.StepKind
		task string
	}{
		"linear":   {linear, ir.KindApproval, "/s/ok/h"},
		"graph":    {graph, ir.KindApproval, "/s/ok/v1/h"},
		"for each": {graph, ir.KindForEach, "/s/ok/0/s/gate/v1/h"},
	} {
		t.Run(name, func(t *testing.T) {
			s, b, fs, _ := newStub(t)
			s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}} })
			see := func(d inbox.RunDetail) {
				s.update(func() { s.details[stubRun] = d })
				b.pollOnce(t.Context())
			}
			task := stubRun + tt.task
			// A list that leaves the task out once doesn't end it.
			for range 2 {
				see(tt.at("ok", tt.kind, approval(task, "Plan A")))
				see(tt.at("ok", tt.kind))
			}
			require.Contains(t, visible(fs), "*Plan A* [Approve] [Reject]")
			decided := tt.at("ok", tt.kind)
			decided.Decisions = []engine.TaskDecision{{Task: task, Step: "ok", Outcome: engine.OutcomeApproved}}
			see(decided)
			require.Contains(t, visible(fs), "*Plan A* Approved in the inbox.")
		})
	}
}

// TestHowATaskEnded is the line in place of the buttons for each way a task ends outside the
// thread.
func TestHowATaskEnded(t *testing.T) {
	const task = stubRun + "/s/ok/v1/h"
	by := func(outcome string, bridged bool) inbox.RunDetail {
		d := atStage("next", ir.KindAgent, 1)
		d.Decisions = []engine.TaskDecision{{Task: "other", Outcome: engine.OutcomeApproved}, {Task: task, Step: "ok", Outcome: outcome, Bridged: bridged}}
		return d
	}
	// The approval of the second visit failed the run, and only the first visit's task is open.
	failed := closedAt(time.Now())
	failed.ID, failed.Status, failed.FailureType, failed.FailedStep = stubRun, "Failed", engine.ErrRejected, "ok"
	failed.Decisions = []engine.TaskDecision{{Task: stubRun + "/s/ok/v2/h", Step: "ok", Outcome: engine.OutcomeRejected}}
	replied := atStage("plan", ir.KindAgent, 2)
	replied.Transitions = []engine.Transition{{From: "ok", To: "plan", RepliedTask: task}}
	cancelled := closedAt(time.Now())
	cancelled.Status = "Canceled"
	for want, d := range map[string]inbox.RunDetail{
		"Approved in the inbox.":              by(engine.OutcomeApproved, false),
		"Rejected in the inbox.":              by(engine.OutcomeRejected, false),
		"Approved.":                           by(engine.OutcomeApproved, true),
		"Rejected.":                           by(engine.OutcomeRejected, true),
		"Nobody answered in time.":            by(engine.OutcomeTimedOut, false),
		"Sent to the *plan* agent to answer.": replied,
		"No longer open.":                     atStage("next", ir.KindAgent, 1),
		"No longer open. The run ended.":      cancelled,
	} {
		require.Equal(t, want, howItEnded(task, d))
	}
	require.Equal(t, "No longer open. The run ended.", howItEnded(task, failed))
	failed.FailureType, failed.Decisions = engine.ErrHumanDeadline, nil
	require.Equal(t, "No longer open. The run ended.", howItEnded(task, failed))
}

func TestHowARunEnded(t *testing.T) {
	const task = stubRun + "/s/ok/v2/h"
	run := func(status, failure, step string) inbox.RunDetail {
		var d inbox.RunDetail
		d.ID, d.Status, d.FailureType, d.FailedStep = stubRun, status, failure, step
		return d
	}
	declined := func(outcome string, last bool) inbox.RunDetail {
		d := run("Completed", "", "")
		d.Declined, d.Decisions = last, []engine.TaskDecision{{Task: task, Step: "ok", Outcome: outcome}}
		return d
	}
	alice := map[string]string{task: "<@UALICE>"}
	for _, tt := range []struct {
		run       inbox.RunDetail
		rejecters map[string]string
		want      string
	}{
		{run("Completed", "", ""), alice, "Run completed."},
		{declined(engine.OutcomeRejected, true), alice, "Run ended: <@UALICE> rejected *ok*."},
		{declined(engine.OutcomeRejected, true), map[string]string{"other": "<@UBOB>"}, "Run ended: *ok* was rejected."},
		{declined(engine.OutcomeTimedOut, true), nil, "Run ended: nobody answered *ok* in time."},
		{declined(engine.OutcomeRejected, false), alice, "Run completed."},
		{run("Failed", engine.ErrRejected, "ok"), alice, "Run failed: <@UALICE> rejected *ok*."},
		{run("Failed", engine.ErrRejected, "ok"), map[string]string{task: "<@UALICE>", stubRun + "/s/ok/v1/h": "<@UBOB>"}, "Run failed: *ok* was rejected."},
		{run("Failed", engine.ErrRejected, "review"), alice, "Run failed: *review* was rejected."},
		{run("Failed", engine.ErrHumanDeadline, "ok"), alice, "Run failed: nobody answered *ok* in time."},
		{run("Failed", engine.ErrAgentFailed, "ok"), alice, "Run failed at step *ok*."},
		{run("Canceled", "", ""), nil, "Run canceled."},
		{run("TimedOut", "", ""), nil, "Run timed out."},
	} {
		require.Equal(t, tt.want, ending(tt.run, tt.rejecters))
	}
}

func TestStageLines(t *testing.T) {
	linear := inbox.RunDetail{Step: "build"}
	for _, tt := range []struct {
		run  inbox.RunDetail
		want string
	}{
		{atStage("plan", ir.KindAgent, 1), "Working on *plan*."},
		{atStage("implement", ir.KindAgent, 2), "Working on *implement* again (2nd time)."},
		{atStage("ci", ir.KindWaitEvent, 1), "Waiting for *ci*."},
		{atStage("ci", ir.KindWaitEvent, 3), "Waiting for *ci* again (3rd time)."},
		{atStage("approve_plan", ir.KindApproval, 1), "Waiting for a decision at *approve_plan*."},
		{linear, "Working on *build*."},
		{closedAt(time.Now()), ""},
	} {
		_, line := where(tt.run)
		require.Equal(t, tt.want, line)
	}
	for n, want := range map[int]string{4: "4th", 11: "11th", 12: "12th", 13: "13th", 21: "21st", 22: "22nd", 23: "23rd", 50: "50th", 112: "112th"} {
		require.Equal(t, want, ordinal(n))
	}
}

// TestAnApprovalStageHasOneMessage posts no line for an approval whose task the inbox lists a
// poll later, and one for an approval that the channel's reader can't see.
func TestAnApprovalStageHasOneMessage(t *testing.T) {
	s, b, fs, _ := newStub(t)
	bare := atStage("approve_plan", ir.KindApproval, 1)
	see := func(d inbox.RunDetail) {
		s.update(func() { s.details[stubRun] = d })
		b.pollOnce(t.Context())
	}
	s.update(func() { s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}} })
	see(bare)
	require.Empty(t, visible(fs))
	see(atStage("approve_plan", ir.KindApproval, 1, approval(gateTask(1), "Plan A")))
	clickApprove(t, b, fs, "Plan A")
	see(bare)
	see(bare)
	require.Equal(t, []string{"*Plan A* <@UALICE> approved."}, visible(fs))
	see(atStage("approve_plan", ir.KindApproval, 2, approval(gateTask(2), "Plan B")))
	seen := visible(fs)
	see(atStage("approve_plan", ir.KindApproval, 2))
	require.Equal(t, seen, visible(fs), "the task left the list before the run left the stage")
	see(atStage("plan", ir.KindAgent, 2))
	hidden := atStage("approve_ship", ir.KindApproval, 1)
	see(hidden)
	see(hidden)
	see(hidden)
	require.Equal(t, []string{"*Plan A* <@UALICE> approved.", "*Plan B* No longer open.",
		"Working on *plan* again (2nd time).", "Waiting for a decision at *approve_ship*."}, visible(fs))
}

// bobIsLate refuses every answer after the first, except a repeat of it by the same person, as
// the inbox does.
func bobIsLate(decided *bool) func(*http.Request) int {
	return func(r *http.Request) int {
		if r.URL.Path != "/v1/tasks/respond" {
			return 0
		}
		if *decided && r.Header.Get("Impersonate-User") != "alice" {
			return http.StatusConflict
		}
		*decided = true
		return 0
	}
}

// TestAnOldNoteInAConversation restarts on a conversation where 0.32.0 posted a note under an
// answered task. The bridge takes the task's buttons away, or stops trying when Slack refuses.
func TestAnOldNoteInAConversation(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused=%t", refused), func(t *testing.T) {
			s, _, b, fs, _ := newTalkStub(t)
			root := write(t, b, fs, "D1", "", "UALICE", "clean up")
			const task = "conv/team-a/helper/abc/r1/t1/h"
			ours := func(key, title string) slack.SlackMetadata {
				payload := map[string]any{"run": talkKey("D1", root), "key": key}
				if title != "" {
					payload["title"] = title
				}
				return slack.SlackMetadata{EventType: metaType, EventPayload: payload}
			}
			fs.add(post{channel: "D1", thread: root, text: "Sure?", blocks: slack.Blocks{BlockSet: taskBlocks(approval(task, "Sure?"))}, metadata: ours("task/"+task, "Sure?")})
			fs.add(post{channel: "D1", thread: root, text: "<@UALICE> approved.", metadata: ours("answer/"+task, "")})
			tries := 0
			fs.refuse(func(p post) bool {
				if p.method == "chat.update" {
					tries++
				}
				return refused && p.method == "chat.update"
			})
			s.end(says("Done."))
			settle(t, b)
			want := []string{"*Sure?* <@UALICE> approved.", "<@UALICE> approved.", "text Done. " + strings.TrimSpace(directHint)}
			if refused {
				want[0] = "*Sure?* [Approve] [Reject]"
				require.Equal(t, maxUpdates, tries)
			}
			require.Equal(t, want, visible(fs))
		})
	}
}

// TestATaskKeepsItsTextWhenItEnds ends a task after a restart, which reads its text back from
// Slack. Then alice clicks its old button, after one more restart.
func TestATaskKeepsItsTextWhenItEnds(t *testing.T) {
	s, b, fs, _ := newStub(t)
	title := strings.Repeat("Ship it? ", 50) + "End"
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("review", ir.KindAgent, 1, approval("task/1", title))
	})
	b.pollOnce(t.Context())
	old := taskMessage(t, fs, title)
	b = restart(b)
	b.pollOnce(t.Context())
	clickOn(b, t, old, "UALICE", 0)
	want := []string{"Working on *review*.", "*" + title + "* <@UALICE> approved."}
	require.Equal(t, want, visible(fs))

	b = restart(b)
	b.pollOnce(t.Context())
	clickOn(b, t, old, "UALICE", 0)
	require.Equal(t, 1, toldAlice(fs, "This task is already decided."))
	require.Equal(t, want, visible(fs))
	require.Empty(t, b.threads[stubRun].notes, "the bridge logs waiting notes when it forgets a thread")
}

// TestAPollDuringAnUpdate polls while Slack still works on the change a click asked for.
func TestAPollDuringAnUpdate(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("review", ir.KindAgent, 1, approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	polled := make(chan struct{})
	first := true
	fs.refuse(func(p post) bool {
		if p.method == "chat.update" && first {
			first = false
			go func() { b.pollOnce(t.Context()); close(polled) }()
			select {
			case <-polled:
			case <-time.After(testutil.Scale(2 * time.Second)):
			}
		}
		return false
	})
	clickApprove(t, b, fs, "One?")
	<-polled
	require.Equal(t, 1, fs.updated())
}

// TestATaskSlackNeverShowed ends a task whose post Slack refused. The thread still says how.
func TestATaskSlackNeverShowed(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("review", ir.KindAgent, 1, approval("task/1", "One?"))
	})
	fs.refuse(func(p post) bool { return p.text == "One?" })
	b.pollOnce(t.Context())
	d := atStage("ship", ir.KindAgent, 1)
	d.Decisions = []engine.TaskDecision{{Task: "task/1", Step: "ok", Outcome: engine.OutcomeApproved}}
	s.update(func() { s.details[stubRun] = d })
	b.pollOnce(t.Context())
	require.Contains(t, visible(fs), ended("One?", "Approved in the inbox."))
}

// TestAnApproverIsNoRejecter has alice approve the first visit of an approval that someone else
// rejects on the second.
func TestAnApproverIsNoRejecter(t *testing.T) {
	s, b, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("approve_plan", ir.KindApproval, 1, approval(gateTask(1), "Plan A"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "Plan A")
	end := closedAt(time.Now())
	end.Status, end.FailureType, end.FailedStep = "Failed", engine.ErrRejected, "approve_plan"
	s.update(func() { s.details[stubRun] = end })
	b.pollOnce(t.Context())
	require.Equal(t, []string{"*Plan A* <@UALICE> approved.", "Run failed: *approve_plan* was rejected."}, visible(fs))
}

// TestAFailedItemNamesNobody has alice reject one item of a forEach and the run fail on a
// rejection, while another item's task is open. Either item may have failed the run.
func TestAFailedItemNamesNobody(t *testing.T) {
	s, b, fs, _ := newStub(t)
	item := func(i int) string { return fmt.Sprintf("%s/s/each/%d/s/ok/h", stubRun, i) }
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = atStage("each", ir.KindForEach, 1, approval(item(0), "One?"), approval(item(1), "Two?"))
	})
	b.pollOnce(t.Context())
	clickOn(b, t, taskMessage(t, fs, "One?"), "UALICE", 1)
	end := closedAt(time.Now())
	end.Status, end.FailureType, end.FailedStep = "Failed", engine.ErrRejected, "ok"
	s.update(func() { s.details[stubRun] = end })
	b.pollOnce(t.Context())
	require.Equal(t, []string{"Working on *each*.", "*One?* <@UALICE> rejected.",
		"*Two?* No longer open. The run ended.", "Run failed: *ok* was rejected."}, visible(fs))
}
