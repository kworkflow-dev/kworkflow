package slackbridge

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

func placed(place ir.Place, run inbox.RunDetail) inbox.RunDetail {
	run.Place = place
	return run
}

func waitsForAPerson() inbox.RunDetail {
	run := moves(runs(issueToPR(), "plan", clock(9, 0)), "plan", planned, "approve_plan")
	run.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	return placed(ir.PlaceWhenNeeded, run)
}

func closedAs(run inbox.RunDetail, status enumspb.WorkflowExecutionStatus) inbox.RunDetail {
	run.Tasks, run.Status, run.Close = nil, string(engine.StatusOf(status)), new(time.Now())
	return run
}

// fromBridge is all that Slack got from the bridge.
func fromBridge(fs *fakeSlack) []fakeslack.Post {
	return fs.Sent(func(p fakeslack.Post) bool { return p.Bot == "" })
}

// TestAThreadStartsWhenItsRunNeedsAPerson is the whole thread of a run that worked alone at first, for
// someone who never heard of it.
func TestAThreadStartsWhenItsRunNeedsAPerson(t *testing.T) {
	inThread := func(p fakeslack.Post) bool { return p.Thread != "" }
	anywhere := func(fakeslack.Post) bool { return true }
	for name, tt := range map[string]struct {
		restarts bool
		lose     func(fakeslack.Post) bool
	}{
		"one bridge":                        {},
		"a restart at each poll":            {restarts: true},
		"answers get lost":                  {lose: anywhere},
		"answers get lost before a restart": {lose: anywhere, restarts: true},
		"answers get lost in the thread":    {lose: inThread, restarts: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, b, fs, _ := newStub(t)
			if tt.lose != nil {
				fs.loseAnswers(tt.lose)
			}
			step := func(run inbox.RunDetail) {
				s.open(run)
				for range 4 {
					if tt.restarts {
						b = restart(b)
					}
					// The run is older than the bridge.
					b.started = *clock(12, 0)
					b.pollOnce(t.Context())
				}
			}
			step(placed(ir.PlaceWhenNeeded, runs(issueToPR(), "plan", clock(9, 0))))
			require.Empty(t, fromBridge(fs))

			asked := waitsForAPerson()
			step(asked)
			require.Len(t, bridgeThreads(fs), 1)
			require.Contains(t, bridgeThreads(fs)[0].Text, "*issue #12: Fix the flaky test*\nWaiting for a decision: *Approve the plan*")
			want := []string{"text {b:Write a plan} is done:\nquote " + planned, "*Shall I go ahead?* [Approve] [Reject]"}
			require.Equal(t, want, visible(fs))

			clickApprove(t, b, fs, "Shall I go ahead?")
			step(runs(ends(asked, "approve_plan", engine.StatusSucceeded), "implement", clock(9, 30)))
			want[1] = "*Shall I go ahead?* <@UALICE> approved."
			require.Equal(t, append(want, "text Approved. I'm on to the next step: {b:Write the fix}."), visible(fs), "from then on it is a thread like any other")
			require.Len(t, bridgeThreads(fs), 1)
			require.Empty(t, b.pending)
		})
	}
}

// TestAnAgentsAnswerNeedsNoThread has one agent answer another in a run that works alone. That opens no
// thread, and a thread that starts later says it.
func TestAnAgentsAnswerNeedsNoThread(t *testing.T) {
	s, b, fs, _ := newStub(t)
	run := placed(ir.PlaceWhenNeeded, runs(pushing(), "implement", clock(9, 0)))
	run.AgentAnswers = []engine.AgentAnswers{{Step: "implement", By: "plan", Count: 1, Visit: "implement/1", At: *clock(9, 1)}}
	s.open(run)
	b.pollOnce(t.Context())
	run = moves(run, "implement", fixed, "review")
	s.open(run)
	b.pollOnce(t.Context())
	require.Empty(t, fromBridge(fs))

	run.Tasks = []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
	s.open(run)
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
	posts := visible(fs)
	require.Contains(t, posts[0], "{b:Write a plan} answered a question from {b:Write the fix}.")
	require.Equal(t, "*Shall I go ahead?* [Approve] [Reject]", posts[len(posts)-1])
}

// longRun waits for a person after 49 steps with a report of 498 characters each, numbered.
func longRun(report string) inbox.RunDetail {
	run := waitsForAPerson()
	run.Steps = nil
	for i := range 49 {
		at := clock(9, i)
		run.Steps = append(run.Steps, engine.StepState{Name: fmt.Sprintf("%s-%02d", strings.Repeat("s", 60), i), Kind: ir.KindAgent,
			Status: engine.StatusSucceeded, Times: 1, Since: at, Ended: at, Report: fmt.Sprintf("%02d ", i) + strings.Repeat(report, 495)})
	}
	run.Steps = append(run.Steps, engine.StepState{Name: "approve_plan", Kind: ir.KindApproval, Status: engine.StatusRunning, Times: 1, Since: clock(10, 0)})
	return run
}

// tellsAll wants each report of run in fs once and in order, and the question after them.
func tellsAll(t *testing.T, fs *fakeSlack, run inbox.RunDetail) {
	t.Helper()
	posts := visible(fs)
	require.Equal(t, "*Shall I go ahead?* [Approve] [Reject]", posts[len(posts)-1])
	all, last := strings.Join(posts, "\n"), -1
	for _, step := range run.Steps[:49] {
		require.Equal(t, 1, strings.Count(all, step.Report), step.Name)
		require.Greater(t, strings.Index(all, step.Report), last, step.Name)
		last = strings.Index(all, step.Report)
	}
}

// TestTheNewsOfALongRun has a run that did much before it needs a person. Slack splits a text of more than
// 4,000 characters, and has a limit for blocks and metadata too that it doesn't name, so this one refuses
// them all at 4,000.
func TestTheNewsOfALongRun(t *testing.T) {
	for _, report := range []string{"a", "&"} {
		t.Run(report, func(t *testing.T) {
			run := longRun(report)
			s, b, fs, _ := newStub(t)
			fs.Refusal = func(p fakeslack.Post) string {
				meta, err := json.Marshal(p.Metadata)
				require.NoError(t, err)
				switch {
				case utf8.RuneCountInString(p.Text) > 4000:
					return "msg_too_long"
				case utf8.RuneCountInString(drawn(p.Blocks.BlockSet)) > 4000:
					return "msg_blocks_too_long"
				case len(meta) > 4000:
					return "metadata_too_large"
				}
				return ""
			}
			s.open(run)
			for range 2 {
				b = restart(b)
				b.pollOnce(t.Context())
			}
			require.Len(t, bridgeThreads(fs), 1)
			tellsAll(t, fs, run)
		})
	}
}

// TestALimitedPostKeepsTheOrder has Slack limit one message of several about what a run did.
func TestALimitedPostKeepsTheOrder(t *testing.T) {
	run := longRun("a")
	s, b, fs, _ := newStub(t)
	n := 0
	fs.Limited = func(p fakeslack.Post) bool {
		if p.Method == "chat.postMessage" && p.Thread != "" {
			n++
		}
		return p.Method == "chat.postMessage" && n == 3
	}
	s.open(run)
	b.pollOnce(t.Context())
	require.Len(t, visible(fs), 2)
	b.pollOnce(t.Context())
	tellsAll(t, fs, run)
}

// TestTheEndWaitsForALimitedPost has Slack limit the news before a run's end, at every poll.
func TestTheEndWaitsForALimitedPost(t *testing.T) {
	s, b, fs, _ := newStub(t)
	run := runs(issueToPR(), "plan", clock(9, 0))
	s.open(run)
	b.pollOnce(t.Context())
	fs.Limited = func(p fakeslack.Post) bool {
		return p.Method == "chat.postMessage" && p.Metadata.EventPayload["key"] != closedKey
	}
	s.open(closedAs(moves(run, "plan", planned, "implement"), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED))
	for range maxCloseTries - 1 {
		b.pollOnce(t.Context())
	}
	require.Empty(t, threadTexts(fs))
	b.pollOnce(t.Context())
	require.Len(t, threadTexts(fs), 1)
}

func TestWhichRunsGetAThread(t *testing.T) {
	works := runs(issueToPR(), "plan", clock(9, 0))
	elsewhere, stopping, declined := works, waitsForAPerson(), closedAs(works, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
	elsewhere.Elsewhere, stopping.Stopping, declined.Declined = true, true, true
	for name, tt := range map[string]struct {
		run        inbox.RunDetail
		whenNeeded bool
	}{
		"works":                      {works, false},
		"asks someone":               {waitsForAPerson(), true},
		"asks someone elsewhere":     {elsewhere, true},
		"asks while someone stops":   {stopping, false},
		"ended well":                 {closedAs(works, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED), false},
		"ended with a no":            {declined, true},
		"was canceled":               {closedAs(works, enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED), false},
		"failed":                     {closedAs(works, enumspb.WORKFLOW_EXECUTION_STATUS_FAILED), true},
		"was shut down":              {closedAs(works, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED), true},
		"ran out of time as a whole": {closedAs(works, enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT), true},
	} {
		t.Run(name, func(t *testing.T) {
			for place, want := range map[ir.Place]bool{"": true, "thread": true, ir.PlaceWhenNeeded: tt.whenNeeded, ir.PlaceNone: false} {
				s, b, fs, _ := newStub(t)
				s.open(placed(place, tt.run))
				for range 2 {
					b.pollOnce(t.Context())
				}
				require.Equal(t, want, len(bridgeThreads(fs)) == 1, "place %q", place)
				require.Equal(t, want, len(fromBridge(fs)) > 0, "place %q", place)
			}
		})
	}
}

// TestARunWithoutAThreadIsReadOnce takes away a run that gets no thread any more. A bridge that read it
// again would log that.
func TestARunWithoutAThreadIsReadOnce(t *testing.T) {
	works := runs(issueToPR(), "plan", clock(9, 0))
	well := closedAs(works, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED)
	for name, reads := range map[string][]inbox.RunDetail{
		"none":                       {placed(ir.PlaceNone, works)},
		"whenNeeded that ended well": {placed(ir.PlaceWhenNeeded, works), placed(ir.PlaceWhenNeeded, well)},
	} {
		t.Run(name, func(t *testing.T) {
			s, b, _, logs := newStub(t)
			for _, run := range reads {
				s.open(run)
				b.pollOnce(t.Context())
			}
			s.update(func() { delete(s.details, stubRun) })
			b.pollOnce(t.Context())
			require.NotContains(t, logs.String(), "read run")
			s.update(func() { s.list = nil })
			b.pollOnce(t.Context())
			require.Empty(t, b.quiet)
			require.Empty(t, b.pending)
		})
	}
}

// TestAPendingRunThatIsGone has the inbox lose a run that got no thread yet.
func TestAPendingRunThatIsGone(t *testing.T) {
	s, b, _, _ := newStub(t)
	s.open(placed(ir.PlaceWhenNeeded, runs(issueToPR(), "plan", clock(9, 0))))
	b.pollOnce(t.Context())
	s.update(func() { s.list = nil; delete(s.details, stubRun) })
	b.pollOnce(t.Context())
	require.Empty(t, b.pending)
}

// TestALostAnswerOpensNoSecondThread loses Slack's answer to a run's first message, and then the
// history that has it.
func TestALostAnswerOpensNoSecondThread(t *testing.T) {
	for _, place := range []ir.Place{"", ir.PlaceWhenNeeded} {
		s, b, fs, _ := newStub(t)
		s.open(placed(place, waitsForAPerson()))
		fs.loseAnswers(func(p fakeslack.Post) bool { return p.Thread == "" })
		b.pollOnce(t.Context())
		fs.refuse(func(p fakeslack.Post) bool { return p.Method == "conversations.history" })
		b.pollOnce(t.Context())
		require.Empty(t, threadTexts(fs))
		fs.refuse(nil)
		for range 2 {
			b.pollOnce(t.Context())
		}
		require.Len(t, bridgeThreads(fs), 1, "place %q", place)
		require.Contains(t, threadTexts(fs), "Shall I go ahead?", "place %q", place)
	}
}

// TestDeletedMessagesHideNoQuestion has people's threads whose first message someone deleted, in a channel
// where Slack limits every read of a thread.
func TestDeletedMessagesHideNoQuestion(t *testing.T) {
	for _, place := range []ir.Place{"", ir.PlaceWhenNeeded} {
		s, b, fs, _ := newStub(t)
		for range 5 {
			root := fs.Add(fakeslack.Post{Channel: "C1", Bot: fakeslack.Human, User: "UBOB", Text: "lunch?"})
			fs.Add(fakeslack.Post{Channel: "C1", Thread: root, Bot: fakeslack.Human, User: "UALICE", Text: "yes"})
			fs.Remove(root)
		}
		reads := 0
		fs.Limited = func(p fakeslack.Post) bool {
			if p.Method == "conversations.replies" {
				reads++
			}
			return p.Method == "conversations.replies"
		}
		s.open(placed(place, waitsForAPerson()))
		b.pollOnce(t.Context())
		require.Contains(t, threadTexts(fs), "Shall I go ahead?", "place %q", place)
		require.Zero(t, reads, "place %q", place)
	}
}

// TestAFailureWhileNoBridgeRan has runs that failed before the bridge started. People hear only of one
// that failed during a restart and whose thread was still to come, and once.
func TestAFailureWhileNoBridgeRan(t *testing.T) {
	for _, tt := range []struct {
		place ir.Place
		ago   time.Duration
		want  int
	}{{"", time.Minute, 0}, {ir.PlaceWhenNeeded, time.Minute, 1}, {ir.PlaceWhenNeeded, 2 * restartGap, 0}, {ir.PlaceNone, time.Minute, 0}} {
		s, b, fs, _ := newStub(t)
		s.open(placed(tt.place, closedAs(runs(issueToPR(), "plan", clock(9, 0)), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED)))
		s.list[0].Status, s.list[0].Start = engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED), oldStart
		s.list[0].Close = b.started.Add(-tt.ago).UTC().Format(startLayout)
		for range 2 {
			b.pollOnce(t.Context())
			b.pollOnce(t.Context())
			b = restart(b)
		}
		require.Len(t, bridgeThreads(fs), tt.want, "place %q, %s before", tt.place, tt.ago)
		require.Len(t, threadTexts(fs), tt.want, "place %q, %s before", tt.place, tt.ago)
	}
}

// failsAt is a whenNeeded run that worked alone and then failed at closed.
func failsAt(s *stubInbox, id string, closed time.Time) {
	status := engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED)
	s.update(func() {
		s.list = slices.DeleteFunc(s.list, func(r inbox.RunItem) bool { return r.ID == id })
		s.list = append(s.list, inbox.RunItem{ID: id, Start: oldStart, Status: status, Close: closed.UTC().Format(startLayout)})
		s.details[id] = placed(ir.PlaceWhenNeeded, closedAs(runs(issueToPR(), "plan", clock(9, 0)), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED))
	})
}

// TestFailuresDuringTheRestart has an inbox that can't read runs that failed before the bridge started,
// and one of them never. Each failed read logs an error.
func TestFailuresDuringTheRestart(t *testing.T) {
	s, b, fs, logs := newStub(t)
	reads := func() int { return strings.Count(logs.String(), `msg="read run"`) }
	never := "run/team-a/w/never"
	failsAt(s, never, b.started.Add(-time.Minute))
	s.update(func() { delete(s.details, never) })
	for i := range 3 {
		failsAt(s, fmt.Sprint("run/team-a/w/recent", i), b.started.Add(-time.Minute))
		failsAt(s, fmt.Sprint("run/team-a/w/old", i), b.started.Add(-restartGap))
	}
	s.update(func() { s.unreadable = true })
	for i := range 6 {
		b.pollOnce(t.Context())
		require.Equal(t, i+1, reads(), "one read a poll while the inbox can't answer")
	}
	s.update(func() { s.unreadable = false })
	for range 2 {
		b.pollOnce(t.Context())
	}
	require.Len(t, bridgeThreads(fs), 3, "the recent ones, whichever else can't be read")
	before := reads()
	s.update(func() {
		for i := range s.list {
			s.list[i].Close = time.Now().Add(-restartGap).UTC().Format(startLayout)
		}
	})
	b.pollOnce(t.Context())
	require.Equal(t, before, reads(), "no read once the failure is old")
	s.update(func() { s.list = nil })
	b.pollOnce(t.Context())
	require.Empty(t, b.tried)
}

// TestAFailedReadHidesNoFailure has a run that was open when the bridge started. The inbox can't read it
// after it failed, and in one case Slack limited its first message before that.
func TestAFailedReadHidesNoFailure(t *testing.T) {
	for name, limited := range map[string]bool{"a failed read": false, "a limited thread and a failed read": true} {
		t.Run(name, func(t *testing.T) {
			s, b, fs, _ := newStub(t)
			s.open(placed(ir.PlaceWhenNeeded, runs(issueToPR(), "plan", clock(9, 0))))
			b.pollOnce(t.Context())
			failsAt(s, stubRun, time.Now())
			if limited {
				fs.Limited = func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" }
				b.pollOnce(t.Context())
				fs.Limited = nil
			}
			s.update(func() { s.unreadable = true })
			for range 3 {
				b.pollOnce(t.Context())
			}
			s.update(func() { s.unreadable = false })
			for range 2 {
				b.pollOnce(t.Context())
			}
			require.Len(t, bridgeThreads(fs), 1)
			require.Len(t, threadTexts(fs), 1)
			require.Empty(t, b.pending)
		})
	}
}

// TestAFailureTheBridgeNeverReadOpen has a run from before the bridge started that closes before the
// inbox could read it once.
func TestAFailureTheBridgeNeverReadOpen(t *testing.T) {
	s, b, fs, _ := newStub(t)
	b.started = time.Now().Add(-2 * restartGap)
	failsAt(s, stubRun, time.Now().Add(-restartGap-time.Minute))
	s.update(func() { s.unreadable = true })
	b.pollOnce(t.Context())
	s.update(func() { s.unreadable = false })
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1, "it failed after the bridge started, however long ago")
}

// TestAFailureDuringTheRestartWaitsForSlack has Slack limit the thread until the failure is old.
func TestAFailureDuringTheRestartWaitsForSlack(t *testing.T) {
	s, b, fs, _ := newStub(t)
	failsAt(s, stubRun, b.started.Add(-time.Minute))
	fs.Limited = func(p fakeslack.Post) bool { return p.Method == "chat.postMessage" }
	b.pollOnce(t.Context())
	fs.Limited = nil
	failsAt(s, stubRun, b.started.Add(-restartGap))
	b.pollOnce(t.Context())
	require.Len(t, bridgeThreads(fs), 1)
}

// TestARunPastTheListStillAsks has more quiet runs than a poll reads, which the inbox's cut-short list
// dropped before one of them needed a person.
func TestARunPastTheListStillAsks(t *testing.T) {
	s, b, fs, _ := newStub(t)
	works := placed(ir.PlaceWhenNeeded, runs(issueToPR(), "plan", clock(9, 0)))
	s.open(works)
	s.update(func() {
		for i := range maxReads {
			run := inbox.RunItem{ID: fmt.Sprint("run/team-a/w/more", i), Status: engine.ExecutionRunning, Start: s.list[0].Start}
			s.list, s.details[run.ID] = append(s.list, run), works
		}
	})
	b.pollOnce(t.Context())
	s.update(func() { s.list = nil })
	for range 3 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, 1, historyCalls(fs), "one search for all of their threads")
	s.update(func() { s.details[stubRun] = waitsForAPerson() })
	for range 20 { // A poll reads all of them but one.
		b.pollOnce(t.Context())
	}
	require.Equal(t, []string{"Shall I go ahead?"}, threadTexts(fs)[1:])
}

// TestARunThatLoadsHasNoPlaceYet reads a called run before it loaded its Workflow, and one that has tried
// for too long to be left without a thread.
func TestARunThatLoadsHasNoPlaceYet(t *testing.T) {
	loading := issueToPR()
	loading.Steps = nil
	s, b, fs, _ := newStub(t)
	s.open(loading)
	s.list[0].Start = time.Now().UTC().Format(startLayout)
	b.pollOnce(t.Context())
	s.open(placed(ir.PlaceNone, runs(issueToPR(), "plan", clock(9, 0))))
	b.pollOnce(t.Context())
	require.Empty(t, fromBridge(fs))

	s, b, fs, _ = newStub(t)
	s.open(loading)
	s.list[0].Start = time.Now().Add(-loadWait).UTC().Format(startLayout)
	for range 2 {
		b.pollOnce(t.Context())
	}
	require.Len(t, bridgeThreads(fs), 1)
	s.open(placed(ir.PlaceNone, closedAs(runs(issueToPR(), "plan", clock(9, 0)), enumspb.WORKFLOW_EXECUTION_STATUS_FAILED)))
	b = restart(b)
	b.pollOnce(t.Context())
	require.Len(t, threadTexts(fs), 1, "the thread it has says how it ended")
}

// TestWhoeverAsksSeesTheRun asks for a run in Slack that would start no thread by itself.
func TestWhoeverAsksSeesTheRun(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	runs.place = ir.PlaceWhenNeeded
	root := write(t, b, fs, "C1", "", "UALICE", bot+"fix issue 78")
	b.pollOnce(t.Context())
	require.Len(t, firstMessages(fs), 1)
	require.Equal(t, root, firstMessages(fs)[0].Thread)
}

func TestTheCommandSaysThatARunIsQuiet(t *testing.T) {
	for place, want := range map[ir.Place]string{
		"":                 "Started run `ID`.",
		ir.PlaceWhenNeeded: "Started run `ID`. It gets a thread only if it needs a person or fails.",
		ir.PlaceNone:       "Started run `ID`. It gets no thread. If it needs a person, the task is in the inbox.",
	} {
		_, runs, b, fs := newAskStub(t)
		runs.requests["alice"][0].Version, runs.place = "", place
		var cmd slack.SlashCommand
		cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command, cmd.ResponseURL = "T1", "UALICE", "start team-a/fix", "/kw", fs.URL+"/response"
		b.HandleCommand(t.Context(), cmd)
		var id string
		for id = range runs.starts {
		}
		require.Equal(t, want, strings.Replace(fs.CommandReplies()[0], id, "ID", 1))
	}
}
