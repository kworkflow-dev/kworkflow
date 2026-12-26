package slackbridge

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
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
func fromBridge(fs *fakeSlack) []post { return fs.sent(func(p post) bool { return p.bot == "" }) }

// TestAThreadStartsWhenItsRunNeedsAPerson is the whole thread of a run that worked alone at first, for
// someone who never heard of it.
func TestAThreadStartsWhenItsRunNeedsAPerson(t *testing.T) {
	inThread := func(p post) bool { return p.thread != "" }
	anywhere := func(post) bool { return true }
	for name, tt := range map[string]struct {
		restarts bool
		lose     func(post) bool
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
			require.Contains(t, bridgeThreads(fs)[0].text, "*issue #12: Fix the flaky test*\nWaiting for a decision: *Approve the plan*")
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

// TestTheNewsOfALongRun has 50 steps with reports of 500 characters before a run needs a person. Slack
// splits a text of more than 4,000 characters, and has a limit for blocks and metadata too that it
// doesn't name, so this one refuses them all at 4,000.
func TestTheNewsOfALongRun(t *testing.T) {
	for name, report := range map[string]string{"letters": strings.Repeat("a", 495), "escaped": strings.Repeat("&", 495)} {
		t.Run(name, func(t *testing.T) {
			run := waitsForAPerson()
			run.Steps, run.Tasks = nil, []inbox.TaskItem{approval(gateTask(1), "Shall I go ahead?")}
			for i := range 49 {
				step := fmt.Sprintf("%s-%02d", strings.Repeat("s", 60), i)
				at := clock(9, i)
				run.Steps = append(run.Steps, engine.StepState{Name: step, Kind: ir.KindAgent, Status: engine.StatusSucceeded, Times: 1, Since: at, Ended: at, Report: fmt.Sprintf("%02d ", i) + report})
			}
			run.Steps = append(run.Steps, engine.StepState{Name: "approve_plan", Kind: ir.KindApproval, Status: engine.StatusRunning, Times: 1, Since: clock(10, 0)})
			s, b, fs, _ := newStub(t)
			fs.refusal = func(p post) string {
				meta, err := json.Marshal(p.metadata)
				require.NoError(t, err)
				switch {
				case utf8.RuneCountInString(p.text) > 4000:
					return "msg_too_long"
				case utf8.RuneCountInString(drawn(p.blocks.BlockSet)) > 4000:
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
			posts := visible(fs)
			require.Equal(t, "*Shall I go ahead?* [Approve] [Reject]", posts[len(posts)-1])
			all := strings.Join(posts, "\n")
			for _, step := range run.Steps[:49] {
				require.Equal(t, 1, strings.Count(all, step.Report), step.Name)
			}
		})
	}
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
		fs.loseAnswers(func(p post) bool { return p.thread == "" })
		b.pollOnce(t.Context())
		fs.refuse(func(p post) bool { return p.method == "conversations.history" })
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
			root := fs.add(post{channel: "C1", bot: human, user: "UBOB", text: "lunch?"})
			fs.add(post{channel: "C1", thread: root, bot: human, user: "UALICE", text: "yes"})
			fs.remove(root)
		}
		reads := 0
		fs.limited = func(p post) bool {
			if p.method == "conversations.replies" {
				reads++
			}
			return p.method == "conversations.replies"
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

// TestOldRunsCostNoReads has an inbox that can't read the runs that failed before the bridge started. Each
// read would log an error.
func TestOldRunsCostNoReads(t *testing.T) {
	s, b, _, logs := newStub(t)
	s.update(func() {
		s.unreadable = true
		for i, ago := range []time.Duration{time.Minute, 2 * restartGap, 3 * restartGap} {
			s.list = append(s.list, inbox.RunItem{ID: fmt.Sprint("run/team-a/w/old", i), Start: oldStart,
				Status: engine.StatusOf(enumspb.WORKFLOW_EXECUTION_STATUS_FAILED), Close: b.started.Add(-ago).UTC().Format(startLayout)})
		}
	})
	for range 3 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, 1, strings.Count(logs.String(), `msg="read run"`), "one read of the run that failed during the restart")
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
	require.Equal(t, root, firstMessages(fs)[0].thread)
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
		cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command, cmd.ResponseURL = "T1", "UALICE", "start team-a/fix", "/kw", fs.server.URL+"/response"
		b.HandleCommand(t.Context(), cmd)
		var id string
		for id = range runs.starts {
		}
		require.Equal(t, want, strings.Replace(fs.commandReplies()[0], id, "ID", 1))
	}
}
