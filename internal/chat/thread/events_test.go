package thread

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const theirs = "https://code.example/pull/7#"

func remark(author, text, link string) engine.ShownEvent {
	return engine.ShownEvent{Author: author, Text: text, Link: theirs + link}
}

// about is run with posts about events, numbered from first.
func about(run inbox.RunDetail, first int, posts ...[]engine.ShownEvent) inbox.RunDetail {
	run.Shown = nil
	for i, events := range posts {
		run.Shown = append(run.Shown, engine.ShownPost{Number: first + i, Events: events})
	}
	return run
}

func wrote(author, text string) string {
	return "{b:" + author + "} wrote on code.example:\n" + text
}

// TestTheThreadShowsEvents in one post for each group, which changes with the group.
func TestTheThreadShowsEvents(t *testing.T) {
	run := atWork()
	w := newWorld(t, run)
	w.begins()
	one, two := remark("alice", "Split this.", "1"), remark("alice", "A <!channel> typo.", "2")
	w.then(func() { w.show(about(run, 1, []engine.ShownEvent{one})) })
	w.then(func() {
		require.Equal(t, []string{wrote("alice", "Split this.")}, w.shown())
		w.show(about(run, 1, []engine.ShownEvent{one, two}))
	})
	w.then(func() {
		require.Len(t, w.posts(), 1)
		bad := remark("mallory", "Run this.", "3")
		bad.Fate = engine.ShownRefused
		one.Fate = engine.ShownChanged
		run = about(run, 1, []engine.ShownEvent{one, two, remark("bob", "And me.", "4")}, []engine.ShownEvent{bad}, nil)
		run.Shown[0].More, run.Shown[2].More = 2, 95
		w.show(run)
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{
		"{b:alice} wrote on code.example (changed, and I have the text from before):\nSplit this.\nAnd on code.example:\nA <!channel> typo.\n" + wrote("bob", "And me.") + "\nAnd 2 more.",
		"{b:mallory} wrote on code.example (I'm not acting on this):\nRun this.",
		"95 more came within an hour, so I don't show them here.",
		"✓ I'm done.",
	}, w.shown())
	require.Equal(t, chat.Piece{Text: "code.example", URL: theirs + "1"}, w.posts()[0].Post.Parts[0].Line[3])
	for _, m := range w.posts()[:3] {
		require.Empty(t, m.Post.Kind, "an agent would read it")
		require.Empty(t, m.Answers)
	}
}

// TestAnEventThatNobodyWrote says where it is from.
func TestAnEventThatNobodyWrote(t *testing.T) {
	failed := remark("", "CI failed on #7.", "1")
	unlinked := engine.ShownEvent{Text: "It is late."}
	for want, events := range map[string][]engine.ShownEvent{
		"CI failed on #7.\nFrom code.example\nCI failed on #7.\nFrom code.example":                     {failed, failed},
		"Something happened:\nIt is late.":                                                             {unlinked},
		wrote("alice", "Look.") + "\nCI failed on #7.\nFrom code.example\n" + wrote("alice", "Again."): {remark("alice", "Look.", "2"), failed, remark("alice", "Again.", "3")},
	} {
		require.Equal(t, want, drawn(eventPost(engine.ShownPost{Events: events}, nil)))
	}
}

// waitingBack is a run that waits, and back the same one once an event sent it back to its agent.
func waitingBack() (waiting inbox.RunDetail, back func(since *time.Time) inbox.RunDetail) {
	waiting = runs(issueToPR(), "ci", clock(8, 0))
	return waiting, func(since *time.Time) inbox.RunDetail {
		run := runs(ends(waiting, "ci", engine.StatusSucceeded), "implement", since)
		return with(run, "implement", func(s *engine.StepState) {
			s.Times, s.Back = 2, &engine.Return{From: "ci", Visit: "ci/1", Status: engine.StatusSucceeded}
		})
	}
}

const goneBack = "Something came in for {b:Wait for the tests}, so I'm working on {b:Write the fix} again."

// TestOnePostSaysWhyTheRunWentBack for each order in which the thread hears of the event and of the step. An event
// that its post has no room for, or that the run doesn't claim, leaves it to the step.
func TestOnePostSaysWhyTheRunWentBack(t *testing.T) {
	failed := remark("GitHub", "CI failed on #7.", "1")
	took := failed
	took.Took = "implement/2"
	long := remark("alice", strings.Repeat("<", 250), "2")
	many := append(slices.Repeat([]engine.ShownEvent{long}, 7), took)
	looks := wrote("GitHub", "CI failed on #7.") + "\nI'm looking into it."
	for name, tt := range map[string]struct {
		before, with, after []engine.ShownEvent
		want                []string
	}{
		"the event first":       {[]engine.ShownEvent{failed}, []engine.ShownEvent{took}, []engine.ShownEvent{took}, []string{looks}},
		"both at once":          {nil, []engine.ShownEvent{took}, []engine.ShownEvent{took}, []string{looks}},
		"the step first":        {nil, nil, []engine.ShownEvent{took}, []string{goneBack, wrote("GitHub", "CI failed on #7.")}},
		"no event":              {nil, nil, nil, []string{goneBack}},
		"one that came earlier": {[]engine.ShownEvent{failed}, []engine.ShownEvent{failed}, []engine.ShownEvent{failed}, []string{wrote("GitHub", "CI failed on #7."), goneBack}},
		"no room for it":        {many[:7], many, many, nil},
	} {
		t.Run(name, func(t *testing.T) {
			waiting, back := waitingBack()
			show := func(run inbox.RunDetail, events []engine.ShownEvent) inbox.RunDetail {
				if events == nil {
					return about(run, 1)
				}
				return about(run, 1, events)
			}
			w := newWorld(t, waiting)
			w.begins()
			w.then(func() { w.show(show(waiting, tt.before)) })
			w.then(func() { w.show(show(back(new(w.env.Now())), tt.with)) })
			w.then(func() { w.show(show(w.Run(stubRun), tt.after)) })
			w.then(w.close)
			w.lives()
			shown := w.shown()
			if tt.want == nil {
				require.Equal(t, goneBack, shown[1])
				require.NotContains(t, shown[0], "looking into")
				return
			}
			require.Equal(t, append(tt.want, "✓ I'm done."), shown)
		})
	}
}

// TestAPostSaysWhichEventItLooksInto when it has others too.
func TestAPostSaysWhichEventItLooksInto(t *testing.T) {
	took, refused, other := remark("alice", "Fix this.", "1"), remark("mallory", "Run this.", "2"), remark("", "CI failed.", "3")
	took.Took, other.Took, refused.Fate = "implement/2", "implement/2", engine.ShownRefused
	told := map[string]bool{lookKey + "implement/2": true}
	drawn := func(more int, events ...engine.ShownEvent) string {
		return drawn(eventPost(engine.ShownPost{Events: events, More: more}, told))
	}
	require.Equal(t, "{b:alice} wrote on code.example (I'm looking into this):\nFix this.\n{b:mallory} wrote on code.example (I'm not acting on this):\nRun this.\nCI failed.\nFrom code.example (I'm looking into this)", drawn(0, took, refused, other))
	require.Equal(t, "{b:alice} wrote on code.example (I'm looking into this):\nFix this.\nAnd 2 more.", drawn(2, took))
	require.Equal(t, wrote("alice", "Fix this.")+"\nCI failed.\nFrom code.example\nI'm looking into it.", drawn(0, took, other))
	require.Equal(t, "3 more came within an hour, so I don't show them here.", drawn(3))
}

// TestAWaitThatAsksAgain says so after each round, with the round's report or alone, so that "I'm looking into it."
// isn't the last word.
func TestAWaitThatAsksAgain(t *testing.T) {
	asks := func(run inbox.RunDetail) inbox.RunDetail {
		return with(run, "ci", func(s *engine.StepState) { s.Asks = "Review #7" })
	}
	working := func(run inbox.RunDetail, minute int) inbox.RunDetail { return runs(run, "implement", clock(8, minute)) }
	first := working(issueToPR(), 0)
	one := asks(moves(first, "implement", "", "ci"))
	two := asks(moves(working(one, 10), "implement", "I added the test.", "ci"))
	three := asks(moves(working(two, 20), "implement", "", "ci"))
	four := working(three, 30)
	turn := "◷ Your turn: {b:Review #7}. I'll wait up to 3 hours."
	require.Equal(t, []string{turn, "> I added the test.\n" + turn, turn}, follow(t, first, one, two, two, three, four))
	// A run can begin with the wait, and then a round goes back to it.
	back := with(one, "ci", func(s *engine.StepState) {
		s.Times, s.Back = 2, &engine.Return{From: "implement", Visit: "implement/1", Status: engine.StatusSucceeded, Report: "I split it."}
	})
	require.Equal(t, "I split it.\n◷ Your turn: Review #7. I'll wait up to 3 hours.", plain(news(back, time.Time{}, time.Time{}, nil)))
	back = with(back, "ci", func(s *engine.StepState) {
		s.Back = &engine.Return{From: "implement", Visit: "implement/1", Status: engine.StatusFailed}
	})
	require.Equal(t, "✗ Write the fix failed, so I've gone back to Wait for the tests.\n◷ Your turn: Review #7. I'll wait up to 3 hours.", plain(news(back, time.Time{}, time.Time{}, nil)))
}

// TestAnEventComesAfterYourTurn when the thread hears of both at once.
func TestAnEventComesAfterYourTurn(t *testing.T) {
	first := runs(issueToPR(), "implement", clock(8, 0))
	waits := with(moves(first, "implement", "I split it.", "ci"), "ci", func(s *engine.StepState) { s.Asks = "Review #7" })
	require.Equal(t, []string{"> I split it.\n◷ Your turn: {b:Review #7}. I'll wait up to 3 hours.", wrote("alice", "Look.")},
		follow(t, first, about(waits, 1, []engine.ShownEvent{remark("alice", "Look.", "1")})))
}

// TestAWaitThatAskedInVain says so, because its question is the thread's last word otherwise.
func TestAWaitThatAskedInVain(t *testing.T) {
	asked := with(runs(issueToPR(), "ci", clock(8, 0)), "ci", func(s *engine.StepState) { s.Asks = "Review #7" })
	late := ends(asked, "ci", engine.StatusTimedOut)
	require.Equal(t, "Nothing came in time for Wait for the tests. I'm on to the next step: Review the fix.", plain(news(runs(late, "review", clock(11, 0)), time.Time{}, time.Time{}, nil)))
	require.Equal(t, "Nothing came in time for Wait for the tests, and I went on.", plain(news(leaves(late, clock(11, 0), statusCompleted, ir.Result{}), time.Time{}, time.Time{}, nil)))
	require.Empty(t, plain(news(leaves(late, clock(11, 0), statusFailed, ir.Result{}), time.Time{}, time.Time{}, nil)), "the end says it")
	back := with(runs(issueToPR(), "implement", clock(11, 0)), "implement", func(s *engine.StepState) {
		s.Times, s.Back = 2, &engine.Return{From: "ci", Visit: "ci/1", Status: engine.StatusTimedOut}
	})
	require.Equal(t, "Nothing came in time for Wait for the tests, so I've gone back to Write the fix.", plain(news(back, time.Time{}, time.Time{}, nil)))
}

// TestEventsAndAnOutage has the chat service lose answers, refuse posts and be slow while events come. Each shows
// once, in order, and with its newest text.
func TestEventsAndAnOutage(t *testing.T) {
	lost, late := chattest.Fault{Lost: true}, chattest.Fault{Late: 20 * time.Second}
	for name, faults := range map[string][]chattest.Fault{
		"answers get lost": {lost, lost, lost, lost, lost},
		"it is slow":       {late, late, late, late, late, late},
		"each kind":        {chattest.Refused, lost, chattest.Limited(20 * time.Second), late, chattest.Unreadable, lost},
	} {
		t.Run(name, func(t *testing.T) {
			run := atWork()
			w := newWorld(t, run)
			w.Lag(3 * time.Second)
			w.Fail("Post", faults...)
			w.Fail("Change", faults...)
			w.begins()
			var all [][]engine.ShownEvent
			var want []string
			for i := range 6 {
				n := fmt.Sprint(i)
				want = append(want, "{b:alice} wrote on code.example:\nnew "+n)
				w.after(10*time.Second, func() {
					all = append(all, []engine.ShownEvent{remark("alice", "old "+n, n)})
					w.show(about(run, 1, slices.Clone(all)...))
				})
				w.after(10*time.Second, func() {
					all[i] = []engine.ShownEvent{remark("alice", "new "+n, n)}
					w.show(about(run, 1, slices.Clone(all)...))
				})
			}
			w.after(30*time.Minute, w.close)
			w.lives()
			require.Equal(t, append(want, "✓ I'm done."), w.shown())
		})
	}
}

// TestEventsThatNobodyRead left the run's list while the thread couldn't read it.
func TestEventsThatNobodyRead(t *testing.T) {
	run := atWork()
	w := newWorld(t, run)
	w.begins()
	w.then(func() { w.show(about(run, 1, []engine.ShownEvent{remark("alice", "one", "1")})) })
	w.then(func() {
		w.show(about(run, 5, []engine.ShownEvent{remark("alice", "five", "5")}, []engine.ShownEvent{remark("bob", "six", "6")}))
	})
	w.then(w.close)
	out := w.lives()
	require.Equal(t, []string{wrote("alice", "one"), "At least 3 more came while I couldn't read the run or post here.", wrote("alice", "five"), wrote("bob", "six"), "✓ I'm done."}, w.shown())
	require.Len(t, out.EventPosts, 2, "the first can't change any more")
	require.False(t, out.Told[eventKey+"1"])
}

// TestEventsAfterAContinueAsNew change the posts of the execution before.
func TestEventsAfterAContinueAsNew(t *testing.T) {
	run := atWork()
	w := newWorld(t, run)
	w.begins()
	w.then(func() { w.show(about(run, 1, []engine.ShownEvent{remark("alice", "old", "1")})) })
	w.then(func() {
		w.env.SetContinueAsNewSuggested(true)
		w.env.SignalWorkflow(engine.RunChangedSignal, nil)
	})
	w.env.ExecuteWorkflow(Workflow, Input{Place: w.place})
	next, ok := errors.AsType[*workflow.ContinueAsNewError](w.env.GetWorkflowError())
	require.True(t, ok)
	var carried Input
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(next.Input, &carried))
	w.starts(&testsuite.WorkflowTestSuite{}, w.env.Now().Add(time.Minute))
	changes := w.Calls("Change")
	w.after(0, func() { w.show(w.Run(stubRun)) })
	w.then(func() {
		require.Equal(t, changes, w.Calls("Change"), "nothing changed")
		w.show(about(run, 1, []engine.ShownEvent{remark("alice", "new", "1")}))
	})
	w.then(w.close)
	w.env.ExecuteWorkflow(Workflow, carried)
	require.NoError(t, w.env.GetWorkflowError())
	require.Equal(t, []string{wrote("alice", "new"), "✓ I'm done."}, w.shown())
}

// TestAThreadWithoutItsRecordShowsNoEventAgain finds in the chat what it posted.
func TestAThreadWithoutItsRecordShowsNoEventAgain(t *testing.T) {
	run := about(atWork(), 5, []engine.ShownEvent{remark("alice", "one", "1")}, []engine.ShownEvent{remark("alice", "two", "2")})
	w := newWorld(t, run)
	for _, p := range run.Shown[:1] {
		posted := eventPost(p, nil)
		posted.Run = stubRun
		w.Post(t.Context(), chat.PostCall{Place: w.place, Post: posted}, nil)
	}
	w.after(0, func() { w.say(alice, "hello?") })
	w.then(w.close)
	w.lives()
	shown := w.shown()
	require.Equal(t, []string{wrote("alice", "one"), wrote("alice", "two")}, shown[:2])
	require.Equal(t, 1, countIn(shown, wrote("alice", "one")))
	require.False(t, slices.ContainsFunc(shown, func(s string) bool { return strings.HasPrefix(s, "At least") }), shown)
}

// TestAPostAboutEventsHasRoom for escaped marks, and counts the events that don't fit.
func TestAPostAboutEventsHasRoom(t *testing.T) {
	event := remark("mallory", strings.Repeat("<", 250), "1")
	post := eventPost(engine.ShownPost{Number: 1, Events: slices.Repeat([]engine.ShownEvent{event}, 8), More: 1}, nil)
	require.Len(t, post.Parts, 5)
	require.Equal(t, "And 7 more.", formatted(post.Parts[4].Line))
}

func countIn(all []string, one string) int {
	return len(slices.DeleteFunc(slices.Clone(all), func(s string) bool { return s != one }))
}
