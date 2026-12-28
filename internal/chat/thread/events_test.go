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
	require.Equal(t, "From code.example:\nCI failed on #7.\nAnd on code.example:\nCI failed on #7.", drawn(eventPost(engine.ShownPost{Events: []engine.ShownEvent{failed, failed}})))
	require.Equal(t, "From an event:\nIt is late.", drawn(eventPost(engine.ShownPost{Events: []engine.ShownEvent{unlinked}})))
}

// TestAnEventSaysThatAnAgentLooksIntoIt once the agent has started, in the event's own post, and no other post says why
// the run went back. An event that the thread doesn't show leaves that to the step's name.
func TestAnEventSaysThatAnAgentLooksIntoIt(t *testing.T) {
	waiting := runs(issueToPR(), "ci", clock(8, 0))
	back := func(since *time.Time) inbox.RunDetail {
		run := runs(ends(waiting, "ci", engine.StatusSucceeded), "implement", since)
		return with(run, "implement", func(s *engine.StepState) {
			s.Times, s.Back = 2, &engine.Return{From: "ci", Visit: "ci/1", Status: engine.StatusSucceeded}
		})
	}
	failed := remark("GitHub", "CI failed on #7.", "1")
	w := newWorld(t, waiting)
	w.begins()
	w.then(func() { w.show(about(waiting, 1, []engine.ShownEvent{failed})) })
	w.then(func() {
		failed.Took = "implement/2"
		w.show(about(back(new(w.env.Now())), 1, []engine.ShownEvent{failed}))
	})
	w.then(func() {
		require.Equal(t, []string{wrote("GitHub", "CI failed on #7.")}, w.shown(), "the agent hasn't started")
		failed.Fate = engine.ShownTaken
		run := w.Run(stubRun)
		w.show(about(run, 1, []engine.ShownEvent{failed}))
	})
	w.then(func() {
		run := w.Run(stubRun)
		run.Shown = nil
		w.show(run)
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{wrote("GitHub", "CI failed on #7.") + "\nI'm looking into it.", "✓ I'm done."}, w.shown())
	require.Equal(t, "After Wait for the tests, I've gone back to Write the fix.", plain(news(back(clock(9, 0)), time.Time{}, time.Time{}, nil)))
}

// TestAWaitThatAsksAgain says so again only when it asks for something else.
func TestAWaitThatAsksAgain(t *testing.T) {
	asks := func(run inbox.RunDetail, what string) inbox.RunDetail {
		return with(run, "ci", func(s *engine.StepState) { s.Asks = what })
	}
	round := func(run inbox.RunDetail, minute int, report, what string) inbox.RunDetail {
		return asks(moves(runs(run, "implement", clock(8, minute)), "implement", report, "ci"), what)
	}
	first := runs(issueToPR(), "implement", clock(8, 0))
	one := asks(moves(first, "implement", "", "ci"), "Review #7")
	two := round(one, 10, "I added the test.", "Review #7")
	three := round(two, 20, "I split it.", "Review #7 and #8")
	require.Equal(t, []string{
		"◷ Your turn: {b:Review #7}. I'll wait at most 3 hours.",
		"> I added the test.",
		"> I split it.\n◷ Your turn: {b:Review #7 and #8}. I'll wait at most 3 hours.",
	}, follow(t, first, one, two, three))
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
		posted := eventPost(p)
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
	post := eventPost(engine.ShownPost{Number: 1, Events: slices.Repeat([]engine.ShownEvent{event}, 8), More: 1})
	require.Len(t, post.Parts, 5)
	require.Equal(t, "And 7 more.", formatted(post.Parts[4].Line))
}

func countIn(all []string, one string) int {
	return len(slices.DeleteFunc(slices.Clone(all), func(s string) bool { return s != one }))
}
