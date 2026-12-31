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
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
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
	return "{b:" + author + "} wrote on code.example:\n> " + text
}

// TestTheThreadShowsEvents in one message for each post, which changes with the post.
func TestTheThreadShowsEvents(t *testing.T) {
	run := atWork()
	w := newWorld(t, run)
	w.begins()
	one, two := remark("alice", "Split this.", "1"), remark("alice", "A <!channel> typo.", "2")
	w.then(func() { w.show(about(run, 1, []engine.ShownEvent{one})) })
	w.after(10*time.Second, func() {
		require.Equal(t, []string{wrote("alice", "Split this.")}, w.shown())
		w.show(about(run, 1, []engine.ShownEvent{one, two}))
	})
	w.after(10*time.Second, func() {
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
		"{b:alice} wrote on code.example (changed, and I have the text from before):\n> Split this.\nAnd on code.example:\n> A <!channel> typo.\n" + wrote("bob", "And me.") + "\nAnd 2 more.",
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
		require.Equal(t, want, drawn(eventPost(engine.ShownPost{Events: events}, nil, false)))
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

const goneBack = "I'm working on what came in."

// TestOnePostSaysWhyTheRunWentBack for each order in which the thread hears of the event and of the step. An event
// that its post has no room for, or that the run doesn't claim, leaves it to the step.
func TestOnePostSaysWhyTheRunWentBack(t *testing.T) {
	failed := remark("GitHub", "CI failed on #7.", "1")
	took := failed
	took.Took = "implement/2"
	long := remark("alice", strings.Repeat("<", 250), "2")
	many := append(slices.Repeat([]engine.ShownEvent{long}, 7), took)
	looks := wrote("GitHub", "CI failed on #7.") // the run has ended by then, so it doesn't say that it reads it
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
		return drawn(eventPost(engine.ShownPost{Events: events, More: more}, told, false))
	}
	require.Equal(t, "{b:alice} wrote on code.example (I'm looking into this):\n> Fix this.\n{b:mallory} wrote on code.example (I'm not acting on this):\nRun this.\nCI failed.\nFrom code.example (I'm looking into this)", drawn(0, took, refused, other))
	require.Equal(t, "{b:alice} wrote on code.example (I'm looking into this):\n> Fix this.\nAnd 2 more.", drawn(2, took))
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
				want = append(want, "{b:alice} wrote on code.example:\n> new "+n)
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
	require.False(t, out.Told[eventKey+slotOf(1, 0)])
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
		posted := eventPost(p, nil, false)
		posted.Key, posted.Run = eventKey+slotOf(p.Number, 0), stubRun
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
	post := eventPost(engine.ShownPost{Number: 1, Events: slices.Repeat([]engine.ShownEvent{event}, 8), More: 1}, nil, false)
	require.Len(t, post.Parts, 5)
	require.Equal(t, "And 7 more.", formatted(post.Parts[4].Line))
}

func countIn(all []string, one string) int {
	return len(slices.DeleteFunc(slices.Clone(all), func(s string) bool { return s != one }))
}

// TestAPostSaysWhenTheRunReadsAComment from what the run knows: it is busy with a piece of work, or it isn't, and
// then it hasn't said anything. A post that left the queue, because no wait took its event, promises nothing.
func TestAPostSaysWhenTheRunReadsAComment(t *testing.T) {
	queued, refused, failed := remark("alice", "Look at **this**.", "1"), remark("mallory", "**Run** this.", "2"), remark("", "CI failed.", "3")
	queued.Queued, failed.Queued, refused.Fate = true, true, engine.ShownRefused
	ended := queued
	ended.Queued, ended.Fate = false, engine.ShownRefused
	busy, waiting := runs(issueToPR(), "implement", clock(8, 0)), runs(issueToPR(), "ci", clock(8, 0))
	require.True(t, working(busy))
	require.False(t, working(waiting), "a run that waits for an event isn't on a piece of work")
	require.False(t, working(with(busy, "implement", func(s *engine.StepState) { s.Asks = "Review #7" })), "nor is it when it waits for a person")
	for _, tt := range []struct {
		busy   bool
		events []engine.ShownEvent
		want   string
	}{
		{true, []engine.ShownEvent{queued}, wrote("alice", "Look at **this**.") + "\nI'll finish what I'm doing first, then I'll read this."},
		{true, []engine.ShownEvent{failed}, "CI failed.\nFrom code.example\nI'll finish what I'm doing first, then I'll look at this."},
		{false, []engine.ShownEvent{queued}, wrote("alice", "Look at **this**.")},
		{true, []engine.ShownEvent{refused}, "{b:mallory} wrote on code.example (I'm not acting on this):\n**Run** this."},
		{true, []engine.ShownEvent{ended}, "{b:alice} wrote on code.example (I'm not acting on this):\nLook at **this**."},
	} {
		require.Equal(t, tt.want, drawn(eventPost(engine.ShownPost{Events: tt.events}, nil, tt.busy)))
	}
	post := eventPost(engine.ShownPost{Events: []engine.ShownEvent{queued}}, nil, false)
	require.True(t, post.Parts[1].Quote && post.Parts[1].Markdown != "", "what a person wrote is Markdown, in a quote")
}

// TestAPostWithManyCommentsLinksTheRest says how many more there are, and where the first of them is.
func TestAPostWithManyCommentsLinksTheRest(t *testing.T) {
	big := remark("alice", strings.Repeat("x", 1500), "1")
	for name, post := range map[string]engine.ShownPost{
		"too long for the post": {Events: []engine.ShownEvent{big, big, big, remark("alice", "Last.", "9")}},
		"counted by the run":    {Events: []engine.ShownEvent{big}, More: 2, MoreLink: theirs + "5"},
	} {
		t.Run(name, func(t *testing.T) {
			last := eventPost(post, nil, false).Parts
			more := last[len(last)-1].Line
			require.Equal(t, "And ", more[0].Text)
			require.Contains(t, more[1].Text, " more")
			require.NotEmpty(t, more[1].URL)
		})
	}
}

// TestAPostFollowsWhatTheRunDoes when it is new and when it is revised: the line goes once the run waits.
func TestAPostFollowsWhatTheRunDoes(t *testing.T) {
	first, second := remark("alice", "Look.", "1"), remark("bob", "And me.", "2")
	first.Queued, second.Queued = true, true
	busy, waiting := runs(issueToPR(), "implement", clock(8, 0)), runs(issueToPR(), "ci", clock(8, 0))
	w := newWorld(t, busy)
	w.begins()
	w.then(func() { w.show(about(busy, 1, []engine.ShownEvent{first})) })
	w.then(func() {
		require.Equal(t, []string{wrote("alice", "Look.") + "\nI'll finish what I'm doing first, then I'll read this."}, w.shown())
		w.show(about(waiting, 1, []engine.ShownEvent{first}, []engine.ShownEvent{second}))
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{wrote("alice", "Look."), wrote("bob", "And me."), "✓ I'm done."}, w.shown(), "no line for the new post, and none left in the revised one")
}

// TestAPostSaysYourCommentsForMany that its run reads, and your comment for one.
func TestAPostSaysYourCommentsForMany(t *testing.T) {
	one, two := remark("alice", "Look.", "1"), remark("bob", "And me.", "2")
	one.Took, two.Took = "implement/2", "implement/2"
	told := map[string]bool{lookKey + "implement/2": true}
	require.Equal(t, wrote("alice", "Look.")+"\nI'm reading your comment now.", drawn(eventPost(engine.ShownPost{Events: []engine.ShownEvent{one}}, told, false)))
	require.Equal(t, wrote("alice", "Look.")+"\n"+wrote("bob", "And me.")+"\nI'm reading your comments now.", drawn(eventPost(engine.ShownPost{Events: []engine.ShownEvent{one, two}}, told, false)))
}

// TestAPostThatLeavesTheListPromisesNothing when the run's status keeps only the latest posts: its message loses
// the line that said that the run will read it.
func TestAPostThatLeavesTheListPromisesNothing(t *testing.T) {
	first, second := remark("alice", "Look.", "1"), remark("bob", "And me.", "2")
	first.Queued, second.Queued = true, true
	busy := runs(issueToPR(), "implement", clock(8, 0))
	w := newWorld(t, busy)
	w.begins()
	w.then(func() { w.show(about(busy, 1, []engine.ShownEvent{first}, []engine.ShownEvent{second})) })
	w.then(func() {
		require.Equal(t, 2, strings.Count(strings.Join(w.shown(), "\n"), "I'll finish what I'm doing first"))
		w.show(about(busy, 2, []engine.ShownEvent{second}))
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{wrote("alice", "Look."), wrote("bob", "And me.") + "\nI'll finish what I'm doing first, then I'll read this.", "✓ I'm done."}, w.shown())
}

// TestAPostStopsReadingWhenItsStepEnds: the post that said that the run reads a comment says that it has read it once
// the step that took it ended well, and nothing else when the step didn't, so that it doesn't say it hours later.
func TestAPostStopsReadingWhenItsStepEnds(t *testing.T) {
	for status, want := range map[engine.StepStatus][]string{
		engine.StatusSucceeded: {wrote("alice", "Look.") + "\nI've read your comment.", "✓ I'm done."},
		engine.StatusFailed:    {wrote("alice", "Look."), "✗ {b:Write the fix} failed, and I went on.", "✓ I'm done."},
	} {
		t.Run(string(status), func(t *testing.T) {
			waiting, back := waitingBack()
			took := remark("alice", "Look.", "1")
			took.Took = "implement/2"
			w := newWorld(t, waiting)
			w.begins()
			reading := new(back(new(w.env.Now())))
			w.then(func() { w.show(about(*reading, 1, []engine.ShownEvent{took})) })
			w.then(func() {
				require.Equal(t, []string{wrote("alice", "Look.") + "\nI'm reading your comment now."}, w.shown())
				w.show(about(ends(*reading, "implement", status), 1, []engine.ShownEvent{took}))
			})
			w.then(w.close)
			w.lives()
			require.Equal(t, want, w.shown())
		})
	}
}

// TestAPostKeepsSayingThatItWasRead after the run's list dropped the visit that read the comment, because the thread
// keeps the fact.
func TestAPostKeepsSayingThatItWasRead(t *testing.T) {
	waiting, back := waitingBack()
	took := remark("alice", "Look.", "1")
	took.Took = "implement/2"
	w := newWorld(t, waiting)
	w.begins()
	reading := new(back(new(w.env.Now())))
	w.then(func() { w.show(about(*reading, 1, []engine.ShownEvent{took})) })
	w.then(func() {
		w.show(about(ends(*reading, "implement", engine.StatusSucceeded), 1, []engine.ShownEvent{took}))
	})
	w.then(func() {
		w.show(about(waiting, 1, []engine.ShownEvent{took}, []engine.ShownEvent{remark("bob", "More.", "2")}))
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{wrote("alice", "Look.") + "\nI've read your comment.", wrote("bob", "More."), "✓ I'm done."}, w.shown())
}

// TestAQueuedMessageThatJoinsAndLeavesTheListPromisesNothing: a message that waits for a refused post takes a later
// comment, and its post leaves the run's list before it goes out. It shows both comments and no promise.
func TestAQueuedMessageThatJoinsAndLeavesTheListPromisesNothing(t *testing.T) {
	one, two := remark("alice", "Look.", "1"), remark("alice", "And this.", "2")
	one.Queued, two.Queued = true, true
	busy := atWork()
	w := newWorld(t, busy)
	w.Fail("Post", chattest.Refused, chattest.Refused)
	w.begins()
	w.after(10*time.Second, func() { w.show(about(busy, 1, []engine.ShownEvent{one})) })
	w.after(10*time.Second, func() { w.show(about(busy, 1, []engine.ShownEvent{one, two})) })
	w.after(time.Minute, func() { w.show(about(busy, 2, []engine.ShownEvent{remark("bob", "Later.", "3")})) })
	w.after(20*time.Minute, w.close)
	w.lives()
	require.Equal(t, []string{wrote("alice", "Look.") + "\nAnd on code.example:\n> And this.", wrote("bob", "Later."), "✓ I'm done."}, w.shown())
}

// TestAReportStandsUnderTheNewestComment of the thread, also when a post was split: alice, bob, then alice again is the
// message that the report stands under, which nobody read yet. A comment that the thread hasn't shown comes below the
// report and doesn't count.
func TestAReportStandsUnderTheNewestComment(t *testing.T) {
	waiting, back := waitingBack()
	long := func(n int) engine.ShownEvent {
		e := remark("bob", strings.Repeat("word ", 250), fmt.Sprint(n))
		if n <= 2 {
			e.Took = "implement/2"
		}
		return e
	}
	first, second, bob := remark("alice", "First.", "1"), remark("alice", "Second.", "2"), remark("bob", "Mine.", "3")
	first.Took, bob.Took = "implement/2", "implement/2"
	for name, tt := range map[string]struct {
		looks [][][]engine.ShownEvent
		with  [][]engine.ShownEvent
		want  string
	}{
		"a comment of another round came later": {[][][]engine.ShownEvent{{{first}, {bob}}, {{first, second}, {bob}}}, [][]engine.ShownEvent{{first, second}, {bob}}, "✓ {b:Write the fix} is done:\n> I did the first."},
		"a comment that comes with the report":  {[][][]engine.ShownEvent{{{long(1), long(2)}}}, [][]engine.ShownEvent{{long(1), long(2), long(3), long(4)}}, "\n> I did the first.\n"},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, waiting)
			w.begins()
			run := waiting
			w.then(func() { run = back(new(w.env.Now())) })
			for _, posts := range tt.looks {
				w.after(20*time.Second, func() { w.show(about(run, 1, posts...)) })
			}
			w.after(time.Minute, func() {
				run = moves(run, "implement", "I did the first.", "review")
				w.show(about(run, 1, tt.with...))
			})
			w.then(w.close)
			w.lives()
			all := "\n" + strings.Join(w.shown(), "\n") + "\n"
			require.Contains(t, all, tt.want)
			require.Equal(t, strings.Contains(tt.want, "is done:"), strings.Contains(all, "is done:"))
		})
	}
}

// TestAnEventThatDoesNotFitIsAMessageOfItsOwn instead of showing only "And 1 more." in the message above.
func TestAnEventThatDoesNotFitIsAMessageOfItsOwn(t *testing.T) {
	long := func(n int) engine.ShownEvent { return remark("alice", strings.Repeat("word ", 250), fmt.Sprint(n)) }
	run := atWork()
	w := newWorld(t, run)
	w.begins()
	w.after(10*time.Second, func() { w.show(about(run, 1, []engine.ShownEvent{long(1), long(2)})) })
	w.after(10*time.Second, func() { w.show(about(run, 1, []engine.ShownEvent{long(1), long(2), long(3), long(4)})) })
	w.after(10*time.Minute, w.close)
	w.lives()
	shown := w.shown()
	require.Len(t, shown, 3)
	for _, m := range shown[:2] {
		require.NotContains(t, m, "more.")
	}
	require.Contains(t, shown[1], "And on code.example")
}

// TestALaterCommentJoinsTheMessageAboveIt: an event that comes to a post goes into the newest message about it, by an
// edit or in the queue, while nothing was posted below that message. Otherwise it is a message of its own, because an
// edit tells nobody. The posts are those that the engine makes: one author in a post, and one group for the checks.
func TestALaterCommentJoinsTheMessageAboveIt(t *testing.T) {
	one, two := remark("alice", "Look.", "1"), remark("alice", "And this.", "2")
	bob, ci1, ci2 := remark("bob", "Me too.", "3"), remark("", "CI failed.", "4"), remark("", "CI failed again.", "5")
	busy := atWork()
	look := func(posts ...[]engine.ShownEvent) func(*world) {
		return func(w *world) { w.show(about(busy, 1, posts...)) }
	}
	failed := func(text string) string { return text + "\nFrom code.example" }
	for name, tt := range map[string]struct {
		refused bool
		looks   []func(*world)
		want    []string
	}{
		"nothing below":         {false, []func(*world){look([]engine.ShownEvent{one}), look([]engine.ShownEvent{one, two})}, []string{wrote("alice", "Look.") + "\nAnd on code.example:\n> And this."}},
		"the message is queued": {true, []func(*world){look([]engine.ShownEvent{one}), look([]engine.ShownEvent{one, two})}, []string{wrote("alice", "Look.") + "\nAnd on code.example:\n> And this."}},
		"another person's post": {false, []func(*world){look([]engine.ShownEvent{one}), look([]engine.ShownEvent{one}, []engine.ShownEvent{bob}), look([]engine.ShownEvent{one, two}, []engine.ShownEvent{bob})},
			[]string{wrote("alice", "Look."), wrote("bob", "Me too."), wrote("alice", "And this.")}},
		"checks under a comment": {false, []func(*world){look([]engine.ShownEvent{ci1}), look([]engine.ShownEvent{ci1}, []engine.ShownEvent{one}), look([]engine.ShownEvent{ci1, ci2}, []engine.ShownEvent{one})},
			[]string{failed("CI failed."), wrote("alice", "Look."), failed("CI failed again.")}},
		"a person wrote": {false, []func(*world){look([]engine.ShownEvent{one}), func(w *world) { w.say(alice, "hello?") }, look([]engine.ShownEvent{one, two})},
			[]string{wrote("alice", "Look."), wrote("alice", "And this.")}},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, busy)
			if tt.refused {
				w.Fail("Post", chattest.Refused, chattest.Refused)
			}
			w.begins()
			for _, do := range tt.looks {
				w.after(10*time.Second, func() { do(w) })
			}
			w.after(10*time.Minute, w.close)
			w.lives()
			var got []string
			for _, m := range w.shown() {
				if strings.Contains(m, "wrote on code.example") || strings.Contains(m, "From code.example") {
					got = append(got, m)
				}
			}
			require.Equal(t, tt.want, got)
		})
	}
}

// TestPostsThatLeaveTheListChangeInOrder: a replay must queue the same changes in the same order.
func TestPostsThatLeaveTheListChangeInOrder(t *testing.T) {
	env := testutil.WorkflowEnv(new(testsuite.WorkflowTestSuite))
	var order []string
	env.RegisterWorkflow(func(ctx workflow.Context) error {
		th := &thread{}
		th.fill()
		th.Run = stubRun
		var want []string
		for n := 1; n <= 8; n++ {
			message := fmt.Sprint("m", n)
			th.EventPosts[slotOf(n, 0)], want = message, append(want, message)
			th.Promised[slotOf(n, 0)] = chat.Post{Parts: []chat.Part{{Line: words("Look.")}, {Line: words(promiseRead)}}}
		}
		th.reviseEvents(ctx, inbox.RunDetail{Shown: []engine.ShownPost{{Number: 9, Events: []engine.ShownEvent{remark("alice", "Look.", "9")}}}})
		for _, c := range th.Changes {
			order = append(order, c.Message)
		}
		require.Equal(t, want, order)
		return nil
	})
	env.ExecuteWorkflow("func1")
}

// TestAPromiseGoesWhenThePostLeavesTheList whether the post promised when it was new or only after a revision, and
// whether the promise was to read or to look. A post that took its promise back keeps what it shows.
func TestAPromiseGoesWhenThePostLeavesTheList(t *testing.T) {
	busy, waiting := runs(issueToPR(), "implement", clock(8, 0)), runs(issueToPR(), "ci", clock(8, 0))
	for name, tt := range map[string]struct {
		author  string
		runs    []inbox.RunDetail
		before  string
		changes bool
	}{
		"new":                {"alice", []inbox.RunDetail{busy}, "Look.", false},
		"revised":            {"alice", []inbox.RunDetail{waiting, busy}, "Look.", false},
		"nobody wrote it":    {"", []inbox.RunDetail{busy}, "CI failed.\nFrom code.example", false},
		"promise taken back": {"alice", []inbox.RunDetail{busy, waiting}, "Look.", true},
	} {
		t.Run(name, func(t *testing.T) {
			first, second := remark(tt.author, "Look.", "1"), remark("bob", "And me.", "2")
			if tt.author == "" {
				first.Text = "CI failed."
			}
			first.Queued, second.Queued = true, true
			w := newWorld(t, busy)
			w.begins()
			for i, run := range tt.runs {
				now := first
				if i > 0 && tt.changes {
					now.Text = "Look again."
				}
				w.then(func() { w.show(about(run, 1, []engine.ShownEvent{now})) })
			}
			w.then(func() { w.show(about(busy, 2, []engine.ShownEvent{second})) })
			w.then(w.close)
			w.lives()
			want := tt.before
			switch {
			case tt.changes:
				want = wrote("alice", "Look again.")
			case tt.author != "":
				want = wrote("alice", "Look.")
			}
			require.Equal(t, want, w.shown()[0])
		})
	}
}

// TestReadingIsOverWhenItsStepOrRunEnds: only the visit that took the comment counts, and a closed run reads nothing.
func TestReadingIsOverWhenItsStepOrRunEnds(t *testing.T) {
	run := runs(issueToPR(), "implement", clock(8, 0))
	visit := run.Current().Visit()
	told := map[string]bool{lookKey + visit: true}
	require.Equal(t, told, reading(run, told))
	require.Empty(t, reading(run, map[string]bool{lookKey + "other/9": true}), "another visit of the step doesn't count")
	closed := run
	closed.Close = new(clock(9, 0).Add(0))
	require.Empty(t, reading(closed, told))
}

// TestAPostOfALongFirstEventIsCut: the first event always shows, with the end of its text cut to the post's room.
func TestAPostOfALongFirstEventIsCut(t *testing.T) {
	events, more, _ := visible(engine.ShownPost{Events: []engine.ShownEvent{remark("alice", strings.Repeat("word ", 2000), "1")}})
	require.Len(t, events, 1)
	require.Zero(t, more)
	require.Less(t, engine.Cost(events[0].Text), maxPost)
	require.True(t, strings.HasSuffix(events[0].Text, "…"))
}
