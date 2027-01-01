package thread

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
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

// TestWhenARunGetsAThread has each of the places that a Workflow can ask for.
func TestWhenARunGetsAThread(t *testing.T) {
	at := *clock(9, 0)
	run := func(place ir.Place, change func(*inbox.RunDetail)) inbox.RunDetail {
		d := fixing()
		d.Place, d.Start = place, at
		change(&d)
		return d
	}
	nothing := func(*inbox.RunDetail) {}
	loading := func(d *inbox.RunDetail) { d.Steps = nil }
	for name, tt := range map[string]struct {
		run          inbox.RunDetail
		opens, never bool
	}{
		"always":                          {run("", nothing), true, false},
		"never":                           {run(ir.PlaceNone, nothing), false, true},
		"still loading":                   {run("", loading), false, false},
		"when needed, and nobody is":      {run(ir.PlaceWhenNeeded, nothing), false, false},
		"when needed, and somebody is":    {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Elsewhere = true }), true, false},
		"when needed, and it ended well":  {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Status, d.Close = statusCompleted, &at }), false, true},
		"when needed, and it went wrong":  {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Status, d.Close = statusFailed, &at }), true, false},
		"when needed, but it is stopping": {run(ir.PlaceWhenNeeded, func(d *inbox.RunDetail) { d.Elsewhere, d.Stopping = true, true }), false, false},
	} {
		opens, never := wants(tt.run, at.Add(time.Second))
		require.Equal(t, [2]bool{tt.opens, tt.never}, [2]bool{opens, never}, name)
	}
	opens, _ := wants(run("", loading), at.Add(loadFor))
	require.True(t, opens, "a run that never loads still gets a thread")
}

// opens runs an opener for the run at place, and returns what it told threads. forward gets the
// traces of the signals that it passes on, unless it is nil.
func (w *world) opens(place chat.Place, forward func(cause string) error) []Call[Shows] {
	w.t.Helper()
	told := w.runs(Opening{Run: stubRun, Place: place}, forward)
	require.NoError(w.t, w.env.GetWorkflowError())
	return told
}

func (w *world) runs(in Opening, forward func(cause string) error) []Call[Shows] {
	w.t.Helper()
	w.env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", mock.Anything, mock.Anything).Return(func(_, id, _, signal string, cause any) error {
		require.Equal(w.t, engine.RunChangedSignal, signal)
		require.Contains(w.t, id, "chat/fake/T1/C1/")
		if forward == nil {
			return nil
		}
		return forward(cause.(string))
	})
	var told []Call[Shows]
	w.env.OnActivity(w.activities.ShowRun, mock.Anything, mock.Anything).Return(func(_ context.Context, c Call[Shows]) error {
		told = append(told, c)
		return nil
	})
	w.env.ExecuteWorkflow(Open, in)
	return told
}

// TestAnOpenerStaysUntilTheRunIsOver posts once through each fault, and gives the thread its run. Model:
// no-stays, and design-twice for a post that begins a thread.
func TestAnOpenerStaysUntilTheRunIsOver(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	w.Delete(w.place, w.place.Thread)
	w.Fail("Post", chattest.Refused, chattest.Fault{Late: 20 * time.Second}, chattest.Fault{Lost: true})
	began := w.env.Now()
	w.after(5*time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
	told := w.opens(channel, nil)
	require.Len(t, w.Posts(), 1)
	require.Equal(t, []Call[Shows]{{Place: w.Posts()[0].Place, Call: Shows{Run: stubRun, First: w.Posts()[0].ID, Began: began.Add(5 * time.Minute).UTC(), At: w.Posts()[0].Place}}}, told, "from before the try that got through")
	require.GreaterOrEqual(t, w.env.Now().Sub(began), 5*time.Hour)
}

// TestARunThatNeedsNobody gets a thread once it waits for a person.
func TestARunThatNeedsNobody(t *testing.T) {
	run := fixing()
	run.Place = ir.PlaceWhenNeeded
	w := newWorld(t, run)
	w.Delete(w.place, w.place.Thread)
	w.then(func() {
		require.Empty(t, w.Posts())
		run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}
		w.show(run)
	})
	w.then(func() { require.Len(t, w.Posts(), 1); w.close() })
	require.Equal(t, digestOf(firstMessage(run, nil, time.Time{})), w.opens(channel, nil)[0].Call.Digest)
}

// TestTheOpenerForwardsSignals joins those that come close together, keeps the trace of the last one, and
// tells a thread that doesn't run of its run again.
func TestTheOpenerForwardsSignals(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	var got []string
	var at []time.Time
	w.then(func() {
		for _, cause := range []string{"a", "b", "c"} {
			w.env.SignalWorkflow(engine.RunChangedSignal, cause)
		}
	})
	w.then(func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
	show := Call[Shows]{Place: w.place, Call: Shows{Run: stubRun, At: w.place}}
	require.Equal(t, []Call[Shows]{show, show}, w.opens(w.place, func(cause string) error {
		at = append(at, w.env.Now())
		if got = append(got, cause); len(got) == 2 {
			return errors.New("the thread isn't there")
		}
		return nil
	}), "at the start, and when the second signal found nobody")
	require.Equal(t, []string{"a", "c", "c"}, got, "the last one once the run is over")
	require.Equal(t, 3*time.Second, at[1].Sub(at[0]))
	require.Len(t, w.Posts(), 1, "somebody asked for the run in the thread, so the opener posts nothing")
}

// TestAnOpenerFindsWhereItsRunShows has the run start its opener, which knows no place until a bridge says
// one.
func TestAnOpenerFindsWhereItsRunShows(t *testing.T) {
	later := chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
	for name, tt := range map[string]struct {
		thread       string
		faults       []chattest.Fault
		posts, shown int
	}{
		"in a channel":                    {posts: 1, shown: 1},
		"in the thread that asked":        {thread: "17.1", shown: 1},
		"once the bridge is back":         {faults: []chattest.Fault{{Result: later}, {Result: later}}, posts: 1, shown: 1},
		"nowhere":                         {faults: []chattest.Fault{{Result: chat.Result{Outcome: chat.Refused, Reason: chat.NotShown}}}},
		"nowhere, and the bridge is late": {faults: []chattest.Fault{{Result: later}, {Result: chat.Result{Outcome: chat.Refused, Reason: chat.NotShown}}}},
	} {
		t.Run(name, func(t *testing.T) {
			run := fixing()
			run.Thread = tt.thread
			w := newWorld(t, run)
			w.Delete(w.place, w.place.Thread)
			w.Fail("ReadRun", tt.faults...)
			began := w.env.Now()
			w.after(5*time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
			told := w.runs(Opening{Run: stubRun}, nil)
			require.NoError(t, w.env.GetWorkflowError())
			require.Len(t, w.Posts(), tt.posts)
			require.Len(t, told, tt.shown)
			if tt.thread != "" {
				require.Equal(t, tt.thread, told[0].Place.Thread)
			}
			if tt.shown == 0 {
				require.Less(t, w.env.Now().Sub(began), loseAfter, "it ends quietly")
			}
		})
	}
}

// TestTwoRunsInOneChannel has the second run lose the answer to its first post, or the post.
func TestTwoRunsInOneChannel(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{"the answer is lost": {Lost: true}, "the post never lands": {Late: 1000 * time.Hour}} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			other := fixing()
			other.ID = "run/team-a/other"
			w.SetRun(other)
			w.Fail("Post", fault)
			w.after(5*time.Hour, func() { w.SetRun(leaves(other, new(w.env.Now()), statusCompleted, ir.Result{})) })
			told := w.runs(Opening{Run: other.ID, Place: channel}, nil)
			require.NoError(t, w.env.GetWorkflowError())
			require.Len(t, told, 1)
			require.NotEqual(t, w.place.Thread, told[0].Place.Thread)
			require.Equal(t, other.ID, w.Posts()[1].Run)
			require.Equal(t, w.Posts()[1].ID, told[0].Place.Thread)
		})
	}
}

// TestAnOpenerWaitsOutARefusal that an operator can end, and gives up what stays refused.
func TestAnOpenerWaitsOutARefusal(t *testing.T) {
	for reason, opens := range map[chat.Reason]bool{chat.Access: true, chat.Caller: true, chat.Forbidden: false, chat.PersonRefused: false} {
		t.Run(string(reason), func(t *testing.T) {
			run := fixing()
			w := newWorld(t, run)
			w.Delete(w.place, w.place.Thread)
			w.Always("ReadRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: reason}})
			w.after(20*time.Hour, func() { w.Always("ReadRun", chattest.Fault{}) })
			w.after(5*time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
			require.Equal(t, opens, len(w.opens(channel, nil)) == 1)
		})
	}
}

// TestAnOpenerContinuesBeforeItsThread while its run needs nobody, and while the answer to its post is
// lost.
func TestAnOpenerContinuesBeforeItsThread(t *testing.T) {
	needed, idle := fixing(), fixing()
	idle.Place = ir.PlaceWhenNeeded
	for name, run := range map[string]inbox.RunDetail{"no thread yet": idle, "a lost answer": needed} {
		t.Run(name, func(t *testing.T) {
			suite := &testsuite.WorkflowTestSuite{}
			w := newWorldIn(t, suite, run)
			w.Delete(w.place, w.place.Thread)
			w.Fail("Post", chattest.Fault{Lost: true})
			w.env.SetContinueAsNewSuggested(false)
			w.after(time.Second, func() { w.env.SetContinueAsNewSuggested(true) })
			require.Empty(t, w.runs(Opening{Run: stubRun, Place: channel}, nil))
			next, ok := errors.AsType[*workflow.ContinueAsNewError](w.env.GetWorkflowError())
			require.True(t, ok)
			var in Opening
			require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(next.Input, &in))

			w.starts(suite, w.env.Now())
			w.then(func() { run.Tasks = []inbox.TaskItem{approval("t", "Merge?")}; w.show(run) })
			w.after(time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
			require.Len(t, w.runs(in, nil), 1)
			require.NoError(t, w.env.GetWorkflowError())
			require.Len(t, w.Posts(), 1)
		})
	}
}

// TestAnOpenerContinuesWithASignal that came while it passed on another. The next execution tells the thread to read
// the run.
func TestAnOpenerContinuesWithASignal(t *testing.T) {
	suite := &testsuite.WorkflowTestSuite{}
	w := newWorldIn(t, suite, fixing())
	var passed []string
	pass := func(cause string) error {
		if passed = append(passed, cause); len(passed) == 1 {
			w.env.SetContinueAsNewSuggested(true)
			w.env.SignalWorkflow(engine.RunChangedSignal, "b")
		}
		return nil
	}
	w.then(func() { w.env.SignalWorkflow(engine.RunChangedSignal, "a") })
	require.Len(t, w.runs(Opening{Run: stubRun, Place: w.place}, pass), 1)
	next, ok := errors.AsType[*workflow.ContinueAsNewError](w.env.GetWorkflowError())
	require.True(t, ok)
	require.Equal(t, []string{"a"}, passed)
	var in Opening
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(next.Input, &in))
	w.starts(suite, w.env.Now())
	w.then(func() { w.SetRun(leaves(fixing(), new(w.env.Now()), statusCompleted, ir.Result{})) })
	require.Len(t, w.runs(in, pass), 1)
}

// TestAnIdleOpenerReadsLessOften, like a thread.
func TestAnIdleOpenerReadsLessOften(t *testing.T) {
	run := fixing()
	run.Place = ir.PlaceWhenNeeded
	w := newWorld(t, run)
	w.after(7*24*time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
	w.opens(channel, nil)
	require.InDelta(t, 7*48, w.Calls("ReadRun"), 5)
}

// TestAnOpenerReadsItsRunEachDay once the run has a thread, because the run signals it.
func TestAnOpenerReadsItsRunEachDay(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	w.after(5*24*time.Hour, func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
	w.opens(w.place, nil)
	require.LessOrEqual(t, w.Calls("ReadRun"), 7)
}
