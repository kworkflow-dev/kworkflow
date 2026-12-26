package thread

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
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
// signals that it passes on, unless it is nil.
func (w *world) opens(place chat.Place, forward func(signal string) error) []Call[Shows] {
	w.t.Helper()
	w.env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", mock.Anything, mock.Anything).Return(func(_, id, _, signal string, _ any) error {
		require.Contains(w.t, id, "chat/fake/T1/C1/")
		if forward == nil {
			return nil
		}
		return forward(signal)
	})
	var told []Call[Shows]
	w.env.OnActivity(w.activities.ShowRun, mock.Anything, mock.Anything).Return(func(_ context.Context, c Call[Shows]) error {
		told = append(told, c)
		return nil
	})
	w.env.ExecuteWorkflow(Open, Opening{Run: stubRun, Place: place})
	require.NoError(w.t, w.env.GetWorkflowError())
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
	require.Equal(t, []Call[Shows]{{Place: w.Posts()[0].Place, Call: Shows{Run: stubRun, First: w.Posts()[0].ID}}}, told)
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
	require.Equal(t, digestOf(firstMessage(run, nil)), w.opens(channel, nil)[0].Call.Digest)
}

// TestTheOpenerForwardsSignals passes on each kind, and tells a thread that doesn't run of its run again.
func TestTheOpenerForwardsSignals(t *testing.T) {
	run := fixing()
	w := newWorld(t, run)
	var got []string
	w.then(func() { w.env.SignalWorkflow(RunChangedSignal, nil) })
	w.then(func() { w.env.SignalWorkflow(TurnEndedSignal, nil) })
	w.then(func() { w.env.SignalWorkflow(TurnEndedSignal, nil) })
	w.then(func() { w.SetRun(leaves(run, new(w.env.Now()), statusCompleted, ir.Result{})) })
	show := Call[Shows]{Place: w.place, Call: Shows{Run: stubRun}}
	require.Equal(t, []Call[Shows]{show, show}, w.opens(w.place, func(name string) error {
		if got = append(got, name); len(got) == 2 {
			return errors.New("the thread isn't there")
		}
		return nil
	}), "at the start, and when the second signal found nobody")
	require.Equal(t, []string{RunChangedSignal, TurnEndedSignal, TurnEndedSignal, RunChangedSignal}, got, "the last one once the run is over")
	require.Len(t, w.Posts(), 1, "somebody asked for the run in the thread, so the opener posts nothing")
}
