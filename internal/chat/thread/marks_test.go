package thread

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestAMarkStaysUntilTheRunReadsTheMessage has two messages that an agent gets later, and one that nobody reads. The
// posts that say so leave the marks.
func TestAMarkStaysUntilTheRunReadsTheMessage(t *testing.T) {
	w := newWorld(t, with(fixing(), "implement", func(s *engine.StepState) { s.TakesMessages = true }))
	w.begins()
	var ids []string
	say := func(text string) { ids = append(ids, w.say(alice, text).Message.ID) }
	marks := func(want ...bool) {
		t.Helper()
		for i, id := range ids {
			require.Equal(t, want[i], w.Marked(id), i)
		}
	}
	w.then(func() { say("use a channel") })
	w.then(func() {
		require.Contains(t, w.shown()[0], turnsEnd)
		marks(true)
		say("and a test")
	})
	w.then(func() {
		run := w.Run(stubRun)
		run.Waiting = []int{2}
		w.show(run)
	})
	w.then(func() { w.show(moves(w.Run(stubRun), "implement", fixed, "ci")) })
	w.then(func() { marks(false, true); say("thanks") })
	w.then(func() { marks(false, true, true); w.close() })
	w.lives()
	marks(false, false, false)
}

// TestAnAnswerTakesTheMark of a message that the run's agent answers while the message still waits for a step.
func TestAnAnswerTakesTheMark(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	var e chat.Event
	w.then(func() { e = w.say(alice, "is CI green?") })
	w.then(func() { require.True(t, w.Marked(e.Message.ID)); w.reply(1, "CI is green.") })
	w.then(func() {
		require.Equal(t, []int{1}, w.Run(stubRun).Waiting)
		require.False(t, w.Marked(e.Message.ID))
		w.close()
	})
	w.lives()
}

// TestTheFirstMessageTakesTheMarkOfTheRequest shows that the message that asked is marked until its run shows.
func TestTheFirstMessageTakesTheMarkOfTheRequest(t *testing.T) {
	w, e := newAsk(t, bot+"fix issue 78")
	w.after(0, func() { w.deliver(e) })
	w.then(func() { require.False(t, w.Marked(e.Message.ID)); require.Len(t, w.Started(), 1) })
	w.then(w.endAsked)
	w.lives()
}
