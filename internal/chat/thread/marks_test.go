package thread

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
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
	w.after(0, func() { w.Fail("Post", chattest.Unreadable, chattest.Unreadable); w.deliver(e) })
	w.after(2*time.Second, func() { require.Empty(t, w.Posts()); require.True(t, w.Marked(e.Message.ID)) })
	w.then(func() { require.Len(t, w.Posts(), 1); require.False(t, w.Marked(e.Message.ID)) })
	w.then(w.endAsked)
	w.lives()
}

// TestAStartThatIsTriedAfterTheFirstMessage loses the answer to a start whose run shows meanwhile. The try that works
// then puts no mark on the message.
func TestAStartThatIsTriedAfterTheFirstMessage(t *testing.T) {
	w, e := newAsk(t, bot+"fix issue 78")
	w.after(0, func() { w.Always("StartRun", chattest.Fault{Lost: true}); w.deliver(e) })
	w.after(10*time.Second, func() { w.opened(Shows{Run: w.Started()[0]}) })
	w.after(8*time.Second, func() { require.Len(t, w.Posts(), 1); w.Always("StartRun", chattest.Fault{}) })
	w.after(10*time.Minute, func() { require.False(t, w.Marked(e.Message.ID)) })
	w.then(w.endAsked)
	w.lives()
	require.False(t, w.Marked(e.Message.ID))
}

// TestNoMarkOutlivesTheRun has each way in which a message lost its answer.
func TestNoMarkOutlivesTheRun(t *testing.T) {
	for name, tt := range map[string]struct {
		before, ends func(w *world)
	}{
		"the answer to the message is lost": {
			func(w *world) { w.Always("MessageRun", chattest.Fault{Lost: true}) },
			func(w *world) {
				w.Always("MessageRun", chattest.Fault{Result: chat.Result{Outcome: chat.Refused, Reason: chat.Over}})
				w.close()
			},
		},
		"the last post is refused": {func(*world) {}, func(w *world) { w.Always("Post", chattest.Refused); w.close() }},
		"the agent's answer is refused": {
			func(w *world) { w.Always("Post", chattest.Refused) },
			func(w *world) { w.reply(1, "CI is green."); w.after(time.Hour, w.close) },
		},
		"the chat service is away for a while": {
			func(w *world) { w.Fail("Mark", chattest.Unreadable, chattest.Unreadable, chattest.Unreadable) },
			func(w *world) { w.Fail("Mark", chattest.Unreadable, chattest.Unreadable); w.close() },
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, takesMessages())
			w.begins()
			var e chat.Event
			w.then(func() { tt.before(w); e = w.say(alice, "use a channel") })
			w.after(20*time.Second, func() { tt.ends(w) })
			require.Empty(t, w.lives().Marks)
			require.False(t, w.Marked(e.Message.ID))
		})
	}
}

// TestAMarkGoesOffOnce has an agent answer a message that still waits when the run ends.
func TestAMarkGoesOffOnce(t *testing.T) {
	w := newWorld(t, takesMessages())
	w.begins()
	w.then(func() { w.say(alice, "is CI green?") })
	w.then(func() { w.reply(1, "CI is green.") })
	w.then(w.close)
	w.lives()
	require.Equal(t, 2, w.Calls("Mark"))
}
