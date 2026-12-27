package thread

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// continues runs the thread until it continues as new, and returns what the next execution gets.
func (w *world) continues() *State {
	w.t.Helper()
	w.env.ExecuteWorkflow(Workflow, Input{Place: w.place})
	next, ok := errors.AsType[*workflow.ContinueAsNewError](w.env.GetWorkflowError())
	require.True(w.t, ok, w.env.GetWorkflowError())
	var in Input
	require.NoError(w.t, converter.GetDefaultDataConverter().FromPayloads(next.Input, &in))
	return in.Carried
}

// TestAnEventBeforeTheFirstLook, and a run to show, come while the thread loads its record. By then it already has to
// continue as new.
func TestAnEventBeforeTheFirstLook(t *testing.T) {
	w := newWorld(t, fixing())
	w.env.SetCurrentHistoryLength(continueAfter)
	var e chat.Event
	w.after(0, func() { e = w.say(alice, "just in time"); w.hearsOfItsRun() })
	next := w.continues()
	require.Equal(t, stubRun, next.Run)
	require.Len(t, next.Queue, 1)
	require.Equal(t, e.Message.ID, next.Queue[0].Message.ID)
}

// TestAQueueHasABound when the thread continues as new, also after the inbox was down while many people wrote. Until then
// a stop doesn't wait behind them.
func TestAQueueHasABound(t *testing.T) {
	w := newWorld(t, fixing())
	w.Always("ReadThread", chattest.Refused)
	w.Always("MessageRun", chattest.Unreadable)
	w.begins()
	var want []string
	w.then(func() {
		for i := range maxQueue + 20 {
			want = append(want, w.say(alice, fmt.Sprint(i)).Message.Text)
		}
	})
	w.then(func() { w.env.SetCurrentHistoryLength(continueAfter); w.say(bob, "stop") })
	w.after(3*time.Hour, func() {
		require.Equal(t, []string{askStop + "\n[Stop]"}, w.told(bob))
		require.False(t, w.env.IsWorkflowCompleted(), "the queue has no room for all of them")
		w.Always("MessageRun", chattest.Fault{})
	})
	next := w.continues()
	require.LessOrEqual(t, len(next.Queue), maxQueue)
	got := w.Sent(stubRun)
	for _, q := range next.Queue {
		got = append(got, q.Message.Text)
	}
	require.Equal(t, want, got)
}

// TestTheLastMessageThatAThreadForgets counts as taken, and the first one that it keeps does because it is there.
func TestTheLastMessageThatAThreadForgets(t *testing.T) {
	th := &thread{}
	th.fill()
	var events []chat.Event
	for i := range maxHeard + 2 {
		e := chat.Event{Kind: chat.Written, Message: chat.Message{ID: fmt.Sprint(i), At: time.Unix(int64(i), 0)}}
		th.hear(Queued{Event: e})
		events = append(events, e)
	}
	th.Queue = nil // the thread acted on them
	th.trim()
	require.Len(t, th.Heard, maxHeard)
	require.False(t, slices.ContainsFunc(events, func(e chat.Event) bool { return !th.knows(e) }))
	require.False(t, th.knows(chat.Event{Kind: chat.Written, Message: chat.Message{ID: "new", At: time.Unix(1, 1)}}))
}

// TestAReplyThatCameBeforeALateMessage found no thread, because the message that begins it came late. That one has the
// thread read what was said meanwhile. One that comes at once, or that its writer has just changed, reads nothing.
func TestAReplyThatCameBeforeALateMessage(t *testing.T) {
	for name, tt := range map[string]struct {
		late  time.Duration
		edits bool
		want  []string
		reads int
	}{
		"late":    {lateRoot, false, []string{"why is it red?", "since noon"}, 1},
		"at once": {lateRoot - time.Second, false, []string{"why is it red?"}, 0},
		"changed": {time.Minute, true, []string{"why is it red?"}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			w, e := newTalk(t, bot+"why is it red?")
			w.Say(w.place, bob, "since noon")
			w.env.SetStartTime(w.env.Now().Add(tt.late))
			w.after(0, func() {
				if tt.edits {
					e = w.Edit(e, bot+"why is it red?")
				}
				w.deliver(e)
			})
			w.after(5*time.Second, func() {
				for i := range w.asked() {
					w.answers(i+1, "Because.")
				}
			})
			w.lives()
			require.Equal(t, tt.want, w.asked())
			require.Equal(t, tt.reads, w.Calls("ReadThread"))
		})
	}
}

// TestAReplyThatNobodyDeliveredBeforeTheNext has the first message and a later reply come together. The reply between them
// goes to the agent before the later one.
func TestAReplyThatNobodyDeliveredBeforeTheNext(t *testing.T) {
	w, e := newTalk(t, bot+"why is it red?")
	w.env.SetStartTime(w.env.Now().Add(time.Second))
	w.Say(w.place, bob, "since noon")
	w.env.SetStartTime(w.env.Now().Add(time.Second))
	later := w.Say(w.place, bob, "and on main")
	w.after(0, func() { w.deliver(e); w.deliver(later) })
	for i := range 3 {
		w.after(5*time.Second, func() { w.answers(i+1, "Because.") })
	}
	w.lives()
	require.Equal(t, []string{"why is it red?", "since noon", "and on main"}, w.asked())
}

// TestAnEditThatComesAfterTheDeletion of its message changes nothing. The two can overtake each other on their way.
func TestAnEditThatComesAfterTheDeletion(t *testing.T) {
	th := &thread{}
	th.fill()
	w := chat.Message{ID: "m1", Person: &alice, Text: "the token is hunter2", At: *clock(9, 0)}
	edited := w
	edited.Edited = *clock(9, 1)
	require.True(t, th.hear(Queued{Kind: chat.Written, Message: w}))
	require.True(t, th.hear(Queued{Kind: chat.Deleted, Message: chat.Message{ID: w.ID}}))
	require.False(t, th.hear(Queued{Kind: chat.Edited, Message: edited}))
	require.False(t, th.hear(Queued{Kind: chat.Deleted, Message: chat.Message{ID: w.ID}}))
	require.Empty(t, th.Queue)
}

// TestAReplyBeforeTheThreadsWorkflow has the server drop a reply that comes between the opener's post and the start of
// the thread's workflow. The run gets it once, also when its event comes again.
func TestAReplyBeforeTheThreadsWorkflow(t *testing.T) {
	for name, also := range map[string]func(w *world, e chat.Event){
		"nobody delivers it": func(*world, chat.Event) {},
		"a read shows it late": func(w *world, _ chat.Event) {
			w.Lag(5 * time.Second)
		},
		"the run ends soon": func(w *world, _ chat.Event) {
			w.after(clickWait/2, w.close)
		},
		"the first message shows its marks late": func(w *world, _ chat.Event) {
			show := w.Unmark(w.place.Thread)
			w.env.SetStartTime(w.env.Now().Add(time.Second))
			w.after(2*time.Second, show)
		},
		"its event comes too": func(w *world, e chat.Event) {
			w.after(0, func() { w.deliver(e) })
			w.after(time.Minute, func() { w.deliver(e) })
		},
		"its event comes between the reads": func(w *world, e chat.Event) {
			w.after(clickWait/2, func() { w.deliver(e) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			e := w.Say(w.place, alice, "use a channel")
			w.begins()
			also(w, e)
			w.then(w.close)
			w.lives()
			require.Equal(t, []string{"use a channel"}, w.Sent(stubRun))
			require.Equal(t, 1, w.Calls("MessageRun"))
			require.Equal(t, "I'm done. 1 message still waited for an agent.", w.shown()[1])
		})
	}
}

// TestAThreadReadsForEarlyRepliesOnce has the opener tell the thread its run three times, as it does when a signal finds
// no thread.
func TestAThreadReadsForEarlyRepliesOnce(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	for range 2 {
		w.then(w.hearsOfItsRun)
	}
	w.then(w.close)
	w.lives()
	require.Equal(t, 2, w.Calls("ReadThread"), "at once and after clickWait")
}

// TestAReplyWhileTheOpenersWorkerIsDead has the worker die after the chat service took the thread's first message.
// Somebody replies before another worker finds that message and starts the thread's workflow.
func TestAReplyWhileTheOpenersWorkerIsDead(t *testing.T) {
	w := newWorld(t, fixing())
	w.Delete(w.place, w.place.Thread)
	died := false
	w.env.OnActivity(w.activities.PostMessage, mock.Anything, mock.Anything).Return(func(ctx context.Context, c Call[chat.PostCall]) (chat.Posted, error) {
		out, err := w.activities.PostMessage(ctx, c)
		if !died {
			died = true
			w.place = w.Posts()[0].Place
			w.Say(w.place, alice, "use a channel")
			return chat.Posted{}, errors.New("the worker died")
		}
		return out, err
	})
	w.after(10*time.Minute, w.env.CancelWorkflow)
	told := w.runs(Opening{Run: stubRun, Place: channel}, nil)
	require.Len(t, told, 1)
	require.Equal(t, w.place, told[0].Place)

	w.starts(&testsuite.WorkflowTestSuite{}, w.env.Now())
	w.after(0, func() { w.opened(told[0].Call) })
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"use a channel"}, w.Sent(stubRun))
}

// TestARunInAThreadThatWasThere takes nothing that people wrote in the thread before the run.
func TestARunInAThreadThatWasThere(t *testing.T) {
	w := newWorld(t, fixing())
	w.place = w.Say(channel, bob, "main is red").Place
	w.Say(w.place, alice, "since noon")
	w.after(0, func() { w.opened(Shows{Run: stubRun}) })
	w.then(w.close)
	w.lives()
	require.Empty(t, w.Sent(stubRun))
}

// TestARunPlacedInAThread has the run's first message come after what people wrote among themselves. The run gets the
// reply after that message, and no text from before it.
func TestARunPlacedInAThread(t *testing.T) {
	for name, late := range map[string]bool{"marks on time": false, "marks late": true} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			w.place = w.Say(channel, bob, "main is red").Place
			w.Say(w.place, bob, "the password is hunter2")
			first := w.Post(t.Context(), chat.PostCall{Place: w.place, Post: firstMessage(fixing(), nil)}, nil).Messages[0]
			show := func() {}
			if late {
				show = w.Unmark(first)
			}
			w.Say(w.place, alice, "use a channel")
			w.env.SetStartTime(w.env.Now().Add(time.Second))
			w.after(0, func() { w.opened(Shows{Run: stubRun, First: first}) })
			w.after(2*time.Second, show)
			w.then(w.close)
			w.lives()
			require.Equal(t, []string{"use a channel"}, w.Sent(stubRun))
		})
	}
}
