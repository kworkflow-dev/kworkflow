package thread

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// TestAMessageWhoseHandlingFailed stays owed while the inbox is down, and those after it wait for it. A
// read of the thread meanwhile doesn't make it an old one.
func TestAMessageWhoseHandlingFailed(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	const waits = "<@UALICE>, I can't pass your message on right now. I'll keep trying, so you don't need to send it again."
	w.then(func() { w.Always("MessageRun", chattest.Unreadable); w.deliver(w.say(alice, "first")) })
	w.after(lateAfter-5*time.Second, func() { require.Empty(t, w.posts(), "it may still go") })
	w.after(10*time.Second, func() { require.Equal(t, []string{waits}, w.shown()) })
	w.after(20*time.Minute, func() {
		require.Empty(t, w.Sent(stubRun))
		w.say(alice, "second")
		w.deliver(w.Edit(w.say(alice, "4th"), "third"))
		e := w.say(alice, "never mind")
		w.deliver(w.Delete(w.place, e.Message.ID))
	})
	w.after(20*time.Minute, func() {
		require.Equal(t, []string{waits}, w.shown(), "once, and nobody hears that it is lost, because it isn't")
		w.Always("MessageRun", chattest.Fault{})
	})
	w.after(10*time.Minute, w.close)
	w.lives()
	require.Equal(t, []string{"first", "second", "third"}, w.Sent(stubRun))
	require.Equal(t, 1, strings.Count(strings.Join(w.shown(), "\n"), late))
}

// TestANoteWhoseAnswerIsLost goes out once more, and no more than that, to its person and not to everyone.
func TestANoteWhoseAnswerIsLost(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		lost := chattest.Fault{Lost: true}
		w.Fail("Tell", chattest.Limited(5*time.Second), lost, lost, lost)
		w.say(alice, "status")
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"I'm on {b:Write the fix}.", "I'm on {b:Write the fix}."}, w.told(alice))
	require.Equal(t, []string{"I'm done."}, w.shown())
}

// TestASlowReadHoldsUpNobody has the slow read of the run wait out a rate limit while somebody writes, and
// a reread by the bridge tell of messages that the thread has.
func TestASlowReadHoldsUpNobody(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	var old []chat.Event
	w.then(func() {
		for range 20 {
			old = append(old, w.say(alice, "hello"))
		}
	})
	w.then(func() {
		w.Fail("ReadRun", chattest.Limited(4*time.Minute))
		w.env.SignalWorkflow(RunChangedSignal, nil)
	})
	reads := 0
	w.after(10*time.Second, func() {
		reads = w.Calls("ReadThread")
		for _, e := range old {
			w.deliver(e)
		}
		w.say(bob, "status")
		w.say(bob, "use a channel")
	})
	w.after(10*time.Second, func() {
		require.Equal(t, []string{"I'm on {b:Write the fix}."}, w.told(bob))
		require.Len(t, w.Sent(stubRun), 21)
		require.Less(t, w.Calls("ReadThread")-reads, 40, "a read takes 9 pages, and one for each old message would be over 180")
	})
	w.then(w.close)
	w.lives()
}

// TestARateLimitCostsNoContext holds the read before a message, and the message still asks the bridge for
// what is around it.
func TestARateLimitCostsNoContext(t *testing.T) {
	w := newWorld(t, atWork())
	var sent []RunMessage
	w.env.OnActivity(w.activities.MessageRun, mock.Anything, mock.Anything).Return(func(ctx context.Context, c Call[RunMessage]) (RunMessaged, error) {
		sent = append(sent, c.Call)
		return w.activities.MessageRun(ctx, c)
	})
	w.begins()
	w.then(func() {
		w.Fail("ReadThread", chattest.Limited(40*time.Second))
		w.Fail("MessageRun", chattest.Limited(20*time.Second))
		w.say(alice, "why?")
	})
	w.after(2*time.Minute, func() { w.reply(1, "Because.") })
	w.then(w.close)
	w.lives()
	require.Len(t, sent, 2)
	for _, call := range sent {
		require.True(t, call.Context)
	}
	require.Equal(t, []string{"why?"}, w.Sent(stubRun))
}

// TestAStrangerWhoWroteUnheard gets the note that one who writes live does, and once.
func TestAStrangerWhoWroteUnheard(t *testing.T) {
	carol, dave := chat.Person{ID: "UCAROL"}, chat.Person{ID: "UDAVE"}
	w := newWorld(t, fixing())
	w.begins()
	var unheard chat.Event
	w.then(func() { unheard = w.Say(w.place, carol, "me too") })
	w.then(func() { w.say(dave, "and me") })
	w.then(func() {
		require.Equal(t, []string{unmapped}, w.told(carol))
		w.deliver(unheard)
	})
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{unmapped}, w.told(carol))
	require.Equal(t, []string{unmapped}, w.told(dave))
	require.Empty(t, w.Sent(stubRun))
}

// TestAMessageChangedWhileItWaits goes to the run as its writer left it, or not at all.
func TestAMessageChangedWhileItWaits(t *testing.T) {
	written := func(id, text string) Queued {
		return Queued{Kind: chat.Written, Message: chat.Message{ID: id, Text: text}}
	}
	later := func(kind chat.Kind, text string) Queued {
		q := written("a", text)
		q.Kind = kind
		return q
	}
	th := &thread{Queue: []Queued{written("b", "other"), later(chat.Edited, "new")}}
	th.takeBack(written("a", "old"))
	require.Equal(t, []Queued{written("a", "new"), written("b", "other")}, th.Queue)
	th = &thread{Queue: []Queued{later(chat.Edited, "new"), written("b", "other"), later(chat.Deleted, "")}}
	th.takeBack(written("a", "old"))
	require.Equal(t, []Queued{written("b", "other")}, th.Queue)
}

// TestStatusAndStopDoNotWait behind a message that the inbox can't take, in a thread that can't be read,
// or for each other.
func TestStatusAndStopDoNotWait(t *testing.T) {
	stuck := func(w *world) { w.Always("MessageRun", chattest.Unreadable); w.say(alice, "use a channel") }
	for name, tt := range map[string]struct {
		breaks func(w *world)
		status string
	}{
		"behind a stuck message": {stuck, "I'm on {b:Write the fix}."},
		"the thread is unreadable": {func(w *world) {
			w.Always("ReadThread", chattest.Unreadable)
			w.say(alice, "use a channel")
		}, "I'm on {b:Write the fix}."},
		"the run is unreadable": {func(w *world) { stuck(w); w.Always("ReadRun", chattest.Limited(time.Hour)) }, ""},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			w.begins()
			w.then(func() { tt.breaks(w) })
			w.after(5*time.Second, func() { w.say(bob, "status"); w.Fail("Tell", chattest.Fault{}) })
			w.after(2*time.Second, func() {
				require.Empty(t, w.Sent(stubRun))
				if tt.status != "" {
					require.Equal(t, []string{tt.status}, w.told(bob))
				}
				w.Always("ReadRun", chattest.Fault{})
				w.say(alice, "stop")
			})
			w.after(2*time.Second, func() {
				require.Equal(t, []string{askStop + "\n[Stop]"}, w.told(alice))
				require.Empty(t, w.Sent(stubRun))
				for _, m := range w.Posts() {
					if m.To == alice.ID {
						w.click(m, alice, "Stop")
					}
				}
			})
			w.after(2*time.Second, func() {
				require.Contains(t, w.shown()[0], "<@UALICE> asked me to stop")
				w.Always("MessageRun", chattest.Fault{})
			})
			w.after(10*time.Minute, w.close)
			w.lives()
		})
	}
}

// TestAnIdleThreadReadsLessOften counts the reads of a run that nothing happens to for a week, and then of
// one that somebody writes to.
func TestAnIdleThreadReadsLessOften(t *testing.T) {
	w := newWorld(t, runs(issueToPR(), "approve_plan", clock(8, 0)))
	w.begins()
	reads := func() int { return w.Calls("ReadRun") }
	w.after(7*24*time.Hour, func() {
		require.InDelta(t, 7*24*2, reads(), 5, "one in each half an hour")
		w.say(alice, "status")
	})
	before := 0
	w.after(time.Second, func() { before = reads() })
	w.after(slowRead, func() { require.Equal(t, 1, reads()-before, "the slow reads begin again") })
	w.after(slowRead, func() { require.Equal(t, 1, reads()-before, "and slow down again") })
	w.then(w.close)
	w.lives()
}

// TestAnEditFromBeforeTheCut isn't a message to the run, as the one it changes isn't.
func TestAnEditFromBeforeTheCut(t *testing.T) {
	w := newWorld(t, fixing())
	w.activities.Retention = time.Hour
	old := w.Say(w.place, alice, "long ago")
	w.env.SetStartTime(w.env.Now().Add(2 * time.Hour))
	w.begins()
	w.then(func() { w.deliver(old) })
	w.then(func() { w.deliver(w.Edit(old, "long ago, with a typo fixed")) })
	w.then(w.close)
	w.lives()
	require.Empty(t, w.Sent(stubRun))
}

// TestAPostWithoutAMessage has a bridge say Done and name none. The thread looks for it before it posts
// again.
func TestAPostWithoutAMessage(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.Fail("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Done}})
	w.then(func() { w.show(moves(fixing(), "implement", "", "review")) })
	w.after(20*time.Minute, w.close)
	w.lives()
	require.Len(t, w.shown(), 2)
	require.Equal(t, 4, w.Calls("Post"), "the first message, two tries and the end")
}

// TestWhichEventsAThreadTakes has events that a bridge sent by mistake, and a queue that is full in number or
// in bytes.
func TestWhichEventsAThreadTakes(t *testing.T) {
	at := channel
	at.Thread = "m1"
	written := func(change func(*chat.Event)) chat.Event {
		e := chat.Event{Kind: chat.Written, Place: at, Message: chat.Message{ID: "m2", Person: &alice, Text: "hello", At: *clock(9, 0)}}
		change(&e)
		return e
	}
	elsewhere := at
	elsewhere.Thread = "m9"
	many := func(n, size int) (out []Queued) {
		for i := range n {
			out = append(out, Queued{Event: chat.Event{Kind: chat.Written, Place: at, Message: chat.Message{ID: fmt.Sprint(i), Text: strings.Repeat("a", size)}}})
		}
		return out
	}
	for name, tt := range map[string]struct {
		queue  []Queued
		change func(*chat.Event)
		want   string
	}{
		"a message":               {nil, func(*chat.Event) {}, ""},
		"no message ID":           {nil, func(e *chat.Event) { e.Message.ID = "" }, errInvalid},
		"another thread":          {nil, func(e *chat.Event) { e.Place = elsewhere }, errInvalid},
		"another kind":            {nil, func(e *chat.Event) { e.Kind = "joined" }, errInvalid},
		"a click without a click": {nil, func(e *chat.Event) { e.Kind = chat.Clicked }, errInvalid},
		"one too many":            {many(500, 1), func(*chat.Event) {}, errFull},
		"the last that fits":      {many(499, 1), func(*chat.Event) {}, ""},
		"too many bytes":          {many(8, 64<<10), func(*chat.Event) {}, errFull},
	} {
		th := &thread{in: Input{Place: at}, loaded: true, State: State{Queue: tt.queue}}
		err := th.validate(nil, Delivered{Event: written(tt.change)})
		if tt.want == "" {
			require.NoError(t, err, name)
			continue
		}
		app, ok := errors.AsType[*temporal.ApplicationError](err)
		require.True(t, ok, name)
		require.Equal(t, tt.want, app.Type(), name)
	}
}
