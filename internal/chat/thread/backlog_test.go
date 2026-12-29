package thread

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// TestABacklogComesBeforeWhatIsNew has a thread continue as new with more than it carries, and then not read the chat
// for a while. Somebody writes meanwhile, and hears that their message waits. Whoever writes to another person doesn't.
func TestABacklogComesBeforeWhatIsNew(t *testing.T) {
	for name, tt := range map[string]struct {
		pages  int
		outage time.Duration
	}{
		"from the start, for minutes": {0, 7 * time.Minute},
		"halfway, for minutes":        {5, 7 * time.Minute},
		"from the start, for hours":   {0, 5 * time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, fixing())
			w.Always("MessageRun", chattest.Unreadable)
			w.begins()
			var want []string
			w.then(func() {
				for i := range 30 {
					want = append(want, w.say(alice, fmt.Sprint("b", i, strings.Repeat("x", 39_000))).Message.Text)
				}
			})
			w.then(func() { w.env.SetCurrentHistoryLength(continueAfter) })
			next := w.continues()
			require.NotNil(t, next.Behind)
			w.Always("MessageRun", chattest.Fault{})
			w.Always("ReadThread", chattest.Unreadable)
			w.Fail("ReadThread", make([]chattest.Fault, tt.pages)...)
			w.again(*next, time.Second)
			w.after(30*time.Second, func() {
				w.say(alice, "@bob did you see this?")
				want = append(want, w.say(bob, "late one").Message.Text)
			})
			w.after(tt.outage, func() {
				require.NotContains(t, strings.Join(w.shown(), "\n"), "<@UALICE>"+late)
				require.Contains(t, strings.Join(w.shown(), "\n"), "<@UBOB>"+late)
				require.NotContains(t, w.Sent(stubRun), "late one")
				w.Always("ReadThread", chattest.Fault{})
			})
			w.after(30*time.Minute, w.close)
			w.lives()
			require.Equal(t, want, w.Sent(stubRun))
		})
	}
}

// TestAThreadLooksAgainForWhatItMissed has the first reads of the thread fail for longer than a message waits. Nobody
// delivers one of its messages, and nobody writes after that.
func TestAThreadLooksAgainForWhatItMissed(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Always("ReadThread", chattest.Unreadable)
		w.Say(w.place, alice, "nobody delivers this")
		w.say(alice, "one")
	})
	w.after(10*time.Minute, func() {
		require.Equal(t, []string{"one"}, w.Sent(stubRun))
		w.Always("ReadThread", chattest.Fault{})
	})
	w.after(slowestRead, w.close)
	w.lives()
	require.Equal(t, []string{"one", "nobody delivers this"}, w.Sent(stubRun))
}

// TestMessagesOfOneMoment keep the order of their IDs, however they come and also after an edit.
func TestMessagesOfOneMoment(t *testing.T) {
	at := clock(8, 1).UTC()
	event := func(kind chat.Kind, id string) Queued {
		return Queued{Kind: kind, Message: chat.Message{ID: id, At: at, Person: &alice, Text: id}}
	}
	edit := event(chat.Edited, "m1")
	edit.Message.Edited, edit.Message.Text = at.Add(time.Minute), "edited"
	for _, came := range [][]Queued{
		{event(chat.Written, "m1"), event(chat.Written, "m2"), event(chat.Written, "m3"), edit},
		{event(chat.Written, "m3"), event(chat.Written, "m1"), edit, event(chat.Written, "m2")},
		{event(chat.Written, "m2"), edit, event(chat.Written, "m3"), event(chat.Written, "m1")},
	} {
		th := &thread{}
		th.fill()
		for _, q := range came {
			th.hear(q)
		}
		var got []string
		for _, q := range th.Queue {
			got = append(got, q.Message.Text)
		}
		require.Equal(t, []string{"edited", "m2", "m3"}, got)
	}
}

// TestAStopInAFullThread is answered at once, also while the thread can't post.
func TestAStopInAFullThread(t *testing.T) {
	w := newWorld(t, atWork())
	w.begins()
	w.then(func() {
		w.Always("Post", chattest.Unreadable)
		for i := range maxOwed {
			w.say(alice, fmt.Sprint("question ", i))
		}
	})
	w.after(5*time.Second, func() { w.say(alice, "one more"); w.say(bob, "stop"); w.say(bob, "status") })
	w.after(5*time.Second, func() {
		require.Len(t, w.Sent(stubRun), maxOwed)
		require.ElementsMatch(t, []string{askStop + "\n[Stop]", "I'm on {b:Write the fix}."}, w.told(bob))
		w.Always("Tell", chattest.Refused)
		w.say(bob, "stop")
	})
	w.then(func() {
		require.Len(t, w.told(bob), 2)
		w.Always("Post", chattest.Fault{})
		w.close()
	})
	w.lives()
	require.NotContains(t, strings.Join(w.shown(), "\n"), noAsk, "a full thread owes no more")
}

// TestAThreadThatIsBehindIsBounded has people press buttons and write commands while the thread can't read its backlog.
func TestAThreadThatIsBehindIsBounded(t *testing.T) {
	at := func(i int) time.Time { return clock(8, 0).Add(time.Duration(i) * time.Second) }
	th := &thread{}
	th.fill()
	th.Run = stubRun
	for i := range 20 {
		th.hear(Queued{Kind: chat.Written, Message: chat.Message{ID: fmt.Sprint("m", i), At: at(i), Person: &alice, Text: strings.Repeat("x", 40_000)}})
	}
	th.trim()
	require.NotNil(t, th.Behind)
	behind := *th.Behind
	for i := range 2500 {
		th.hear(Queued{Kind: chat.Clicked, Message: chat.Message{ID: "post", At: at(100)}, Click: &chat.Click{Person: alice, At: at(200 + i), Action: chat.Start, Value: fmt.Sprint("m", i)}})
		th.hear(Queued{Kind: chat.Written, Message: chat.Message{ID: fmt.Sprint("s", i), At: at(200 + i), Person: &alice, Text: "stop"}})
		th.hear(Queued{Kind: chat.Deleted, Message: chat.Message{ID: fmt.Sprint("d", i)}})
	}
	// The thread took the commands at once.
	th.Queue = slices.DeleteFunc(th.Queue, func(q Queued) bool { return q.Kind == chat.Written && q.Message.Text == "stop" })
	th.trim()
	require.Less(t, sizeOf(Input{Carried: &th.State}), temporalTakes)
	require.LessOrEqual(t, len(th.Heard), 2*maxHeard)
	require.Equal(t, behind.Message, th.Behind.Message)
	require.False(t, th.Cut.After(behind.Message.At), "the backlog doesn't count as taken")
}

// TestClicksTakeNoMessage has many clicks on a new post, and then a message from before that post.
func TestClicksTakeNoMessage(t *testing.T) {
	at := func(i int) time.Time { return clock(8, 0).Add(time.Duration(i) * time.Second) }
	th := &thread{}
	th.fill()
	th.Run = stubRun
	th.hear(Queued{Kind: chat.Written, Message: chat.Message{ID: "m1", At: at(1), Person: &alice, Text: "one"}})
	for i := range 2 * maxHeard {
		th.hear(Queued{Kind: chat.Clicked, Message: chat.Message{ID: "post", At: at(3)}, Click: &chat.Click{Person: bob, At: at(4 + i), Action: chat.Stop, Value: stubRun}})
	}
	th.Queue = nil
	th.trim()
	require.Less(t, len(th.Clicks), 2*maxHeard)
	require.False(t, th.knows(chat.Event{Kind: chat.Written, Message: chat.Message{ID: "m2", At: at(2), Person: &alice, Text: "two"}}))
}
