package thread

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// temporalTakes is the most that Temporal lets a workflow start with.
const temporalTakes = 2 << 20

// TestWhatAThreadCarriesIsBounded has everything that a thread keeps be long at once.
func TestWhatAThreadCarriesIsBounded(t *testing.T) {
	const long = 10_000
	wide := func(i, n int) string { return fmt.Sprint(i, strings.Repeat("<", n)) }
	at := func(i int) time.Time { return clock(8, 0).Add(time.Duration(i) * time.Second) }
	th := &thread{bounded: true}
	th.fill()
	th.Run = stubRun
	for i := range 3 * maxHeard {
		th.hear(Queued{Kind: chat.Written, Message: chat.Message{ID: "old" + fmt.Sprint(i), At: at(i)}})
	}
	for _, h := range th.Heard {
		th.Kept = append(th.Kept, h.ID)
	}
	th.Queue = nil
	for i := range 2 * maxQueue {
		m := chat.Message{ID: fmt.Sprint(i), At: at(3*maxHeard + i), Person: &alice, Text: wide(i, long)}
		th.hear(Queued{Kind: chat.Written, Message: m})
		if i < maxOwed {
			r := Reply{ID: m.ID, Person: alice.ID, At: m.At, Held: "approve", Number: i}
			r.wrote(m.Text)
			th.Owed = append(th.Owed, r)
		}
		if i < maxAnswers {
			th.Answers = append(th.Answers, Answer{ID: m.ID, Text: m.Text, Lead: firstLine(m.Text), Message: "m" + m.ID, Words: wide(i, maxAnswer), Agent: true})
			th.Changes = append(th.Changes, Sending{Message: "m" + m.ID, Post: chat.Post{Key: heardKey + m.ID, Parts: []chat.Part{{Markdown: wide(i, maxAnswer)}}}})
		}
		if i < maxCards {
			th.Cards = append(th.Cards, Card{ID: m.ID, Input: map[string]any{"text": m.Text}})
			th.Unplaced = append(th.Unplaced, Queued{Kind: chat.Written, Message: chat.Message{ID: "unplaced" + m.ID, At: m.At, Text: m.Text}})
			th.Asked = append(th.Asked, Ask{ID: m.ID, Text: m.Text})
			th.Tasks = append(th.Tasks, Task{ID: m.ID, Title: "Push?", Message: "t" + m.ID, Body: []chat.Part{{Typed: m.Text}}})
			th.Changes = append(th.Changes, Sending{Message: "t" + m.ID, Post: chat.Post{Key: taskKey + m.ID, Parts: []chat.Part{{Typed: m.Text}}}})
		}
	}
	// One look at the run tells so much at most, and one answer of the channel's agent is as long.
	for i := range 3 * maxTexts / (6 * maxAnswer) {
		th.Posts = append(th.Posts, Sending{Post: chat.Post{Key: fmt.Sprint(i), Parts: []chat.Part{{Markdown: wide(i, maxAnswer)}}}})
	}
	require.Greater(t, sizeOf(th.State), 20*maxCarried)
	queued := slices.Clone(th.Queue)
	for i := range 2 * maxHeard {
		th.hear(Queued{Kind: chat.Clicked, Message: chat.Message{ID: "card"}, Click: &chat.Click{Person: alice, At: at(i), Action: chat.Start}})
	}
	posts := len(th.Posts)

	th.trim()
	require.Less(t, sizeOf(Input{Carried: &th.State}), temporalTakes)
	require.Len(t, th.Owed, maxOwed)
	require.Len(t, th.Kept, maxHeard)
	require.Len(t, th.Posts, posts)
	require.Len(t, th.Asked, maxCards)
	require.Len(t, th.Tasks, maxCards)
	require.NotNil(t, th.Behind)
	th.Queue = slices.DeleteFunc(th.Queue, func(q Queued) bool { return q.Kind == chat.Clicked && q.Click.At.Equal(at(0)) })
	require.False(t, slices.ContainsFunc(th.Queue, func(q Queued) bool { return q.Kind == chat.Clicked }), "a button that somebody presses again and again")
	for i, q := range queued {
		kept := i < len(th.Queue) && th.Queue[i].Message.ID == q.Message.ID
		require.NotEqual(t, kept, !th.knows(q.Event), "a read of the chat finds exactly those that the queue lacks")
	}
}

// TestALongBacklogIsReadAgain has the thread continue as new while more waits than it carries. The next execution
// takes the rest from the chat, in order and before what comes then.
func TestALongBacklogIsReadAgain(t *testing.T) {
	w := newWorld(t, fixing())
	w.Always("MessageRun", chattest.Unreadable)
	w.begins()
	var want []string
	w.then(func() {
		for i := range maxQueue + 20 {
			want = append(want, w.say(alice, fmt.Sprint(i)).Message.Text)
		}
	})
	w.then(func() { w.env.SetCurrentHistoryLength(continueAfter) })
	next := w.continues()
	require.Len(t, next.Queue, maxQueue)
	require.NotNil(t, next.Behind)
	w.Always("MessageRun", chattest.Fault{})
	w.again(*next, time.Second)
	w.after(0, func() { want = append(want, w.say(alice, "a late one").Message.Text) })
	w.after(20*time.Minute, w.close)
	w.lives()
	require.Equal(t, want, w.Sent(stubRun))
}

// TestALongBacklogIsReadInParts has people write more than a thread carries while no worker runs. The thread has never
// read the chat before.
func TestALongBacklogIsReadInParts(t *testing.T) {
	w := newWorld(t, fixing())
	var want []string
	w.after(0, func() {
		w.hearsOfItsRun()
		for i := range 45 {
			want = append(want, w.say(alice, fmt.Sprint(i, strings.Repeat("x", 39_000))).Message.Text)
		}
		w.env.SetCurrentHistoryLength(continueAfter)
	})
	next := w.continues()
	require.Zero(t, w.Calls("ReadThread"))
	require.NotNil(t, next.Behind)
	w.again(*next, time.Second)
	var calls []string
	w.env.SetOnActivityCompletedListener(func(a *activity.Info, _ converter.EncodedValue, _ error) {
		if name := a.ActivityType.Name; name == "ReadThread" || name == "MessageRun" {
			calls = append(calls, name)
		}
	})
	w.after(20*time.Minute, w.close)
	w.lives()
	require.Equal(t, want, w.Sent(stubRun))
	require.Greater(t, len(calls), len(want)+1, "one read brings all of it")
	require.NotContains(t, strings.Join(calls, " "), "ReadThread ReadThread", "the run gets what a read brought before the next read")
}

// TestABacklogInAThreadThatNobodyCanRead is lost, and the thread says so.
func TestABacklogInAThreadThatNobodyCanRead(t *testing.T) {
	w := newWorld(t, fixing())
	first := w.Say(w.place, alice, "first")
	at := first.Message.At
	w.Always("ReadThread", chattest.Refused)
	last := State{Run: stubRun, First: w.place.Thread, Rooted: true, Read: at, UnreadSince: at,
		Behind: &Queued{Kind: chat.Written, Place: w.place, Message: chat.Message{ID: first.Message.ID, At: at}, Came: at}}
	w.again(last, time.Second)
	w.then(w.close)
	require.Nil(t, w.lives().Behind)
	require.Contains(t, w.shown(), lostTrack)
	require.Empty(t, w.Sent(stubRun))
}
