package thread

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
)

// refuse has the server tell the thread that it refused the writer of e, as the intake does.
func (w *world) refuse(e chat.Event) {
	w.env.SignalWorkflow(eventSignal, Delivered{Event: chat.Event{Kind: e.Kind, Place: e.Place, Message: chat.Message{ID: e.Message.ID, At: e.Message.At, Edited: e.Message.Edited}}, Refused: true})
}

// direct makes e one of a direct message.
func direct(e chat.Event) chat.Event {
	e.Direct = true
	return e
}

// TestNothingComesOfARefusedMessage has alice write while the server refuses her. The thread hears of it from the
// intake, or finds it in a read of the chat that something else causes. Either way it says nothing about the message,
// and neither the run nor the agent gets it once the server takes her again.
func TestNothingComesOfARefusedMessage(t *testing.T) {
	// inARun is a run's thread, in which alice wrote before when that isn't empty. write is what she does while
	// refused.
	inARun := func(before string, write func(w *world, first chat.Event) chat.Event) func(t *testing.T, read bool) {
		return func(t *testing.T, read bool) {
			w := newWorld(t, fixing())
			w.begins()
			var first, refused chat.Event
			want := []string{"look", "thanks"}
			if before != "" {
				w.then(func() { first = w.say(alice, before) })
				want = append([]string{before}, want...)
			}
			w.then(func() {
				w.Refuse(alice.ID, true)
				if refused = write(w, first); read {
					w.env.SignalWorkflow(missedSignal, nil)
				} else {
					w.refuse(refused)
				}
			})
			w.then(func() { w.say(bob, "look") })
			w.then(func() { w.Refuse(alice.ID, false); w.env.SignalWorkflow(missedSignal, nil) })
			w.then(func() { w.say(alice, "thanks") })
			w.then(func() {
				for _, m := range w.Posts() {
					if refused.Kind == chat.Written {
						require.NotContains(t, m.Answers, refused.Message.ID)
					}
					require.NotContains(t, drawn(m.Post), noText)
				}
				require.Empty(t, w.told(alice))
				w.close()
			})
			w.lives()
			require.Equal(t, want, w.Sent(stubRun))
		}
	}
	says := func(text string) func(w *world, _ chat.Event) chat.Event {
		return func(w *world, _ chat.Event) chat.Event { return w.Say(w.place, alice, text) }
	}
	// atTheTop is a thread that begins with root, which alice writes while refused. write is what else she does
	// then. Bob mentions the bot there, and later writes without a mention.
	atTheTop := func(root string, write func(w *world, root chat.Event) []chat.Event) func(t *testing.T, read bool) {
		return func(t *testing.T, read bool) {
			w, e := newTalk(t, root)
			w.env.SetStartTime(w.env.Now().Add(time.Second))
			w.Refuse(alice.ID, true)
			refused := write(w, e)
			w.after(0, func() {
				for _, e := range refused {
					if !read {
						w.refuse(e)
					}
				}
				w.say(bob, bot+"look")
			})
			w.after(5*time.Second, func() { w.answers(1, "A.") })
			last := w.lives()
			w.again(last, time.Minute)
			w.after(0, func() { w.say(bob, "and?") })
			last = w.lives()
			w.Refuse(alice.ID, false)
			w.again(last, time.Minute)
			w.after(0, func() { w.say(alice, bot+"thanks") })
			w.after(5*time.Second, func() { w.answers(2, "B.") })
			last = w.lives()
			w.again(last, time.Minute)
			w.after(0, func() { w.deliver(w.Edit(e, bot+"ship 8")); w.say(bob, "or 9?") })
			w.lives()
			require.Equal(t, []string{"look", "thanks"}, w.asked())
			require.Empty(t, w.told(alice))
		}
	}
	for name, run := range map[string]func(t *testing.T, read bool){
		"a reply":         inARun("", says("ship 7")),
		"a file":          inARun("", says("")),
		"a status":        inARun("", says(statusWord)),
		"a stop":          inARun("", says(stopWord)),
		"a mention":       inARun("", says(bot+"ship 7")),
		"an edit":         inARun("first", func(w *world, first chat.Event) chat.Event { return w.Edit(first, "ship 7") }),
		"a first message": atTheTop(bot+"ship 7", func(_ *world, root chat.Event) []chat.Event { return []chat.Event{root} }),
		"a first message and an edit of it": atTheTop(bot+"ship 7", func(w *world, root chat.Event) []chat.Event {
			return []chat.Event{root, w.Edit(root, bot+"ship 7 now")}
		}),
		"a plain first message that an edit makes a mention": atTheTop("ship 7", func(w *world, root chat.Event) []chat.Event {
			return []chat.Event{w.Edit(root, bot+"ship 7")}
		}),
		"a direct message": func(t *testing.T, read bool) {
			w, e := newTalk(t, "hi")
			w.after(0, func() { w.deliver(direct(e)) })
			w.after(5*time.Second, func() { w.answers(1, "A.") })
			last := w.lives()
			w.Refuse(alice.ID, true)
			refused := direct(w.Say(w.place, alice, "ship 7"))
			w.again(last, time.Minute)
			w.after(0, func() {
				if read {
					w.env.SignalWorkflow(missedSignal, nil)
				} else {
					w.refuse(refused)
				}
			})
			last = w.lives()
			w.Refuse(alice.ID, false)
			w.again(last, time.Minute)
			w.after(0, func() { w.deliver(direct(w.Say(w.place, alice, "thanks"))) })
			w.after(5*time.Second, func() { w.answers(2, "B.") })
			w.lives()
			require.Equal(t, []string{"hi", "thanks"}, w.asked())
			require.Empty(t, w.told(alice))
		},
	} {
		t.Run(name+", by a read", func(t *testing.T) { run(t, true) })
		t.Run(name+", by an event", func(t *testing.T) { run(t, false) })
	}
}

// TestARefusalTakesTheMessageFromTheQueue has a read queue alice's message while the server takes her, and the
// intake's refusal of the same message come after it.
func TestARefusalTakesTheMessageFromTheQueue(t *testing.T) {
	th := &thread{}
	th.fill()
	m := chat.Message{ID: "m1", Person: &alice, Text: "ship 7", At: *clock(9, 0)}
	require.True(t, th.hear(Queued{Kind: chat.Written, Message: m}))
	th.refuse(Heard{ID: m.ID, At: m.At}, true)
	require.Empty(t, th.Queue)
	require.False(t, th.hear(Queued{Kind: chat.Written, Message: m}))
}

// TestARefusedFirstMessageOutlastsWhatTheThreadHeard has so many refusals after the first message's that the thread
// forgets the message itself.
func TestARefusedFirstMessageOutlastsWhatTheThreadHeard(t *testing.T) {
	th := &thread{in: Input{Place: chat.Place{Thread: "root"}}}
	th.fill()
	th.refuse(Heard{ID: "root", At: time.Unix(0, 0)}, true)
	for i := range 2*maxHeard + 2 {
		th.refuse(Heard{ID: fmt.Sprint(i), At: time.Unix(int64(i+1), 0)}, true)
	}
	th.trim()
	require.Nil(t, th.heard("root"))
	require.True(t, th.RootRefused)
	th.refuse(Heard{ID: "root", At: time.Unix(0, 0), Edited: time.Unix(5000, 0)}, false)
	require.Nil(t, th.heard("root"), "it counts as taken, like all from before the cut")
}

// TestAReadWhileTheServerIsAway takes nothing of what the read found, because nobody knows whose messages count.
// The next read does.
func TestAReadWhileTheServerIsAway(t *testing.T) {
	w := newWorld(t, fixing())
	w.begins()
	w.then(func() {
		w.Refuse(alice.ID, true)
		w.Fail("ReadThread", chattest.Unreadable)
		w.Say(w.place, alice, "ship 7")
		w.say(bob, "look")
	})
	w.after(time.Second, func() { require.Empty(t, w.Sent(stubRun)) })
	w.then(w.close)
	w.lives()
	require.Equal(t, []string{"look"}, w.Sent(stubRun))
}

// TestARefusedEditIsNoEditLater has alice change her message while the server refuses her. A read after the server
// takes her again doesn't find a change, so the answer to the message doesn't say that she made one.
func TestARefusedEditIsNoEditLater(t *testing.T) {
	for _, read := range []bool{false, true} {
		w := newWorld(t, atWork())
		w.begins()
		var e chat.Event
		w.then(func() { e = w.say(alice, "ship 7") })
		w.after(time.Second, func() {
			w.Refuse(alice.ID, true)
			if edit := w.Edit(e, "ship 8"); read {
				w.env.SignalWorkflow(missedSignal, nil)
			} else {
				w.refuse(edit)
			}
		})
		w.after(time.Second, func() { w.Refuse(alice.ID, false); w.env.SignalWorkflow(missedSignal, nil) })
		w.after(5*time.Second, func() { w.reply(1, "Done.") })
		w.then(w.close)
		w.lives()
		require.NotContains(t, strings.Join(w.shown(), "\n"), editedBefore, "read %v", read)
		require.Contains(t, strings.Join(w.shown(), "\n"), "Done.", "read %v", read)
	}
}

// TestARefusedFirstMessageFromBeforeTheCut is older than what the thread counts as new, so the thread doesn't note
// it. It still doesn't make bob's replies count as for the bot.
func TestARefusedFirstMessageFromBeforeTheCut(t *testing.T) {
	for _, read := range []bool{false, true} {
		w, e := newTalk(t, bot+"ship 7")
		w.activities.Retention = time.Hour
		w.env.SetStartTime(w.env.Now().Add(2 * time.Hour))
		w.Refuse(alice.ID, true)
		w.after(0, func() {
			if !read {
				w.refuse(e)
			}
			w.say(bob, bot+"look")
		})
		w.after(5*time.Second, func() { w.answers(1, "A.") })
		last := w.lives()
		w.again(last, time.Minute)
		w.after(0, func() { w.say(bob, "and?") })
		w.lives()
		require.Equal(t, []string{"look"}, w.asked(), "read %v", read)
	}
}
