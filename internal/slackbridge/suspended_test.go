package slackbridge

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// TestASuspendedPersonHearsItOnce suspends alice after she asked for a run. Slack gets an acknowledgement
// for everything she writes and clicks then, so it sends nothing again and the bridge gives nothing up.
// She hears refusedNote once for what she writes to the bot and clicks, and nothing for what she writes
// to others, in the channel or in the run's thread. The inbox refuses her approval, and a note says so. While the records aren't listed, her message to the bot isn't
// acknowledged, so Slack sends it again.
func TestASuspendedPersonHearsItOnce(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	gaveUp := func() (n float64) {
		for _, kind := range gaveUpKinds {
			n += series(t, "kw_slack_gave_up_total", "kind", kind)
		}
		return n
	}
	before := gaveUp()
	told := func() []fakeslack.Post {
		return p.fs.Sent(func(q fakeslack.Post) bool { return q.Method == "chat.postEphemeral" && q.Text == refusedNote })
	}
	acked := func(m humanSaid) {
		t.Helper()
		p.eventually("an acknowledgement of the first delivery", func() bool { return p.fs.Acked(m.envelope) })
	}
	asked := p.ask()
	p.untilAcked(asked)
	card := p.shown(asked)
	// hers are how many of alice's messages a read of the run's thread has, and how many of them it marks as refused.
	hers := func() (all, refused int, r chat.Result) {
		thread := bridge.ReadThread(t.Context(), chat.ReadCall{Place: p.place(asked.ts)})
		for _, m := range thread.Messages {
			if m.Person != nil && m.Person.User == "alice" {
				all++
				if m.Refused {
					refused++
				}
			}
		}
		return all, refused, thread.Result
	}
	all, marked, _ := hers()
	require.Positive(t, all)
	require.Zero(t, marked)

	p.people.Store(&people.Answer{Refused: "the Person alice is suspended"})
	acked(p.say("", "UALICE", "lunch anyone?"))
	acked(p.say(asked.ts, "UALICE", "<@UBOB> lunch at noon?"))
	require.Empty(t, told(), "neither is for the bot")

	bot := "<@" + fakeslack.BotUser + "> "
	acked(p.say("", "UALICE", bot+"ship 999"))
	p.eventually("a note for alice", func() bool { return len(told()) == 1 })
	require.Equal(t, "UALICE", told()[0].User)

	acked(p.say(asked.ts, "UALICE", "and now?"))
	acked(p.say("", "UALICE", bot+"ship 998"))
	p.press(card, "Approve")
	require.Len(t, told(), 1, "one note a minute")
	refused := p.fs.Sent(func(q fakeslack.Post) bool {
		return q.Method == "chat.postEphemeral" && q.User == "UALICE" && strings.HasPrefix(q.Text, "I couldn't take your answer")
	})
	require.Len(t, refused, 1, "the inbox refuses her answer, and she hears that")
	require.InDelta(t, before, gaveUp(), 0)
	all, marked, _ = hers()
	require.Equal(t, 3, all, "her first message and two replies")
	require.Equal(t, all, marked, "a thread that reads her messages takes none")

	p.people.Store(&people.Answer{})
	_, _, read := hers()
	require.Equal(t, chat.Later, read.Outcome, "nobody knows whether she is refused, so the thread reads again")
	p.unstored(p.say("", "UALICE", bot+"ship 997"))
}

// TestASuspendedPersonsDirectMessageInARead has alice write to the bot directly, and again while she is suspended.
// No event brings the second message, so only a read of the conversation finds it. The read marks both as refused.
func TestASuspendedPersonsDirectMessageInARead(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.ready.Store(true)
	first := p.sayIn("D1", "", "UALICE", "why is it red?")
	p.untilAcked(first)
	p.soon("the answer", func() bool {
		return len(p.fs.Sent(func(q fakeslack.Post) bool { return q.Channel == "D1" && q.Thread == first.ts && q.Bot != fakeslack.Human })) > 0
	})
	place := chat.Place{Service: service, Workspace: "T1", Channel: "D1", Thread: first.ts}
	refused := func() (marked []bool) {
		thread := bridge.ReadThread(t.Context(), chat.ReadCall{Place: place})
		require.Equal(t, chat.Done, thread.Outcome)
		for _, m := range thread.Messages {
			if m.Person != nil {
				marked = append(marked, m.Refused)
			}
		}
		return marked
	}
	require.Equal(t, []bool{false}, refused())

	p.people.Store(&people.Answer{Refused: "the Person alice is suspended"})
	p.fs.Add(fakeslack.Post{Channel: "D1", Thread: first.ts, User: "UALICE", Text: "ship 7", Bot: fakeslack.Human})
	require.Equal(t, []bool{true, true}, refused())
}
