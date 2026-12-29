package slackbridge

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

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

	p.people.Store(&people.Answer{})
	p.unstored(p.say("", "UALICE", bot+"ship 997"))
}
