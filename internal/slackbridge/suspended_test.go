package slackbridge

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/people"
)

// TestASuspendedPersonHearsItOnce suspends alice after she asked for a run. Slack gets an acknowledgement
// for everything she writes and clicks then, so it sends nothing again and the bridge gives nothing up.
// She hears refusedNote once for what she writes to the bot and clicks, and nothing for what she writes
// to others, in the channel or in the run's thread. The inbox refuses her approval and her stop, and she hears
// personRefusedNote for each. While the records aren't listed, her message to the bot isn't acknowledged, so
// Slack sends it again.
func TestASuspendedPersonHearsItOnce(t *testing.T) { onBothTransports(t, aSuspendedPersonHearsItOnce) }

func aSuspendedPersonHearsItOnce(t *testing.T, p *wholePath) {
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
			if m.Person != nil && m.Person.ID == "UALICE" {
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
	p.soon("the same words for her approval", func() bool { return p.told("UALICE", personRefusedNote) == 1 })
	p.press(p.in(asked.ts, "Run ID: ")[0], "Stop")
	p.soon("the same words for her stop", func() bool { return p.told("UALICE", personRefusedNote) == 2 })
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
		return len(p.fs.Sent(func(q fakeslack.Post) bool {
			return q.Channel == "D1" && q.Thread == first.ts && q.Bot != fakeslack.Human
		})) > 0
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

// TestWhyAPersonCanStartNothing has the inbox refuse to list what alice may start. The bridge says so when her record
// refuses her. In a namespace that she may not read she can start nothing.
func TestWhyAPersonCanStartNothing(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	call := chat.RequestsCall{Place: p.place("1.000001"), Person: "UALICE"}
	p.answers(alicesAccount, people.Answer{Refused: "the Person alice is suspended"})
	require.Equal(t, chat.Requests{Outcome: chat.Refused, Reason: chat.PersonRefused}, bridge.Requests(t.Context(), call))
	p.answers(alicesAccount, record("alice", alicesAccount))
	forbids := func(w http.ResponseWriter, _ *http.Request) bool { w.WriteHeader(http.StatusForbidden); return true }
	p.broken.Store(&forbids)
	require.Equal(t, chat.Requests{Outcome: chat.Done}, bridge.Requests(t.Context(), call))
}

// TestWhatTheInboxSaysOfAWriter has the inbox answer the bridge's question about alice in each way. Only its refusal
// of her as a person marks her messages. After any other answer that doesn't name her, or none, the thread reads again.
// So she never becomes a stranger there.
func TestWhatTheInboxSaysOfAWriter(t *testing.T) {
	p := newWholePath(t)
	defer p.serve()()
	bridge, stopBridge := p.connect()
	defer stopBridge()
	defer p.work(bridge)()
	p.ready.Store(true)
	says := func(status int, reason, body string) {
		p.broken.Store(new(func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Path != "/v1/admitted" {
				return false
			}
			if reason != "" {
				w.Header().Set(httpx.ReasonHeader, reason)
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
			return true
		}))
	}
	defer p.broken.Store(nil)
	bot := "<@" + fakeslack.BotUser + "> "
	// asks has alice ask the agent, then once more in a reply that no event brings, so that only a read finds it,
	// and a third time.
	asks := func(between func(thread string)) humanSaid {
		t.Helper()
		m := p.sayIn("CTALK", "", "UALICE", bot+"why is it red?")
		p.untilAcked(m)
		p.soon("the answer", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 1 })
		between(m.ts)
		p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: m.ts, User: "UALICE", Text: bot + "and now?", Bot: fakeslack.Human})
		p.untilAcked(p.sayIn("CTALK", m.ts, "UALICE", bot+"and then?"))
		p.soon("an answer to each of the three", func() bool { return len(p.in(m.ts, "The budget test fails.")) == 3 })
		return m
	}
	// The server lets nobody act for dora, who writes to somebody else in the thread.
	asks(func(thread string) {
		p.fs.Add(fakeslack.Post{Channel: "CTALK", Thread: thread, User: "UDORA", Text: "<@UBOB> lunch?", Bot: fakeslack.Human})
	})
	m := asks(func(string) {})

	place := chat.Place{Service: service, Workspace: "T1", Channel: "CTALK", Thread: m.ts}
	for _, c := range []struct {
		status int
		reason string
		body   string
		marked bool
		want   chat.Result
	}{
		{http.StatusOK, "", `{"user": "alice", "source": "record"}`, false, chat.Result{Outcome: chat.Done}},
		{http.StatusForbidden, inbox.PersonRefused, "", true, chat.Result{Outcome: chat.Done}},
		{http.StatusOK, "", "{}", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusOK, "", "<html>Sign in</html>", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusOK, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusOK, "", "[]", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusOK, "", `{"a":`, false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusForbidden, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusNotFound, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusBadRequest, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusUnauthorized, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusRequestTimeout, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusTooManyRequests, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusInternalServerError, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
		{http.StatusServiceUnavailable, "", "", false, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}},
	} {
		says(c.status, c.reason, c.body)
		thread := bridge.ReadThread(t.Context(), chat.ReadCall{Place: place})
		require.Equal(t, c.want, thread.Result, "%d %s %s", c.status, c.reason, c.body)
		if c.want.Outcome != chat.Done {
			require.Empty(t, thread.Messages, "%d", c.status)
			continue
		}
		hers := 0
		for _, message := range thread.Messages {
			if message.Person != nil {
				hers++
				require.Equal(t, c.marked, message.Refused, "%d %s", c.status, c.reason)
				require.Equal(t, map[bool]string{false: "alice"}[c.marked], message.Person.User)
			}
		}
		require.Equal(t, 3, hers)
	}
}
