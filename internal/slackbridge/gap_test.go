package slackbridge

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// connects is a bridge that runs, with polls to count its polls.
type connects struct {
	*traced
	polls atomic.Int32
}

func newConnects(t *testing.T) *connects {
	c := &connects{traced: newTraced(t)}
	c.status = func(r *http.Request) int {
		if r.URL.Path == "/v1/runs" {
			c.polls.Add(1)
		}
		return 0
	}
	return c
}

func (c *connects) eventually(what string, is func() bool) {
	c.Helper()
	require.Eventually(c, is, testutil.Scale(20*time.Second), time.Millisecond, what)
}

// run runs the bridge until stop or the end of the test. away happens after its first poll, before it has
// a connection.
func (c *connects) run(away func()) (stop func()) {
	c.Helper()
	c.away(away)
	ctx, cancel := context.WithCancel(c.Context())
	done := make(chan error, 1)
	go func() { done <- c.Bridge.Run(ctx, c.slack.client()) }()
	stop = sync.OnceFunc(func() {
		cancel()
		assert.ErrorIs(c, <-done, context.Canceled)
	})
	c.Cleanup(stop)
	c.eventually("a connection", c.slack.Connected)
	return stop
}

// away has do happen when the bridge next asks for a connection, while it has none.
func (c *connects) away(do func()) {
	c.slack.Mu.Lock()
	defer c.slack.Mu.Unlock()
	c.slack.Conn = nil
	c.slack.Broken = func(method string, _ http.ResponseWriter, _ *http.Request) bool {
		if method == "apps.connections.open" {
			c.slack.Mu.Lock()
			c.slack.Broken = nil
			c.slack.Mu.Unlock()
			do()
		}
		return false
	}
}

// reconnect has Slack ask for a new connection, as it does every few hours. away happens in between.
func (c *connects) reconnect(away func()) {
	c.Helper()
	c.slack.Mu.Lock()
	conn := c.slack.Conn
	c.slack.Mu.Unlock()
	c.away(away)
	c.slack.Mu.Lock()
	err := conn.WriteJSON(map[string]any{"type": "disconnect", "reason": "refresh_requested"})
	c.slack.Mu.Unlock()
	require.NoError(c, err)
	c.eventually("a new connection", c.slack.Connected)
}

// polled waits for n whole polls.
func (c *connects) polled(n int32) {
	c.Helper()
	from := c.polls.Load()
	c.eventually("polls", func() bool { return c.polls.Load() > from+n })
}

// unheard is user writing text in the thread at root of C1. Slack sends no event.
func (c *connects) unheard(root, user, text string) string {
	return c.slack.Add(fakeslack.Post{Channel: "C1", Thread: root, User: user, Text: text, Bot: fakeslack.Human})
}

// late sends the event for a message that unheard wrote.
func (c *connects) late(root, ts, user, text string) {
	c.slack.Send("events_api", map[string]any{"type": "event_callback", "team_id": "T1",
		"event": map[string]any{"type": "message", "channel": "C1", "user": user, "text": text, "ts": ts, "thread_ts": root}})
}

// taken are the texts that the run in the thread at root, or the conversation there, got.
func (c *connects) taken(root string) []string {
	var out []string
	for _, m := range c.talks.got() {
		if strings.HasSuffix(m.path, ":"+root) {
			out = append(out, m.text)
		}
	}
	c.runs.update(func() {
		for _, text := range c.runs.texts[stubRun] {
			out = append(out, text)
		}
	})
	return out
}

func nothing() {}

// refuseBob has the inbox refuse what Bob says to the agent.
func (c *connects) refuseBob() {
	c.talks.update(func() {
		c.talks.status = func(method, as string) int {
			if method == http.MethodPost && as == "bob" {
				return http.StatusForbidden
			}
			return 0
		}
	})
}

// idle begins a conversation whose agent has replied, and returns its thread.
func (c *connects) idle() string {
	c.Helper()
	root := write(c.T, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello")
	c.talks.end(says("Hi."))
	settle(c.T, c.Bridge)
	return root
}

// old is user having written text in the thread at root of C1 that long ago. Slack sent no event.
func (c *connects) old(root, user, text string, ago time.Duration) {
	c.slack.Add(fakeslack.Post{Channel: "C1", Thread: root, User: user, Text: text, Bot: fakeslack.Human, TS: fmt.Sprintf("%d.000000", time.Now().Add(-ago).Unix())})
}

const missedText = "skip the docs"

// TestAReplyWithoutAConnection writes a reply while the bridge has no connection. Slack sends its
// event only after the bridge read the thread.
func TestAReplyWithoutAConnection(t *testing.T) {
	aRun := func(c *connects) string {
		c.runs.open(atWork("implement", 1))
		c.pollOnce(c.Context())
		return bridgeThreads(c.slack)[0].TS
	}
	aTalk := func(c *connects) string { return write(c.T, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello") }
	for name, begin := range map[string]func(c *connects) string{
		"in a run's thread":     aRun,
		"while the agent works": aTalk,
		"after the agent's last reply": func(c *connects) string {
			root := aTalk(c)
			c.talks.end(says("Hi."))
			settle(c.T, c.Bridge)
			return root
		},
	} {
		for when, first := range map[string]bool{"before the first connection": true, "between two connections": false} {
			t.Run(name+"/"+when, func(t *testing.T) {
				c := newConnects(t)
				root := begin(c)
				var ts string
				writes := func() { ts = c.unheard(root, "UALICE", missedText) }
				if first {
					c.run(writes)
				} else {
					c.run(nothing)
					c.polled(2)
					c.reconnect(writes)
				}
				c.eventually("the reply is taken", func() bool { return slices.Contains(c.taken(root), missedText) })
				c.late(root, ts, "UALICE", missedText)
				c.eventually("the late event", func() bool { return c.has("slack event", "slack.message="+ts, "slack.reason=already_heard") })
				c.polled(3)
				require.Equal(t, 1, count(c.taken(root), missedText), "%q", c.talks.got())
				require.True(t, c.has("slack missed reply", "slack.message="+ts, "slack.outcome=accepted"), "%q", c.facts())
				if strings.Contains(name, "run") {
					require.Equal(t, []string{ts}, answered(c.slack))
				} else {
					require.Len(t, reactions(c.slack, "reactions.add", ts), 1)
				}
			})
		}
	}
}

// TestARunEndsWithoutAConnection closes a run after a reply that no event brought. The thread has the
// run's end before the bridge has a connection again.
func TestARunEndsWithoutAConnection(t *testing.T) {
	c := newConnects(t)
	c.runs.open(atWork("implement", 1))
	c.run(nothing)
	c.polled(2)
	root := bridgeThreads(c.slack)[0].TS
	var word, reply string
	c.reconnect(func() {
		word = c.unheard(root, "UALICE", "status")
		reply = c.unheard(root, "UALICE", missedText)
		c.runs.close(completed)
		c.eventually("the end", func() bool { return len(said(c.slack)) == 1 })
	})
	c.eventually("the answer", func() bool { return len(said(c.slack)) == 2 })
	require.Equal(t, []string{"I'm done.", "This is over. I can't pass on messages any more."}, said(c.slack))
	require.Equal(t, []string{reply}, answered(c.slack))
	require.True(t, c.has("slack missed reply", "slack.message="+word, "slack.outcome=accepted"), "a word gets its note")
	require.Equal(t, 1, toldAlice(c.slack, "I'm done."))
}

// TestManyThreadsAfterAReconnect has Slack allow 5 reads of a thread at a time. The bridge makes no
// read while Slack asks it to wait, and gets to every thread.
func TestManyThreadsAfterAReconnect(t *testing.T) {
	const n = 12
	c := newConnects(t)
	id := func(i int) string { return fmt.Sprintf("run/team-a/w/%d", 100+i) }
	c.runs.update(func() {
		for i := range n {
			c.runs.list = append(c.runs.list, inbox.RunItem{ID: id(i), Status: engine.ExecutionRunning, Start: oldStart})
			c.runs.details[id(i)] = atWork("implement", 1)
		}
	})
	c.run(nothing)
	c.eventually("threads", func() bool { return len(bridgeThreads(c.slack)) == n })
	c.polled(2)
	c.reconnect(func() {
		for _, p := range bridgeThreads(c.slack) {
			c.unheard(p.TS, "UALICE", missedText)
		}
		c.slack.Mu.Lock()
		defer c.slack.Mu.Unlock()
		var until time.Time
		left := 5
		// The fake calls limited with its lock held.
		c.slack.Limited = func(p fakeslack.Post) bool {
			switch now := time.Now(); {
			case p.Method != "conversations.replies":
				return false
			case now.Before(until):
				c.Errorf("a read %s before Slack's wait is over", until.Sub(now))
			case left == 0:
				until, left = now.Add(time.Second), 5
			default:
				left--
				return false
			}
			return true
		}
	})
	c.eventually("every reply", func() bool {
		var got int
		c.runs.update(func() { got = len(c.runs.texts) })
		return got == n
	})
	c.polled(3)
	require.Len(t, answered(c.slack), n)
	require.True(t, c.has("slack missed replies", "error=ratelimited"))
}

// TestManyReconnects has Slack replace the connection again and again. The bridge reads each
// thread at most once for each, and repeats no answer.
func TestManyReconnects(t *testing.T) {
	c := newConnects(t)
	c.runs.open(atWork("implement", 1))
	c.run(nothing)
	c.polled(2)
	root := bridgeThreads(c.slack)[0].TS
	talk := write(t, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello")
	c.talks.end(says("Hi."))
	c.eventually("the agent's reply", func() bool { return len(textsIn(c.slack, talk)) == 1 })
	heard := write(t, c.Bridge, c.slack, "C1", root, "UALICE", missedText)
	write(t, c.Bridge, c.slack, "C1", root, "UALICE", "status")
	c.refuseBob()
	write(t, c.Bridge, c.slack, "C1", talk, "UBOB", mention+"let me in")
	c.polled(3)
	texts, notes, sent := threadTexts(c.slack), len(c.slack.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" })), len(c.talks.got())
	before := c.slack.reads()
	const n = 5
	for range n {
		c.reconnect(nothing)
	}
	c.polled(3)
	reads := c.slack.reads() - before
	require.Positive(t, reads)
	require.LessOrEqual(t, reads, 2*n)
	c.polled(5)
	require.Equal(t, reads, c.slack.reads()-before, "a poll without a new connection reads no thread")
	require.Equal(t, texts, threadTexts(c.slack))
	require.Equal(t, []string{talk, heard}, answered(c.slack))
	require.Len(t, c.slack.Sent(func(p fakeslack.Post) bool { return p.Method == "chat.postEphemeral" }), notes)
	require.Len(t, c.talks.got(), sent)
}

// TestAFailedReadAfterAReconnect has Slack or the inbox fail the first tries to find what the bridge
// missed.
func TestAFailedReadAfterAReconnect(t *testing.T) {
	c := newConnects(t)
	talk := write(t, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello")
	c.talks.end(says("Hi."))
	settle(t, c.Bridge)
	stop := c.run(nothing)
	c.eventually("the first read", func() bool { return c.has("slack missed replies") })
	labels := []string{"method", "conversations.replies", "outcome", "refused", "error", "internal_error"}
	before := series(t, "kw_slack_calls_total", labels...)
	var lists atomic.Int32
	c.reconnect(func() {
		c.unheard(talk, "UALICE", missedText)
		c.talks.update(func() {
			c.talks.status = func(method, _ string) int {
				if method == http.MethodGet && lists.Add(1) <= 2 {
					return http.StatusServiceUnavailable
				}
				return 0
			}
		})
		c.refuse("conversations.replies")
	})
	c.eventually("a failed read", func() bool { return c.has("slack missed replies", "error=internal_error", "slack.thread="+talk) })
	require.Greater(t, series(t, "kw_slack_calls_total", labels...), before)
	require.NotContains(t, c.taken(talk), missedText)
	c.refuse()
	c.eventually("the reply is taken", func() bool { return slices.Contains(c.taken(talk), missedText) })
	stop()
	c.requireLogged(spanNamed("slack missed replies"))
}

// TestAMissedReplyNeedsOneRead has Slack allow one read of a thread. A restarted bridge gets the reply
// in a conversation with it.
func TestAMissedReplyNeedsOneRead(t *testing.T) {
	c := newConnects(t)
	root := write(t, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello")
	c.talks.end(says("Hi."))
	settle(t, c.Bridge)
	c.unheard(root, "UALICE", missedText)
	b, before := restart(c.Bridge), c.slack.reads()
	c.slack.Limited = func(p fakeslack.Post) bool {
		return p.Method == "conversations.replies" && c.slack.Calls["/api/conversations.replies"] > before+1
	}
	b.reconnected(time.Now())
	b.pollOnce(t.Context())
	require.Contains(t, c.taken(root), missedText)
	require.Empty(t, toldTo(c.slack, "UALICE"))
}

// TestAMessageThatFailedIsTakenLater has Slack fail the read that a message needs. The next read of the
// thread for missed replies takes the message, and a second event for it does nothing.
func TestAMessageThatFailedIsTakenLater(t *testing.T) {
	c := newConnects(t)
	root := c.idle()
	c.Bridge = restart(c.Bridge)
	c.refuse("conversations.replies")
	ts := write(t, c.Bridge, c.slack, "C1", root, "UALICE", missedText)
	c.refuse()
	require.NotContains(t, c.taken(root), missedText)
	c.reconnected(time.Now())
	c.pollOnce(t.Context())
	c.HandleEvent(t.Context(), event(t, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": missedText, "ts": ts, "thread_ts": root}))
	c.reconnected(time.Now())
	c.pollOnce(t.Context())
	require.Equal(t, 1, count(c.taken(root), missedText))
	require.Len(t, reactions(c.slack, "reactions.add", ts), 1)
}

// TestTheEventDuringTheRead has Slack send the event for a missed reply while the bridge reads the
// thread.
func TestTheEventDuringTheRead(t *testing.T) {
	c := newConnects(t)
	root := c.idle()
	c.run(nothing)
	c.polled(2)
	var ts string
	c.reconnect(func() {
		ts = c.unheard(root, "UALICE", missedText)
		var once sync.Once
		c.slack.Mu.Lock()
		defer c.slack.Mu.Unlock()
		c.slack.Limited = func(p fakeslack.Post) bool {
			if p.Method == "conversations.replies" {
				once.Do(func() { go c.late(root, ts, "UALICE", missedText) })
			}
			return false
		}
	})
	c.eventually("both", func() bool {
		return c.has("slack event", "slack.message="+ts) && c.has("slack missed reply", "slack.message="+ts)
	})
	require.Equal(t, 1, count(c.taken(root), missedText))
	require.Len(t, reactions(c.slack, "reactions.add", ts), 1)
}

// TestARestartRepeatsOnlyARefusal restarts the bridge right after it answered one reply and refused
// another. A reply from while no bridge ran gets through.
func TestARestartRepeatsOnlyARefusal(t *testing.T) {
	c := newConnects(t)
	root := c.idle()
	reply := write(t, c.Bridge, c.slack, "C1", root, "UALICE", "more please")
	c.talks.end(says("Sure."))
	settle(t, c.Bridge)
	c.refuseBob()
	write(t, c.Bridge, c.slack, "C1", root, "UBOB", mention+"let me in")
	c.unheard(root, "UALICE", missedText)
	texts := textsIn(c.slack, root)
	b := restart(c.Bridge)
	b.reconnected(b.started)
	for range 3 {
		b.pollOnce(t.Context())
	}
	require.Equal(t, []string{"hello", "more please", missedText}, c.taken(root))
	require.Len(t, reactions(c.slack, "reactions.add", reply), 1)
	require.Equal(t, texts, textsIn(c.slack, root))
	require.Len(t, toldTo(c.slack, "UBOB"), 2, "a private note leaves no trace, so it comes again")
}

// TestAWordFromBeforeARestart restarts the bridge after it answered a word in private and then posted in
// the thread. The first connection repeats no note.
func TestAWordFromBeforeARestart(t *testing.T) {
	c := newConnects(t)
	c.runs.open(atWork("implement", 1))
	c.pollOnce(t.Context())
	root := bridgeThreads(c.slack)[0].TS
	write(t, c.Bridge, c.slack, "C1", root, "UALICE", "status")
	write(t, c.Bridge, c.slack, "C1", root, "UALICE", missedText)
	c.pollOnce(t.Context())
	require.Len(t, answered(c.slack), 1)
	b := restart(c.Bridge)
	b.pollOnce(t.Context())
	b.reconnected(b.started)
	b.pollOnce(t.Context())
	require.Len(t, toldTo(c.slack, "UALICE"), 1)
	require.Len(t, answered(c.slack), 1)
}

// TestOldRepliesStayUntaken has replies from long before the bridge started. Its first connection takes
// only the recent ones.
func TestOldRepliesStayUntaken(t *testing.T) {
	c := newConnects(t)
	root := c.idle()
	c.runs.open(atWork("implement", 1))
	c.pollOnce(t.Context())
	run := bridgeThreads(c.slack)[0].TS
	c.old(root, "UALICE", "an old one", 10*time.Minute)
	c.old(root, "UALICE", "a recent one", time.Minute)
	c.old(run, "UOLD", "an old one", 10*time.Minute)
	c.old(run, "UNEW", "a recent one", time.Minute)
	c.run(nothing)
	c.eventually("the recent replies", func() bool {
		return slices.Contains(c.taken(root), "a recent one") && len(toldTo(c.slack, "UNEW")) == 1
	})
	c.polled(3)
	require.NotContains(t, c.taken(root), "an old one")
	require.Empty(t, toldTo(c.slack, "UOLD"))
}

// TestAStrangerWithoutAConnection has someone whom the bridge doesn't know reply in a run's thread. They
// get one note, also when the event comes late.
func TestAStrangerWithoutAConnection(t *testing.T) {
	c := newConnects(t)
	c.runs.open(atWork("implement", 1))
	c.run(nothing)
	c.polled(2)
	root := bridgeThreads(c.slack)[0].TS
	var ts string
	c.reconnect(func() { ts = c.unheard(root, "UNOBODY", missedText) })
	c.eventually("a note", func() bool { return len(toldTo(c.slack, "UNOBODY")) == 1 })
	c.late(root, ts, "UNOBODY", missedText)
	c.eventually("the late event", func() bool { return c.has("slack event", "slack.message="+ts, "slack.reason=already_heard") })
	require.Equal(t, runUnmapped, toldTo(c.slack, "UNOBODY")[0].Text)
	require.Len(t, toldTo(c.slack, "UNOBODY"), 1)
	require.Empty(t, c.taken(root))
}

// TestAFailedReadKeepsItsTime loses the connection again long after a read that failed. The bridge still
// takes the replies from before the first loss.
func TestAFailedReadKeepsItsTime(t *testing.T) {
	for name, fails := range map[string]func(c *connects, on bool){
		"slack": func(c *connects, on bool) {
			if c.refuse(); on {
				c.refuse("conversations.replies")
			}
		},
		"the inbox": func(c *connects, on bool) {
			c.talks.update(func() {
				c.talks.status = func(method, _ string) int {
					if on && method == http.MethodGet {
						return http.StatusServiceUnavailable
					}
					return 0
				}
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newConnects(t)
			root := c.idle()
			c.old(root, "UALICE", missedText, 10*time.Minute)
			fails(c, true)
			c.reconnected(time.Now().Add(-9 * time.Minute))
			c.pollOnce(t.Context())
			fails(c, false)
			c.reconnected(time.Now())
			c.eventually("the reply is taken", func() bool {
				c.pollOnce(t.Context())
				return slices.Contains(c.taken(root), missedText)
			})
		})
	}
}

// TestAFailingRereadSlowsDown fails the reads for missed replies in many threads. The bridge makes one
// call, waits before the next, and gives a new message its context meanwhile.
func TestAFailingRereadSlowsDown(t *testing.T) {
	for name, limited := range map[string]bool{"a failure": false, "a 429": true} {
		t.Run(name, func(t *testing.T) {
			c := newConnects(t)
			c.interval = time.Hour
			root := write(t, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello")
			for range 5 {
				write(t, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello")
			}
			c.slack.Limited = func(p fakeslack.Post) bool { return limited && p.Method == "conversations.replies" }
			if !limited {
				c.refuse("conversations.replies")
			}
			before := c.slack.reads()
			c.reconnected(time.Now())
			for range 3 {
				c.pollOnce(t.Context())
			}
			require.Equal(t, 1, c.slack.reads()-before)
			c.slack.Limited = nil
			c.refuse()
			write(t, c.Bridge, c.slack, "C1", root, "UALICE", "and?")
			c.talks.update(func() {
				around := c.talks.around[len(c.talks.around)-1]
				require.Empty(t, around.Missing)
				require.Len(t, around.Messages, 1)
			})
		})
	}
}

// TestAHangingSendHoldsUpNoPoll reconnects while the inbox hangs on a message. The polls go on, other
// threads get their replies, and the message arrives once.
func TestAHangingSendHoldsUpNoPoll(t *testing.T) {
	c := newConnects(t)
	other, root := c.idle(), c.idle()
	hung, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	var once sync.Once
	c.status = func(r *http.Request) int {
		if r.Method == http.MethodPost && strings.Contains(r.URL.Path, root) {
			once.Do(func() { close(hung) })
			<-held
		}
		return 0
	}
	handled := make(chan struct{})
	go func() {
		defer close(handled)
		write(t, c.Bridge, c.slack, "C1", root, "UALICE", "a slow one")
	}()
	<-hung
	c.unheard(other, "UALICE", missedText)
	c.reconnected(time.Now())
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		c.pollOnce(t.Context())
	}()
	c.eventually("a poll", func() bool {
		select {
		case <-polled:
			return true
		default:
			return false
		}
	})
	require.Contains(t, c.taken(other), missedText)
	missed := c.unheard(root, "UALICE", missedText)
	release()
	<-handled
	c.pollOnce(t.Context())
	require.Equal(t, []string{"hello", "a slow one", missedText}, c.taken(root))
	require.Len(t, reactions(c.slack, "reactions.add", missed), 1)
}

// TestARunStartsBeforeTheRead starts a run in a conversation's thread right before the bridge reads that
// for missed replies. The run gets none from before its request.
func TestARunStartsBeforeTheRead(t *testing.T) {
	_, runs, b, fs := newAskStub(t)
	root := write(t, b, fs, "C1", "", "UALICE", bot+"hello")
	write(t, b, fs, "C1", root, "UALICE", "<@UBOB> lunch?")
	write(t, b, fs, "C1", root, "UALICE", "fix issue 78")
	require.Len(t, runs.began(), 1)
	fs.Add(fakeslack.Post{Channel: "C1", Thread: root, User: "UALICE", Text: missedText, Bot: fakeslack.Human})
	b.reconnected(time.Now())
	for range 3 {
		b.pollOnce(t.Context())
	}
	runs.update(func() {
		var got []string
		for _, texts := range runs.texts {
			got = slices.AppendSeq(got, maps.Values(texts))
		}
		require.Equal(t, []string{missedText}, got)
	})
}
