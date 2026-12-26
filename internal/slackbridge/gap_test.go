package slackbridge

import (
	"context"
	"fmt"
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
	c.eventually("a connection", c.slack.connected)
	return stop
}

// away has do happen when the bridge next asks for a connection, while it has none.
func (c *connects) away(do func()) {
	c.slack.mu.Lock()
	defer c.slack.mu.Unlock()
	c.slack.conn = nil
	c.slack.broken = func(method string, _ http.ResponseWriter, _ *http.Request) bool {
		if method == "apps.connections.open" {
			c.slack.mu.Lock()
			c.slack.broken = nil
			c.slack.mu.Unlock()
			do()
		}
		return false
	}
}

// reconnect has Slack ask for a new connection, as it does every few hours. away happens in between.
func (c *connects) reconnect(away func()) {
	c.Helper()
	c.slack.mu.Lock()
	conn := c.slack.conn
	c.slack.mu.Unlock()
	c.away(away)
	c.slack.mu.Lock()
	err := conn.WriteJSON(map[string]any{"type": "disconnect", "reason": "refresh_requested"})
	c.slack.mu.Unlock()
	require.NoError(c, err)
	c.eventually("a new connection", c.slack.connected)
}

// polled waits for n whole polls.
func (c *connects) polled(n int32) {
	c.Helper()
	from := c.polls.Load()
	c.eventually("polls", func() bool { return c.polls.Load() > from+n })
}

// unheard is user writing text in the thread at root of C1. Slack sends no event.
func (c *connects) unheard(root, user, text string) string {
	return c.slack.add(post{channel: "C1", thread: root, user: user, text: text, bot: human})
}

// late sends the event for a message that unheard wrote.
func (c *connects) late(root, ts, user, text string) {
	c.slack.send("events_api", map[string]any{"type": "event_callback", "team_id": "T1",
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

const missedText = "skip the docs"

// TestAReplyWithoutAConnection writes a reply while the bridge has no connection. Slack sends its
// event only after the bridge read the thread.
func TestAReplyWithoutAConnection(t *testing.T) {
	aRun := func(c *connects) string {
		c.runs.open(atWork("implement", 1))
		c.pollOnce(c.Context())
		return bridgeThreads(c.slack)[0].ts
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
	root := bridgeThreads(c.slack)[0].ts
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
			c.unheard(p.ts, "UALICE", missedText)
		}
		c.slack.mu.Lock()
		defer c.slack.mu.Unlock()
		var until time.Time
		left := 5
		// The fake calls limited with its lock held.
		c.slack.limited = func(p post) bool {
			switch now := time.Now(); {
			case p.method != "conversations.replies":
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
	root := bridgeThreads(c.slack)[0].ts
	talk := write(t, c.Bridge, c.slack, "C1", "", "UALICE", mention+"hello")
	c.talks.end(says("Hi."))
	c.eventually("the agent's reply", func() bool { return len(textsIn(c.slack, talk)) == 1 })
	heard := write(t, c.Bridge, c.slack, "C1", root, "UALICE", missedText)
	word := write(t, c.Bridge, c.slack, "C1", root, "UALICE", "status")
	c.talks.update(func() {
		c.talks.status = func(method, as string) int {
			if method == http.MethodPost && as == "bob" {
				return http.StatusForbidden
			}
			return 0
		}
	})
	write(t, c.Bridge, c.slack, "C1", talk, "UBOB", mention+"let me in")
	c.polled(3)
	texts, notes, sent := threadTexts(c.slack), len(c.slack.sent(func(p post) bool { return p.method == "chat.postEphemeral" })), len(c.talks.got())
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
	require.Equal(t, []string{heard}, answered(c.slack))
	require.Len(t, c.slack.sent(func(p post) bool { return p.method == "chat.postEphemeral" }), notes)
	require.Len(t, c.talks.got(), sent)
	require.False(t, c.has("slack missed reply", "slack.message="+word))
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
	c.slack.limited = func(p post) bool {
		return p.method == "conversations.replies" && c.slack.calls["/api/conversations.replies"] > before+1
	}
	b.reconnected(time.Now())
	b.pollOnce(t.Context())
	require.Contains(t, c.taken(root), missedText)
	require.Empty(t, toldTo(c.slack, "UALICE"))
}
