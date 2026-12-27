package slackbridge

import (
	"context"
	"errors"
	"maps"
	"strings"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// noticedLate is how long a connection may have been dead before the bridge noticed. The client waits up
// to a minute for a ping, and Slack's clock can differ from the bridge's.
const noticedLate = 2 * time.Minute

// lookBack has m look back to from for key, or as far as it already does.
func lookBack[K comparable](m map[K]time.Time, key K, from time.Time) {
	if at, waits := m[key]; !waits || from.Before(at) {
		m[key] = from
	}
}

// reconnected has the next poll read the threads that the bridge follows, because Slack may have sent no
// event for what people wrote there while the bridge had no connection. down is when it noticed.
func (b *Bridge) reconnected(down time.Time) {
	from := down.Add(-noticedLate)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, t := range b.threads {
		if !t.posted[closedKey] || t.closed.After(from) {
			lookBack(b.unread, t.channel+"/"+t.ts, from)
		}
	}
	for _, t := range b.talks {
		lookBack(b.unread, t.channel+"/"+t.ts, from)
	}
	for _, agent := range b.config.Agents {
		lookBack(b.unlisted, agent, from)
	}
	// shortcut: a read that fails for over an hour can repeat a private note, until dealt outlives it.
	maps.DeleteFunc(b.dealt, func(message string, _ bool) bool {
		_, ts, _ := strings.Cut(message, "/")
		return when(ts).Before(from.Add(-time.Hour))
	})
}

// hearMissed takes the replies that people wrote while the bridge had no connection. The first read of a
// thread that fails ends the round, and the next one waits longer after each failure
// (TestAFailingRereadSlowsDown).
func (b *Bridge) hearMissed(ctx context.Context) {
	b.mu.Lock()
	if time.Now().Before(b.rereadWait) {
		b.mu.Unlock()
		return
	}
	agents, threads := b.unlisted, b.unread
	b.unlisted, b.unread = map[Agent]time.Time{}, map[string]time.Time{}
	b.mu.Unlock()
	var failure error
	// The bridge forgets a conversation once it has its reply, so the inbox names those.
	for agent, from := range agents {
		items, err := b.list(ctx, agent)
		if err != nil {
			b.logger.ErrorContext(ctx, "list conversations", "namespace", agent.Namespace, "agent", agent.Name, "error", err)
			fail(trace.SpanFromContext(ctx), causeOf(err))
			failure = err
			continue
		}
		delete(agents, agent)
		for _, item := range items {
			channel, ts, ok := strings.Cut(item.Key, ":")
			if a, has := b.config.agent(channel); ok && has && a == agent {
				lookBack(threads, channel+"/"+ts, from)
			}
		}
	}
	for thread, from := range threads {
		progress(ctx, runsLoop)
		done, err := b.hearMissedIn(ctx, thread, from)
		if done {
			delete(threads, thread)
		}
		if err != nil {
			failure = err
			break
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	maps.Copy(b.unlisted, agents)
	maps.Copy(b.unread, threads)
	if failure == nil {
		b.rereadFails = 0
		return
	}
	b.rereadFails++
	b.rereadWait = time.Now().Add(pause(b.interval, b.rereadFails, failure))
}

// hearMissedIn takes the replies in thread, a channel/ts, that the bridge hasn't dealt with, but none
// from before from. done is false when a later poll has to look again: after err, while the bridge handles
// a message there (TestAHangingSendHoldsUpNoPoll), or until it has opened the thread's run
// (TestARunStartsBeforeTheRead).
func (b *Bridge) hearMissedIn(ctx context.Context, thread string, from time.Time) (done bool, err error) {
	channel, ts, _ := strings.Cut(thread, "/")
	b.mu.Lock()
	run := b.runs[thread]
	t := b.threads[run]
	if b.lines[thread] != nil || run != "" && t == nil {
		b.mu.Unlock()
		return false, nil
	}
	leave := b.join(thread)
	b.mu.Unlock()
	defer leave()
	ctx, span := start(ctx, "slack missed replies", inThread(channel, ts)...)
	defer span.End()
	read, err := b.readThread(ctx, channel, ts)
	if err != nil && !errors.Is(err, errNoMetadata) {
		fail(span, causeOf(err))
		b.logger.ErrorContext(ctx, "read a thread for missed replies", "channel", channel, "thread", ts, "error", err)
		if _, limited := errors.AsType[*slack.RateLimitedError](err); limited || mayHaveWorked(err) {
			return false, err
		}
		return true, nil
	}
	me := b.me.Load()
	if t == nil {
		// So a reply that mentions nobody needs no read of its own, which Slack could refuse.
		b.mu.Lock()
		b.judge(talkKey(channel, ts), read.root, me.UserID)
		b.mu.Unlock()
	}
	// The bridge before a restart answered these (TestARestartRepeatsOnlyARefusal).
	answered := map[string]bool{}
	for _, msg := range read.ours {
		for _, r := range repliesTo(msg) {
			answered[r.ts] = true
		}
	}
	for _, msg := range read.all {
		if msg.Timestamp == ts || when(msg.Timestamp).Before(from) || t != nil && msg.Timestamp <= t.after || answered[msg.Timestamp] ||
			!byPerson(msg.BotID, msg.User, msg.SubType) {
			continue
		}
		ctx, span := start(ctx, "slack missed reply", append(inThread(channel, ts), attribute.String("slack.message", msg.Timestamp))...)
		b.handleMessage(ctx, me.TeamID, &slackevents.MessageEvent{Type: "message", Channel: channel, User: msg.User, UserTeam: msg.Team, Text: msg.Text,
			TimeStamp: msg.Timestamp, ThreadTimeStamp: ts, SubType: msg.SubType, Message: &msg.Msg}, func(bool) (threadRead, error) { return read, err })
		span.End()
	}
	return true, nil
}
