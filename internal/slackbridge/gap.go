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

// reconnected has the next poll read the threads that the bridge follows, because Slack may have sent no
// event for what people wrote there while the bridge had no connection. down is when it noticed.
func (b *Bridge) reconnected(down time.Time) {
	from := down.Add(-noticedLate)
	b.mu.Lock()
	defer b.mu.Unlock()
	// Threads that still wait since an earlier connection keep their time.
	keep := func(key string) {
		if _, waits := b.unread[key]; !waits {
			b.unread[key] = from
		}
	}
	for _, t := range b.threads {
		if !t.posted[closedKey] || t.closed.After(from) {
			keep(t.channel + "/" + t.ts)
		}
	}
	for _, t := range b.talks {
		keep(t.channel + "/" + t.ts)
	}
	for _, agent := range b.config.Agents {
		if _, waits := b.unlisted[agent]; !waits {
			b.unlisted[agent] = from
		}
	}
	// shortcut: a read that fails for over an hour can repeat a private note, until dealt outlives it.
	maps.DeleteFunc(b.dealt, func(message string, _ bool) bool {
		_, ts, _ := strings.Cut(message, "/")
		return when(ts).Before(from.Add(-time.Hour))
	})
}

// hearMissed takes the replies that people wrote while the bridge had no connection. What the inbox or
// Slack doesn't let it read now, it reads at a later poll (TestManyThreadsAfterAReconnect,
// TestAFailedReadAfterAReconnect).
func (b *Bridge) hearMissed(ctx context.Context) {
	b.mu.Lock()
	agents, threads := b.unlisted, b.unread
	b.unlisted, b.unread = map[Agent]time.Time{}, map[string]time.Time{}
	b.mu.Unlock()
	// The bridge forgets a conversation once it has its reply, so the inbox names those.
	for agent, from := range agents {
		items, err := b.list(ctx, agent)
		if err != nil {
			b.logger.ErrorContext(ctx, "list conversations", "namespace", agent.Namespace, "agent", agent.Name, "error", err)
			fail(trace.SpanFromContext(ctx), causeOf(err))
			continue
		}
		delete(agents, agent)
		for _, item := range items {
			channel, ts, ok := strings.Cut(item.Key, ":")
			if a, has := b.config.agent(channel); !ok || !has || a != agent {
				continue
			}
			if _, waits := threads[channel+"/"+ts]; !waits {
				threads[channel+"/"+ts] = from
			}
		}
	}
	for thread, from := range threads {
		err := b.hearMissedIn(ctx, thread, from)
		if err == nil {
			delete(threads, thread)
		} else if _, limited := errors.AsType[*slack.RateLimitedError](err); limited {
			break
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	maps.Copy(b.unlisted, agents)
	maps.Copy(b.unread, threads)
}

// hearMissedIn takes the replies in thread, a channel/ts, that the bridge never got, but none from
// before from. It returns the error of a read that is worth another try.
func (b *Bridge) hearMissedIn(ctx context.Context, thread string, from time.Time) error {
	channel, ts, _ := strings.Cut(thread, "/")
	ctx, span := start(ctx, "slack missed replies", inThread(channel, ts)...)
	defer span.End()
	enter, leave := b.line(thread)
	defer leave()
	enter(ctx)
	read, err := b.readPaced(ctx, channel, ts)
	if err != nil && !errors.Is(err, errNoMetadata) {
		fail(span, causeOf(err))
		b.logger.ErrorContext(ctx, "read a thread for missed replies", "channel", channel, "thread", ts, "error", err)
		if _, limited := errors.AsType[*slack.RateLimitedError](err); limited || mayHaveWorked(err) {
			return err
		}
		return nil
	}
	me := b.me.Load()
	b.mu.Lock()
	t := b.threads[b.runs[thread]]
	if t == nil {
		// So a reply that mentions nobody needs no read of its own, which Slack could refuse.
		b.judge(talkKey(channel, ts), read.root, me.UserID)
	}
	b.mu.Unlock()
	if t != nil {
		b.catchUp(ctx, t, read.all, from)
		return nil
	}
	for _, msg := range read.all {
		if msg.Timestamp == ts || when(msg.Timestamp).Before(from) || !byPerson(msg.BotID, msg.User, msg.SubType) {
			continue
		}
		ctx, span := start(ctx, "slack missed reply", append(inThread(channel, ts), attribute.String("slack.message", msg.Timestamp))...)
		b.handleMessage(ctx, me.TeamID, &slackevents.MessageEvent{Type: "message", Channel: channel, User: msg.User, UserTeam: msg.Team, Text: msg.Text,
			TimeStamp: msg.Timestamp, ThreadTimeStamp: ts, SubType: msg.SubType, Message: &msg.Msg}, func() (threadRead, error) { return read, err })
		span.End()
	}
	return nil
}
