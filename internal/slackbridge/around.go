package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

const (
	// maxAround is the most JSON one message in a context takes.
	maxAround = 4 << 10
	// maxLinks is how many linked messages a message brings.
	maxLinks = 3
	// maxFiles and maxFileName bound the files a message names.
	maxFiles    = 10
	maxFileName = 50
)

const talkElsewhere = "The agent reads only links to messages in this channel. It got your message, but not what your link to another channel says."

var (
	slackURL   = regexp.MustCompile(`<(https://[^|>\s]+)(?:\|[^>]*)?>`)
	messageURL = regexp.MustCompile(`^/archives/([A-Z0-9]+)/p(\d{10})(\d{6})$`)
	slackTime  = regexp.MustCompile(`^\d{10}\.\d{6}$`)
)

// link is a permalink to a Slack message. thread is the timestamp of the first message in its
// thread.
type link struct{ channel, thread, ts string }

// linksIn finds the links in a message's text to messages in the workspace at home.
func linksIn(text, home string) []link {
	workspace, err := url.Parse(home)
	if err != nil || workspace.Host == "" {
		return nil
	}
	var links []link
	for _, m := range slackURL.FindAllStringSubmatch(text, -1) {
		u, err := url.Parse(unescape(m[1]))
		if err != nil || !strings.EqualFold(u.Host, workspace.Host) {
			continue
		}
		at := messageURL.FindStringSubmatch(u.Path)
		if at == nil {
			continue
		}
		l := link{channel: at[1], ts: at[2] + "." + at[3]}
		l.thread = l.ts
		if thread := u.Query().Get("thread_ts"); slackTime.MatchString(thread) {
			l.thread = thread
		}
		if !slices.Contains(links, l) {
			links = append(links, l)
		}
	}
	return links
}

// when is the time in a Slack timestamp, or zero when ts isn't one.
func when(ts string) time.Time {
	if !slackTime.MatchString(ts) {
		return time.Time{}
	}
	sec, micro, _ := strings.Cut(ts, ".")
	s, _ := strconv.ParseInt(sec, 10, 64)
	us, _ := strconv.ParseInt(micro, 10, 64)
	return time.Unix(s, us*1000).UTC()
}

// stamp is the Slack timestamp of at.
func stamp(at time.Time) string {
	return fmt.Sprintf("%d.%06d", at.Unix(), at.Nanosecond()/1000)
}

// around is the context of msg, a message from a mapped person in team. thread is what the
// bridge read of msg's thread after had, or unread is why it couldn't. elsewhere says that the
// person linked to another channel, which the bridge never reads
// (TestALinkOpensOnlyThisChannel).
func (b *Bridge) around(ctx context.Context, team string, msg *slackevents.MessageEvent, thread []slack.Message, had engine.Position, unread error) (around *engine.MessageContext, elsewhere bool) {
	around = &engine.MessageContext{At: when(msg.TimeStamp), Files: fileNames(msg.Message.Files)}
	missing := func(what string, err error) {
		if err != nil {
			b.logger.WarnContext(ctx, "read context", "channel", msg.Channel, "thread", threadOf(msg), "missing", what, "error", err)
		}
		if !slices.Contains(around.Missing, what) {
			around.Missing = append(around.Missing, what)
		}
	}
	var own []*engine.ContextMessage
	if unread != nil {
		missing(engine.MissingThread, unread)
	} else {
		around.Since = had.At
		if !had.At.IsZero() {
			around.Before = had.Before + 1
		}
		for _, m := range b.said(team, thread) {
			// Slack returns the first message whatever the read asks for.
			if m.At.After(had.At) && m.At.Before(around.At) {
				own = append(own, m)
				if m.Kind != engine.KindAgent {
					around.Before++
				}
			}
		}
	}

	var targets []*engine.ContextMessage
	var linked [][]*engine.ContextMessage
	read := map[string][]*engine.ContextMessage{}
	for i, l := range linksIn(msg.Text, b.me.Load().URL) {
		if l.channel != msg.Channel {
			elsewhere = true
			missing(engine.MissingLink, nil)
			continue
		}
		if i >= maxLinks {
			missing(engine.MissingLink, nil)
			continue
		}
		msgs, ok := read[l.thread]
		if !ok {
			found, err := b.readAround(ctx, l.channel, l.thread, time.Time{})
			if err != nil {
				missing(engine.MissingLink, err)
			}
			msgs = b.said(team, found)
			read[l.thread] = msgs
			// The thread the person writes in is already there.
			if l.thread != threadOf(msg) {
				for _, m := range msgs {
					m.Linked = engine.LinkedThread
				}
				linked = append(linked, msgs)
			}
		}
		target := slices.IndexFunc(msgs, func(m *engine.ContextMessage) bool { return m.At.Equal(when(l.ts)) })
		if target < 0 {
			missing(engine.MissingLink, nil)
			continue
		}
		msgs[target].Linked = engine.LinkedMessage
		targets = append(targets, msgs[target])
		if l.thread == threadOf(msg) {
			linked = append(linked, msgs[target:target+1])
		}
	}

	// linkedOmitted and the messages' own key take under 64 bytes.
	room := engine.MaxContextSize - sizeOf(around) - 64
	kept := map[*engine.ContextMessage]bool{}
	take := func(msgs []*engine.ContextMessage, leave int) {
		for _, m := range msgs {
			n := sizeOf(m) + 1
			if kept[m] {
				continue
			}
			if room-n < leave {
				return
			}
			room -= n
			kept[m] = true
		}
	}
	take(targets, 0)
	for _, thread := range linked {
		take(byWorth(thread), engine.MaxContextSize/2)
	}
	take(byWorth(own), 0)
	all := append(slices.Concat(linked...), own...)
	for _, m := range all {
		if kept[m] {
			around.Messages = append(around.Messages, *m)
		} else if m.Linked != "" {
			around.LinkedOmitted++
		}
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("slack.context.messages", len(kept)), attribute.Int("slack.context.omitted", len(all)-len(kept)))
	return around, elsewhere
}

// byWorth orders a thread's messages as the bridge keeps them: the first one, then the newest.
func byWorth(msgs []*engine.ContextMessage) []*engine.ContextMessage {
	out := slices.Clone(msgs)
	if len(out) > 1 {
		slices.Reverse(out[1:])
	}
	return out
}

// readAround reads a thread for context, unless Slack asked the bridge to wait.
func (b *Bridge) readAround(ctx context.Context, channel, ts string, after time.Time) ([]slack.Message, error) {
	if err := b.waiting(); err != nil {
		return nil, err
	}
	read, err := b.readThread(ctx, channel, ts, after)
	b.waitFor(err)
	return read.all, err
}

// waiting is the error Slack last limited a read of a thread with, while it lasts.
func (b *Bridge) waiting() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if wait := time.Until(b.slackWait); wait > 0 {
		return &slack.RateLimitedError{RetryAfter: wait}
	}
	return nil
}

func (b *Bridge) waitFor(err error) {
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		b.mu.Lock()
		b.slackWait = time.Now().Add(limited.RetryAfter)
		b.mu.Unlock()
	}
}

// said is what people, bots and the agent said in msgs. It leaves out the bridge's own notes
// and Slack's, such as that someone joined. Who said it comes from the IDs Slack gives
// (TestWhoSaysWhat).
func (b *Bridge) said(team string, msgs []slack.Message) []*engine.ContextMessage {
	me := b.me.Load()
	var out []*engine.ContextMessage
	for _, msg := range msgs {
		m := &engine.ContextMessage{At: when(msg.Timestamp), Text: msg.Text, Files: fileNames(msg.Files)}
		if msg.Edited != nil {
			m.Edited = when(msg.Edited.Timestamp)
		}
		switch {
		case msg.BotID != "" && msg.BotID == me.BotID:
			_, key, title := b.ours(msg)
			if !strings.HasPrefix(key, replyPrefix) || title == failedReply {
				continue
			}
			m.Kind, m.Author, m.Text = engine.KindAgent, me.UserID, withoutHints(msg.Text)
		case msg.BotID != "" && slices.Contains([]string{"", slack.MsgSubTypeBotMessage, slack.MsgSubTypeThreadBroadcast, slack.MsgSubTypeFileShare}, msg.SubType):
			m.Kind, m.Author, m.Text = engine.KindBot, msg.BotID, shown(msg)
		case byPerson(msg.BotID, msg.User, msg.SubType):
			m.Kind, m.Author = engine.KindUnmapped, msg.User
			if p, ok := b.config.person(cmp.Or(msg.Team, team), msg.User); ok {
				m.Kind, m.Author = engine.KindPerson, p.User
			}
		default:
			continue
		}
		m.Text = strings.TrimSpace(unescape(m.Text))
		if m.Text == "" && len(m.Files) == 0 {
			continue
		}
		cut(m)
		out = append(out, m)
	}
	return out
}

func sizeOf(v any) int {
	b, _ := json.Marshal(v)
	return len(b)
}

// cut shortens m's text until m takes at most maxAround.
func cut(m *engine.ContextMessage) {
	for over := max(sizeOf(m)-maxAround, len(m.Text)-maxAround); over > 0 && m.Text != ""; over = sizeOf(m) - maxAround {
		m.Cut = true
		// JSON writes a byte as at most six.
		end := max(0, min(len(m.Text)-(over+5)/6, maxAround))
		for end > 0 && !utf8.RuneStart(m.Text[end]) {
			end--
		}
		m.Text = m.Text[:end]
	}
}

func fileNames(files []slack.File) []string {
	var names []string
	for i, f := range files {
		if i == maxFiles {
			return append(names, fmt.Sprintf("and %d more", len(files)-maxFiles))
		}
		names = append(names, truncate(cmp.Or(f.Name, f.Title, f.ID), maxFileName))
	}
	return names
}

// shown is a bot's message as people see it. Slack shows the blocks in place of the text.
func shown(msg slack.Message) string {
	parts := []string{cmp.Or(flatten(plain(msg.Blocks)), msg.Text)}
	for _, a := range msg.Attachments {
		said := []string{flatten(plain(a.Blocks)), a.Pretext, a.Title, a.TitleLink, a.Text}
		for _, f := range a.Fields {
			said = append(said, f.Title+": "+f.Value)
		}
		parts = append(parts, cmp.Or(lines(append(said, a.Footer)), a.Fallback))
	}
	return lines(parts)
}

// lines joins the parts that say something.
func lines(parts []string) string {
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return strings.TrimSpace(s) == "" }), "\n")
}

// plain is blocks as decoded JSON.
func plain(blocks slack.Blocks) any {
	b, _ := json.Marshal(blocks)
	var v any
	_ = json.Unmarshal(b, &v)
	return v
}

// flatten is the text in a block or in part of one, one line for each part.
func flatten(v any) string {
	var parts []string
	switch v := v.(type) {
	case string:
		return v
	case []any:
		for _, part := range v {
			parts = append(parts, flatten(part))
		}
	case map[string]any:
		id := func(key string) string { s, _ := v[key].(string); return s }
		switch v["type"] {
		case "actions":
			return ""
		case "text":
			return id("text")
		case "user":
			return "<@" + id("user_id") + ">"
		case "channel":
			return "<#" + id("channel_id") + ">"
		case "usergroup":
			return "<!subteam^" + id("usergroup_id") + ">"
		case "broadcast":
			return "<!" + id("range") + ">"
		case "emoji":
			return ":" + id("name") + ":"
		case "link":
			return strings.TrimSpace(id("text") + " " + id("url"))
		case "rich_text_section", "rich_text_preformatted", "rich_text_quote":
			var line strings.Builder
			elements, _ := v["elements"].([]any)
			for _, e := range elements {
				line.WriteString(flatten(e))
			}
			return line.String()
		}
		for _, key := range []string{"title", "text", "fields", "elements", "rows", "alt_text"} {
			parts = append(parts, flatten(v[key]))
		}
	}
	return lines(parts)
}
