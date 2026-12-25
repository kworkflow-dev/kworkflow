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

// maxRequests bounds the phrases in a context. One takes up to about 200 bytes.
const maxRequests = 20

// around is the context of msg, a message from a mapped person in team. thread is what the
// bridge read of msg's thread, or unread is why it couldn't. elsewhere says that the person
// linked to another channel, which the bridge never reads (TestALinkOpensOnlyThisChannel). requests
// are the phrases by which the person can start a run.
func (b *Bridge) around(ctx context.Context, team string, msg *slackevents.MessageEvent, thread []slack.Message, unread error, requests []string) (around *engine.MessageContext, elsewhere bool) {
	around = &engine.MessageContext{At: when(msg.TimeStamp), Files: fileNames(msg.Message.Files), Requests: requests[:min(len(requests), maxRequests)]}
	missing := func(what string, err error) {
		if err != nil {
			b.logger.WarnContext(ctx, "read context", "channel", msg.Channel, "thread", threadOf(msg), "missing", what, "error", err)
		}
		if !slices.Contains(around.Missing, what) {
			around.Missing = append(around.Missing, what)
		}
	}
	read := map[string][]*engine.ContextMessage{}
	if unread != nil {
		missing(engine.MissingThread, unread)
	} else {
		read[threadOf(msg)] = b.said(team, thread)
	}
	if !slices.ContainsFunc(thread, func(m slack.Message) bool { return m.Timestamp == msg.TimeStamp }) {
		thread = append(slices.Clip(thread), slack.Message{Msg: *msg.Message})
	}
	var own, others []*engine.ContextMessage
	for _, m := range b.said(team, thread) {
		// What the person forwards with msg is context. The rest of msg is the request.
		if m.At.Before(around.At) || m.At.Equal(around.At) && m.Kind == engine.KindForwarded {
			own = append(own, m)
			if m.Kind != engine.KindAgent {
				others = append(others, m)
			}
		}
	}

	var targets []*engine.ContextMessage
	var linked [][]*engine.ContextMessage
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
			found, err := b.readAround(ctx, l.channel, l.thread)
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

	// The counts of what is left out and the messages' own key take under 160 bytes.
	room := engine.MaxContextSize - sizeOf(around) - 160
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
	// The agent's own long replies don't push out what others said.
	take(byWorth(others), room/2)
	take(byWorth(own), 0)
	all := append(slices.Concat(linked...), own...)
	for _, m := range all {
		switch {
		case kept[m]:
			around.Messages = append(around.Messages, *m)
		case m.Linked != "":
			around.LinkedOmitted++
		case m.Kind == engine.KindAgent:
			around.OmittedReplies++
		default:
			around.Omitted++
			around.LastOmitted = slices.MaxFunc([]time.Time{around.LastOmitted, m.At, m.Edited}, time.Time.Compare)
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

// readAround reads a thread for context, unless Slack asked the bridge to wait with that.
func (b *Bridge) readAround(ctx context.Context, channel, ts string) ([]slack.Message, error) {
	b.mu.Lock()
	wait := time.Until(b.contextWait)
	b.mu.Unlock()
	if wait > 0 {
		return nil, &slack.RateLimitedError{RetryAfter: wait}
	}
	read, err := b.readThread(ctx, channel, ts)
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		b.mu.Lock()
		b.contextWait = time.Now().Add(limited.RetryAfter)
		b.mu.Unlock()
	}
	return read.all, err
}

// said is what people, bots and the agent said in msgs. It leaves out the bridge's own notes
// and Slack's, such as that someone joined. Who said it comes from the IDs Slack gives
// (TestWhoSaysWhat).
func (b *Bridge) said(team string, msgs []slack.Message) []*engine.ContextMessage {
	me := b.me.Load()
	var out []*engine.ContextMessage
	add := func(m engine.ContextMessage) {
		m.Text = strings.TrimSpace(unescape(m.Text))
		if m.Text == "" && len(m.Files) == 0 && !m.Cut {
			return
		}
		cut(&m)
		out = append(out, &m)
	}
	for _, msg := range msgs {
		m := engine.ContextMessage{At: when(msg.Timestamp), Text: msg.Text, Files: fileNames(msg.Files)}
		if msg.Edited != nil {
			m.Edited = when(msg.Edited.Timestamp)
		}
		switch {
		case msg.BotID != "" && msg.BotID == me.BotID:
			_, key, title := b.ours(msg)
			if !strings.HasPrefix(key, replyPrefix) || title == noReply {
				continue
			}
			m.Kind, m.Author, m.Text = engine.KindAgent, me.UserID, withoutHints(msg.Text)
		case msg.BotID != "" && slices.Contains([]string{"", slack.MsgSubTypeBotMessage, slack.MsgSubTypeThreadBroadcast, slack.MsgSubTypeFileShare}, msg.SubType):
			m.Kind, m.Author = engine.KindBot, msg.BotID
			m.Text, m.Cut = shown(msg)
		case byPerson(msg.BotID, msg.User, msg.SubType), msg.BotID == "" && msg.User != "" && msg.SubType == slack.MsgSubTypeMeMessage:
			m.Kind, m.Author = engine.KindUnmapped, msg.User
			if p, ok := b.config.person(cmp.Or(msg.Team, team), msg.User); ok {
				m.Kind, m.Author = engine.KindPerson, p.User
			}
			add(m)
			for _, a := range msg.Attachments {
				if a.IsShare {
					text, lost := attached(a)
					m.Kind, m.Text, m.Files, m.Cut = engine.KindForwarded, lines([]string{a.AuthorName, text}), fileNames(a.Files), lost || text == ""
					add(m)
				}
			}
			continue
		default:
			continue
		}
		add(m)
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

// shown is a bot's message as people see it. Slack shows the blocks in place of the text. lost
// says that a block has something the bridge can't turn into text.
func shown(msg slack.Message) (text string, lost bool) {
	text, lost = flatten(msg.Blocks)
	parts := []string{cmp.Or(text, msg.Text)}
	for _, a := range msg.Attachments {
		text, more := attached(a)
		parts, lost = append(parts, text), lost || more
	}
	return lines(parts), lost
}

func attached(a slack.Attachment) (text string, lost bool) {
	text, lost = flatten(a.Blocks)
	said := []string{text, a.Pretext, a.Title, a.TitleLink, a.Text}
	for _, f := range a.Fields {
		said = append(said, f.Title+": "+f.Value)
	}
	return cmp.Or(lines(append(said, a.Footer)), a.Fallback), lost
}

// lines joins the parts that say something.
func lines(parts []string) string {
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return strings.TrimSpace(s) == "" }), "\n")
}

// flatTypes are the types of blocks and of their parts whose text textOf finds.
var flatTypes = []string{
	"header", "section", "context", "divider", "image", "video", "table", "markdown", "alert", "card", "carousel", "container", "plan", "task_card",
	"rich_text", "rich_text_list", "mrkdwn", "plain_text", "raw_text",
}

func flatten(blocks slack.Blocks) (text string, lost bool) {
	b, _ := json.Marshal(blocks)
	var v any
	_ = json.Unmarshal(b, &v)
	text = textOf(v, &lost)
	return text, lost
}

// textOf is the text in a block or in part of one, one line for each part. It sets lost for a
// type it doesn't know.
func textOf(v any, lost *bool) string {
	var parts []string
	switch v := v.(type) {
	case string:
		return v
	case []any:
		for _, part := range v {
			parts = append(parts, textOf(part, lost))
		}
	case map[string]any:
		field := func(key string) string { s, _ := v[key].(string); return s }
		switch kind := field("type"); kind {
		case "actions", "context_actions":
			return ""
		case "text":
			return field("text")
		case "user":
			return "<@" + field("user_id") + ">"
		case "channel":
			return "<#" + field("channel_id") + ">"
		case "usergroup":
			return "<!subteam^" + field("usergroup_id") + ">"
		case "broadcast":
			return "<!" + field("range") + ">"
		case "emoji":
			return ":" + field("name") + ":"
		case "link", "url":
			return strings.TrimSpace(field("text") + " " + field("url"))
		case "date":
			if field("fallback") == "" {
				*lost = true
			}
			return field("fallback")
		case "rich_text_section", "rich_text_preformatted", "rich_text_quote":
			var line strings.Builder
			elements, _ := v["elements"].([]any)
			for _, e := range elements {
				line.WriteString(textOf(e, lost))
			}
			return line.String()
		default:
			if !slices.Contains(flatTypes, kind) {
				*lost = true
			}
		}
		for _, key := range []string{"title", "rich_text_title", "subtitle", "text", "body", "subtext", "description", "fields", "elements", "rows", "child_blocks", "tasks", "details", "output", "sources", "alt_text"} {
			parts = append(parts, textOf(v[key], lost))
		}
	}
	return lines(parts)
}
