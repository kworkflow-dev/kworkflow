package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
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

var (
	slackURL   = regexp.MustCompile(`<(https://[^|>\s]+)(?:\|[^>]*)?>`)
	messageURL = regexp.MustCompile(`^/archives/([A-Z0-9]+)/p(\d{10})(\d{6})$`)
	mentioned  = regexp.MustCompile(`<@([A-Z0-9]+)>`)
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

// maxMentions bounds the people whom a context asks the inbox about only because a post of the bridge mentions
// them, such as whoever answered a task, so that they don't use up the time of the writers' questions.
const maxMentions = 20

// maxRequests bounds the phrases in a context. One takes up to about 200 bytes.
const maxRequests = 20

// aimed says what a context is for. The zero value is a message to an agent, whose context leaves out the message
// itself and takes at most engine.MaxContextSize bytes of JSON.
type aimed struct {
	// requests are the phrases by which the person can start a run.
	requests []string
	// size, when it is set, is the most JSON that the context takes.
	size int
	// forRun says that the context is a run's input. It keeps msg among the messages, follows the links of the whole
	// thread, newest first, and fails when a link can't be read for now.
	forRun bool
	// until, when it is set, is the last moment that a message may have. A later message isn't in the context.
	until time.Time
}

// around is the context of msg, a message from a mapped person in team. thread is what the
// bridge read at at, msg's thread or its whole channel, or unread is why it couldn't. elsewhere says that the person
// linked to another channel, which the bridge never reads (TestALinkOpensOnlyThisChannel). requests
// are the phrases by which the person can start a run. known is who wrote in the threads it read,
// and whom the bridge's own posts there mention. It fails when the inbox doesn't say who one of them is (TestAnAgentSeesAPersonByTheirRecord).
func (b *apis) around(ctx context.Context, team string, at spot, msg slack.Msg, thread []slack.Message, unread error, want aimed) (around *engine.MessageContext, known map[string]writer, elsewhere bool, err error) {
	around = &engine.MessageContext{At: when(msg.Timestamp), Files: fileNames(msg.Files), Requests: want.requests[:min(len(want.requests), maxRequests)]}
	channel, root := at.channel, at.ts
	missing := func(what string, err error) {
		if err != nil {
			b.logger.WarnContext(ctx, "read context", "channel", channel, "thread", root, "missing", what, "error", err)
		}
		if !slices.Contains(around.Missing, what) {
			around.Missing = append(around.Missing, what)
		}
	}
	whole := thread
	if !slices.ContainsFunc(thread, func(m slack.Message) bool { return m.Timestamp == msg.Timestamp }) {
		whole = append(slices.Clip(thread), slack.Message{Msg: msg})
	}
	threads := map[string][]slack.Message{}
	if unread != nil {
		missing(engine.MissingThread, unread)
	} else {
		threads[root] = thread
	}
	cutoff := max(around.At.UnixNano(), want.until.UnixNano())
	later := func(m slack.Message) bool { return want.forRun && when(m.Timestamp).UnixNano() > cutoff }
	place := chat.Place{Service: service, Workspace: team, Channel: channel, Thread: cmp.Or(root, channel)}
	links := linksIn(msg.Text, b.me.Load().URL)
	if want.forRun {
		// A run follows the links of the people that the inbox knows first, newest first, and those of this channel
		// before others, which only show in missing, so that they don't use up the limit (TestARunFollowsTheLinksOfTheWholeThread).
		if known, err = b.writers(ctx, place, spotOf(place, ""), authorsIn(team, whole)); err != nil {
			return nil, nil, false, err
		}
		links = nil
		for _, strangers := range []bool{false, true} {
			for _, m := range slices.Backward(whole) {
				if personWrote(m) && !later(m) && (known[writerOf(team, m)].user == "") == strangers {
					for _, l := range linksIn(m.Text, b.me.Load().URL) {
						if !slices.Contains(links, l) {
							links = append(links, l)
						}
					}
				}
			}
		}
		slices.SortStableFunc(links, func(a, b link) int {
			if (a.channel == channel) == (b.channel == channel) {
				return 0
			}
			if a.channel == channel {
				return -1
			}
			return 1
		})
	}
	for _, l := range links[:min(len(links), maxLinks)] {
		if _, ok := threads[l.thread]; ok || l.channel != channel {
			continue
		}
		found, err := b.readAround(ctx, l.channel, l.thread, "", 999)
		if err != nil {
			if later := resultOf(err, false).Outcome == chat.Later; later && want.forRun && !errors.Is(err, errNoMetadata) {
				return nil, nil, false, err
			}
			missing(engine.MissingLink, err)
		}
		threads[l.thread] = slices.DeleteFunc(found, later)
	}
	ids := authorsIn(team, slices.Concat(append(slices.Collect(maps.Values(threads)), whole)...))
	mentions := map[string]bool{}
	for _, m := range slices.Concat(append(slices.Collect(maps.Values(threads)), whole)...) {
		if m.BotID != "" && m.BotID == b.me.Load().BotID {
			for _, mention := range mentioned.FindAllStringSubmatch(m.Text, -1) {
				mentions[mention[1]] = true
			}
		}
	}
	maps.DeleteFunc(mentions, func(user string, _ bool) bool { return slices.Contains(ids, user) })
	ids = append(ids, slices.Sorted(maps.Keys(mentions))[:min(len(mentions), maxMentions)]...)
	more, err := b.writers(ctx, place, spotOf(place, ""), slices.DeleteFunc(ids, func(id string) bool { _, ok := known[id]; return ok }))
	if err != nil {
		return nil, nil, false, err
	}
	if known == nil {
		known = more
	} else {
		maps.Copy(known, more)
	}
	read := map[string][]*engine.ContextMessage{}
	for ts, msgs := range threads {
		read[ts] = b.said(team, msgs, known)
	}
	var own, others []*engine.ContextMessage
	for _, m := range b.said(team, whole, known) {
		// What the person forwards with msg is context. The rest of msg is the request.
		if m.At.Before(around.At) || m.At.Equal(around.At) && (m.Kind == engine.KindForwarded || want.forRun) || want.forRun && m.At.After(around.At) && m.At.UnixNano() <= cutoff {
			own = append(own, m)
			if !m.FromBridge() {
				others = append(others, m)
			}
		}
	}

	var targets []*engine.ContextMessage
	var linked [][]*engine.ContextMessage
	var opened []string
	for i, l := range links {
		if l.channel != channel {
			elsewhere = true
			missing(engine.MissingLink, nil)
			continue
		}
		if i >= maxLinks {
			missing(engine.MissingLink, nil)
			continue
		}
		msgs := read[l.thread]
		// The thread the person writes in is already there.
		if l.thread != root && !slices.Contains(opened, l.thread) {
			opened = append(opened, l.thread)
			for _, m := range msgs {
				m.Linked = engine.LinkedThread
			}
			linked = append(linked, msgs)
		}
		target := slices.IndexFunc(msgs, func(m *engine.ContextMessage) bool { return m.At.Equal(when(l.ts)) })
		if target < 0 {
			missing(engine.MissingLink, nil)
			continue
		}
		msgs[target].Linked = engine.LinkedMessage
		targets = append(targets, msgs[target])
		if l.thread == root {
			linked = append(linked, msgs[target:target+1])
		}
	}

	// The counts of what is left out and the messages' own key take under 160 bytes.
	size := cmp.Or(want.size, engine.MaxContextSize)
	room := size - sizeOf(around) - 160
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
	if want.forRun {
		// What the person asked for comes before all else, so that what others said in between can't crowd it out.
		if i := slices.IndexFunc(own, func(m *engine.ContextMessage) bool { return m.At.Equal(around.At) }); i >= 0 {
			take(own[i:i+1], 0)
		}
	}
	take(targets, 0)
	for _, thread := range linked {
		take(byWorth(thread, true), size/2)
	}
	// The bridge's own long posts don't push out what others said.
	take(byWorth(others, root != ""), room/2)
	take(byWorth(own, root != ""), 0)
	all := append(slices.Concat(linked...), own...)
	for _, m := range all {
		switch {
		case kept[m]:
			around.Messages = append(around.Messages, *m)
		case m.Linked != "":
			around.LinkedOmitted++
		case m.FromBridge():
			around.OmittedReplies++
		default:
			around.Omitted++
			around.LastOmitted = slices.MaxFunc([]time.Time{around.LastOmitted, m.At, m.Edited}, time.Time.Compare)
		}
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.Int("slack.context.messages", len(kept)), attribute.Int("slack.context.omitted", len(all)-len(kept)))
	return around, known, elsewhere, nil
}

// byWorth orders msgs as the bridge keeps them: the newest decision, the first message when first says so, then
// the newest. A whole channel has no first message (TestAWholeChannelsContext). That decision is in the list
// twice, and a message is kept once.
func byWorth(msgs []*engine.ContextMessage, first bool) []*engine.ContextMessage {
	out := slices.Clone(msgs)
	skip := 0
	if first {
		skip = min(1, len(out))
	}
	slices.Reverse(out[skip:])
	for _, m := range slices.Backward(msgs) {
		if m.Kind == engine.KindDecision {
			return append([]*engine.ContextMessage{m}, out...)
		}
	}
	return out
}

// readAround reads a thread for context. With ts "", it reads one page of the channel's newest messages up to the
// one at latest, oldest first, because a channel grows without end (TestAWholeChannelReadsOnePageForContext).
func (b *apis) readAround(ctx context.Context, channel, ts, latest string, limit int) (all []slack.Message, err error) {
	err = b.whenAllowed(func() error {
		if ts == "" {
			res, err := b.slack.GetConversationHistoryContext(ctx, &slack.GetConversationHistoryParameters{ChannelID: channel, Latest: latest, Inclusive: true, Limit: limit, IncludeAllMetadata: true})
			if err != nil {
				return err
			}
			slices.Reverse(res.Messages)
			all = res.Messages
			return nil
		}
		read, err := b.readThread(ctx, channel, ts)
		all = read.all
		return err
	})
	return all, err
}

// whenAllowed calls read, unless Slack asked the bridge to wait with reads of threads. All threads share that wait
// (TestThreadsShareSlacksWait).
func (b *apis) whenAllowed(read func() error) error {
	b.readMu.Lock()
	wait := time.Until(b.readWait)
	b.readMu.Unlock()
	if wait > 0 {
		return &slack.RateLimitedError{RetryAfter: wait}
	}
	err := read()
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		b.readMu.Lock()
		b.readWait = time.Now().Add(limited.RetryAfter)
		b.readMu.Unlock()
	}
	return err
}

const kworkflow = "kworkflow"

// noticeKeys start the keys of the bridge's lines on what a run did. A bridge from 0.38.1 or older
// posted back and failed.
var noticeKeys = []string{"news", "back", "failed", "elsewhere", closedKey}

// said is what people, bots, the agent and kworkflow said in msgs. It leaves out a run's first
// message, the bridge's fixed answers, and Slack's notes, such as that someone joined. Who said it
// comes from the IDs Slack gives (TestWhoSaysWhat). known is who wrote in what an agent reads, and
// whom the bridge's own posts there mention. A mention names one of them, and nobody else.
func (b *apis) said(team string, msgs []slack.Message, known map[string]writer) []*engine.ContextMessage {
	me := b.me.Load()
	name := func(user string) string { return known[user].user }
	var out []*engine.ContextMessage
	add := func(m engine.ContextMessage) *engine.ContextMessage {
		m.Text = strings.TrimSpace(unescape(m.Text))
		if m.Text == "" && m.Quote == "" && len(m.Files) == 0 && !m.Cut {
			return nil
		}
		cut(&m)
		out = append(out, &m)
		return &m
	}
	// A task can have two posts, when Slack lost an answer or refused a change.
	decisions := map[string]*engine.ContextMessage{}
	for _, msg := range msgs {
		m := engine.ContextMessage{At: when(msg.Timestamp), Text: msg.Text, Files: fileNames(msg.Files)}
		if msg.Edited != nil {
			m.Edited = when(msg.Edited.Timestamp)
		}
		switch {
		case msg.BotID != "" && msg.BotID == me.BotID:
			_, key, title := b.ours(msg)
			kind, task, _ := strings.Cut(key, "/")
			switch {
			case marksOf(msg) != nil:
				if !b.saidInPost(name, msg, &m) {
					continue
				}
				if d := decisions[task]; m.Kind != engine.KindDecision {
					add(m)
				} else if d == nil {
					decisions[task] = add(m)
				} else {
					d.Outcome = m.Outcome
					cut(d)
				}
				continue
			case kind == "task" || kind == "answer":
				m.Kind, m.Author = engine.KindDecision, kworkflow
				m.Text, m.Outcome, m.Cut = b.decision(name, msg, kind == "answer")
				if d := decisions[task]; d == nil {
					decisions[task] = add(m)
				} else if kind == "answer" {
					d.Outcome = m.Outcome
					cut(d)
				}
				continue
			case slices.Contains(noticeKeys, kind):
				m.Kind, m.Author = engine.KindNotice, kworkflow
				m.Text, m.Quote, _ = strings.Cut(withNames(msg.Text, name), "\n")
				if m.Quote = unescape(m.Quote); kind == "elsewhere" {
					m.Quote = "" // A hint follows this line.
				}
				add(m)
				continue
			case strings.HasPrefix(key, replyPrefix) && title != noReply:
				m.Text = withoutHints(msg.Text)
			case strings.HasPrefix(key, heardKey) && title == agentsWords:
				m.Text = cutLast(msg.Text, "\n\n")
			default:
				continue
			}
			m.Kind, m.Author = engine.KindAgent, me.UserID
		case msg.BotID != "" && slices.Contains([]string{"", slack.MsgSubTypeBotMessage, slack.MsgSubTypeThreadBroadcast, slack.MsgSubTypeFileShare}, msg.SubType):
			m.Kind, m.Author = engine.KindBot, msg.BotID
			m.Text, m.Cut = shown(msg)
		case personWrote(msg):
			m.Kind, m.Author = engine.KindUnmapped, msg.User
			if user := known[writerOf(team, msg)].user; user != "" {
				m.Kind, m.Author = engine.KindPerson, user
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

// withoutBar is text without the quote bar, when all of its lines have it. In a run's thread the bar marks what
// the agent said, and is none of its words.
func withoutBar(text string) string {
	lines := strings.Split(text, "\n")
	for i, l := range lines {
		said, quoted := strings.CutPrefix(l, "&gt;")
		if !quoted {
			return text
		}
		lines[i] = strings.TrimPrefix(said, " ")
	}
	return strings.Join(lines, "\n")
}

// saidInPost puts into m what msg, which shows a chat.Post, says to an agent. It returns false when that
// is nothing.
func (b *apis) saidInPost(name func(user string) string, msg slack.Message, m *engine.ContextMessage) bool {
	marks := marksOf(msg)
	body, last := marks.body(msg.Text)
	m.Kind, m.Author, m.Text, m.Cut = marks.kind, kworkflow, body, marks.lost
	switch marks.kind {
	case engine.KindAgent:
		m.Author, m.Text = b.me.Load().UserID, withoutBar(body)
	case engine.KindNotice:
		m.Text, m.Quote, _ = strings.Cut(withNames(body, name), "\n")
		if strings.HasPrefix(body, "&gt;") {
			// A report without a line of kworkflow's over it.
			m.Text, m.Quote = "", withNames(body, name)
		}
		m.Quote = unescape(m.Quote)
		for mark := range emojis {
			m.Text = strings.TrimPrefix(m.Text, emojiCode(mark))
		}
	case engine.KindDecision:
		_, key, _ := b.ours(msg)
		switch {
		case marks.over:
			m.Outcome = unescape(withNames(last, name))
		case strings.HasPrefix(key, "answer/"):
			lines := strings.Split(body, "\n")
			m.Text, m.Outcome = lines[0], unescape(withNames(lines[len(lines)-1], name))
		default:
			m.Outcome = whereToAnswer(msg)
		}
	default:
		return false
	}
	return true
}

// decision is the text of a task's post, and how the task ended or where people answer it. lost
// says that Slack couldn't show the whole text.
func (b *apis) decision(name func(user string) string, msg slack.Message, ended bool) (text, outcome string, lost bool) {
	blocks := msg.Blocks.BlockSet
	text = msg.Text
	switch {
	case ended:
		text, outcome = splitNote(msg.Text)
		outcome = unescape(withNames(outcome, name))
	default:
		outcome = whereToAnswer(msg)
	}
	if len(blocks) > 0 {
		body, _ := flatten(slack.Blocks{BlockSet: blocks[:1]})
		text = cmp.Or(body, text)
	}
	return text, outcome, utf8.RuneCountInString(text) >= maxText && strings.HasSuffix(text, "…")
}

func whereToAnswer(msg slack.Message) string {
	if slices.ContainsFunc(msg.Blocks.BlockSet, func(block slack.Block) bool { return block.BlockType() == slack.MBTAction }) {
		return "No answer yet. The buttons that answer it are on this post."
	}
	return "No answer yet. People answer it in the inbox."
}

// personWrote says whether a person wrote msg, a /me message included.
func personWrote(msg slack.Message) bool {
	return byPerson(msg.BotID, msg.User, msg.SubType) || msg.BotID == "" && msg.User != "" && msg.SubType == slack.MsgSubTypeMeMessage
}

// writerOf is the chat.Person.ID in team of the person who wrote msg.
func writerOf(team string, msg slack.Message) string {
	return personIn(chat.Place{Workspace: team}, cmp.Or(msg.Team, team), msg.User).ID
}

// withNames puts names in place of mentions. name gives "" for somebody without one.
func withNames(text string, name func(user string) string) string {
	return mentioned.ReplaceAllStringFunc(text, func(mention string) string {
		return cmp.Or(name(mention[2:len(mention)-1]), mention)
	})
}

func sizeOf(v any) int {
	b, _ := json.Marshal(v)
	return len(b)
}

// cut shortens m's quote and then its text until m takes at most maxAround.
func cut(m *engine.ContextMessage) {
	for _, text := range []*string{&m.Quote, &m.Text} {
		for over := max(sizeOf(m)-maxAround, len(*text)-maxAround); over > 0 && *text != ""; over = sizeOf(m) - maxAround {
			m.Cut = true
			// JSON writes a byte as at most six.
			end := max(0, min(len(*text)-(over+5)/6, maxAround))
			for end > 0 && !utf8.RuneStart((*text)[end]) {
				end--
			}
			*text = (*text)[:end]
		}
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

// authorsIn is the chat.Person.ID of each person who wrote one of msgs.
func authorsIn(team string, msgs []slack.Message) []string {
	var ids []string
	for _, m := range msgs {
		if personWrote(m) {
			ids = append(ids, writerOf(team, m))
		}
	}
	return ids
}
