package slackbridge

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var (
	talkMessages, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_conversation_messages_total",
		metric.WithDescription("Slack messages people sent to an agent, by outcome."))
	talkReplies, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_conversation_replies_total",
		metric.WithDescription("Conversation turns the bridge answered in Slack, by outcome."))
)

func countOutcome(ctx context.Context, c metric.Int64Counter, outcome string) {
	c.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

// talk is a conversation with an agent in a Slack thread. Its thread's run is the
// conversation's key. The bridge forgets it once Slack has everything, and rebuilds it from
// Slack when the next message comes.
type talk struct {
	*thread
	agent Agent

	// Bridge.mu guards these. sending counts the messages on their way to the inbox, and sent
	// those that may have arrived. asked holds the Slack message behind each turn, sender is
	// who sent the last one, and slackUser is their Slack ID. after is the last turn the
	// thread has had, or 0 to read them all.
	sending, sent int
	asked         map[int]ask
	sender        Person
	slackUser     string
	after         int

	// Only the follow goroutine uses these. reader is who the bridge reads the conversation
	// as. last is the greatest replyKey in the thread, once loaded.
	reader  Person
	loaded  bool
	last    string
	fails   int
	retryAt time.Time
}

// ask is the Slack message that became a turn, and the span that sent it.
type ask struct {
	ts   string
	span trace.SpanContext
}

func newTalk(agent Agent, channel, ts string) *talk {
	return &talk{thread: newThread(talkKey(channel, ts), channel, ts), agent: agent, asked: map[int]ask{}}
}

// talkKey is the inbox's key for the conversation in a thread.
func talkKey(channel, ts string) string { return channel + ":" + ts }

func (a Agent) path() string {
	return "/v1/conversations/" + url.PathEscape(a.Namespace) + "/" + url.PathEscape(a.Name)
}

func (t *talk) path() string { return t.agent.path() + "/" + url.PathEscape(t.run) }

// working is the reaction on a message while the agent has it.
const working = "eyes"

const (
	talkUnmapped = "Your Slack account isn't mapped to a kworkflow person, so the agent didn't get your message. Ask an operator to add you to the bridge's people."
	talkNoText   = "The agent takes only text, and your message has none for it. Write what you want to say in the same message."
	talkRun      = "This thread belongs to a run that the bridge isn't following now, so nothing got your message. Start a new thread to talk to the agent."
	talkGone     = "This thread's first message is gone, so the bridge can't tell what the thread is about, and nothing got your message. Start a new thread to talk to the agent."
	talkBlind    = "Slack doesn't show the bridge what it already posted in this thread, so the agent didn't get your message. Tell an operator to check the Slack app's scopes."
	talkUnread   = "Slack didn't let the bridge read this thread, so the agent didn't get your message. Send it again in a minute."
	talkNoReply  = "The agent may have your message, but you may not read its replies, so the bridge can't post them. Ask an operator for `get` on this agent's conversations."
)

// sendTries is how many times the bridge sends a message the inbox doesn't confirm.
const sendTries = 3

var (
	userMention = regexp.MustCompile(`<@([A-Z0-9]+)(?:\|[^>]*)?>`)
	// anyMention also finds a mention of a group or of everyone in the channel.
	anyMention = regexp.MustCompile(`<(?:@|!subteam\^|!here|!channel|!everyone)`)
)

// calls says whether msg is a person's message that mentions the bot whose user ID is bot.
func calls(msg slack.Message, bot string) bool {
	return byPerson(msg.BotID, msg.User, msg.SubType) && slices.ContainsFunc(userMention.FindAllStringSubmatch(msg.Text, -1), func(m []string) bool { return m[1] == bot })
}

// maxAsides bounds Bridge.asides. An entry takes about 100 bytes.
const maxAsides = 10_000

// aside says why msg, which doesn't mention the bot, isn't for the agent, or "" when it is: a
// mapped person's reply that mentions nobody, in a thread whose first message calls the bot.
// It reads that message from Slack once for each thread, as TestABusyThreadIsReadOnce shows.
func (b *Bridge) aside(ctx context.Context, team string, msg *slackevents.MessageEvent, bot string) (string, error) {
	if msg.ThreadTimeStamp == "" {
		return "not_mentioned", nil
	}
	if anyMention.MatchString(msg.Text) {
		return "mentions_others", nil
	}
	if _, ok := b.config.person(cmp.Or(msg.UserTeam, team), msg.User); !ok {
		return "unmapped_sender", nil
	}
	key := talkKey(msg.Channel, msg.ThreadTimeStamp)
	b.mu.Lock()
	reason, known := b.asides[key]
	wait := time.Until(b.slackWait)
	b.mu.Unlock()
	if known {
		return reason, nil
	}
	if wait > 0 {
		return "", &slack.RateLimitedError{RetryAfter: wait}
	}
	msgs, _, _, err := b.slack.GetConversationRepliesContext(ctx, &slack.GetConversationRepliesParameters{ChannelID: msg.Channel, Timestamp: msg.ThreadTimeStamp, Limit: 1})
	b.mu.Lock()
	defer b.mu.Unlock()
	if err != nil {
		if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
			b.slackWait = time.Now().Add(limited.RetryAfter)
		}
		return "", err
	}
	reason = "no_first_message"
	if len(msgs) > 0 && msgs[0].Timestamp == msg.ThreadTimeStamp && msgs[0].SubType != "tombstone" {
		reason = "not_mentioned"
		if calls(msgs[0], bot) {
			reason = ""
		}
	}
	if len(b.asides) >= maxAsides {
		for old := range b.asides {
			delete(b.asides, old)
			break
		}
	}
	b.asides[key] = reason
	return reason, nil
}

// reconsider forgets what aside kept about a thread when msg deletes the thread's first
// message or changes its text. Slack also sends a change when it adds a link preview.
func (b *Bridge) reconsider(msg *slackevents.MessageEvent) {
	ts := threadOf(msg)
	changed := msg.SubType == slack.MsgSubTypeMessageChanged && msg.Message.Timestamp == ts &&
		(msg.PreviousMessage == nil || msg.PreviousMessage.Text != msg.Message.Text)
	if changed || msg.SubType == slack.MsgSubTypeMessageDeleted {
		b.mu.Lock()
		delete(b.asides, talkKey(msg.Channel, ts))
		b.mu.Unlock()
	}
}

// converse sends msg to the agent that answers in its channel. In a channel that takes a
// mention of the bot, or a reply in a thread that a mention started. The conversation is the
// message's thread, by the channel and timestamp in Slack's event.
func (b *Bridge) converse(ctx context.Context, team string, msg *slackevents.MessageEvent) {
	agent, ok := b.config.agent(msg.Channel)
	if !ok {
		conclude(ctx, ignored, "no_agent")
		return
	}
	trace.SpanFromContext(ctx).SetAttributes(agent.attributes()...)
	me, err := b.self(ctx)
	if err != nil {
		b.logger.ErrorContext(ctx, "ask Slack who the bot is", "channel", msg.Channel, "error", err)
		conclude(ctx, failed, causeOf(err))
		return
	}
	mentioned := direct(msg.Channel)
	text := userMention.ReplaceAllStringFunc(msg.Text, func(m string) string {
		if userMention.FindStringSubmatch(m)[1] != me.UserID {
			return m
		}
		mentioned = true
		return ""
	})
	if !mentioned {
		reason, err := b.aside(ctx, team, msg, me.UserID)
		if err != nil {
			b.logger.ErrorContext(ctx, "read a thread's first message", "channel", msg.Channel, "thread", msg.ThreadTimeStamp, "error", err)
			conclude(ctx, failed, causeOf(err))
			return
		}
		if reason != "" {
			conclude(ctx, ignored, reason)
			return
		}
	}
	refuse := func(outcome, reason, why string) {
		conclude(ctx, outcome, reason)
		countOutcome(ctx, talkMessages, outcome)
		b.logger.InfoContext(ctx, "conversation message not sent", "outcome", outcome, "channel", msg.Channel, "user", msg.User)
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, why)
	}
	person, ok := b.config.person(cmp.Or(msg.UserTeam, team), msg.User)
	if !ok {
		refuse(unmapped, "", talkUnmapped)
		return
	}
	if text = strings.TrimSpace(unescape(text)); text == "" {
		refuse(refused, "no_text", talkNoText)
		return
	}
	ts := cmp.Or(msg.ThreadTimeStamp, msg.TimeStamp)
	key := talkKey(msg.Channel, ts)
	b.mu.Lock()
	_, known := b.talks[key]
	b.mu.Unlock()
	var thread []slack.Message
	var unread error
	if msg.ThreadTimeStamp != "" && !known {
		// The bridge forgets a run's thread, and may not have found it since it started. What
		// the thread holds still says whose it is.
		read, err := b.readThread(ctx, msg.Channel, ts)
		if reason, why := b.notATalk(ctx, msg.Channel, ts, read, err); why != "" {
			refuse(refused, reason, why)
			return
		}
		thread = read.all
	} else if msg.ThreadTimeStamp != "" && agent.Context != contextNone {
		thread, unread = b.readAround(ctx, msg.Channel, ts)
	}
	var around *engine.MessageContext
	var elsewhere bool
	if agent.Context != contextNone {
		around, elsewhere = b.around(ctx, team, msg, thread, unread)
	}

	b.mu.Lock()
	t := b.talks[key]
	if t == nil {
		t = newTalk(agent, msg.Channel, ts)
		b.talks[key] = t
	}
	t.sending++
	b.mu.Unlock()
	turn, err := b.say(ctx, t, person, text, msg.Channel+"/"+msg.TimeStamp, around)
	if err == nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Int("kworkflow.turn", turn))
		if err := b.slack.AddReactionContext(ctx, working, slack.NewRefToMessage(msg.Channel, msg.TimeStamp)); err != nil {
			b.logger.WarnContext(ctx, "react to a message", "channel", msg.Channel, "error", err)
		}
	}
	unsure := err != nil && unconfirmedBy(err)
	b.mu.Lock()
	t.sending--
	switch {
	case err == nil || unsure:
		t.sent++
		t.sender, t.slackUser = person, msg.User
		if err == nil {
			t.asked[turn] = ask{msg.TimeStamp, trace.SpanContextFromContext(ctx)}
			if turn <= t.after {
				// A retry of an old message, or a new conversation that counts from 1.
				t.after = 0
			}
		}
	case t.sending == 0 && t.sent == 0:
		delete(b.talks, key)
	}
	b.mu.Unlock()
	switch {
	case unsure:
		b.logger.ErrorContext(ctx, "send a conversation message", "channel", msg.Channel, "thread", ts, "user", msg.User, "error", err)
		refuse(unconfirmed, causeOf(err), sendRefusal(err))
	case err != nil:
		b.logger.InfoContext(ctx, "the inbox refused a conversation message", "channel", msg.Channel, "thread", ts, "user", msg.User, "error", err)
		refuse(refused, causeOf(err), sendRefusal(err))
	default:
		conclude(ctx, accepted, "")
		countOutcome(ctx, talkMessages, accepted)
		b.logger.InfoContext(ctx, "conversation message", "channel", msg.Channel, "thread", ts, "turn", turn, "user", msg.User)
		if elsewhere {
			b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, talkElsewhere)
		}
	}
}

// notATalk says why the thread at ts in channel, which the bridge read as read and err, can't
// be a conversation, for a span and for a person, or "" when it can.
// Only a run's thread starts with the bridge's own message, whether or not Slack returns its
// metadata. When someone deleted that message, the bridge's other posts name the run. Tests:
// TestARunsThreadIsNoConversation, TestAThreadWithoutItsFirstMessage.
func (b *Bridge) notATalk(ctx context.Context, channel, ts string, read threadRead, err error) (reason, why string) {
	ours := read.ours
	if len(ours) > 0 && ours[0].Timestamp == ts {
		return "thread_of_a_run", talkRun
	}
	if err != nil {
		b.logger.ErrorContext(ctx, "read a thread", "channel", channel, "thread", ts, "error", err)
		if errors.Is(err, errNoMetadata) {
			return causeOf(err), talkBlind
		}
		return causeOf(err), talkUnread
	}
	for _, msg := range ours {
		if run, _, _ := b.ours(msg); run != talkKey(channel, ts) {
			return "thread_of_a_run", talkRun
		}
	}
	if read.root == nil && len(ours) == 0 {
		return "no_first_message", talkGone
	}
	return "", ""
}

// say sends text to t's conversation as person and returns its turn. Each try has the same
// id, so they make one turn, as TestAnUnconfirmedMessageStillGetsItsReply shows.
func (b *Bridge) say(ctx context.Context, t *talk, person Person, text, id string, around *engine.MessageContext) (int, error) {
	var out struct{ Turn int }
	body := map[string]any{"text": text, "id": id}
	if around != nil {
		body["context"] = around
	}
	for try := 1; ; try++ {
		err := b.inbox.call(ctx, http.MethodPost, t.path()+"/messages", person, body, &out)
		if err == nil || try == sendTries || !unconfirmedBy(err) {
			return out.Turn, err
		}
		select {
		case <-ctx.Done():
			return 0, err
		case <-time.After(b.interval):
		}
	}
}

// unconfirmedBy says whether err leaves open that the inbox did what it was asked.
func unconfirmedBy(err error) bool {
	ie, ok := errors.AsType[*inboxError](err)
	return !ok || ie.status >= 500
}

// sendRefusal says in one sentence why the agent didn't get a message, without the inbox's
// own words.
func sendRefusal(err error) string {
	status := http.StatusServiceUnavailable
	if ie, ok := errors.AsType[*inboxError](err); ok {
		status = ie.status
	}
	switch {
	case status == http.StatusForbidden:
		return "You may not talk to this agent, so it didn't get your message. Ask an operator for access."
	case status == http.StatusNotFound:
		return "The agent for this conversation doesn't exist, or you may not reach it. Ask an operator to check the bridge's agents."
	case status == http.StatusRequestEntityTooLarge:
		return "Your message is over 4 KiB, so the agent didn't get it. Send it as shorter messages."
	case status == http.StatusTooManyRequests:
		return "This conversation has too many messages waiting, so the agent didn't get yours. Send it again after the next reply."
	case status >= 500:
		return "kworkflow didn't confirm your message, so the agent may or may not have it. If no reply comes, send it again later."
	}
	return "kworkflow refused your message, so the agent didn't get it. Tell an operator."
}

// turnFailure says why a turn failed. The turn's own error can quote the cluster, so the
// text comes from its type alone.
func turnFailure(errorType string) string {
	switch errorType {
	case engine.ErrAgentFailed:
		return "The agent failed before it could answer. Ask again, or tell an operator if it keeps failing."
	case engine.ErrTimedOut, engine.ErrHumanDeadline:
		return "The agent ran out of time before it could answer. Ask again, perhaps for less at once."
	case engine.ErrSessionLocked, engine.ErrSessionBusy:
		return "The agent is still busy with something else in this conversation. Ask again in a few minutes."
	case engine.ErrOutputTooLarge, engine.ErrResultTooLarge:
		return "The agent's answer was too long to keep. Ask for a shorter one."
	case engine.ErrNested, engine.ErrUnanswerable, engine.ErrRequestChanged:
		return "The agent asked for something nobody can answer here. Ask again, or tell an operator if it keeps happening."
	case engine.ErrOpeningRefused, engine.ErrForwardsToken:
		return "The agent isn't set up to take this message. Tell an operator."
	}
	return "The agent couldn't answer. Ask again, or tell an operator if it keeps failing."
}

const (
	// maxFollows is how many conversations the bridge reads at once.
	maxFollows = 8
	// maxTalkFails is how many failures in a row the bridge follows a conversation through.
	// At up to a minute apart, that is about an hour.
	maxTalkFails = 64
	// relistFor is how long after its start the bridge asks for conversations it doesn't
	// follow, because Temporal's list can lag a turn that just started.
	relistFor = time.Minute
)

// followOnce posts what is new in each conversation the bridge follows.
func (b *Bridge) followOnce(ctx context.Context) {
	b.mu.Lock()
	idle := len(b.talks) == 0
	b.mu.Unlock()
	if len(b.config.Agents) == 0 || idle && b.relisted == nil {
		return
	}
	ctx, span := start(ctx, "slack conversations")
	defer span.End()
	if b.relisted != nil {
		b.relist(ctx)
	}
	b.mu.Lock()
	talks := slices.Collect(maps.Values(b.talks))
	b.mu.Unlock()
	span.SetAttributes(attribute.Int("slack.conversations", len(talks)))
	var g errgroup.Group
	g.SetLimit(maxFollows)
	for _, t := range talks {
		g.Go(func() error {
			b.follow(ctx, t)
			return nil
		})
	}
	_ = g.Wait()
}

// relist takes up the conversations the inbox lists, so a reply that finished while no bridge
// ran is still posted, as TestRestartPostsAReplyOnce shows.
func (b *Bridge) relist(ctx context.Context) {
	settled := time.Since(b.started) > relistFor
	agents := map[Agent]bool{}
	for _, a := range b.config.Agents {
		agents[a] = true
	}
	for agent := range agents {
		items, err := b.list(ctx, agent)
		if err != nil {
			b.logger.ErrorContext(ctx, "list conversations", "namespace", agent.Namespace, "agent", agent.Name, "error", err)
			fail(trace.SpanFromContext(ctx), causeOf(err))
			settled = false
			continue
		}
		for _, item := range items {
			channel, ts, ok := strings.Cut(item.Key, ":")
			if a, has := b.config.agent(channel); !ok || !has || a != agent || b.relisted[item.Key] {
				continue
			}
			b.relisted[item.Key] = true
			sender, _, ok := b.config.named(item.From)
			if !ok {
				b.logger.WarnContext(ctx, "the bridge acts for nobody who may read a conversation's last turn", "channel", channel, "thread", ts, "sender", item.From)
				mark(ctx, giveUp, "unmapped_sender", append(inThread(channel, ts), agent.attributes()...)...)
				continue
			}
			b.mu.Lock()
			if b.talks[item.Key] == nil {
				t := newTalk(agent, channel, ts)
				t.sent, t.sender = 1, sender
				b.talks[item.Key] = t
			}
			b.mu.Unlock()
		}
	}
	if settled {
		b.relisted = nil
	}
}

// list asks for the bridge's conversations with agent as the first mapped person the inbox
// lets list them. Everyone the bridge acts for shares them, so one person's list is the whole
// one. The bridge reads each conversation as its own sender, as
// TestARestartReadsAsTheSender shows.
func (b *Bridge) list(ctx context.Context, agent Agent) ([]inbox.ConversationItem, error) {
	var refused error
	for _, key := range slices.Sorted(maps.Keys(b.config.People)) {
		person := b.config.People[key]
		var out struct{ Conversations []inbox.ConversationItem }
		err := b.inbox.call(ctx, http.MethodGet, agent.path(), person, nil, &out)
		if err == nil {
			return out.Conversations, nil
		}
		// A 401 is about the bridge's own token, so the next person would get it too.
		if ie, ok := errors.AsType[*inboxError](err); !ok || ie.status >= 500 || ie.status == http.StatusUnauthorized {
			return nil, err
		}
		refused = err
	}
	b.logger.WarnContext(ctx, "nobody the bridge acts for may list the agent's conversations", "namespace", agent.Namespace, "agent", agent.Name, "error", refused)
	fail(trace.SpanFromContext(ctx), causeOf(refused))
	return nil, nil
}

// mayNot says whether the inbox refused err's call to this person, who may lack the grant or
// not see the namespace.
func mayNot(err error) bool {
	ie, ok := errors.AsType[*inboxError](err)
	return ok && (ie.status == http.StatusForbidden || ie.status == http.StatusNotFound)
}

// follow reads t's new turns, posts each finished one's reply, and shows the tasks of the
// turn that runs. It forgets t when nothing is left to post.
func (b *Bridge) follow(ctx context.Context, t *talk) {
	b.mu.Lock()
	// A reply waits for the send of its own message to end, so the reaction that says the
	// agent has the message comes first.
	if t.sending > 0 || time.Now().Before(t.retryAt) {
		b.mu.Unlock()
		return
	}
	sent, after, sender := t.sent, t.after, t.sender
	b.mu.Unlock()
	if t.reader.User == "" {
		t.reader = sender
	}
	detail, err := b.readTalk(ctx, t, after)
	if err != nil {
		b.fail(ctx, t, sent, err)
		return
	}
	running := slices.IndexFunc(detail.Turns, func(turn engine.Turn) bool { return turn.State != engine.TurnDone && turn.State != engine.TurnFailed })
	finished := detail.Turns
	if running >= 0 {
		finished = detail.Turns[:running]
	}
	if !t.loaded && len(detail.Turns) > 0 {
		if err := b.load(ctx, t); err != nil {
			b.fail(ctx, t, sent, err)
			return
		}
	}

	var posts []threadPost
	// The inbox can cut a list of turns short, so only an empty one says no turn runs, as
	// TestACutListKeepsAnApproval shows.
	tasksKnown := len(detail.Turns) == 0
	if running >= 0 {
		// The inbox lists a turn's tasks only for its sender.
		turn := detail.Turns[running]
		person, slackUser, ok := b.config.named(turn.From)
		if ok && person.User != t.reader.User {
			old := t.reader
			t.reader = person
			if again, err := b.readTalk(ctx, t, turn.N-1); err == nil {
				detail.Tasks, detail.Truncated = again.Tasks, again.Truncated
			} else {
				t.reader = old
			}
		}
		tasksKnown = t.reader.User == turn.From && !detail.Truncated
		for _, task := range detail.Tasks {
			if ofTurn(task.ID, turn) {
				posts = append(posts, taskPost(task, append(taskBlocks(task), slack.NewContextBlock("",
					mrkdwn(fmt.Sprintf("Only <@%s> can answer this.", slackUser))))))
			}
		}
	}
	b.mu.Lock()
	if tasksKnown {
		b.decidedElsewhere(t.thread, inbox.RunDetail{Tasks: detail.Tasks})
	}
	for task := range t.tasks {
		// A finished turn has no open task.
		if b.answering[task] == 0 && slices.ContainsFunc(finished, func(turn engine.Turn) bool { return ofTurn(task, turn) }) {
			gone(t.thread, task, noLongerOpen)
		}
	}
	notes := slices.Collect(maps.Keys(t.notes))
	b.mu.Unlock()
	var failed error
	for _, task := range notes {
		failed = errors.Join(failed, b.postNote(ctx, t.thread, task))
	}
	for _, turn := range finished {
		if err := b.reply(ctx, t, turn); err != nil {
			// Slack may have stored the post, so the next try reads the thread again, as
			// TestALostAnswerFromSlackPostsAReplyOnce shows.
			t.loaded = false
			b.fail(ctx, t, sent, err)
			return
		}
		after = turn.N
	}
	if failed = errors.Join(failed, b.post(ctx, t.thread, posts)); failed != nil {
		t.loaded = false
		b.fail(ctx, t, sent, failed)
		return
	}
	t.fails = 0

	b.mu.Lock()
	defer b.mu.Unlock()
	if t.sent != sent || t.sending > 0 {
		return
	}
	t.after = after
	if len(detail.Turns) == 0 && len(t.tasks) == 0 && len(t.notes) == 0 {
		delete(b.talks, t.run)
	}
}

// ofTurn says whether a task belongs to turn. The conversation puts the turn's number in the
// IDs of the workflows under it.
func ofTurn(task string, turn engine.Turn) bool {
	return strings.Contains(task, fmt.Sprintf("/t%d/", turn.N))
}

func (b *Bridge) readTalk(ctx context.Context, t *talk, after int) (inbox.ConversationDetail, error) {
	var detail inbox.ConversationDetail
	err := b.inbox.call(ctx, http.MethodGet, fmt.Sprintf("%s?after=%d", t.path(), after), t.reader, nil, &detail)
	return detail, err
}

// load reads from Slack what t's thread has already had.
func (b *Bridge) load(ctx context.Context, t *talk) error {
	had, err := b.reuse(ctx, t.channel, t.run, t.ts)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	maps.Copy(t.posted, had.posted)
	for key := range had.posted {
		if task, ok := strings.CutPrefix(key, "answer/"); ok {
			// Slack stored a note whose answer the bridge never got. A task that is noted keeps
			// its count of tries, as TestAnOldNoteInAConversation shows.
			if p := t.tasks[task]; p == nil || !p.ending && !p.noted {
				delete(t.notes, task)
				delete(t.tasks, task)
			}
		}
		if strings.HasPrefix(key, replyPrefix) {
			t.last = max(t.last, key)
		}
	}
	for task, p := range had.tasks {
		if t.tasks[task] == nil {
			t.tasks[task] = p
		}
		if t.notes[task] == "" && had.notes[task] != "" {
			t.notes[task] = had.notes[task]
		}
		for _, ts := range p.ts {
			t.tasks[task].at(ts)
		}
	}
	t.called = had.called
	t.loaded = true
	return nil
}

// fail waits longer before each next try at t, and as long as Slack asks. It gives up on a
// conversation the last sender may not read or that is gone, and after maxTalkFails tries,
// unless a message came since.
func (b *Bridge) fail(ctx context.Context, t *talk, sent int, err error) {
	t.fails++
	wait := min(b.interval<<min(t.fails-1, 10), time.Minute)
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		wait = max(wait, limited.RetryAfter)
	}
	b.mu.Lock()
	refused := mayNot(err) && t.reader.User == t.sender.User
	if mayNot(err) {
		// The next try reads as the last sender, who may have the grant this reader lacks, as
		// TestAReaderLosesTheGrant shows.
		t.reader = Person{}
	}
	t.retryAt = time.Now().Add(wait)
	drop := (refused || t.fails >= maxTalkFails) && t.sent == sent && t.sending == 0
	asked, slackUser := slices.Collect(maps.Values(t.asked)), t.slackUser
	if drop {
		delete(b.talks, t.run)
	}
	b.mu.Unlock()
	b.logger.ErrorContext(ctx, "follow a conversation", "channel", t.channel, "thread", t.ts, "gave_up", drop, "error", err)
	tried := append(t.attributes(), attribute.Int("slack.try", t.fails))
	if !drop {
		mark(ctx, "slack retry", causeOf(err), tried...)
		return
	}
	mark(ctx, giveUp, causeOf(err), tried...)
	// The trace of each message that waits for a reply says why none comes.
	for _, a := range asked {
		mark(trace.ContextWithSpanContext(ctx, a.span), giveUp, causeOf(err), tried...)
	}
	if mayNot(err) && len(asked) > 0 {
		b.tell(ctx, t.channel, t.ts, slackUser, talkNoReply)
	}
	if len(asked) > 0 || !mayNot(err) {
		countOutcome(ctx, talkReplies, "gave_up")
	}
}

const replyPrefix = "reply/"

// noReply is the title of a post in which the bridge says that a turn failed or had no reply.
const noReply = "no reply"

// replyKey orders the parts of a conversation's replies. The time comes first, because a new
// conversation in the thread counts its turns from 1, and turns accepted together share it.
func replyKey(turn engine.Turn, part int) string {
	return fmt.Sprintf("%s%s/%06d/%02d", replyPrefix, turn.At.UTC().Format("20060102T150405.000000000"), turn.N, part)
}

// reply posts what the thread lacks of a finished turn's reply, in the trace of the message
// that asked for it, and takes the reaction off that message.
func (b *Bridge) reply(ctx context.Context, t *talk, turn engine.Turn) error {
	b.mu.Lock()
	asked := t.asked[turn.N]
	b.mu.Unlock()
	parts := split(replyText(t, turn))
	if replyKey(turn, len(parts)-1) > t.last {
		if asked.span.IsValid() {
			ctx = trace.ContextWithSpanContext(ctx, asked.span)
		}
		var span trace.Span
		ctx, span = start(ctx, "slack reply", append(t.attributes(), attribute.Int("kworkflow.turn", turn.N), attribute.Int("slack.posts", len(parts)))...)
		defer span.End()
		title := ""
		if strings.TrimSpace(turn.Reply) == "" {
			title = noReply
		}
		for i, part := range parts {
			key := replyKey(turn, i)
			if key <= t.last {
				continue
			}
			if err := b.sendReply(ctx, t, key, title, part); err != nil {
				fail(span, causeOf(err))
				return err
			}
			t.last = key
		}
		outcome, reason := "replied", ""
		if turn.State == engine.TurnFailed {
			outcome, reason = "failed_turn", turn.ErrorType
		}
		conclude(ctx, outcome, reason)
		countOutcome(ctx, talkReplies, outcome)
	}
	if asked.ts != "" {
		if err := b.slack.RemoveReactionContext(ctx, working, slack.NewRefToMessage(t.channel, asked.ts)); err != nil {
			b.logger.WarnContext(ctx, "take back a reaction", "channel", t.channel, "error", err)
		}
		b.mu.Lock()
		delete(t.asked, turn.N)
		b.mu.Unlock()
	}
	return nil
}

// maxMarkdown is how many failures in a row the bridge sends a reply as Markdown through.
const maxMarkdown = 3

// sendReply posts part of a reply as Markdown, with part as the text for notifications. When
// Slack refuses the block, or keeps failing, it posts the text alone, as
// TestAReplySlackWontRender shows.
func (b *Bridge) sendReply(ctx context.Context, t *talk, key, title, part string) error {
	text := slack.MsgOptionText(part, false)
	why := "slack_kept_failing"
	if t.fails < maxMarkdown {
		_, err := b.send(ctx, t.thread, key, title, text, slack.MsgOptionBlocks(slack.NewMarkdownBlock("", markdown(unescape(part)))))
		if !refusesBlocks(err) {
			return err
		}
		why = causeOf(err)
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.plain_text", why))
	b.logger.WarnContext(ctx, "post a reply without formatting", "channel", t.channel, "thread", t.ts, "reason", why)
	_, err := b.send(ctx, t.thread, key, title, text)
	return err
}

// refusesBlocks says whether Slack refused a message for its blocks. Any other error can leave
// the message in Slack.
func refusesBlocks(err error) bool {
	e, ok := errors.AsType[slack.SlackErrorResponse](err)
	return ok && (strings.Contains(e.Err, "block") || slices.Contains([]string{"invalid_arguments", "markdown_text_conflict", "msg_too_long"}, e.Err))
}

// replyText is a finished turn as its thread shows it, escaped for Slack.
func replyText(t *talk, turn engine.Turn) string {
	text := cmp.Or(strings.TrimSpace(turn.Reply), "The agent finished without a reply.")
	if turn.State == engine.TurnFailed {
		text = turnFailure(turn.ErrorType)
	}
	text = escape(text)
	shut, _ := unfinished(text)
	text += shut
	alone := t.agent.Context == contextNone
	if turn.NewSession {
		note := noteReread
		if alone {
			note = noteReset
		}
		text = note + text
	}
	switch {
	case turn.N != 1:
	case direct(t.channel):
		text += hintDirect
	case t.called && alone:
		text += hintCalledAlone
	case t.called:
		text += hintCalled
	case alone:
		text += hintPartwayAlone
	default:
		text += hintPartway
	}
	return text
}

// What the bridge adds to a reply. The ones for an agent that gets no context say alone.
const (
	noteReset        = "_The agent's session was gone, so it no longer knows what was said before._\n\n"
	noteReread       = "_The agent's session was gone, so it knows only what it could read in this thread._\n\n"
	hintDirect       = "\n\n_Reply in this thread to go on. A new message outside it starts a new conversation._"
	hintCalled       = "\n\n_Reply in this thread to go on. You don't need to mention me again. I don't answer a message that mentions only other people, but I read it with the next one I answer._"
	hintCalledAlone  = "\n\n_Reply in this thread to go on. You don't need to mention me again. I don't get a message that mentions only other people._"
	hintPartway      = "\n\n_Mention me again in this thread to go on. I answer only the messages that mention me, and read the others along with them._"
	hintPartwayAlone = "\n\n_Mention me again in this thread to go on. The agent gets only the messages that mention me._"
)

// withoutHints is a reply the bridge posted without what the bridge added.
func withoutHints(text string) string {
	for _, added := range []string{noteReset, noteReread, hintDirect, hintCalled, hintCalledAlone, hintPartway, hintPartwayAlone} {
		text = strings.TrimSuffix(strings.TrimPrefix(text, added), added)
		// Rich text has no underscores.
		bare := strings.Trim(added, "_\n")
		text = strings.TrimSuffix(strings.TrimPrefix(text, bare), bare)
	}
	return text
}

const (
	// maxPart keeps a post under the 4,000 characters past which Slack may split it.
	maxPart = 3900
	// maxParts keeps one reply from filling a channel. The agent can write 256 KiB.
	maxParts = 10
	cutShort = "\n\n_The rest of this reply is too long for Slack. Ask the agent for a shorter one._"
)

// split cuts escaped text into posts, at a line or a space where one is near the end, and
// not inside an entity such as &amp;, as TestSplit shows. A code block that a cut goes through
// is closed and opened again, and a table gets its header again, as TestSplitKeepsStructure
// shows.
func split(text string) []string {
	var parts []string
	again := ""
	for text != "" {
		end, room := len(text), maxPart-maxShut-utf8.RuneCountInString(again)
		for i := range text {
			if room == 0 {
				end = i
				break
			}
			room--
		}
		if end < len(text) {
			head := text[:end]
			if i := strings.LastIndexByte(head, '\n'); i > end/2 {
				end = i + 1
			} else if i := strings.LastIndexByte(head, ' '); i > end/2 {
				end = i + 1
			} else if i := strings.LastIndexByte(head, '&'); i > end-len("&amp;") && !strings.Contains(head[i:], ";") {
				end = i
			}
		}
		body := text[:end]
		part := strings.Trim(again+body, "\n")
		var shut string
		shut, again = unfinished(again + body)
		text = dedent(text[end:], shut)
		// A code block or a table that ended at the cut isn't opened again.
		if next, _, _ := strings.Cut(text, "\n"); shut == "" && !strings.Contains(next, "|") {
			again = ""
		}
		if next, rest, _ := strings.Cut(strings.TrimLeft(text, "\n"), "\n"); shut != "" && fenceAfter(again, next) == "" {
			again, text = "", rest
		}
		if strings.TrimSpace(body) == "" {
			continue
		}
		if len(parts) == maxParts-1 && strings.TrimSpace(text) != "" {
			part = truncate(part, maxPart-maxShut-utf8.RuneCountInString(cutShort))
			shut, _ = unfinished(part)
			return append(parts, part+shut+cutShort)
		}
		parts = append(parts, part+shut)
	}
	return parts
}
