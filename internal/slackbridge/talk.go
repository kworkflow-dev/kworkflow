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
	"sync"
	"time"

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
	talkUnmapped = "I can't match your Slack account to a kworkflow user, so the agent didn't get your message. Ask an operator for a Person record with your Slack account."
	talkNoText   = "The agent takes only text, and your message has none for it. Write what you want to say in the same message."
	talkRun      = "This thread is about a run, and I'm not following it right now, so I did nothing with your message. For anything new, write outside this thread."
	talkGone     = "This thread's first message is gone, so I can't tell what the thread is about, and your message went nowhere. Start a new thread to talk to the agent."
	talkBlind    = "Slack doesn't show me what I already posted in this thread, so the agent didn't get your message. Tell an operator to check the Slack app's scopes."
	talkUnread   = "Slack didn't let me read this thread, so the agent didn't get your message. Send it again in a minute."
	talkNoReply  = "The agent may have your message, but you may not read its replies, so I can't post them. Ask an operator for `get` on this agent's conversations."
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
	if _, ok := b.who(ctx, cmp.Or(msg.UserTeam, team), msg.User); !ok {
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
	var root *slack.Message
	if len(msgs) > 0 && msgs[0].Timestamp == msg.ThreadTimeStamp && msgs[0].SubType != "tombstone" {
		root = &msgs[0]
	}
	return b.judge(key, root, bot), nil
}

// judge keeps in asides, and returns, what root says of its thread. root is nil when it is gone. The
// caller holds b.mu.
func (b *Bridge) judge(key string, root *slack.Message, bot string) string {
	reason := "no_first_message"
	if root != nil {
		reason = "not_mentioned"
		if calls(*root, bot) {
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
	return reason
}

// reconsider takes in that someone changed the text of a message or deleted it. aside judges a thread
// again after a change to its first message, and a run's thread no longer quotes what is gone
// (TestWhatAPersonDeletesGoes). Slack can send an edit after the deletion (TestALateEditOfADeletedMessage).
func (b *Bridge) reconsider(ctx context.Context, msg *slackevents.MessageEvent) {
	at, did := msg.DeletedTimeStamp, deleted
	switch {
	case msg.SubType == slack.MsgSubTypeMessageChanged && (msg.PreviousMessage == nil || msg.PreviousMessage.Text != msg.Message.Text):
		at, did = msg.Message.Timestamp, edited
	case msg.SubType != slack.MsgSubTypeMessageDeleted:
		return
	}
	thread := threadOf(msg)
	b.mu.Lock()
	if at == thread {
		delete(b.asides, talkKey(msg.Channel, thread))
	}
	if t := b.threads[b.runs[msg.Channel+"/"+thread]]; t != nil && t.changed[at] != deleted {
		t.changed[at] = did
	}
	b.mu.Unlock()
	if b.mayHaveCard(ctx, msg, at != thread) {
		b.withdraw(ctx, place{channel: msg.Channel, ts: thread, after: at})
	}
}

// mayHaveCard says whether msg changed a message that converse could have taken for a request. For any
// other, the bridge reads no thread (TestAChangeWithoutACardReadsNothing).
func (b *Bridge) mayHaveCard(ctx context.Context, msg *slackevents.MessageEvent, reply bool) bool {
	was := msg.PreviousMessage
	_, answers := b.config.agent(msg.Channel)
	switch {
	case len(b.config.namespaces(msg.Channel)) == 0 || was != nil && !byPerson(was.BotID, was.User, was.SubType):
		return false
	case was == nil || answers && reply:
		return true
	}
	me, err := b.self(ctx)
	return err != nil || calls(slack.Message{Msg: *was}, me.UserID)
}

// converse starts the run that msg asks for, or sends msg to the agent that answers in its
// channel. In a channel that takes a mention of the bot, or a reply in a thread that a mention
// started. The conversation is the message's thread, by the channel and timestamp in Slack's event.
// readThread is as in handleMessage.
func (b *Bridge) converse(ctx context.Context, team string, msg *slackevents.MessageEvent, readThread func(context bool) (threadRead, error)) {
	agent, answers := b.config.agent(msg.Channel)
	starts := len(b.config.namespaces(msg.Channel)) > 0
	if !answers && !starts {
		conclude(ctx, ignored, "no_agent")
		return
	}
	if answers {
		trace.SpanFromContext(ctx).SetAttributes(agent.attributes()...)
	}
	me, err := b.self(ctx)
	if err != nil {
		conclude(ctx, failed, causeOf(err))
		b.giveUp(ctx, lostEvent, causeOf(err), inThread(msg.Channel, threadOf(msg))...)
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
	if !mentioned && !answers {
		conclude(ctx, ignored, "no_agent")
		return
	}
	if !mentioned {
		reason, err := b.aside(ctx, team, msg, me.UserID)
		if err != nil {
			conclude(ctx, failed, causeOf(err))
			b.giveUp(ctx, lostEvent, causeOf(err), inThread(msg.Channel, threadOf(msg))...)
			return
		}
		if reason != "" {
			conclude(ctx, ignored, reason)
			return
		}
	}
	// What fails above tells nobody, so a later read of the thread may take the message.
	message := msg.Channel + "/" + msg.TimeStamp
	b.mu.Lock()
	again := b.dealt[message]
	b.dealt[message] = true
	b.mu.Unlock()
	if again {
		conclude(ctx, ignored, "already_heard")
		return
	}
	refuse := func(outcome, reason, why string) {
		conclude(ctx, outcome, reason)
		countOutcome(ctx, talkMessages, outcome)
		b.logger.InfoContext(ctx, "conversation message not sent", "outcome", outcome, "channel", msg.Channel, "user", msg.User)
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, why)
	}
	person, ok := b.who(ctx, cmp.Or(msg.UserTeam, team), msg.User)
	if !ok && !answers {
		conclude(ctx, unmapped, "")
		b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, runUnmapped)
		return
	}
	if !ok {
		refuse(unmapped, "", talkUnmapped)
		return
	}
	request := asTyped(text)
	if text = strings.TrimSpace(unescape(text)); text == "" && answers {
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
		read, err := readThread(false)
		if reason, why := b.notATalk(ctx, msg.Channel, ts, read, err); why != "" {
			refuse(refused, reason, why)
			return
		}
		thread = read.all
	}
	var phrases []string
	if starts {
		var done bool
		if phrases, done = b.asked(ctx, msg, person, request, answers); done {
			return
		}
	}
	if msg.ThreadTimeStamp != "" && known && agent.Context != contextNone {
		var read threadRead
		read, unread = readThread(true)
		thread = read.all
	}
	var around *engine.MessageContext
	var elsewhere bool
	if agent.Context != contextNone {
		around, _, elsewhere, err = b.around(ctx, team, msg.Channel, *msg.Message, thread, unread, phrases)
	}

	b.mu.Lock()
	t := b.talks[key]
	if t == nil {
		t = newTalk(agent, msg.Channel, ts)
		b.talks[key] = t
	}
	t.sending++
	b.mu.Unlock()
	var turn int
	if err == nil {
		turn, err = b.say(ctx, t, person, text, msg.Channel+"/"+msg.TimeStamp, around)
	}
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
			// The agent may still wait for the answer to an earlier turn's question.
			if len(t.tasks) == 0 {
				b.statuses.want(ctx, t.thread, answering)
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
	err := b.untilConfirmed(ctx, func() error {
		return b.inbox.call(ctx, http.MethodPost, t.path()+"/messages", person, body, &out)
	})
	return out.Turn, err
}

// untilConfirmed makes call up to sendTries times, until the inbox says what became of it.
func (b *Bridge) untilConfirmed(ctx context.Context, call func() error) error {
	for try := 1; ; try++ {
		err := call()
		if err == nil || try == sendTries || !unconfirmedBy(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(b.interval):
		}
	}
}

// unconfirmedBy says whether err leaves open that the inbox did what it was asked.
func unconfirmedBy(err error) bool {
	status := statusOf(err)
	return status == 0 || status >= http.StatusInternalServerError
}

// sendRefusal says in one sentence why the agent didn't get a message, without the inbox's
// own words.
func sendRefusal(err error) string {
	status := http.StatusServiceUnavailable
	if ie, ok := errors.AsType[*inboxError](err); ok {
		status = ie.status
	}
	switch {
	case accountNote(err) != "":
		return accountNote(err)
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
			defer b.crashed(ctx)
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
				mark(ctx, giveUpSpan, "unmapped_sender", append(inThread(channel, ts), agent.attributes()...)...)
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
	defer progress(ctx, conversationsLoop)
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
	status := ""
	if running >= 0 && tasksKnown && len(posts) == 0 {
		status = answering
	}
	b.mu.Lock()
	// The message of a newer turn has said what the thread shows.
	if t.sent == sent && t.sending == 0 {
		b.statuses.want(ctx, t.thread, status)
	}
	if tasksKnown {
		b.decidedElsewhere(ctx, t.thread, inbox.RunDetail{Tasks: detail.Tasks})
	}
	for task := range t.tasks {
		// A finished turn has no open task.
		if b.answering[task] == 0 && slices.ContainsFunc(finished, func(turn engine.Turn) bool { return ofTurn(task, turn) }) {
			b.taskGone(ctx, t.thread, task, noLongerOpen)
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
	had, _, err := b.reuse(ctx, t.channel, t.run, t.ts)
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
			// A click answered the task after reuse read it, as TestAClickDuringAReload shows.
			if t.posted["answer/"+task] && had.notes[task] == "" {
				continue
			}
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

// pause is how long to wait after the last of fails failures in a row, err. base is the wait after the
// first. It is at least as long as Slack asks.
func pause(base time.Duration, fails int, err error) time.Duration {
	wait := min(base<<min(fails-1, 10), time.Minute)
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		wait = max(wait, limited.RetryAfter)
	}
	return wait
}

// fail waits longer before each next try at t, and as long as Slack asks. It gives up on a
// conversation the last sender may not read or that is gone, and after maxTalkFails tries,
// unless a message came since.
func (b *Bridge) fail(ctx context.Context, t *talk, sent int, err error) {
	t.fails++
	wait := pause(b.interval, t.fails, err)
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
		b.statuses.want(ctx, t.thread, "")
	}
	b.mu.Unlock()
	b.logger.ErrorContext(ctx, "follow a conversation", "channel", t.channel, "thread", t.ts, "gave_up", drop, "error", err)
	tried := append(t.attributes(), attribute.Int("slack.try", t.fails))
	if !drop {
		mark(ctx, "slack retry", causeOf(err), tried...)
		return
	}
	if len(asked) > 0 || !mayNot(err) {
		b.giveUp(ctx, lostReply, causeOf(err), tried...)
	} else {
		mark(ctx, giveUpSpan, causeOf(err), tried...)
	}
	// The trace of each message that waits for a reply says why none comes.
	for _, a := range asked {
		mark(trace.ContextWithSpanContext(ctx, a.span), giveUpSpan, causeOf(err), tried...)
	}
	if mayNot(err) && len(asked) > 0 {
		b.tell(ctx, t.channel, t.ts, slackUser, talkNoReply)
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
	parts := b.replyPosts(ctx, t, turn)
	if replyKey(turn, len(parts)-1) > t.last {
		if asked.span.IsValid() {
			ctx = trace.ContextWithSpanContext(ctx, asked.span)
		}
		var span trace.Span
		ctx, span = start(ctx, "slack reply", append(t.attributes(), attribute.Int("kworkflow.turn", turn.N), attribute.Int("slack.posts", len(parts)))...)
		defer span.End()
		failed := func(err error) error {
			fail(span, causeOf(err))
			b.logger.ErrorContext(ctx, "post a reply", "channel", t.channel, "thread", t.ts, "turn", turn.N, "error", err)
			return err
		}
		b.mu.Lock()
		taken := b.runs[t.channel+"/"+t.ts] != ""
		b.mu.Unlock()
		// Once a run has the thread, the agent answers nothing more in it, and the run may be the one
		// that the message meant (TestARunStartsInAConversation).
		if !taken {
			near, err := b.nearly(ctx, t, turn)
			if err != nil {
				return failed(err)
			}
			parts[len(parts)-1].hint(t, turn, near)
		}
		title := ""
		if strings.TrimSpace(turn.Reply) == "" {
			title = noReply
		}
		for i, part := range parts {
			key := replyKey(turn, i)
			if key <= t.last {
				continue
			}
			p := linePost(key, part.text)
			p.title, p.blocks = title, part.blocks
			if asked.ts != "" {
				p.replies = []reply{{ts: asked.ts}}
			}
			if _, err := b.send(ctx, t.thread, p); err != nil {
				return failed(err)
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

// nearly are the phrases that turn's message may have meant. The bridge reads them when it posts the
// reply, so a restart loses none (TestANearMissGoesToTheAgent).
func (b *Bridge) nearly(ctx context.Context, t *talk, turn engine.Turn) ([]string, error) {
	person, _, ok := b.config.named(turn.From)
	if !ok {
		return nil, nil
	}
	heard, err := b.match(ctx, t.channel, "", "", person, asTyped(turn.Text))
	return heard.near, err
}

// replyPost is a post with a part of a reply. text is what the blocks say, for notifications
// and for when Slack refuses the blocks.
type replyPost struct {
	text   string
	blocks []slack.Block
}

func (p *replyPost) add(text string) {
	p.text += text
	p.blocks = append(p.blocks, hint(text))
}

// hint adds what the reader of turn's reply has to know. near are the phrases that the turn's
// message may have meant.
func (p *replyPost) hint(t *talk, turn engine.Turn, near []string) {
	if len(near) > 0 {
		p.add(hintNear + asCode(near, " or ") + "._")
	}
	alone := t.agent.Context == contextNone
	switch {
	case turn.N != 1:
	case direct(t.channel):
		p.add(hintDirect)
	case t.called && len(near) > 0:
		p.add(hintGoOn)
	case t.called && alone:
		p.add(hintCalledAlone)
	case t.called:
		p.add(hintCalled)
	case len(near) > 0:
		p.add(hintGoOnPartway)
	case alone:
		p.add(hintPartwayAlone)
	default:
		p.add(hintPartway)
	}
}

// rendering lets one reply render at a time. A hostile one can take most of the bridge's memory
// limit, so several at once could pass it.
var rendering sync.Mutex

// render is an agent's text as the posts that show it, all in a quote when quoted. whole is false when it is too long.
func (b *apis) render(ctx context.Context, text string, quoted bool) (posts []replyPost, whole bool) {
	rendering.Lock()
	defer rendering.Unlock()
	read := truncate(text, maxSource)
	nodes := b.pieces(ctx, read, markdown)
	if quoted {
		nodes = inQuote(nodes)
	}
	parts, whole := split(nodes)
	for _, part := range parts {
		posts = append(posts, replyPost{written(part), rendered(part)})
	}
	return posts, whole && read == text
}

// replyPosts is a finished turn as its thread shows it, without its hint. What the bridge adds has a
// block of its own.
func (b *Bridge) replyPosts(ctx context.Context, t *talk, turn engine.Turn) []replyPost {
	text := cmp.Or(strings.TrimSpace(turn.Reply), "The agent finished without a reply.")
	if turn.State == engine.TurnFailed {
		text = turnFailure(turn.ErrorType)
	}
	posts, whole := b.render(ctx, text, false)
	if turn.NewSession {
		note := noteReread
		if t.agent.Context == contextNone {
			note = noteReset
		}
		posts[0].text = note + posts[0].text
		posts[0].blocks = append([]slack.Block{hint(note)}, posts[0].blocks...)
	}
	if !whole {
		posts[len(posts)-1].add(cutShort)
	}
	return posts
}

// hint is text that the bridge adds to an agent's, in a block of its own.
func hint(text string) slack.Block { return slack.NewContextBlock("", mrkdwn(strings.TrimSpace(text))) }

// What the bridge adds to a reply. The ones for an agent that gets no context say alone.
const (
	noteReset        = "_The agent's session was gone, so it no longer knows what was said before._\n\n"
	noteReread       = "_The agent's session was gone, so it knows only what it could read in this thread._\n\n"
	hintDirect       = "\n\n_Reply in this thread to go on. A new message outside it starts a new conversation._"
	hintCalled       = "\n\n_Reply in this thread to go on. You don't need to mention me again. I don't answer a message that mentions only other people, but I read it with the next one I answer._"
	hintCalledAlone  = "\n\n_Reply in this thread to go on. You don't need to mention me again. I don't get a message that mentions only other people._"
	hintPartway      = "\n\n_Mention me again in this thread to go on. I answer only the messages that mention me, and read the others along with them._"
	hintPartwayAlone = "\n\n_Mention me again in this thread to go on. The agent gets only the messages that mention me._"
	// hintNear stands under the agent's reply whatever that says, because the agent can claim to
	// have started a run.
	hintNear = "\n\n_I started nothing for that message. To start a run, write "
	// hintGoOn and hintGoOnPartway follow hintNear, which says enough already.
	hintGoOn        = "\n\n_Reply in this thread to go on._"
	hintGoOnPartway = "\n\n_Mention me again in this thread to go on._"
	cutShort        = "\n\n_The rest of this reply is too long for Slack. Ask me for a shorter one._"
)

// withoutHints is a reply the bridge posted without what the bridge added.
func withoutHints(text string) string {
	for _, added := range []string{noteReset, noteReread, hintDirect, hintCalled, hintCalledAlone, hintPartway, hintPartwayAlone, hintGoOn, hintGoOnPartway} {
		text = strings.TrimSuffix(strings.TrimPrefix(text, added), added)
	}
	if i := strings.LastIndex(text, hintNear); i >= 0 {
		text = text[:i]
	}
	return text
}
