package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	service = "slack"
	// slackSettles is how long after a call Slack may still store and show its message. Nobody has measured it,
	// so it is longer than the 30 seconds after which the client gives up.
	slackSettles = time.Minute
	// pageRoom is what a page takes besides its messages.
	pageRoom = 4 << 10
)

// Chat is Slack for the workflow of a thread, and what people do there for it. It remembers no thread.
type Chat struct{ *apis }

var _ chat.Bridge = (*Chat)(nil)

// Chat answers the calls of threads' workflows with b's Slack and inbox.
func (b *Bridge) Chat() *Chat { return &Chat{b.apis} }

// errOver means that the caller's time was over before the bridge sent anything.
var errOver = errors.New("the call's time is over")

// resultOf is how a call to Slack or the inbox ended. acts says that the call changes something, so
// that a lost answer leaves open whether it did.
func resultOf(err error, acts bool) chat.Result {
	refused := func(r chat.Reason) chat.Result { return chat.Result{Outcome: chat.Refused, Reason: r} }
	unanswered := chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
	if acts {
		unanswered = chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}
	}
	if err == nil {
		return chat.Result{Outcome: chat.Done}
	}
	if errors.Is(err, errOver) {
		return chat.Result{Outcome: chat.Later, Reason: chat.Expired}
	}
	if limited, ok := errors.AsType[*slack.RateLimitedError](err); ok {
		return chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: limited.RetryAfter}
	}
	// slack-go gives these for a 429 without a Retry-After that it can read.
	_, garbled := errors.AsType[*strconv.NumError](err)
	if e, ok := errors.AsType[slack.StatusCodeError](err); garbled || ok && e.Code == http.StatusTooManyRequests {
		return chat.Result{Outcome: chat.Later, Reason: chat.Limited}
	}
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok {
		if slices.Contains(unsureCodes, e.Err) {
			return unanswered
		}
		if r, ok := slackResults[e.Err]; ok {
			return r
		}
		return chat.Result{Outcome: chat.Later, Reason: chat.Other}
	}
	// The bridge reads its own token before it calls the inbox.
	if _, ok := errors.AsType[*fs.PathError](err); ok {
		return chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
	}
	switch status := statusOf(err); {
	case status == 0 || status >= http.StatusInternalServerError:
		return unanswered
	case reasonOf(err) == inbox.NoRecord:
		return refused(chat.Unmapped)
	case reasonOf(err) == inbox.PersonRefused:
		return refused(chat.PersonRefused)
	case status == http.StatusTooManyRequests:
		return chat.Result{Outcome: chat.Later, Reason: chat.Full}
	default:
		return refused(cmp.Or(inboxReasons[status], chat.Invalid))
	}
}

// slackResults are what Slack's errors mean, but for unsureCodes. The refusals here last until somebody changes
// something. Any other error can pass, so that no post is lost to one that this list lacks.
var slackResults = func() map[string]chat.Result {
	out := map[string]chat.Result{}
	put := func(r chat.Result, codes ...string) {
		for _, code := range codes {
			out[code] = r
		}
	}
	put(chat.Result{Outcome: chat.Refused, Reason: chat.Access}, accessCodes...)
	put(chat.Result{Outcome: chat.Refused, Reason: chat.Access}, "accesslimited", "app_access_restricted", "cant_update_message", "edit_window_closed",
		"enterprise_is_restricted", "is_inactive", "messages_tab_disabled", "restricted_action_non_threadable_channel", "restricted_action_read_only_channel",
		"restricted_action_thread_locked", "restricted_action_thread_only_channel", "team_not_found", "two_factor_setup_required")
	put(chat.Result{Outcome: chat.Refused, Reason: chat.Content}, contentRefusals...)
	put(chat.Result{Outcome: chat.Refused, Reason: chat.Content}, metadataTooLarge, "invalid_metadata_format", "invalid_metadata_schema", "no_text",
		"slack_connect_canvas_sharing_blocked", "slack_connect_file_link_sharing_blocked", "slack_connect_lists_sharing_blocked")
	put(chat.Result{Outcome: chat.Refused, Reason: chat.Gone}, "message_not_found", "thread_not_found")
	put(chat.Result{Outcome: chat.Refused, Reason: chat.Other}, "bad_timestamp", "cannot_reply_to_message", "invalid_name",
		"not_reactable", "too_many_emoji", "too_many_reactions", "user_not_in_channel")
	put(chat.Result{Outcome: chat.Later, Reason: chat.Limited}, "message_limit_exceeded", "rate_limited", "ratelimited")
	// Slack answers these while it moves a workspace or a channel, or when a call reached it in part. The first
	// table has one of them.
	put(chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, "external_channel_migrating", "org_login_required", "request_timeout", "team_added_to_org")
	// agents.conversations.create answered open_failed to the second of two calls at once, which got the channel when
	// it tried again (TestTwoOpensAtOnce). Slack's documentation lists invite_failed beside it.
	put(chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, "open_failed", "invite_failed")
	return out
}()

// inboxReasons are what the inbox's refusals mean.
var inboxReasons = map[int]chat.Reason{
	http.StatusUnauthorized:          chat.Access,
	http.StatusForbidden:             chat.Forbidden,
	http.StatusNotFound:              chat.Gone,
	http.StatusConflict:              chat.Over,
	http.StatusRequestEntityTooLarge: chat.TooLarge,
}

// ended is resultOf err, which it logs without the words of the inbox or of a message.
func (c *Chat) ended(ctx context.Context, what string, at spot, err error, acts bool) chat.Result {
	r := resultOf(err, acts)
	if err != nil {
		c.logger.WarnContext(ctx, "a thread's call", "call", what, "run", at.run, "channel", at.channel, "thread", at.ts, "outcome", r.Outcome, "reason", r.Reason, "error", causeOf(err))
	}
	return r
}

// refuse is a refusal of the bridge's own.
func (c *Chat) refuse(ctx context.Context, what string, at spot, why chat.Reason) chat.Result {
	c.logger.InfoContext(ctx, "a thread's call", "call", what, "run", at.run, "channel", at.channel, "thread", at.ts, "outcome", chat.Refused, "reason", why)
	return chat.Result{Outcome: chat.Refused, Reason: why}
}

// serves refuses a call in a workspace or a channel that isn't the config's (TestAPlaceThatTheConfigDoesNotName).
func (c *Chat) serves(ctx context.Context, what string, at spot, place chat.Place) (chat.Result, bool) {
	me, err := c.self(ctx)
	switch {
	case err != nil:
		return c.ended(ctx, what, at, err, false), false
	case place.Workspace != me.TeamID || !c.config.serves(place.HomeChannel()):
		return c.refuse(ctx, what, at, chat.Access), false
	}
	return chat.Result{}, true
}

// spotOf is where place is in Slack. A whole channel has no thread there.
func spotOf(place chat.Place, run string) spot {
	if place.Whole() {
		return spot{run: run, channel: place.Channel}
	}
	return spot{run: run, channel: place.Channel, ts: place.Thread}
}

// personIn is the Slack user of team, who did something in place. Slack gives a user's ID only with their
// workspace, so the ID of a guest from another one has that too (TestAGuestIsNobodyElse).
func personIn(place chat.Place, team, user string) chat.Person {
	if team != place.Workspace {
		return chat.Person{ID: team + "/" + user}
	}
	return chat.Person{ID: user}
}

// accountIn is the workspace and the user of the Person with id, who did something in place.
func accountIn(place chat.Place, id string) (team, user string) {
	team, user, _ = strings.Cut(chat.Person{ID: id}.Account(place), "/")
	return team, user
}

func (b *apis) whoIn(ctx context.Context, place chat.Place, id string) (account, bool) {
	team, user := accountIn(place, id)
	return b.who(ctx, team, user)
}

func (c *Chat) Settle() time.Duration { return slackSettles }

// trying ends show's tries once ctx is over, and sends what Slack finds too large without the IDs of the
// messages that p answers. The key and the run have to stay, because they are how a second try finds
// the message.
func (c *Chat) trying(ctx context.Context, p threadPost, call func(p threadPost, blocks []slack.Block) error) func([]slack.Block) error {
	return func(blocks []slack.Block) error {
		if ctx.Err() != nil {
			return errOver
		}
		err := call(p, blocks)
		if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok && e.Err == metadataTooLarge && len(p.replies) > 0 {
			p.replies = nil
			err = call(p, blocks)
		}
		return err
	}
}

func (c *Chat) Post(ctx context.Context, call chat.PostCall, have []string) (out chat.Posted) {
	at := spotOf(call.Place, call.Post.Run)
	if r, ok := c.serves(ctx, "post", at, call.Place); !ok {
		return chat.Posted{Result: r}
	}
	messages := c.layout(ctx, call.Post, call.Place.Thread == "")
	for _, p := range messages[min(len(have), len(messages)):] {
		var id string
		_, err := c.show(ctx, at, p, c.trying(ctx, p, func(p threadPost, blocks []slack.Block) (err error) {
			id, err = c.sendAs(ctx, at, p, blocks)
			return err
		}))
		if err != nil {
			out.Result = c.ended(ctx, "post", at, err, true)
			return out
		}
		out.Messages = append(out.Messages, id)
	}
	out.Result = chat.Result{Outcome: chat.Done}
	return out
}

func (c *Chat) Mark(ctx context.Context, call chat.MarkCall) chat.Result {
	at := spotOf(call.Place, "")
	if r, ok := c.serves(ctx, "mark", at, call.Place); !ok {
		return r
	}
	react, there := c.slack.RemoveReactionContext, "no_reaction"
	if call.On {
		react, there = c.slack.AddReactionContext, "already_reacted"
	}
	err := react(ctx, working, slack.NewRefToMessage(at.channel, call.Message))
	if e, ok := errors.AsType[slack.SlackErrorResponse](err); ok && e.Err == there {
		err = nil
	}
	return c.ended(ctx, "mark", at, err, true)
}

func (c *Chat) Change(ctx context.Context, call chat.ChangeCall) chat.Result {
	at := spotOf(call.Place, call.Post.Run)
	if r, ok := c.serves(ctx, "change", at, call.Place); !ok {
		return r
	}
	p := c.layout(ctx, call.Post, true)[0]
	_, err := c.show(ctx, at, p, c.trying(ctx, p, func(p threadPost, blocks []slack.Block) error {
		return c.updateAs(ctx, at, call.Message, p, blocks)
	}))
	return c.ended(ctx, "change", at, err, true)
}

// Status shows call.Text after the bot's name in Slack's status line.
func (c *Chat) Status(ctx context.Context, call chat.StatusCall) chat.Result {
	at := spotOf(call.Place, "")
	if at.ts == "" {
		// The bridge shows no status line in a whole channel (TestAWholeChannelHasNoThread).
		return c.refuse(ctx, "status", at, chat.Invalid)
	}
	if r, ok := c.serves(ctx, "status", at, call.Place); !ok {
		return r
	}
	text := truncate(unbracket(call.Text), maxStatus)
	ctx, span := start(ctx, "slack status", append(at.attributes(), attribute.String("slack.status", text))...)
	defer span.End()
	err := c.slack.SetAssistantThreadsStatusContext(ctx, slack.AssistantThreadsSetStatusParameters{ChannelID: at.channel, ThreadTS: at.ts, Status: text})
	if err != nil {
		fail(span, causeOf(err))
	}
	return c.ended(ctx, "status", at, err, true)
}

func (c *Chat) Tell(ctx context.Context, call chat.TellCall) chat.Result {
	at := spotOf(call.Place, call.Post.Run)
	if r, ok := c.serves(ctx, "tell", at, call.Place); !ok {
		return r
	}
	if team, user := accountIn(call.Place, call.Person); call.Unmapped {
		if name, ok := c.connect(ctx, team, user); ok {
			err := c.tellWith(ctx, at.channel, at.ts, slackUser(call.Person), slack.MsgOptionText(fmt.Sprintf(connectedNote, escape(name)), false))
			return c.ended(ctx, "tell", at, err, true)
		}
	}
	for _, p := range c.layout(ctx, call.Post, false) {
		// A person who gets no button would wait for one.
		p.needsBlocks = p.needsBlocks || p.plain != nil
		_, err := c.show(ctx, at, p, c.trying(ctx, p, func(p threadPost, blocks []slack.Block) error {
			return c.tellWith(ctx, at.channel, at.ts, slackUser(call.Person), p.options(blocks)...)
		}))
		if err != nil {
			return c.ended(ctx, "tell", at, err, true)
		}
	}
	return chat.Result{Outcome: chat.Done}
}

// messageOf is m, from place, as a thread's workflow gets it. team is the workspace of its writer.
func (c *Chat) messageOf(place chat.Place, team string, m slack.Msg) chat.Message {
	out := chat.Message{ID: m.Timestamp, At: when(m.Timestamp)}
	if m.Edited != nil {
		out.Edited = when(m.Edited.Timestamp)
	}
	text := c.unmentioned(m.Text)
	out.Text = strings.TrimSpace(asTyped(text))
	if !byPerson(m.BotID, m.User, m.SubType) || originCopy(m) {
		msg := slack.Message{Msg: m}
		if out.Run, out.Key, _ = c.ours(msg); out.Key != "" {
			if !strings.HasPrefix(out.Run, "run/") {
				// Older bridges put the thread there in a conversation without a run.
				out.Run = ""
			}
			if marks := marksOf(msg); marks != nil {
				out.Part = marks.part
			}
			for _, r := range repliesTo(msg) {
				out.Answers = append(out.Answers, r.ts)
			}
		}
		return out
	}
	person := personIn(place, team, m.User)
	out.Person = &person
	out.Mention, out.Others = text != m.Text, anyMention.MatchString(text)
	out.Files = fileNames(m.Files)
	out.Forwarded = slices.ContainsFunc(m.Attachments, func(a slack.Attachment) bool { return a.IsShare })
	return out
}

// originID is the block_id of the first block of Slack's copy of the message that a channel was made for. The copy names
// the person who wrote the message as its user (TestSlacksCopyIsNobodysMessage).
const originID = "agent_channel_origin_context"

func originCopy(m slack.Msg) bool {
	blocks := m.Blocks.BlockSet
	return len(blocks) > 0 && blocks[0].BlockType() == slack.MBTContext && blocks[0].ID() == originID
}

// ReadThread reads one of Slack's pages, or what fits in chat.MaxPage of it. In a thread the cursor is then the one
// that Slack returns with the page. In a whole channel it is the timestamp of the page's newest message
// (TestAChannelReadsInOrder). Either comes with the timestamp of the last message that the caller has.
func (c *Chat) ReadThread(ctx context.Context, call chat.ReadCall) chat.Thread {
	return c.read(ctx, call, true)
}

// read is ReadThread. With gated it asks the inbox about each writer whom the bridge acts for, once, and marks
// the messages of one whom the inbox refuses as a person (TestASuspendedPersonHearsItOnce). Another answer about
// the writer marks nothing. One about the bridge or the server, or none, has the caller read again
// (TestWhatTheInboxSaysOfAWriter). answersIn reads without, because it asks only whether the bot wrote in the
// thread, also while the server is down (TestAReplyWhileTheServerIsDown).
func (c *Chat) read(ctx context.Context, call chat.ReadCall, gated bool) chat.Thread {
	at := spotOf(call.Place, "")
	cursor, last := "", ""
	if i := strings.LastIndex(call.Cursor, "|"); i >= 0 {
		cursor, last = call.Cursor[:i], call.Cursor[i+1:]
	}
	oldest := ""
	if !call.Since.IsZero() {
		// Slack leaves out a message of just that time.
		since := call.Since.Add(-time.Microsecond)
		oldest = fmt.Sprintf("%d.%06d", since.Unix(), since.Nanosecond()/1000)
	}
	if r, ok := c.serves(ctx, "read_thread", at, call.Place); !ok {
		return chat.Thread{Result: r}
	}
	var msgs []slack.Message
	var next string
	err := c.whenAllowed(func() (err error) {
		msgs, next, err = c.page(ctx, at, oldest, cursor)
		return err
	})
	if err != nil {
		return chat.Thread{Result: c.ended(ctx, "read_thread", at, err, false)}
	}
	out := chat.Thread{Outcome: chat.Done}
	if next != "" {
		out.Next = next + "|"
	}
	size := pageRoom
	var messages []chat.Message
	var ids []string
	for _, m := range msgs {
		switch {
		case at.ts == "" && m.ThreadTimestamp != "" && m.ThreadTimestamp != m.Timestamp:
			continue // A reply that its writer also sent to the channel.
		case m.SubType == removed, !call.Since.IsZero() && when(m.Timestamp).Before(call.Since):
			continue
		case call.Cursor != "" && (m.Timestamp == at.ts || m.Timestamp <= last):
			continue
		}
		message := c.messageOf(call.Place, cmp.Or(m.Team, call.Place.Workspace), m.Msg)
		message.Unmarked = m.BotID != "" && m.BotID == c.me.Load().BotID && m.Metadata.EventType != metaType
		messages = append(messages, message)
		if p := message.Person; gated && call.Place.Thread != "" && p != nil {
			ids = append(ids, p.ID)
		}
	}
	writers, err := c.writers(ctx, call.Place, at, ids)
	if err != nil {
		r := chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
		c.logger.WarnContext(ctx, "a thread's call", "call", "read_thread", "run", at.run, "channel", at.channel, "thread", at.ts, "outcome", r.Outcome, "reason", r.Reason, "error", causeOf(err))
		return chat.Thread{Result: r}
	}
	for _, message := range messages {
		if p := message.Person; p != nil {
			w := writers[p.ID]
			p.User, message.Refused = w.user, w.refused
		}
		encoded, _ := json.Marshal(message)
		if size += len(encoded) + 1; size > chat.MaxPage {
			out.Next = cursor + "|" + out.Messages[len(out.Messages)-1].ID
			return out
		}
		out.Messages = append(out.Messages, message)
	}
	if at.ts != "" && len(out.Messages) == 0 && call.Since.IsZero() && call.Cursor == "" && out.Next == "" {
		return chat.Thread{Result: c.refuse(ctx, "read_thread", at, chat.Gone)}
	}
	return out
}

// writer is what the inbox says of someone in a thread: the user of their Person record, and whether it refuses them
// as a person. Someone whom it refuses has no name here.
type writer struct {
	user    string
	refused bool
}

// writers asks the inbox about each of ids once, ten at a time, so that a read with many writers and a slow inbox
// ends within its time (TestAReadAsksForItsWritersTogether). Without an answer about one of them it fails,
// and the thread asks about all of them again (TestAReadWaitsForTheServersAnswer).
func (b *apis) writers(ctx context.Context, place chat.Place, at spot, ids []string) (map[string]writer, error) {
	var mu sync.Mutex
	out := map[string]writer{}
	ctx, cancel := context.WithTimeout(ctx, writersWait)
	defer cancel()
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(10)
	for _, id := range slices.Compact(slices.Sorted(slices.Values(ids))) {
		g.Go(func() error {
			team, user := accountIn(place, id)
			who, err := b.inbox.ask(ctx, account(team+"/"+user))
			var w writer
			switch reason := reasonOf(err); {
			case err == nil && who.Source == inbox.SourceRecord:
				w.user = who.User
			case reason == inbox.NoRecord:
			case reason == inbox.PersonRefused:
				w = writer{refused: true}
			case noAnswer(err):
				return err
			default:
				// It says nothing of the person, so to go on would make a stranger of someone with a record
				// (TestWhatTheInboxSaysOfAWriter).
				b.unasked(ctx, err)
				return errNotTheAnswer
			}
			mu.Lock()
			defer mu.Unlock()
			out[id] = w
			return nil
		})
	}
	return out, g.Wait()
}

func (c *Chat) ReadRun(ctx context.Context, call chat.RunCall) (out chat.RunRead) {
	at := spot{run: call.Run}
	ch, ok := c.config.channel(call.Run)
	if !ok {
		return chat.RunRead{Result: c.refuse(ctx, "read_run", at, chat.NotShown)}
	}
	me, err := c.self(ctx)
	if err == nil {
		out.Run, err = c.readRun(ctx, call.Run)
	}
	if err == nil {
		out.Place = chat.Place{Service: service, Workspace: me.TeamID, Channel: ch.Channel}
		if asked, ok := placeOf(out.Run.Thread); ok && asked.channel == ch.Channel {
			out.Place.Thread, out.Asker = asked.ts, asked.by
		}
	}
	out.Result = c.ended(ctx, "read_run", at, err, false)
	return out
}

func (c *Chat) Requests(ctx context.Context, call chat.RequestsCall) (out chat.Requests) {
	at, namespaces := spotOf(call.Place, ""), c.config.namespaces(call.Place.HomeChannel())
	_, out.Agent = c.config.agent(call.Place.HomeChannel())
	if len(namespaces) == 0 && !out.Agent {
		out.Result = c.refuse(ctx, "requests", at, chat.NotShown)
		return out
	}
	if r, ok := c.serves(ctx, "requests", at, call.Place); !ok {
		return chat.Requests{Result: r}
	}
	person, ok := c.whoIn(ctx, call.Place, call.Person)
	if !ok {
		out.Result = c.refuse(ctx, "requests", at, chat.Unmapped)
		return out
	}
	for _, namespace := range namespaces {
		items, err := c.inbox.requests(ctx, namespace, person)
		if err != nil {
			return chat.Requests{Result: c.ended(ctx, "requests", at, err, false), Agent: out.Agent}
		}
		for _, item := range items {
			if c.config.shows(call.Place.HomeChannel(), namespace, item.Workflow) {
				out.Requests = append(out.Requests, chat.Request{Namespace: namespace, RequestItem: item})
			}
		}
	}
	out.Outcome = chat.Done
	return out
}

func (c *Chat) StartRun(ctx context.Context, call chat.StartCall) (out chat.Started) {
	at := spotOf(call.Place, "")
	if r, ok := c.serves(ctx, "start_run", at, call.Place); !ok {
		return chat.Started{Result: r}
	}
	person, ok := c.whoIn(ctx, call.Place, call.Person)
	switch {
	case !ok:
		return chat.Started{Result: c.refuse(ctx, "start_run", at, chat.Unmapped)}
	case !c.config.shows(call.Place.HomeChannel(), call.Namespace, call.Workflow):
		return chat.Started{Result: c.refuse(ctx, "start_run", at, chat.NotShown)}
	}
	r := request{Namespace: call.Namespace, Workflow: call.Workflow, Version: call.Version, Input: call.Input, Key: at.channel + "/" + call.Message}
	// The place names the work by what was asked, and not by what the thread said, which a repeat of the call reads again.
	about := r.about()
	if call.ThreadInput != "" {
		readCtx, stop := context.WithTimeout(ctx, slackWithin)
		talk, err := c.talkOf(readCtx, call.Place, call.Message, call.ThreadInput, call.Input, call.Until)
		stop()
		if errors.Is(err, errNoRoom) {
			c.logger.InfoContext(ctx, "a thread's call", "call", "start_run", "channel", at.channel, "thread", at.ts, "outcome", chat.Refused, "reason", chat.TooLarge)
			return chat.Started{Outcome: chat.Refused, Reason: chat.TooLarge, Why: noRoomWhy}
		}
		if err != nil {
			return c.unread(ctx, at, err, call.Again)
		}
		r.Input = map[string]any{}
		maps.Copy(r.Input, call.Input)
		r.Input[call.ThreadInput] = talk
	}
	var err error
	out.Run, err = c.inbox.start(ctx, r, place{channel: at.channel, ts: cmp.Or(at.ts, call.Message), after: call.Message, about: about, by: call.Person}, person)
	out.Result = c.ended(ctx, "start_run", at, err, true)
	if e, ok := errors.AsType[*inboxError](err); ok && out.Outcome == chat.Refused {
		out.Why = e.message
	}
	return out
}

// What the person hears after "I can't start that:" when a run that needs what the thread said can't start.
const (
	unreadWhy   = "I couldn't read this thread, so I started nothing. Ask again in a minute"
	noAccessWhy = "I can't read this thread, so I started nothing. Ask an operator to check my access to this channel"
	noRoomWhy   = "there is no room left for this message beside the rest of the run's input, so I started nothing. Write less after the phrase, or ask an operator to shorten the phrase's input"
)

// errNotShownYet is a message that the thread's read doesn't show yet.
var errNotShownYet = errors.New("slack doesn't show the message yet")

// errNoRoom is a message that doesn't fit into the run's input beside the rest of it.
var errNoRoom = errors.New("the message doesn't fit the run's input")

// unread answers a start whose thread couldn't be read. The first try sent nothing to the server, so the person hears
// at once that nothing started. A later try follows one that may have started the run and lost its answer, so it
// answers Later and the thread goes on as for any start that nobody is sure of (TestARunThatCannotReadItsThread).
func (c *Chat) unread(ctx context.Context, at spot, err error, again bool) chat.Started {
	read := c.ended(ctx, "start_run", at, err, false)
	switch {
	case again && read.Outcome == chat.Refused:
		return chat.Started{Outcome: chat.Later, Reason: chat.Unreadable}
	case again:
		return chat.Started{Result: read}
	case read.Outcome == chat.Refused:
		return chat.Started{Outcome: chat.Refused, Reason: chat.Unreadable, Why: noAccessWhy}
	}
	return chat.Started{Outcome: chat.Refused, Reason: chat.Unreadable, Why: unreadWhy}
}

// talkOf is what the thread says of the message that asks for a run, sized to fit beside input under key. It fails
// when the thread can't be read, so that no run starts without it (TestARunThatCannotReadItsThread).
func (c *Chat) talkOf(ctx context.Context, at chat.Place, message, key string, input map[string]any, until time.Time) (*engine.TurnContext, error) {
	in := spotOf(at, "")
	var thread []slack.Message
	var err error
	if in.ts == "" {
		thread, err = c.readAround(ctx, in.channel, "", message, 1)
	} else {
		thread, err = c.readAround(ctx, in.channel, in.ts, message, 999)
	}
	if err != nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.context.error", causeOf(err)))
		return nil, err
	}
	i := slices.IndexFunc(thread, func(m slack.Message) bool { return m.Timestamp == message })
	if i < 0 {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.context.error", "not_shown"))
		return nil, errNotShownYet
	}
	encoded, _ := json.Marshal(input)
	around, _, _, err := c.around(ctx, at.Workspace, in, thread[i].Msg, thread, nil, aimed{size: min(engine.MaxContextSize, max(inbox.MaxStartInput-len(encoded)-len(key)-8, 1)), forRun: true, until: until})
	if err != nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.context.error", causeOf(err)))
		return nil, err
	}
	if !slices.ContainsFunc(around.Messages, func(m engine.ContextMessage) bool { return m.At.Equal(around.At) }) {
		return nil, errNoRoom
	}
	return around.Talk(), nil
}

// contextOf is what the thread says around the message with the ID message, whose text gets names in place of
// mentions of those who wrote there. When Slack doesn't show that message yet, or shows nothing, it is text alone.
func (c *Chat) contextOf(ctx context.Context, at chat.Place, message, text string, requests []string) (named string, around *engine.MessageContext, elsewhere bool, err error) {
	in := spotOf(at, "")
	thread, unread := c.readAround(ctx, in.channel, in.ts, message, 999)
	msg := slack.Msg{Timestamp: message, ThreadTimestamp: in.ts, Text: escape(text)}
	if i := slices.IndexFunc(thread, func(m slack.Message) bool { return m.Timestamp == message }); i >= 0 {
		msg = thread[i].Msg
	}
	around, known, elsewhere, err := c.around(ctx, at.Workspace, in, msg, thread, unread, aimed{requests: requests})
	return withNames(text, func(user string) string { return known[user].user }), around, elsewhere, err
}

func (c *Chat) MessageRun(ctx context.Context, call chat.RunMessageCall) (out chat.RunMessaged) {
	at := spotOf(call.Place, call.Run)
	if r, ok := c.serves(ctx, "message_run", at, call.Place); !ok {
		return chat.RunMessaged{Result: r}
	}
	person, ok := c.whoIn(ctx, call.Place, call.Person)
	if !ok {
		return chat.RunMessaged{Result: c.refuse(ctx, "message_run", at, chat.Unmapped)}
	}
	body := map[string]any{"text": call.Text, "id": at.channel + "/" + call.Message, "answer": call.Answer, "place": call.Place}
	if call.Context {
		text, around, _, err := c.contextOf(ctx, call.Place, call.Message, call.Text, nil)
		if err != nil {
			return chat.RunMessaged{Result: c.ended(ctx, "message_run", at, err, false)}
		}
		around.HowToStop = howToStop
		body["text"], body["context"] = text, around
	}
	err := c.inbox.call(ctx, http.MethodPost, runPath(call.Run)+"/messages", person, body, &out.Sent)
	out.Result = c.ended(ctx, "message_run", at, err, true)
	return out
}

func (c *Chat) InterruptRun(ctx context.Context, call chat.InterruptCall) chat.Result {
	at := spotOf(call.Place, call.Run)
	if r, ok := c.serves(ctx, "interrupt_run", at, call.Place); !ok {
		return r
	}
	person, ok := c.whoIn(ctx, call.Place, call.Person)
	if !ok {
		return c.refuse(ctx, "interrupt_run", at, chat.Unmapped)
	}
	err := c.inbox.call(ctx, http.MethodPost, runPath(call.Run)+"/interrupt", person, map[string]any{"message": call.Message}, nil)
	return c.ended(ctx, "interrupt_run", at, err, true)
}

func (c *Chat) MessageAgent(ctx context.Context, call chat.AgentMessageCall) (out chat.AgentMessaged) {
	at := spotOf(call.Place, "")
	agent, ok := c.config.agent(call.Place.HomeChannel())
	if !ok {
		return chat.AgentMessaged{Result: c.refuse(ctx, "message_agent", at, chat.NoAgent)}
	}
	if r, ok := c.serves(ctx, "message_agent", at, call.Place); !ok {
		return chat.AgentMessaged{Result: r}
	}
	person, ok := c.whoIn(ctx, call.Place, call.Person)
	if !ok {
		return chat.AgentMessaged{Result: c.refuse(ctx, "message_agent", at, chat.Unmapped)}
	}
	body := map[string]any{"text": call.Text, "id": at.channel + "/" + call.Message, "place": call.Place}
	if out.Alone = agent.Context == contextNone; !out.Alone {
		var err error
		body["text"], body["context"], out.Elsewhere, err = c.contextOf(ctx, call.Place, call.Message, call.Text, call.Requests)
		if err != nil {
			return chat.AgentMessaged{Result: c.ended(ctx, "message_agent", at, err, false)}
		}
	}
	var sent struct{ Turn int }
	err := c.inbox.call(ctx, http.MethodPost, agent.talk(at)+"/messages", person, body, &sent)
	out.Turn, out.Result = sent.Turn, c.ended(ctx, "message_agent", at, err, true)
	return out
}

// talk is the inbox's path of a's conversation in at.
func (a Agent) talk(at spot) string {
	return a.path() + "/" + url.PathEscape(talkKey(at.channel, at.ts))
}

func (c *Chat) ReadTurns(ctx context.Context, call chat.TurnsCall) (out chat.Turns) {
	at := spotOf(call.Place, call.Run)
	path := runPath(call.Run) + "/messages"
	if call.Run == "" {
		agent, ok := c.config.agent(call.Place.HomeChannel())
		if !ok {
			return chat.Turns{Result: c.refuse(ctx, "read_turns", at, chat.NoAgent)}
		}
		path = agent.talk(at)
	}
	if r, ok := c.serves(ctx, "read_turns", at, call.Place); !ok {
		return chat.Turns{Result: r}
	}
	person, ok := c.whoIn(ctx, call.Place, call.Person)
	if !ok {
		return chat.Turns{Result: c.refuse(ctx, "read_turns", at, chat.Unmapped)}
	}
	err := c.inbox.call(ctx, http.MethodGet, fmt.Sprintf("%s?after=%d", path, call.After), person, nil, &out.Conversation)
	out.Result = c.ended(ctx, "read_turns", at, err, false)
	return out
}
