package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/apimachinery/pkg/util/cache"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// Bridge takes what people do in Slack to the server, which keeps the threads, and answers /kw. Its handlers take
// events from any transport, which acknowledges each event to Slack before it hands it over.
type Bridge struct {
	*apis
	// gaps wakes findMissed.
	gaps wake
	// incoming are Slack's requests in webhook mode, which Run handles.
	incoming chan delivery
	// lookEvery is how often a bridge in webhook mode has the threads look for missed messages without a reason.
	lookEvery time.Duration
	// retryLook is when a retry of Slack last started a look for missed messages, in Unix seconds.
	retryLook atomic.Int64
}

// apis are Slack and the inbox, with nothing that a restart would miss.
type apis struct {
	slack  *slack.Client
	inbox  *Inbox
	config Config
	logger *slog.Logger
	// known has a lookup for each Slack account.
	// shortcut: an entry stays for the life of the process, one for each account that did something. Evict
	// old ones if a bridge ever serves more accounts than fit in memory.
	known sync.Map
	// noGrant keeps unasked's log line to one in a process.
	noGrant sync.Once
	// me is the bridge's own bot, once Slack has named it.
	me atomic.Pointer[slack.AuthTestResponse]

	readMu sync.Mutex
	// readWait is when the bridge may read a thread for a workflow or as context again, after Slack asked it to wait.
	readWait time.Time
	// suspended has a *rate.Sometimes for each Slack user who heard refusedNote.
	suspended sync.Map
	// notOurs holds the channels that the config doesn't name and that the server said are nobody's, so that Deliver
	// sends no more of their events for notOursFor (TestAnUnlistedChannelCostsOneCallInAWhile).
	notOurs *cache.LRUExpireCache
	addressTries
}

// spot is a thread in Slack, or a channel when ts is "", and the run that a post there is about.
type spot struct{ run, channel, ts string }

// New returns a bridge.
func New(api *slack.Client, ib *Inbox, config Config, logger *slog.Logger) *Bridge {
	return &Bridge{apis: &apis{slack: api, inbox: ib, config: config, logger: logger, notOurs: cache.NewLRUExpireCache(maxNotOurs), tried: cache.NewLRUExpireCache(maxTried)}, gaps: make(wake, 1), incoming: make(chan delivery), lookEvery: time.Hour}
}

// self is the bridge's own bot.
func (b *apis) self(ctx context.Context) (*slack.AuthTestResponse, error) {
	if me := b.me.Load(); me != nil {
		return me, nil
	}
	me, err := b.slack.AuthTestContext(ctx)
	if err == nil {
		b.me.Store(me)
	}
	return me, err
}

// metaType is the event type of the metadata on each message the bridge posts to a thread.
// The metadata names the run and the message's key in thread.posted.
const metaType = "kworkflow_post"

func meta(run string, p threadPost) slack.MsgOption {
	payload := map[string]any{"run": run, "key": p.key}
	p.marks.put(payload)
	if len(p.replies) > 0 {
		var ts []string
		for _, r := range p.replies {
			ts = append(ts, r.ts)
		}
		payload["replies"] = ts
	}
	return slack.MsgOptionMetadata(slack.SlackMetadata{EventType: metaType, EventPayload: payload})
}

// ours returns the run, key and task title in msg's metadata, or empty strings when another
// app or a person posted msg, or before self has the bridge's bot.
func (b *apis) ours(msg slack.Message) (run, key, title string) {
	if me := b.me.Load(); me == nil || msg.BotID == "" || msg.BotID != me.BotID || msg.Metadata.EventType != metaType {
		return "", "", ""
	}
	run, _ = msg.Metadata.EventPayload["run"].(string)
	key, _ = msg.Metadata.EventPayload["key"].(string)
	title, _ = msg.Metadata.EventPayload["title"].(string)
	return run, key, title
}

// repliesTo are the replies that msg, a post of the bridge, answers.
func repliesTo(msg slack.Message) []reply {
	answers, _ := msg.Metadata.EventPayload["replies"].([]any)
	var replies []reply
	for _, ts := range answers {
		replies = append(replies, reply{ts: fmt.Sprint(ts)})
	}
	return replies
}

// errNoMetadata means the bridge can't tell what a thread already has.
var errNoMetadata = errors.New("slack returned the bridge's own message without its metadata, which can mean the app lacks the metadata.message:read scope")

// threadRead is what Slack has of a thread. root is its first message, or nil when Slack no
// longer has it. ours are the messages the bridge posted.
type threadRead struct {
	root      *slack.Message
	all, ours []slack.Message
}

// readThread reads the thread at ts in channel. It returns what it read along with
// errNoMetadata.
func (b *apis) readThread(ctx context.Context, channel, ts string) (read threadRead, err error) {
	me, err := b.self(ctx)
	if err != nil {
		return threadRead{}, err
	}
	var bare error
	for cursor := ""; ; {
		msgs, next, err := b.page(ctx, spot{channel: channel, ts: ts}, "", cursor)
		if err != nil {
			return threadRead{}, err
		}
		read.all = append(read.all, msgs...)
		for _, msg := range msgs {
			// Slack shows a deleted message that has replies as a tombstone.
			if msg.Timestamp == ts && msg.SubType != removed {
				read.root = &msg
			}
			if msg.BotID == "" || msg.BotID != me.BotID {
				continue
			}
			if msg.Metadata.EventType != metaType {
				bare = errNoMetadata
			}
			read.ours = append(read.ours, msg)
		}
		if cursor = next; cursor == "" {
			return read, bare
		}
	}
}

// removed is the subtype of a tombstone.
const removed = "tombstone"

// page is a page of the messages in at, oldest first: a thread's, or a channel's. next is the cursor of the page
// after it, or "". A channel's cursor is the time of the newest message so far, because Slack answers the page
// nearest to oldest, newest first inside it (TestAChannelReadsInOrder).
func (b *apis) page(ctx context.Context, at spot, oldest, cursor string) (msgs []slack.Message, next string, err error) {
	if at.ts == "" {
		// With 0 or none, Slack would begin at the newest message.
		after := cmp.Or(cursor, oldest, "0.000001")
		res, err := b.slack.GetConversationHistoryContext(ctx, &slack.GetConversationHistoryParameters{ChannelID: at.channel, Oldest: after, Limit: 999, IncludeAllMetadata: true})
		if err != nil || len(res.Messages) == 0 {
			return nil, "", err
		}
		slices.Reverse(res.Messages)
		if res.HasMore {
			next = res.Messages[len(res.Messages)-1].Timestamp
		}
		return res.Messages, next, nil
	}
	msgs, more, next, err := b.slack.GetConversationRepliesContext(ctx, &slack.GetConversationRepliesParameters{ChannelID: at.channel, Timestamp: at.ts, Oldest: oldest, Cursor: cursor, Limit: 1000, IncludeAllMetadata: true})
	if !more {
		next = ""
	}
	return msgs, next, err
}

const closedKey = "closed"

// permalink is the link to the message at ts in a thread, once b.me is known.
func (b *apis) permalink(channel, thread, ts string) string {
	return fmt.Sprintf("%sarchives/%s/p%s?thread_ts=%s&cid=%s", b.me.Load().URL, channel, strings.ReplaceAll(ts, ".", ""), thread, channel)
}

// channelLink leads to a channel.
func (b *apis) channelLink(channel string) string { return b.me.Load().URL + "archives/" + channel }

func bold(text string) string { return "*" + escape(text) + "*" }

// noPreviews keeps Slack from fetching a URL in a post's text or blocks to show a preview.
// An agent can put data in the URL.
var noPreviews = slack.MsgOptionCompose(slack.MsgOptionDisableLinkUnfurl(), slack.MsgOptionDisableMediaUnfurl())

// mrkdwn is text for a block. Slack doesn't look in it for names such as @channel.
func mrkdwn(text string) *slack.TextBlockObject {
	return slack.NewTextBlockObject(slack.MarkdownType, text, false, true)
}

// threadPost is a message for a thread, under its key in thread.posted. A task's has its
// title. blocks show in place of text, and plain when Slack refuses those. alone is the text to
// show without blocks, when it differs from text. asTyped says that Slack formats nothing in the
// text. replies are those it answers. shown is a digest of a post that changes. The first message's
// metadata holds it, so a restarted bridge knows whether Slack has the latest one. since is its
// thread's. says holds what the post tells of the run besides its key, so that no later post tells it
// again.
type threadPost struct {
	key, text     string
	alone         string
	asTyped       bool
	blocks, plain []slack.Block
	replies       []reply
	// needsBlocks is for a post that is no use without its buttons.
	needsBlocks bool
	// marks go into the metadata of a chat.Post's message.
	marks *marks
}

const answerInInbox = "Answer this in the inbox."

// options are p for Slack, with blocks or with its text alone.
func (p threadPost) options(blocks []slack.Block) []slack.MsgOption {
	text := p.text
	if len(blocks) == 0 {
		text = cmp.Or(p.alone, text)
	}
	opts := []slack.MsgOption{slack.MsgOptionText(text, false)}
	if len(blocks) > 0 {
		opts = append(opts, slack.MsgOptionBlocks(blocks...))
	}
	if p.asTyped {
		opts = append(opts, slack.MsgOptionDisableMarkdown())
	}
	return opts
}

// show makes call with p's blocks. When Slack refuses what they hold, it makes call with the plain
// ones, and then with none, as TestAPostWhoseBlocksSlackRefuses shows. It leaves any other error to
// the next try, because text alone wouldn't help, or because Slack may have stored the post and would
// show it twice (TestWhatSlacksAnswersMean). It returns the blocks that Slack took.
func (b *apis) show(ctx context.Context, at spot, p threadPost, call func(blocks []slack.Block) error) (blocks []slack.Block, err error) {
	forms := slices.DeleteFunc([][]slack.Block{p.blocks, p.plain}, func(blocks []slack.Block) bool { return len(blocks) == 0 })
	var refusal error
	if !p.needsBlocks {
		forms = append(forms, nil)
	}
	for _, blocks = range forms {
		if err = call(blocks); !refusesContent(err) {
			break
		}
		refusal = err
	}
	if err == nil && refusal != nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("slack.plain_text", causeOf(refusal)))
		b.logger.WarnContext(ctx, "post without formatting", "run", at.run, "channel", at.channel, "thread", at.ts, "key", p.key, "error", refusal)
	}
	return blocks, err
}

// unsureCodes are Slack's errors that leave open whether it did what a call asked for.
var unsureCodes = []string{"internal_error", "fatal_error", "service_unavailable"}

// contentRefusals are Slack's errors about what a message holds. blocks.validate, which checks blocks
// without posting them, answers invalid_arguments when it can't read them.
var contentRefusals = []string{"invalid_blocks", "invalid_blocks_format", "msg_blocks_too_long", "msg_too_long", "block_mismatch", "invalid_arguments"}

func refusesContent(err error) bool {
	e, ok := errors.AsType[slack.SlackErrorResponse](err)
	return ok && slices.Contains(contentRefusals, e.Err)
}

// sendAs posts p at at with blocks, and returns the message's timestamp.
func (b *apis) sendAs(ctx context.Context, at spot, p threadPost, blocks []slack.Block) (string, error) {
	ctx, span := start(ctx, "slack post", append(at.attributes(), attribute.String("slack.post", p.key))...)
	defer span.End()
	if kind, task, _ := strings.Cut(p.key, "/"); kind == "task" || kind == "answer" {
		span.SetAttributes(attribute.String("kworkflow.task", task))
	}
	opts := append(p.options(blocks), meta(at.run, p), noPreviews)
	if at.ts != "" {
		opts = append(opts, slack.MsgOptionTS(at.ts))
	}
	_, ts, err := b.slack.PostMessageContext(ctx, at.channel, opts...)
	if err = called(span, err); err != nil {
		return "", err
	}
	span.SetAttributes(attribute.String("slack.message", ts), attribute.String("slack.thread", cmp.Or(at.ts, ts)))
	return ts, nil
}

// splitNote splits the text of a post that says how a task ended into the task's title and the note.
func splitNote(text string) (title, note string) {
	if title, note, ok := strings.Cut(text, "\n"); ok {
		return title, note
	}
	return "", text
}

func (b *apis) updateAs(ctx context.Context, at spot, ts string, p threadPost, blocks []slack.Block) error {
	ctx, span := start(ctx, "slack update", append(at.attributes(), attribute.String("slack.post", p.key), attribute.String("slack.message", ts))...)
	defer span.End()
	if task, ok := strings.CutPrefix(p.key, "answer/"); ok {
		span.SetAttributes(attribute.String("kworkflow.task", task))
	}
	// Without parse, an update makes links of the names in the text, which a post doesn't.
	opts := append(p.options(blocks), meta(at.run, p), slack.MsgOptionParse(false))
	_, _, _, err := b.slack.UpdateMessageContext(ctx, at.channel, ts, opts...) //nolint:dogsled // slack-go returns three values the bridge knows
	return called(span, err)
}

// answer is a /v1/tasks/respond body. Each button carries one as its value.
type answer struct {
	ID       string     `json:"id"`
	Approved bool       `json:"approved"`
	Answers  [][]string `json:"answers,omitempty"`
}

// answerAction starts the action ID of a button that answers a task.
const answerAction = "answer-"

// maxButtons is Block Kit's limit on elements in an actions block, and maxValue its limit
// on a button's value.
const (
	maxButtons = 25
	maxValue   = 2000
	maxText    = 3000
	maxLabel   = 75
)

// threadOf is the timestamp of the first message in msg's thread. An edit is in the thread of
// the message it changes, and so is a deletion.
func threadOf(msg *slackevents.MessageEvent) string {
	switch msg.SubType {
	case slack.MsgSubTypeMessageChanged:
		return cmp.Or(msg.Message.ThreadTimestamp, msg.Message.Timestamp)
	case slack.MsgSubTypeMessageDeleted:
		if msg.PreviousMessage != nil {
			return cmp.Or(msg.PreviousMessage.ThreadTimestamp, msg.DeletedTimeStamp)
		}
		return msg.DeletedTimeStamp
	}
	return cmp.Or(msg.ThreadTimeStamp, msg.TimeStamp)
}

// byPerson says whether a person wrote a message with these fields. A reply also sent to the
// channel, or one with a file, is still a reply. Other subtypes are edits, deletions and
// messages from bots.
func byPerson(botID, user, subtype string) bool {
	return botID == "" && user != "" && slices.Contains([]string{"", slack.MsgSubTypeThreadBroadcast, slack.MsgSubTypeFileShare}, subtype)
}

// answerUnconfirmed tells a person the inbox failed before it said whether it took their answer.
const answerUnconfirmed = "I don't know whether your answer went through. You can answer the same way again. It counts once."

const runUnmapped = "I can't match your Slack account to a kworkflow user, so I can't act for you. Ask an operator for a Person record with your Slack account. `/kw whoami` shows the account to give them."

// whoami says whom the inbox takes the Slack user of team for, from an answer that it gives now.
func (b *Bridge) whoami(ctx context.Context, team, user string) (string, []slack.Block, error) {
	who, err := b.inbox.ask(ctx, account(team+"/"+user))
	switch {
	case err == nil && who.Source == inbox.SourceRecord:
		said := "You are in no group."
		if len(who.Groups) > 0 {
			said = "You are in these groups: " + strings.Join(who.Groups, ", ") + "."
		}
		var accounts []string
		for _, system := range slices.Sorted(maps.Keys(who.Accounts)) {
			label := cmp.Or(map[string]string{engine.GitHubIDAccount: "GitHub user ID", service: "Slack"}[system], system)
			accounts = append(accounts, label+" "+who.Accounts[system])
		}
		if len(accounts) > 0 {
			said += " Your accounts: " + strings.Join(accounts, ", ") + "."
		}
		return fmt.Sprintf("You are *%s* in kworkflow. %s I know this from your Person record.", escape(who.User), escape(said)), nil, nil
	case reasonOf(err) == inbox.NoRecord:
		line := fmt.Sprintf("`- {system: %s, id: %s/%s}`", service, team, user)
		today := "I don't know you yet. Ask an operator to add this line to the accounts of your Person record:\n" + line
		if said, blocks := b.unknown(ctx, team, user, today); said != today {
			if len(blocks) > 0 {
				// A link may not help, for instance when the addresses differ, so the operator's line stands under the button.
				more := "If the button doesn't help, an operator can add this line to your Person record:\n" + line
				said, blocks = said+"\n"+more, append(blocks, slack.NewSectionBlock(mrkdwn(more), nil, nil))
			}
			return said, blocks, nil
		}
		return today, nil, err
	case accountNote(err) != "":
		return accountNote(err), nil, err
	case noAnswer(err):
		return "I can't tell right now, because kworkflow doesn't answer me. Try again in a minute.", nil, err
	case err == nil:
		return "I can't tell what kworkflow knows about you. Ask an operator whether the server is as new as I am.", nil, nil
	}
	return "I'm not allowed to look you up. Ask an operator to check my access to kworkflow.", nil, err
}

// clickedAt is where the button of cb is: its message, and the thread of that.
func clickedAt(cb slack.InteractionCallback) (message, channel, thread string) {
	message = cmp.Or(cb.Container.MessageTs, cb.Message.Timestamp)
	return message, cmp.Or(cb.Container.ChannelID, cb.Channel.ID), cmp.Or(cb.Container.ThreadTs, cb.Message.ThreadTimestamp, message)
}

// respond has the inbox take a from person, who clicked in at as user, and tells them when it doesn't.
func (b *apis) respond(ctx context.Context, at spot, user string, person account, a answer) (decision engine.Decision, ok bool) {
	err := b.inbox.call(ctx, http.MethodPost, "/v1/tasks/respond", person, a, &decision)
	switch {
	case err == nil:
		return decision, true
	case unconfirmedBy(err):
		conclude(ctx, unconfirmed, causeOf(err))
		b.logger.ErrorContext(ctx, "answer a task", "user", user, "task", a.ID, "error", err)
		b.tell(ctx, at.channel, at.ts, user, answerUnconfirmed)
	default:
		b.refusedBy(ctx, "answer a task", user, err)
		b.tell(ctx, at.channel, at.ts, user, refusal("I couldn't take your answer", err))
	}
	return decision, false
}

// HandleCommand runs /kw: runs lists the caller's runs, and start starts one.
func (b *Bridge) HandleCommand(ctx context.Context, cmd slack.SlashCommand) {
	ctx, span := start(ctx, "slack command", attribute.String("slack.channel", cmd.ChannelID))
	defer span.End()
	reply := func(text string, blocks ...slack.Block) {
		ctx, post := start(ctx, "slack command reply")
		defer post.End()
		msg := &slack.WebhookMessage{Text: text, ResponseType: slack.ResponseTypeEphemeral, UnfurlLinks: new(bool), UnfurlMedia: new(bool)}
		if len(blocks) > 0 {
			msg.Blocks = &slack.Blocks{BlockSet: blocks}
		}
		if err := slack.PostWebhookCustomHTTPContext(ctx, cmd.ResponseURL, webhook, msg); err != nil {
			err = withoutURL(err)
			b.logger.ErrorContext(ctx, "answer a command", "command", cmd.Command, "error", err)
			fail(post, causeOf(err))
			fail(span, causeOf(err))
			b.giveUp(ctx, lostPrivate, causeOf(err), attribute.String("slack.channel", cmd.ChannelID))
		}
	}
	verb, rest, _ := strings.Cut(strings.TrimSpace(cmd.Text), " ")
	if verb != "runs" && verb != "start" && verb != "whoami" {
		conclude(ctx, refused, "usage")
		reply(fmt.Sprintf("Usage: `%[1]s runs`, `%[1]s whoami`, or `%[1]s start <namespace>/<workflow> [JSON input]`.", cmd.Command))
		return
	}
	span.SetAttributes(attribute.String("slack.command", verb))
	if verb == "whoami" {
		text, blocks, err := b.whoami(ctx, cmd.TeamID, cmd.UserID)
		conclude(ctx, outcomeOf(err), causeOf(err))
		reply(text, blocks...)
		return
	}
	person, ok := b.who(ctx, cmd.TeamID, cmd.UserID)
	if !ok {
		conclude(ctx, unmapped, "")
		text, blocks := b.unknown(ctx, cmd.TeamID, cmd.UserID, runUnmapped)
		reply(text, blocks...)
		return
	}
	if verb == "runs" {
		var list struct {
			Runs      []inbox.RunItem
			Truncated bool
		}
		if err := b.inbox.call(ctx, http.MethodGet, "/v1/runs", person, nil, &list); err != nil {
			conclude(ctx, outcomeOf(err), causeOf(err))
			reply(refusal("The inbox didn't list your runs", err))
			return
		}
		var runs, called []inbox.RunItem
		for _, r := range list.Runs {
			if r.Parent == "" {
				runs = append(runs, r)
			} else {
				called = append(called, r)
			}
		}
		atLeast, orMore := "", ""
		if list.Truncated {
			atLeast, orMore = "At least ", " or more"
		}
		title := fmt.Sprintf("%s%d runs, newest first", atLeast, len(list.Runs))
		if len(called) > 0 {
			title += fmt.Sprintf(", with the %d%s that another run called at the end", len(called), orMore)
		}
		lines := []string{title + ":"}
		runs = append(runs, called...)
		for _, r := range runs[:min(len(runs), 20)] {
			lines = append(lines, fmt.Sprintf("`%s` %s, started %s", escape(r.ID), strings.ToLower(string(r.Status)), r.Start))
		}
		conclude(ctx, accepted, "")
		reply(strings.Join(lines, "\n"))
		return
	}
	target, input, _ := strings.Cut(strings.TrimSpace(rest), " ")
	ns, workflow, ok := strings.Cut(target, "/")
	// A name of dots would leave the path; Kubernetes names have letters or digits.
	if !ok || strings.Contains(workflow, "/") || strings.Trim(ns, ".") == "" || strings.Trim(workflow, ".") == "" {
		conclude(ctx, refused, "usage")
		reply(fmt.Sprintf("Usage: `%s start <namespace>/<workflow> [JSON input]`.", cmd.Command))
		return
	}
	// A retry with the same trigger ID starts no second run, as TestACommandStartsOneRun shows.
	body := map[string]any{"input": map[string]any{}, "id": cmd.TriggerID}
	if input = strings.TrimSpace(unescape(input)); input != "" {
		var in map[string]any
		if err := json.Unmarshal([]byte(input), &in); err != nil {
			conclude(ctx, refused, "invalid_input")
			reply("The input must be one JSON object.")
			return
		}
		body["input"] = in
	}
	var started inbox.Started
	if err := b.inbox.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(ns)+"/"+url.PathEscape(workflow), person, body, &started); err != nil {
		conclude(ctx, outcomeOf(err), causeOf(err))
		reply(refusal("The inbox didn't start the run", err))
		return
	}
	span.SetAttributes(attribute.String("kworkflow.run", started.ID))
	if started.AlreadyOpen {
		conclude(ctx, refused, "already_open")
		reply(b.alreadyOpen(ctx, started.ID))
		return
	}
	conclude(ctx, accepted, "")
	reply(fmt.Sprintf("Started run `%s`.%s", escape(started.ID), quietStart[started.Place]))
}

// quietStart tells who started a run why it has no thread yet.
var quietStart = map[ir.Place]string{
	ir.PlaceWhenNeeded: " It gets a thread only if it needs a person or fails.",
	ir.PlaceNone:       " It gets no thread. If it needs a person, the task is in the inbox.",
}

// refusedBy records that the inbox refused what user asked for, or failed.
func (b *apis) refusedBy(ctx context.Context, action, user string, err error) {
	conclude(ctx, outcomeOf(err), causeOf(err))
	b.logger.InfoContext(ctx, "the inbox refused", "action", action, "user", user, "error", err)
}

func refusal(what string, err error) string {
	if note := accountNote(err); note != "" {
		return note
	}
	if ie, ok := errors.AsType[*inboxError](err); ok && ie.status < 500 && ie.message != "" {
		if strings.HasSuffix(ie.message, ".") {
			return escape(ie.message)
		}
		return what + ": " + escape(ie.message) + "."
	}
	return what + ". Try again later."
}

// tell posts text that only user sees, in the thread, or in the channel when thread is
// empty. It tries once.
func (b *apis) tell(ctx context.Context, channel, thread, user, text string, blocks ...slack.Block) {
	err := b.tellWith(ctx, channel, thread, user, withBlocks(text, blocks)...)
	// A bridge that stops gives nothing up (TestABridgeThatStopsDuringAClick).
	if err != nil && !errors.Is(ctx.Err(), context.Canceled) {
		b.giveUp(ctx, lostPrivate, causeOf(err), inThread(channel, thread)...)
	}
}

func (b *apis) tellWith(ctx context.Context, channel, thread, user string, opts ...slack.MsgOption) error {
	opts = append(slices.Clone(opts), noPreviews)
	if thread != "" {
		opts = append(opts, slack.MsgOptionTS(thread))
	}
	_, err := b.slack.PostEphemeralContext(ctx, channel, user, opts...)
	if err != nil {
		b.logger.ErrorContext(ctx, "post to a person", "channel", channel, "cause", causeOf(err))
		fail(trace.SpanFromContext(ctx), causeOf(err))
	}
	return err
}

// runPath is the inbox path of run, whose ID starts with run/.
func runPath(run string) string { return "/v1/runs/" + strings.TrimPrefix(run, "run/") }

// notCode stands after the first colon of what would be the code of an emoji. It has no width.
const notCode = "\u200b"

// emojiName says whether Slack can have an emoji with name. Between the numbers of a time it has none.
func emojiName(name string) bool {
	other := func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !strings.ContainsRune("_+'-", r)
	}
	return strings.Trim(name, "0123456789") != "" && !strings.ContainsFunc(name, other) || name == "100" || name == "1234"
}

var entities = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// escape keeps text from a run, such as a title an agent wrote, from mentioning anyone or
// linking anywhere in Slack's mrkdwn, and from showing an emoji that looks like a mark
// (TestNobodyElseShowsAMark). It leaves URLs whole.
func escape(text string) string {
	parts := strings.Split(text, ":")
	inURL := false
	for i := 1; i < len(parts); i++ {
		switch p := parts[i]; {
		case strings.ContainsAny(p, " \t\n"):
			inURL = false
		case strings.HasPrefix(p, "//") && (strings.HasSuffix(parts[i-1], "http") || strings.HasSuffix(parts[i-1], "https")):
			inURL = true
		case !inURL && i < len(parts)-1 && emojiName(p):
			parts[i] = notCode + p
		}
	}
	return entities.Replace(strings.Join(parts, ":"))
}

var unescape = strings.NewReplacer("&amp;", "&", "&lt;", "<", "&gt;", ">", ":"+notCode, ":").Replace

func truncate(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}
