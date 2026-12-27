package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/phrase"
)

// place is where a person asked for a run. The thread is the run's from the message or the click
// at after on, and what was said before isn't for the run. about is the request's. after and about
// are "" for a thread that the bridge opened.
type place struct{ channel, ts, after, about string }

// String names p for the inbox, which gives it back with the run.
func (p place) String() string { return strings.Join([]string{p.channel, p.ts, p.after, p.about}, ":") }

func placeOf(thread string) (place, bool) {
	parts := strings.Split(thread, ":")
	if len(parts) != 4 || slices.Contains(parts, "") {
		return place{}, false
	}
	return place{parts[0], parts[1], parts[2], parts[3]}, true
}

// threadAsk is what the bridge knows about a thread that has a run, or a start that nobody
// confirmed. key is the request's that made the start, and about its work. heard holds the messages,
// as channel/ts, that the bridge has dealt with.
type threadAsk struct {
	key, about string
	heard      map[string]bool
}

// firstHeard says whether the bridge has yet to deal with message in thread, and counts it as dealt
// with from then on. An event and catchUp can each bring a message first (TestOneMessageGetsOneNote).
func (b *Bridge) firstHeard(thread, message string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	ask := b.asks[thread]
	if b.runs[thread] == "" && ask.key == "" {
		return true
	}
	first := !ask.heard[message]
	if ask.heard == nil {
		ask.heard = map[string]bool{}
		b.asks[thread] = ask
	}
	ask.heard[message] = true
	return first
}

// request is a run that a person asked for, and what the Start button of its card holds. Key names
// the message that asked, so a retry or a second click gets the same run.
type request struct {
	User      string         `json:"user"`
	Namespace string         `json:"namespace,omitempty"`
	Workflow  string         `json:"workflow,omitempty"`
	Version   string         `json:"version,omitempty"`
	Input     map[string]any `json:"input,omitempty"`
	Key       string         `json:"key,omitempty"`
}

// about names the work that r asks for, whoever asks.
func (r request) about() string {
	input, _ := json.Marshal(r.Input)
	return ids.Short(r.Namespace + "/" + r.Workflow + " " + string(input))
}

const (
	startAction  = "ask-start"
	cancelAction = "ask-cancel"
	// cardKey starts the key of an open card, and overKey that of one that is over.
	cardKey = "ask/"
	overKey = "asked/"

	starting = "is starting..."
	// maxLeft is how many characters of what a card leaves out it shows.
	maxLeft = 200

	askUnread  = "I couldn't look up what I can start, so I did nothing with your message. Send it again in a minute."
	askTooLong = "That's too long for me to show you before I start it, so I started nothing. Ask with less in it."
	askNoCard  = "Slack didn't take my question, so I started nothing. Ask again in a minute."
	// askNoButtons goes before the command that starts what the card would have.
	askNoButtons = "Slack can't show my question, so I started nothing. To start this, write "
	askNoThread  = "Slack didn't let me read this thread, so I did nothing. Try again in a minute."
	askUnsure    = "I don't know yet whether that started. If it did, its checklist shows up in your message's thread. Give it a few minutes before you ask again."
	// askWaits is for another request in the thread of one that got askUnsure.
	askWaits = "An earlier request in this thread may still be starting, so I didn't start yours. Ask outside this thread."
	askOver  = "This is already settled. To start something, ask again."
	cardOver = "This can't be started any more."
	cardGone = "The message that asked for this was changed or deleted, so I took my question back. To start something, ask again."
	askTaken = "This thread already has a run, so I started nothing. To start another, ask outside this thread."
	// askOther answers a request in a run's thread.
	askOther = "I started nothing for that, because this thread already has a run. To start something new, ask outside this thread. The run here didn't get your message. If you meant it for this run, say it in other words."
	joined   = "From here on, replies in this thread go to this run."
)

// shows says whether channel shows the runs of the Workflow namespace/name.
func (c Config) shows(channel, namespace, name string) bool {
	ch, ok := c.channel("run/" + namespace + "/" + name + "/")
	return ok && ch.Channel == channel
}

// asked starts or proposes the run that text asks for. done is false for a message that asks for
// none, when an agent can answer it instead, and phrases are then what the person can ask for.
func (b *Bridge) asked(ctx context.Context, msg *slackevents.MessageEvent, person Person, text string, agent bool) (phrases []string, done bool) {
	at := place{channel: msg.Channel, ts: cmp.Or(msg.ThreadTimeStamp, msg.TimeStamp), after: msg.TimeStamp}
	// Slack hides a private note in a thread that has no replies, so an ask outside a thread gets
	// its note in the channel.
	note := func(why string) {
		if b.firstHeard(at.channel+"/"+at.ts, msg.Channel+"/"+msg.TimeStamp) {
			b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, why)
		}
	}
	heard, err := b.match(ctx, msg.Channel, msg.TimeStamp, msg.User, person, text)
	if err != nil {
		b.logger.ErrorContext(ctx, "list requests", "channel", msg.Channel, "error", err)
		conclude(ctx, failed, causeOf(err))
		note(askUnread)
		return nil, true
	}
	refuse := func(reason, why string) {
		conclude(ctx, refused, reason)
		note(why)
	}
	attached := len(msg.Message.Files) > 0 || slices.ContainsFunc(msg.Message.Attachments, func(a slack.Attachment) bool { return a.IsShare })
	switch {
	case len(heard.fits) > 1:
		refuse("several_workflows", which(heard.fits))
	case len(heard.fits) == 1:
		f := heard.fits[0]
		switch why := elsewhere(f); {
		case why != "":
			refuse("link_elsewhere", why)
		case f.Fit == phrase.Whole && !attached:
			if why := b.startAsked(ctx, f.request, at, person); why != "" {
				note(why)
			}
		default:
			if why := b.propose(ctx, f.request, at, f.Rest, attached); why != "" {
				note(why)
			}
		}
	case heard.lacks != "":
		refuse("lacks_a_value", heard.lacks)
	case agent:
		return heard.phrases, false
	case len(heard.phrases) == 0:
		conclude(ctx, ignored, "no_agent")
	default:
		refuse("no_request", "I don't know what to start for that. You can ask me one of these:\n"+asCode(heard.phrases, "\n"))
	}
	return nil, true
}

// startAsked starts r for a message that is a clear request, and says what the person must know.
func (b *Bridge) startAsked(ctx context.Context, r request, at place, person Person) (why string) {
	if at.ts != at.after {
		read, err := b.readThread(ctx, at.channel, at.ts)
		if reason, why := b.occupied(ctx, at, r.Key, read, err); why != "" {
			conclude(ctx, refused, reason)
			return why
		}
	}
	open, err := b.start(ctx, r, at, person)
	if err != nil {
		b.refusedBy(ctx, "start a run", r.User, err)
		return startRefusal(err)
	}
	return open
}

// occupied says why the thread at can't take a run for the request with key, for a span and for a
// person, or "" when it can. read and err are what readThread returned.
func (b *Bridge) occupied(ctx context.Context, at place, key string, read threadRead, err error) (reason, why string) {
	thread := at.channel + "/" + at.ts
	b.mu.Lock()
	run, other := b.runs[thread], b.asks[thread].key
	b.mu.Unlock()
	if run != "" {
		return "thread_of_a_run", askTaken
	}
	reason, why = b.notATalk(ctx, at.channel, at.ts, read, err)
	switch {
	case reason == "thread_of_a_run":
		why = askTaken
	case reason != "" && err != nil:
		why = askNoThread
	case reason == "" && other != "" && other != key:
		return "unconfirmed_start", askWaits
	}
	return reason, why
}

// elsewhere refuses a link to an issue outside what the run works on, or returns "". A link says
// which repository its writer means, and a fixed input can't follow it.
func elsewhere(f fit) string {
	for _, link := range f.Links {
		var uses []string
		same := false
		for _, name := range slices.Sorted(maps.Keys(f.Input)) {
			if v, ok := f.Input[name].(string); ok {
				uses = append(uses, name+": "+v)
				same = same || len(v) < len(link.In) && strings.EqualFold(v+"/", link.In[:len(v)+1])
			}
		}
		if !same {
			return fmt.Sprintf("I started nothing, because I can't tell that %s belongs to what I'd work on (%s). If it does, write the number instead of the link.",
				escape(link.URL), escape(cmp.Or(strings.Join(uses, ", "), f.Namespace+"/"+f.Workflow)))
		}
	}
	return ""
}

// asCode shows phrases as code.
func asCode(phrases []string, sep string) string {
	var out []string
	for _, p := range phrases {
		out = append(out, "`"+escape(p)+"`")
	}
	return strings.Join(out, sep)
}

// fit is a Workflow's best match for a message.
type fit struct {
	request
	phrase.Match
	// said are the values that the message gave.
	said map[string]any
}

// heard is what a message asks for: the Workflows that fit it best, or what it lacks. phrases are
// all that the person can ask for in the channel, and near those that the message may have meant.
type heard struct {
	fits          []fit
	lacks         string
	phrases, near []string
}

// match reads text, which user wrote in channel at ts, by the phrases of person.
func (b *Bridge) match(ctx context.Context, channel, ts, user string, person Person, text string) (heard, error) {
	var h heard
	for _, ns := range b.config.namespaces(channel) {
		items, err := b.requests(ctx, ns, person)
		if err != nil {
			return heard{}, err
		}
		for _, item := range items {
			p, err := phrase.Parse(item.Text)
			if err != nil || !b.config.shows(channel, ns, item.Workflow) {
				continue
			}
			h.phrases = append(h.phrases, p.String())
			m := p.Match(text)
			if m.Fit == phrase.Near {
				h.near = append(h.near, p.String())
			}
			if m.Fit == phrase.Lacks && h.lacks == "" {
				h.lacks = fmt.Sprintf("I need %s, so I started nothing. Write it like this: %s", m.Need, asCode([]string{p.String()}, ""))
			}
			if m.Fit < phrase.Begins {
				continue
			}
			said := maps.Clone(m.Values)
			for name, v := range item.Input {
				m.Values[name] = v
			}
			h.fits = append(h.fits, fit{request{User: user, Namespace: ns, Workflow: item.Workflow, Version: item.Version, Input: m.Values,
				Key: channel + "/" + ts}, m, said})
		}
	}
	// The longest phrase that begins the message takes the most of it.
	slices.SortStableFunc(h.fits, func(a, b fit) int { return cmp.Or(cmp.Compare(b.Fit, a.Fit), cmp.Compare(b.Words, a.Words)) })
	var best []fit
	for _, f := range h.fits {
		if f.Fit == h.fits[0].Fit && !slices.ContainsFunc(best, func(o fit) bool { return o.Namespace == f.Namespace && o.Workflow == f.Workflow }) {
			best = append(best, f)
		}
	}
	h.fits = best
	return h, nil
}

// namespaces are those whose runs channel shows.
func (c Config) namespaces(channel string) []string {
	var out []string
	for _, ch := range c.Channels {
		if ch.Channel == channel && !slices.Contains(out, ch.Namespace) {
			out = append(out, ch.Namespace)
		}
	}
	return out
}

// serves says whether the config names channel, or its direct messages. DirectMessages itself is no channel.
func (c Config) serves(channel string) bool {
	_, agent := c.agent(channel)
	return channel != DirectMessages && (agent || len(c.namespaces(channel)) > 0)
}

// served are the channels that the config names, as the server's grants name them.
func (c Config) served() []string {
	out := slices.Collect(maps.Keys(c.Agents))
	if i := slices.Index(out, DirectMessages); i >= 0 {
		out[i] = intake.Direct
	}
	for _, ch := range c.Channels {
		out = append(out, ch.Channel)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// requests are the phrases of the Workflows in namespace that person may start.
func (b *Bridge) requests(ctx context.Context, namespace string, person Person) (out []inbox.RequestItem, err error) {
	err = b.untilConfirmed(ctx, func() error {
		out, err = b.inbox.requests(ctx, namespace, person)
		return err
	})
	return out, err
}

// which asks a person to choose between Workflows that take the same words. It has no buttons,
// because each could start a run.
func which(fits []fit) string {
	lines := []string{"More than one workflow takes that, so I started nothing. Start the one you mean:"}
	for _, r := range fits {
		lines = append(lines, command(r.request))
	}
	return strings.Join(lines, "\n")
}

// command starts what r asks for.
func command(r request) string {
	input, _ := json.Marshal(r.Input)
	return "`" + escape(strings.ReplaceAll(fmt.Sprintf("/kw start %s/%s %s", r.Namespace, r.Workflow, input), "`", "\\u0060")) + "`"
}

func startRefusal(err error) string {
	if unconfirmedBy(err) {
		return askUnsure
	}
	return refusal("I can't start that", err)
}

// start starts r as person, and gives the run the thread at. The next poll takes it up, or the
// first one after a restart, because the run says where it was asked for
// (TestABridgeStopsAfterTheStart). When a run with the same concurrency key is open, nothing starts
// and open says which one it is.
func (b *Bridge) start(ctx context.Context, r request, at place, person Person) (open string, err error) {
	thread := at.channel + "/" + at.ts
	at.about = r.about()
	var started inbox.Started
	err = b.untilConfirmed(ctx, func() error {
		started, err = b.inbox.start(ctx, r, at, person)
		return err
	})
	b.mu.Lock()
	began := err == nil && !started.AlreadyOpen
	ask := b.asks[thread]
	if began || err != nil && unconfirmedBy(err) {
		ask.key, ask.about = r.Key, at.about
		b.asks[thread] = ask
	} else if ask.key == r.Key {
		delete(b.asks, thread)
	}
	if began {
		if b.runs[thread] == "" {
			b.runs[thread] = started.ID
		}
		b.begun[started.ID] = at
	}
	b.mu.Unlock()
	if began {
		b.firstHeard(thread, r.Key)
	}
	if err != nil {
		return "", err
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.run", started.ID))
	if started.AlreadyOpen {
		conclude(ctx, refused, "already_open")
		return b.alreadyOpen(ctx, started.ID), nil
	}
	conclude(ctx, accepted, "")
	b.statuses.want(ctx, newThread(started.ID, at.channel, at.ts), starting)
	b.polls.now()
	return "", nil
}

// alreadyOpen says that run was there first, with a link to its thread when it has one.
func (b *Bridge) alreadyOpen(ctx context.Context, run string) string {
	if at, ok := b.threadOf(ctx, run); ok {
		if _, err := b.self(ctx); err == nil {
			return "This is <" + b.permalink(at.channel, at.ts, at.ts) + "|already under way>, so I started nothing new."
		}
	}
	return "This is already under way in the run `" + escape(run) + "`, so I started nothing new."
}

// threadOf is where run shows. The server knows that when it keeps the threads.
func (b *Bridge) threadOf(ctx context.Context, run string) (place, bool) {
	if b.ServerThreads {
		at, err := b.Chat().threadOf(ctx, run)
		if err != nil {
			b.logger.WarnContext(ctx, "look for a run's thread", "run", run, "error", err)
		}
		return place{channel: at.Channel, ts: at.Thread}, at.Thread != ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for thread, id := range b.runs {
		if channel, ts, _ := strings.Cut(thread, "/"); id == run {
			return place{channel: channel, ts: ts}, true
		}
	}
	return place{}, false
}

// propose posts a card with exactly what r would start, or says why it can't. rest is what the
// message says after the request, and attached that it has a file or a forwarded message.
func (b *Bridge) propose(ctx context.Context, r request, at place, rest string, attached bool) (why string) {
	value, _ := json.Marshal(r)
	lines := []string{r.Namespace + "/" + r.Workflow}
	for _, name := range slices.Sorted(maps.Keys(r.Input)) {
		lines = append(lines, fmt.Sprintf("%s: %v", name, r.Input[name]))
	}
	what := strings.Join(lines, "\n")
	if len(value) > maxValue || utf8.RuneCountInString(what) > maxText {
		conclude(ctx, refused, "too_long")
		return askTooLong
	}
	read, err := b.readThread(ctx, at.channel, at.ts)
	if err != nil {
		b.logger.ErrorContext(ctx, "read a thread", "channel", at.channel, "thread", at.ts, "error", err)
		conclude(ctx, failed, causeOf(err))
		return askNoCard
	}
	if slices.ContainsFunc(read.ours, func(m slack.Message) bool {
		_, key, _ := b.ours(m)
		return key == cardKey+r.Key || key == overKey+r.Key
	}) {
		conclude(ctx, ignored, "already_asked")
		return ""
	}
	if reason, why := b.occupied(ctx, at, r.Key, read, nil); why != "" {
		conclude(ctx, refused, reason)
		return why
	}
	question := "<@" + r.User + ">, shall I start this?"
	blocks := []slack.Block{slack.NewSectionBlock(mrkdwn(question), nil, nil), slack.NewSectionBlock(plainText(what), nil, nil)}
	var left []string
	if rest != "" {
		left = append(left, strconv.Quote(truncate(rest, maxLeft)))
	}
	if attached {
		left = append(left, "what you attached")
	}
	if len(left) > 0 {
		blocks = append(blocks, slack.NewContextBlock("", plainText("Left out: "+strings.Join(left, ", and ")+". Once it has started, reply here with anything it should know.")))
	}
	blocks = append(blocks, slack.NewActionBlock("ask",
		slack.NewButtonBlockElement(startAction, string(value), plainText("Start")).WithStyle(slack.StylePrimary),
		slack.NewButtonBlockElement(cancelAction, string(value), plainText("Cancel"))))
	card := threadPost{key: cardKey + r.Key, text: question + "\n" + escape(what)}
	_, err = b.sendAs(ctx, newThread(talkKey(at.channel, at.ts), at.channel, at.ts), card, blocks)
	if err != nil {
		b.logger.ErrorContext(ctx, "post a card", "channel", at.channel, "error", err)
		conclude(ctx, failed, causeOf(err))
		if refusesContent(err) {
			return askNoButtons + command(r)
		}
		return askNoCard
	}
	conclude(ctx, accepted, "asked_to_confirm")
	return ""
}

// withdraw takes back the open card for the message at after, which its writer changed or deleted,
// because the card quotes it (TestACardGoesWithItsMessage).
func (b *Bridge) withdraw(ctx context.Context, at place) {
	key := at.channel + "/" + at.after
	read, err := b.readThread(ctx, at.channel, at.ts)
	if err != nil {
		b.logger.ErrorContext(ctx, "read a card", "channel", at.channel, "thread", at.ts, "error", err)
	}
	i := slices.IndexFunc(read.ours, func(m slack.Message) bool { _, k, _ := b.ours(m); return k == cardKey+key })
	if i < 0 {
		return
	}
	b.takeBack(ctx, at, key, read.ours[i].Timestamp)
}

// takeBack replaces the card at ts for the request key with a line that says why it went.
func (b *Bridge) takeBack(ctx context.Context, at place, key, ts string) {
	p := threadPost{key: overKey + key, text: cardGone, blocks: []slack.Block{slack.NewSectionBlock(plainText(cardGone), nil, nil)}}
	if err := b.update(ctx, newThread(talkKey(at.channel, at.ts), at.channel, at.ts), ts, p); err != nil {
		b.logger.ErrorContext(ctx, "take back a card", "channel", at.channel, "thread", at.ts, "error", err)
	}
}

// has says whether the message at ts is still in the thread. Slack shows a deleted one that has
// replies as a tombstone.
func (r threadRead) has(ts string) bool {
	return slices.ContainsFunc(r.all, func(m slack.Message) bool { return m.Timestamp == ts && m.SubType != "tombstone" })
}

// cardClicked starts or cancels what the card at ts proposes. Slack's copy of the card says
// whether it is still open, so a click on an old screen or after a restart does nothing
// (TestAClickOnASettledCard).
func (b *Bridge) cardClicked(ctx context.Context, button *slack.BlockAction, channel, root, ts, user string, person Person) {
	tell := func(outcome, reason, why string) {
		conclude(ctx, outcome, reason)
		b.tell(ctx, channel, root, user, why)
	}
	at := place{channel: channel, ts: root, after: cmp.Or(button.ActionTs, ts)}
	var r request
	if err := json.Unmarshal([]byte(button.Value), &r); err != nil {
		conclude(ctx, ignored, "no_request_in_button")
		return
	}
	if r.User != user {
		tell(refused, "not_the_asker", fmt.Sprintf("Only <@%s> can answer this.", r.User))
		return
	}
	enter, leave := b.line(channel + "/" + root)
	defer leave()
	enter(ctx)
	read, err := b.readThread(ctx, channel, root)
	if err != nil {
		b.logger.ErrorContext(ctx, "read a card", "channel", channel, "thread", root, "error", err)
		tell(failed, causeOf(err), askNoThread)
		return
	}
	i := slices.IndexFunc(read.ours, func(m slack.Message) bool { return m.Timestamp == ts })
	if i < 0 {
		tell(refused, "no_card", askOver)
		return
	}
	card := read.ours[i]
	_, key, _ := b.ours(card)
	name, open := strings.CutPrefix(key, cardKey)
	if !open {
		tell(refused, "already_settled", askOver)
		return
	}
	if !read.has(strings.TrimPrefix(name, channel+"/")) {
		b.takeBack(ctx, at, name, ts)
		tell(refused, "message_deleted", cardGone)
		return
	}
	settle := func(note string) error {
		t := newThread(talkKey(channel, root), channel, root)
		blocks := append(slices.Clone(card.Blocks.BlockSet[:min(2, len(card.Blocks.BlockSet))]), slack.NewContextBlock("", mrkdwn(note)))
		return b.update(ctx, t, ts, threadPost{key: overKey + name, text: note, blocks: blocks})
	}
	reason, why := b.occupied(ctx, at, r.Key, read, nil)
	if reason == "thread_of_a_run" {
		_ = settle("This thread has a run.")
		tell(refused, reason, why)
		return
	}
	if button.ActionID == cancelAction {
		if err := settle("<@" + user + "> cancelled this."); err != nil {
			tell(failed, causeOf(err), "Slack didn't take that. Try again in a minute.")
			return
		}
		conclude(ctx, accepted, "")
		return
	}
	if !b.config.shows(channel, r.Namespace, r.Workflow) {
		_ = settle(cardOver)
		tell(refused, "not_shown_here", "This channel no longer shows this workflow's runs, so I started nothing.")
		return
	}
	if why != "" {
		tell(refused, reason, why)
		return
	}
	switch open, err := b.start(ctx, r, at, person); {
	case open != "":
		_ = settle(cardOver)
		b.tell(ctx, channel, root, user, open)
	case err == nil:
		_ = settle("<@" + user + "> started this.")
	case unconfirmedBy(err):
		b.refusedBy(ctx, "start a run", user, err)
		b.tell(ctx, channel, root, user, "I don't know whether that started. Press Start again. It can't start twice.")
	default:
		b.refusedBy(ctx, "start a run", user, err)
		_ = settle(cardOver)
		b.tell(ctx, channel, root, user, startRefusal(err))
	}
}

// slackLink finds a link as Slack writes it in a message.
var slackLink = regexp.MustCompile(`<((?:https?|mailto):[^|>]*)(?:\|[^>]*)?>`)

// asTyped is a message's text as its writer typed it.
func asTyped(text string) string { return unescape(slackLink.ReplaceAllString(text, "$1")) }
