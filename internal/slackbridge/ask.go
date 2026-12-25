package slackbridge

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/phrase"
)

// place is where a person asked for a run. The thread is the run's from the message or the click
// at after on, and what was said before isn't for the run. after is "" for a thread that the
// bridge opened.
type place struct{ channel, ts, after string }

// String names p for the inbox, which gives it back with the run.
func (p place) String() string { return p.channel + ":" + p.ts + ":" + p.after }

func placeOf(thread string) (place, bool) {
	parts := strings.Split(thread, ":")
	if len(parts) != 3 || slices.Contains(parts, "") {
		return place{}, false
	}
	return place{parts[0], parts[1], parts[2]}, true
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

const (
	startAction  = "ask-start"
	cancelAction = "ask-cancel"
	// cardKey starts the key of an open card, and overKey that of one that is over.
	cardKey = "ask/"
	overKey = "asked/"

	starting = "is starting..."

	askUnread  = "I couldn't look up what I can start, so I did nothing with your message. Send it again in a minute."
	askTooLong = "That's too long for me to show you before I start it, so I started nothing. Ask with less in it."
	askNoCard  = "Slack didn't take my question, so I started nothing. Ask again in a minute."
	askUnsure  = "I don't know whether that started. If nothing shows up in this thread in a few minutes, it didn't."
	askOver    = "This is already settled. To start something, ask again."
	// cardOver doesn't say that nothing started, because an earlier press can have started it without
	// the bridge getting the answer (TestAStartNobodyConfirmed).
	cardOver = "This can't be started any more."
	askTaken = "This thread already has a run. To start another, ask outside this thread."
	joined   = "From here on, replies in this thread go to this run."
)

// shows says whether channel shows the runs of the Workflow namespace/name.
func (c Config) shows(channel, namespace, name string) bool {
	ch, ok := c.channel("run/" + namespace + "/" + name + "/")
	return ok && ch.Channel == channel
}

// asked starts or proposes the run that text asks for. It returns false for a message that asks
// for none, when an agent can answer it instead.
func (b *Bridge) asked(ctx context.Context, msg *slackevents.MessageEvent, person Person, text string, agent bool) bool {
	at := place{msg.Channel, cmp.Or(msg.ThreadTimeStamp, msg.TimeStamp), msg.TimeStamp}
	// Slack hides a private note in a thread that has no replies, so an ask outside a thread gets
	// its note in the channel.
	note := func(why string) { b.tell(ctx, msg.Channel, msg.ThreadTimeStamp, msg.User, why) }
	tell := func(outcome, reason, why string) bool {
		conclude(ctx, outcome, reason)
		note(why)
		return true
	}
	heard, err := b.match(ctx, msg, person, text)
	if err != nil {
		b.logger.ErrorContext(ctx, "list requests", "channel", msg.Channel, "error", err)
		return tell(failed, causeOf(err), askUnread)
	}
	extra := len(msg.Message.Files) > 0 || slices.ContainsFunc(msg.Message.Attachments, func(a slack.Attachment) bool { return a.IsShare })
	switch {
	case len(heard.fits) > 1:
		return tell(refused, "several_workflows", which(heard.fits))
	case len(heard.fits) == 1 && heard.fits[0].Fit == phrase.Whole && !extra:
		if err := b.start(ctx, heard.fits[0].request, at, person); err != nil {
			b.refusedBy(ctx, "start a run", msg.User, err)
			note(startRefusal(err))
		}
	case len(heard.fits) == 1:
		if why := b.propose(ctx, heard.fits[0].request, at, heard.fits[0].Rest != "" || extra); why != "" {
			note(why)
		}
	case heard.lacks != "":
		return tell(refused, "lacks_a_value", heard.lacks)
	case agent:
		return false
	case len(heard.phrases) == 0:
		conclude(ctx, ignored, "no_agent")
	default:
		return tell(refused, "no_request", "I don't know what to start for that. You can ask me one of these:\n"+strings.Join(heard.phrases, "\n"))
	}
	return true
}

// fit is a Workflow's best match for a message.
type fit struct {
	request
	phrase.Match
}

// heard is what a message asks for: the Workflows that fit it best, or what it lacks. phrases are
// all that the person can ask for in the channel.
type heard struct {
	fits    []fit
	lacks   string
	phrases []string
}

func (b *Bridge) match(ctx context.Context, msg *slackevents.MessageEvent, person Person, text string) (heard, error) {
	var h heard
	for _, ns := range b.config.namespaces(msg.Channel) {
		items, err := b.requests(ctx, ns, person)
		if err != nil {
			return heard{}, err
		}
		for _, item := range items {
			p, err := phrase.Parse(item.Text)
			if err != nil || !b.config.shows(msg.Channel, ns, item.Workflow) {
				continue
			}
			h.phrases = append(h.phrases, "`"+escape(p.String())+"`")
			m := p.Match(text)
			if m.Fit == phrase.Lacks && h.lacks == "" {
				h.lacks = fmt.Sprintf("I need %s. Write it like this: `%s`", m.Need, escape(p.String()))
			}
			if m.Fit < phrase.Begins {
				continue
			}
			for name, v := range item.Input {
				m.Values[name] = v
			}
			h.fits = append(h.fits, fit{request{User: msg.User, Namespace: ns, Workflow: item.Workflow, Version: item.Version, Input: m.Values,
				Key: msg.Channel + "/" + msg.TimeStamp}, m})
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

// requests are the phrases of the Workflows in namespace that person may start.
func (b *Bridge) requests(ctx context.Context, namespace string, person Person) ([]inbox.RequestItem, error) {
	var out struct{ Requests []inbox.RequestItem }
	err := b.untilConfirmed(ctx, func() error {
		return b.inbox.call(ctx, http.MethodGet, "/v1/requests/"+url.PathEscape(namespace), person, nil, &out)
	})
	if status := statusOf(err); status == http.StatusForbidden || status == http.StatusNotFound {
		// The person may not read the namespace, so they may start nothing there.
		return nil, nil
	}
	return out.Requests, err
}

// which asks a person to choose between Workflows that take the same words. It has no buttons,
// because each could start a run.
func which(fits []fit) string {
	lines := []string{"More than one workflow takes that. Start the one you mean:"}
	for _, r := range fits {
		input, _ := json.Marshal(r.Input)
		lines = append(lines, "`"+escape(strings.ReplaceAll(fmt.Sprintf("/kw start %s/%s %s", r.Namespace, r.Workflow, input), "`", "\\u0060"))+"`")
	}
	return strings.Join(lines, "\n")
}

func startRefusal(err error) string {
	if unconfirmedBy(err) {
		return askUnsure
	}
	return refusal("I didn't start that", err)
}

// start starts r as person, and gives the run the thread at. The next poll takes it up, or the
// first one after a restart, because the run says where it was asked for
// (TestABridgeStopsAfterTheStart).
func (b *Bridge) start(ctx context.Context, r request, at place, person Person) error {
	var started struct{ ID string }
	body := map[string]any{"input": r.Input, "id": r.Key, "version": r.Version, "thread": at.String()}
	path := "/v1/runs/" + url.PathEscape(r.Namespace) + "/" + url.PathEscape(r.Workflow)
	err := b.untilConfirmed(ctx, func() error { return b.inbox.call(ctx, http.MethodPost, path, person, body, &started) })
	if err != nil {
		return err
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("kworkflow.run", started.ID))
	conclude(ctx, accepted, "")
	b.mu.Lock()
	b.runs[at.channel+"/"+at.ts] = started.ID
	b.begun[started.ID] = at
	b.mu.Unlock()
	b.statuses.want(ctx, newThread(started.ID, at.channel, at.ts), starting)
	b.polls.now()
	return nil
}

// propose posts a card with exactly what r would start, or says why it can't. more says that the
// message has something the card leaves out.
func (b *Bridge) propose(ctx context.Context, r request, at place, more bool) (why string) {
	value, _ := json.Marshal(r)
	who, _ := json.Marshal(request{User: r.User})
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
	question := "<@" + r.User + ">, shall I start this?"
	blocks := []slack.Block{slack.NewSectionBlock(mrkdwn(question), nil, nil), slack.NewSectionBlock(plainText(what), nil, nil)}
	if more {
		blocks = append(blocks, slack.NewContextBlock("", plainText("Only what's above goes in. Once it has started, reply here with the rest.")))
	}
	blocks = append(blocks, slack.NewActionBlock("ask",
		slack.NewButtonBlockElement(startAction, string(value), plainText("Start")).WithStyle(slack.StylePrimary),
		slack.NewButtonBlockElement(cancelAction, string(who), plainText("Cancel"))))
	_, err = b.send(ctx, newThread(talkKey(at.channel, at.ts), at.channel, at.ts), threadPost{key: cardKey + r.Key,
		opts: []slack.MsgOption{slack.MsgOptionText(question+"\n"+escape(what), false), slack.MsgOptionBlocks(blocks...)}})
	if err != nil {
		b.logger.ErrorContext(ctx, "post a card", "channel", at.channel, "error", err)
		conclude(ctx, failed, causeOf(err))
		return askNoCard
	}
	conclude(ctx, accepted, "asked_to_confirm")
	return ""
}

// cardClicked starts or cancels what the card at ts proposes. Slack's copy of the card says
// whether it is still open, so a click on an old screen or after a restart does nothing
// (TestAClickOnASettledCard).
func (b *Bridge) cardClicked(ctx context.Context, button *slack.BlockAction, channel, root, ts, user string, person Person) {
	tell := func(outcome, reason, why string) {
		conclude(ctx, outcome, reason)
		b.tell(ctx, channel, root, user, why)
	}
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
		tell(failed, causeOf(err), "Slack didn't let me read this thread, so I did nothing. Try again in a minute.")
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
	settle := func(note string) error {
		t := newThread(talkKey(channel, root), channel, root)
		blocks := append(slices.Clone(card.Blocks.BlockSet[:min(2, len(card.Blocks.BlockSet))]), slack.NewContextBlock("", mrkdwn(note)))
		return b.update(ctx, t, ts, threadPost{key: overKey + name, opts: []slack.MsgOption{slack.MsgOptionText(note, false), slack.MsgOptionBlocks(blocks...)}})
	}
	b.mu.Lock()
	run := b.runs[channel+"/"+root]
	b.mu.Unlock()
	reason, _ := b.notATalk(ctx, channel, root, read, nil)
	if run != "" || reason == "thread_of_a_run" {
		_ = settle("This thread has a run.")
		tell(refused, "thread_of_a_run", askTaken)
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
	switch err := b.start(ctx, r, place{channel, root, cmp.Or(button.ActionTs, ts)}, person); {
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
