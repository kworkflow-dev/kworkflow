package slackbridge

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

// reply is what became of a person's reply in a run's thread, until a post in the thread says
// it.
type reply struct {
	ts, user string
	// number is the message's in the run, when the run took it.
	number int
	// late says that the run was over, or took nothing more.
	late bool
	// missed says that a restarted bridge found the reply, which the bridge before it may have sent
	// to the run. old says that user may have had a refusal in private already.
	missed, old bool
	// refusal says to user why the run didn't get the reply, or why user got no private note.
	refusal string
}

const (
	// stopKey is the key of the post that says who stopped the run. Its title is their Slack ID.
	stopKey  = "stop"
	heardKey = "heard/"
	noText   = "I can only read text, so I didn't get your file."
	noMore   = "I can't pass on messages any more."
	keepsOn  = "An agent can keep working for a while."
	askStop  = "Stop this run? It can't be resumed. " + keepsOn
	noStatus = "I can't see where this run is right now. Try again in a minute."
	noNote   = "Slack didn't let me answer you in private."
	noAsk    = "Slack didn't let me ask you in private whether to stop, so I'm going on. Write `stop` again, or press Stop on this thread's first message if it has the button."
	unsure   = "I restarted, so I can't tell whether the last messages here reached the run."
	// maxAnswered bounds the replies one post answers, because Slack bounds a post's metadata.
	maxAnswered = 100
)

// The replies that are for the bridge and not for the run, when they have no other word.
const (
	statusWord = "status"
	stopWord   = "stop"
)

// command is the word that text stands for, or "" when text is for the run.
func (b *Bridge) command(text string) string {
	if me := b.me.Load(); me != nil {
		text = strings.ReplaceAll(text, "<@"+me.UserID+">", "")
	}
	word := strings.ToLower(strings.Trim(text, " \t\r\n.!?"))
	switch word {
	case statusWord:
		return statusWord
	case stopWord, "stop it", "please stop", "stop please", "cancel":
		return stopWord
	}
	return ""
}

// hear does what a person's reply in run's thread asks for. A bridge's word gets a private note at
// once, and anything else goes to the run (TestTheWordStatus, TestAPersonStopsARun,
// TestEveryReplyGetsAnAnswer).
func (b *Bridge) hear(ctx context.Context, run, channel, root string, r reply, text string, person Person) {
	switch b.command(text) {
	case statusWord:
		line, _, err := b.status(ctx, run)
		if err != nil {
			conclude(ctx, failed, causeOf(err))
		} else {
			conclude(ctx, accepted, "")
		}
		b.note(ctx, run, channel, root, r, line)
	case stopWord:
		// A run that can't be read may still be stoppable.
		if line, ends, _ := b.status(ctx, run); ends {
			conclude(ctx, accepted, "")
			b.note(ctx, run, channel, root, r, line)
			return
		}
		conclude(ctx, accepted, "asked_to_confirm")
		if b.tellWith(ctx, channel, root, r.user, slack.MsgOptionText(askStop, false),
			slack.MsgOptionBlocks(slack.NewSectionBlock(mrkdwn(askStop), nil, nil), slack.NewActionBlock(stopKey, stopButton(run)))) != nil {
			r.refusal = noAsk
			b.owe(run, r)
		}
	default:
		b.take(ctx, run, channel, r, text, person)
	}
}

// status is where run is, as its channel's reader sees it, and whether it is over or stopping.
func (b *Bridge) status(ctx context.Context, run string) (line string, ends bool, err error) {
	ch, _ := b.config.channel(run)
	var detail inbox.RunDetail
	if err := b.inbox.call(ctx, http.MethodGet, runPath(run), ch.Reader, nil, &detail); err != nil {
		b.logger.ErrorContext(ctx, "read run", "run", run, "error", err)
		return noStatus, false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	t := cmp.Or(b.threads[run], &thread{})
	if detail.Close != nil {
		return ending(detail, t.rejecters, t.stopper), true, nil
	}
	return standing(detail, t.stopper), detail.Stopping || t.stopper != "", nil
}

// note answers r with where run is, which only its writer sees. When Slack doesn't take that, the
// next poll answers in the thread.
func (b *Bridge) note(ctx context.Context, run, channel, root string, r reply, line string) {
	if b.tellWith(ctx, channel, root, r.user, slack.MsgOptionText(line, false)) != nil {
		r.refusal = noNote
		b.owe(run, r)
	}
}

// take passes r to the run as person. The next poll posts what came of it, but not that the run
// refused an old reply, because its writer may have heard that in private
// (TestOldRefusalsStayPrivate).
func (b *Bridge) take(ctx context.Context, run, channel string, r reply, text string, person Person) {
	b.expectAnswer(ctx, run)
	if text == "" {
		conclude(ctx, refused, "no_text")
		r.refusal = noText
	} else {
		var sent inbox.SentMessage
		err := b.inbox.call(ctx, http.MethodPost, runPath(run)+"/messages", person, map[string]string{"text": unescape(text), "id": channel + "/" + r.ts}, &sent)
		if err == nil {
			conclude(ctx, accepted, "")
			// A bridge from 0.34.0 or older sent this reply and ticked it, and its receipt has no number.
			if r.number = sent.Number; r.number == 0 {
				return
			}
		} else {
			b.refusedBy(ctx, "take a message", r.user, err)
			if r.late = statusOf(err) == http.StatusConflict; !r.late {
				r.refusal = messageRefusal(err)
			}
		}
	}
	if r.number > 0 || !r.old {
		b.owe(run, r)
	}
}

// owe has the next poll answer r in run's thread.
func (b *Bridge) owe(run string, r reply) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !slices.ContainsFunc(b.owed[run], func(o reply) bool { return o.ts == r.ts }) {
		b.owed[run] = append(b.owed[run], r)
	}
}

// expectAnswer shows in run's thread that the bridge has something to say there.
func (b *Bridge) expectAnswer(ctx context.Context, run string) {
	b.mu.Lock()
	t := b.threads[run]
	b.mu.Unlock()
	if t != nil {
		b.statuses.want(ctx, t, answering)
	}
}

// stopClicked stops run for the person who confirmed it with a Stop button. A run that is stopping
// already, or over, isn't stopped by them (TestSomeoneElseStoppedTheRun).
func (b *Bridge) stopClicked(ctx context.Context, run, channel, thread, user string, person Person) {
	if line, ends, _ := b.status(ctx, run); ends {
		conclude(ctx, ignored, "already_stopping")
		b.tell(ctx, channel, thread, user, line)
		return
	}
	if err := b.inbox.call(ctx, http.MethodPost, runPath(run)+"/cancel", person, nil, nil); err != nil {
		b.refusedBy(ctx, "stop a run", user, err)
		b.tell(ctx, channel, thread, user, stopRefusal(err))
		return
	}
	conclude(ctx, accepted, "")
	b.expectAnswer(ctx, run)
	b.mu.Lock()
	defer b.mu.Unlock()
	if t := b.threads[run]; t != nil && t.stopper == "" {
		t.stopper = user
	}
}

// messageRefusal says why a run didn't get a message. The inbox's own words can name the person,
// and everyone in the thread reads these (TestARefusedReplyNamesNoAccount).
func messageRefusal(err error) string {
	if unconfirmedBy(err) {
		return "I don't know whether I got your message. If nothing comes of it, send it again."
	}
	switch statusOf(err) {
	case http.StatusForbidden:
		return "I can't take messages from you here."
	case http.StatusNotFound:
		return "I couldn't take your message: this is long over, or you don't have access to it."
	case http.StatusTooManyRequests:
		return "too many messages wait for the next agent step, so I didn't pass yours on. Send it again once that step has started."
	case http.StatusRequestEntityTooLarge:
		return "your message is over 4 KiB, so I didn't pass it on. Send it as shorter messages."
	}
	return "I couldn't take your message."
}

func stopRefusal(err error) string {
	if unconfirmedBy(err) {
		return "I don't know whether that stopped me. Try again."
	}
	switch statusOf(err) {
	case http.StatusForbidden:
		return "I can't stop for you. Only people who may send messages here can stop me."
	case http.StatusNotFound:
		return "I couldn't stop: this is long over, or you don't have access to it."
	case http.StatusConflict:
		return "This is already over."
	}
	return "I couldn't stop."
}

// catchUp takes the replies in t that no post answers. A note to one person leaves no trace in the
// thread, so a word for the bridge counts as missed when the bridge has posted nothing since, and
// its writer can get a second note (TestRepliesWhileNoBridgeRan, TestAWordWhileNoBridgeRan).
func (b *Bridge) catchUp(ctx context.Context, t *thread, thread []slack.Message) {
	me := b.me.Load()
	var last string
	for _, msg := range thread {
		if msg.BotID == me.BotID {
			last = msg.Timestamp
		}
	}
	for _, msg := range thread {
		person, mapped := b.config.person(cmp.Or(msg.Team, me.TeamID), msg.User)
		if !mapped || !byPerson(msg.BotID, msg.User, msg.SubType) || t.posted[heardKey+msg.Timestamp] ||
			msg.Timestamp < last && b.command(msg.Text) != "" {
			continue
		}
		ctx, span := start(ctx, "slack missed reply", append(t.attributes(), attribute.String("slack.message", msg.Timestamp))...)
		// A bridge from 0.34.0 or older, which gave the first message no button, refused in private.
		r := reply{ts: msg.Timestamp, user: msg.User, missed: true, old: msg.Timestamp < last || t.stopTries == 0}
		b.hear(ctx, t.run, t.channel, t.ts, r, msg.Text, person)
		span.End()
	}
}

// answerable are the replies in t that run says enough about to answer. A read from before the
// run took a message, or before it closed, doesn't, so those wait for the next poll
// (TestAnAnswerWaitsForAReadThatHasTheMessage). The caller holds b.mu.
func (b *Bridge) answerable(t *thread, run inbox.RunDetail) []reply {
	b.heard(t, nil)
	var out []reply
	for _, r := range b.owed[t.run] {
		switch {
		case run.Close != nil:
		case r.late:
			if !run.Stopping && run.Messages < engine.MaxMessages {
				continue
			}
		case r.number > run.Messages:
			continue
		}
		if out = append(out, r); len(out) == maxAnswered {
			break
		}
	}
	return out
}

// heard records that a post answers replies, and forgets those that any post does. The caller
// holds b.mu.
func (b *Bridge) heard(t *thread, replies []reply) {
	for _, r := range replies {
		t.posted[heardKey+r.ts] = true
	}
	b.owed[t.run] = slices.DeleteFunc(b.owed[t.run], func(r reply) bool { return t.posted[heardKey+r.ts] })
	if len(b.owed[t.run]) == 0 {
		delete(b.owed, t.run)
	}
}

// answerPost answers replies in one post, and says who stopped the run in the first post after
// they did. Its key is "" when there is nothing to say.
func answerPost(run inbox.RunDetail, stopper string, posted map[string]bool, replies []reply) threadPost {
	// The run may have been read before the person stopped it (TestAStopAfterTheRunIsRead).
	run.Stopping = run.Stopping || stopper != ""
	p := linePost("", standing(run, stopper)+became(run, replies))
	p.replies = replies
	switch {
	case run.Close == nil && stopper != "" && !posted[stopKey]:
		p.key, p.title = stopKey, stopper
	case len(replies) > 0:
		p.key = heardKey + replies[0].ts
	}
	return p
}

// standing is a sentence or two on where a run is.
func standing(run inbox.RunDetail, stopper string) string {
	name, visit := place(run)
	on := "I'm on " + again(run)
	switch {
	case run.Close != nil:
		return "This is over."
	case stopper != "":
		return "<@" + stopper + "> asked me to stop, so I'm stopping. " + keepsOn
	case run.Stopping:
		return "I'm stopping. " + keepsOn
	case name == "":
		return "I haven't started on a step yet."
	case slices.Contains(run.Skipped, engine.Skip{Step: name, Visit: visit}):
		return "I'm between two steps."
	case run.Kind == ir.KindApproval:
		line := "I'm waiting for a decision: " + again(run) + "."
		if run.DiscussWith == "" {
			line += " A reply here doesn't decide it."
		}
		return line
	case run.Kind == ir.KindWaitEvent:
		return "I'm waiting for an event: " + again(run) + "."
	case len(run.Tasks) > 0:
		return on + ", and I'm waiting for an answer. A reply here doesn't give it."
	}
	return on + "."
}

// became says what became of replies, after run's standing.
func became(run inbox.RunDetail, replies []reply) string {
	var out string
	var read, waiting int
	var late, lost bool
	for _, r := range replies {
		switch {
		case r.refusal != "":
			if line := " <@" + r.user + ">, " + r.refusal; !strings.Contains(out, line) {
				out += line
			}
		case r.late && r.missed && run.Close != nil:
			lost = true
		case r.late:
			late = true
		case run.Close == nil && r.number <= run.Messages-run.Unread:
			read++
		default:
			waiting++
		}
	}
	if late {
		out = " " + noMore + out
	}
	if lost {
		out = " " + unsure + out
	}
	passed := func(n int, one, more string) {
		switch {
		case n == 1 && read+waiting == 1:
			out = " Passed to the run" + one + out
		case n == 1:
			out = " Passed 1 message to the run" + one + out
		case n > 1:
			out = fmt.Sprintf(" Passed %d messages to the run%s", n, more) + out
		}
	}
	switch {
	case run.Close != nil:
		passed(waiting, ", but it may have ended before an agent step read it.", ", but it may have ended before an agent step read them.")
	case run.Stopping:
		passed(waiting, ", but it starts no more agent steps to read it.", ", but it starts no more agent steps to read them.")
	default:
		passed(waiting, ". The next agent step will read it, if there is one.", ". The next agent step will read them, if there is one.")
	}
	passed(read, ", and an agent step has it.", ", and an agent step has them.")
	return out
}

// closingPost says how run ended, and answers replies. How many messages no agent step read is
// all it says of those the run took.
func closingPost(run inbox.RunDetail, t *thread, replies []reply) threadPost {
	text := ending(run, t.rejecters, t.stopper)
	switch {
	case run.Unread == 1:
		text += " 1 message never reached an agent step."
	case run.Unread > 1:
		text += fmt.Sprintf(" %d messages never reached an agent step.", run.Unread)
	}
	p := linePost(closedKey, text+became(run, slices.DeleteFunc(slices.Clone(replies), func(r reply) bool { return r.number > 0 })))
	p.replies = replies
	return p
}

// afterClose answers what people wrote once t said how its run ended, and takes the Stop button
// off its first message. The bridge no longer reads the run.
func (b *Bridge) afterClose(ctx context.Context, t *thread) {
	run := inbox.RunDetail{Close: &t.closed}
	b.mu.Lock()
	p := answerPost(run, "", t.posted, b.answerable(t, run))
	b.mu.Unlock()
	if p.key != "" {
		b.statuses.want(ctx, t, "")
		if err := b.post(ctx, t, []threadPost{p}); err != nil {
			b.mu.Lock()
			if t.closeTries++; t.closeTries >= maxCloseTries {
				delete(b.owed, t.run)
				mark(ctx, giveUp, causeOf(err), t.attributes()...)
			}
			b.mu.Unlock()
		}
	}
	if t.stopTries == 0 {
		return
	}
	err := b.update(ctx, t, t.ts, threadPost{key: openKey, opts: t.opening.options("")})
	if _, limited := errors.AsType[*slack.RateLimitedError](err); limited {
		return
	}
	if err == nil {
		t.stopTries = 0
		return
	}
	b.logger.WarnContext(ctx, "take the Stop button off a thread", "run", t.run, "error", err)
	if t.stopTries--; t.stopTries == 0 {
		mark(ctx, giveUp, "button_not_removed", t.attributes()...)
	}
}

// firstMessage is a thread's first message without its Stop button.
type firstMessage struct {
	text string
	body slack.Block
}

// opening is the first message of a run's thread. The title goes in a rich text element, which
// Slack shows as typed. Notifications show the text instead. A closed run doesn't say its
// Workflow, so its ID does, by the name of its trigger or Workflow.
func opening(id string, run inbox.RunDetail) firstMessage {
	about := cmp.Or(run.Title, run.Workflow, path.Base(path.Dir(id)))
	return firstMessage{fmt.Sprintf("I've started on %s.\nRun ID: %s", escape(about), escape(id)),
		slack.NewRichTextBlock("", slack.NewRichTextSection(
			slack.NewRichTextSectionTextElement("I've started on ", nil),
			slack.NewRichTextSectionTextElement(about, &slack.RichTextSectionTextStyle{Bold: true}),
			slack.NewRichTextSectionTextElement(".\nRun ID: ", nil),
			slack.NewRichTextSectionTextElement(id, &slack.RichTextSectionTextStyle{Code: true}),
		))}
}

// options is the message, with a button that stops the run stop unless stop is "".
func (o firstMessage) options(stop string) []slack.MsgOption {
	blocks := []slack.Block{o.body}
	if stop != "" {
		blocks = append(blocks, slack.NewActionBlock(stopKey, stopButton(stop).
			WithConfirm(slack.NewConfirmationBlockObject(plainText("Stop this run?"), plainText("It can't be resumed. "+keepsOn), plainText("Stop"), plainText("Keep running")))))
	}
	return []slack.MsgOption{slack.MsgOptionText(o.text, false), slack.MsgOptionDisableMarkdown(), slack.MsgOptionBlocks(blocks...)}
}

func stopButton(run string) *slack.ButtonBlockElement {
	return slack.NewButtonBlockElement(stopKey, run, plainText("Stop")).WithStyle(slack.StyleDanger)
}

func plainText(text string) *slack.TextBlockObject {
	return slack.NewTextBlockObject(slack.PlainTextType, text, false, false)
}
