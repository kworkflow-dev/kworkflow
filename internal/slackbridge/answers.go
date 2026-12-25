package slackbridge

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/slack-go/slack"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

var runAnswers, _ = metrics.Provider().Meter("kworkflow").Int64Counter("kw_slack_run_answers_total",
	metric.WithDescription("Replies in runs' Slack threads that a run's agent was asked to answer, by outcome."))

// asked is what the run's agent has to do with a reply.
type asked struct {
	// turn is the agent's turn that answers the reply, or 0 when no agent does. held names the
	// approval for which the run kept the reply out, so that it stays open.
	turn int
	held string
	// by is when the thread gets the fixed answer instead.
	by     time.Time
	person Person
	// span sent the reply, so its answer is in the same trace.
	span trace.SpanContext
	// words are the agent's answer, once there is one, and why says why there is none.
	words, why string
	// edited says that the agent got the reply as it was before its writer changed it.
	edited bool
}

const (
	passOnKey = "pass_on"
	// quoteBlock and fateBlock are the IDs of the blocks with a person's words, and with what became
	// of their message.
	quoteBlock = "quote"
	fateBlock  = "fate"
	// agentsWords is the title of a post that holds an agent's answer.
	agentsWords = "agent"
	wordsCut    = "_The rest of my answer is too long for Slack._"
	messageGone = "That message is gone."
)

// ask sends msg to the run and to its agent.
func (b *Bridge) ask(ctx context.Context, run, channel string, msg slack.Msg, person Person, thread func() ([]slack.Message, error)) (sent inbox.AskedMessage, err error) {
	body := map[string]any{"text": unescape(msg.Text), "id": channel + "/" + msg.Timestamp, "answer": true}
	b.mu.Lock()
	t := b.threads[run]
	answers := t != nil && t.answers
	b.mu.Unlock()
	if answers {
		if me, err := b.self(ctx); err == nil {
			msgs, unread := thread()
			around, _ := b.around(ctx, me.TeamID, channel, msg, msgs, unread)
			around.HowToStop = howToStop
			body["context"] = around
		}
	}
	err = b.inbox.call(ctx, http.MethodPost, runPath(run)+"/messages", person, body, &sent)
	return sent, err
}

// turnsOf reads the turns that replies in t wait for. After an error those replies wait on, up to
// their time limit.
func (b *Bridge) turnsOf(ctx context.Context, t *thread, run inbox.RunDetail) map[int]engine.Turn {
	b.mu.Lock()
	var waiting []reply
	for _, r := range b.owed[t.run] {
		if r.turn > 0 {
			waiting = append(waiting, r)
		}
	}
	b.mu.Unlock()
	if len(waiting) == 0 || run.Close != nil {
		return nil
	}
	first := slices.MinFunc(waiting, func(a, b reply) int { return cmp.Compare(a.turn, b.turn) })
	var detail inbox.ConversationDetail
	if err := b.inbox.call(ctx, http.MethodGet, fmt.Sprintf("%s/messages?after=%d", runPath(t.run), first.turn-1), first.person, nil, &detail); err != nil {
		if statusOf(err) == http.StatusConflict {
			return nil // The run has closed, so the next poll says how it ended.
		}
		b.logger.ErrorContext(ctx, "read a run's answers", "run", t.run, "error", err)
		mark(ctx, "slack read answers", causeOf(err), t.attributes()...)
		return nil
	}
	turns := map[int]engine.Turn{}
	for _, turn := range detail.Turns {
		turns[turn.N] = turn
	}
	return turns
}

// settle takes the agent's answer from turns, and says whether there is nothing more to wait for.
// When the run is stopping, an answer from before would say that it goes on
// (TestAnAnswerAfterAStop).
func (r *reply) settle(turns map[int]engine.Turn, stopping bool) bool {
	switch {
	case r.turn == 0:
		return true
	case stopping:
		r.why = "stopping"
		return true
	}
	turn := turns[r.turn]
	r.edited = turn.Text != "" && turn.Text != unescape(r.text)
	switch turn.State {
	case engine.TurnDone:
		if r.words = strings.TrimSpace(turn.Reply); r.words == "" {
			r.why = "blank_answer"
		}
	case engine.TurnFailed:
		r.why = cmp.Or(turn.ErrorType, "failed_turn")
	default:
		r.why = "timeout"
		return time.Now().After(r.by)
	}
	return true
}

// countAnswers counts replies that a post answered and that had an agent to answer them.
func countAnswers(ctx context.Context, replies []reply) {
	for _, r := range replies {
		switch {
		case r.words != "":
			countOutcome(ctx, runAnswers, "answered")
		case r.turn > 0:
			countOutcome(ctx, runAnswers, "fixed")
		}
	}
}

// forAgent says whether run got r and has an agent to answer it.
func (r reply) forAgent(run inbox.RunDetail) bool {
	return run.Agent != "" && (r.number > 0 || r.held != "")
}

// unanswered says that run's agent should have answered r and didn't.
func (r reply) unanswered(run inbox.RunDetail) bool {
	return r.forAgent(run) && r.words == ""
}

// answerReply posts the agent's answer to r, or where run is without one, and under it what
// became of r. It posts in the trace of r.
func (b *Bridge) answerReply(ctx context.Context, t *thread, run inbox.RunDetail, r reply) {
	if r.span.IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, r.span)
	}
	ctx, span := start(ctx, "slack reply", append(t.attributes(), attribute.Int("kworkflow.turn", r.turn))...)
	defer span.End()
	if r.words == "" {
		conclude(ctx, "fixed", r.why)
	} else {
		conclude(ctx, "answered", "")
	}
	b.mu.Lock()
	under := t.latest <= r.ts
	did := t.changed[r.ts]
	b.mu.Unlock()
	if did == deleted {
		return
	}
	r.edited = r.edited || did == edited
	if err := b.post(ctx, t, []threadPost{b.ownPost(ctx, run, r, under)}); err != nil {
		fail(span, causeOf(err))
	}
}

// ownPost is the post that answers r alone. When it won't be right under r, it says whose message
// it answers (TestWhichReplyAnAnswerIsFor). Its small line tells what happened to r, and not where
// the run is. Its text, which Slack shows without the blocks, quotes nobody.
func (b *Bridge) ownPost(ctx context.Context, run inbox.RunDetail, r reply, under bool) threadPost {
	fate := strings.TrimSpace(became(run, []reply{r}))
	said, title := standing(run, ""), ""
	if r.unanswered(run) {
		said = "I couldn't answer that. " + said
	}
	words := []slack.Block{slack.NewSectionBlock(mrkdwn(said), nil, nil)}
	var foot []slack.Block
	if r.words != "" {
		parts, whole := b.render(ctx, r.words)
		said, words, title = parts[0].text, parts[0].blocks, agentsWords
		if !whole || len(parts) > 1 {
			foot = append(foot, hint(wordsCut))
		}
	}
	foot = append(foot, slack.NewContextBlock(fateBlock, mrkdwn(fate)))
	if with := run.Current(); r.held != "" && r.held == with.Discussed() {
		foot = append(foot, slack.NewActionBlock(passOnKey, passOnButton(run, r, named(run.Descriptions, with.DiscussWith))))
	}
	who := "<@" + r.user + ">"
	var top []slack.Block
	if quote := b.quote(r.text); r.edited {
		top = []slack.Block{hint(who + insteadOf[edited])}
	} else if !under && quote != "" {
		top = []slack.Block{slack.NewContextBlock(quoteBlock, mrkdwn(who+": "+escape(quote)))}
	}
	if len(top) > 0 {
		fate = who + ": " + fate
	}
	p := linePost(heardKey+r.ts, said+"\n\n"+fate)
	p.title, p.replies = title, []reply{r}
	p.styled = slices.Concat(top, words, foot)
	// shortcut: a section holds 3,000 characters, so a longer answer that Slack won't format loses its end.
	p.plain = slices.Concat(top, []slack.Block{slack.NewSectionBlock(mrkdwn(truncate(said, maxText)), nil, nil)}, foot)
	return p
}

// change is what a person did to their message since the bridge took it.
type change string

const (
	edited  change = "edited"
	deleted change = "deleted"
)

// insteadOf follows a person's name in place of the words that they changed or deleted.
var insteadOf = map[change]string{
	edited:  ", this is about your message from before you changed it.",
	deleted: ", this is about a message that's gone.",
}

// quote is the first line of a message, with names in place of mentions, or "" for one without text.
func (b *Bridge) quote(text string) string {
	if me := b.me.Load(); me != nil {
		text = b.withNames(me.TeamID, strings.ReplaceAll(text, "<@"+me.UserID+">", ""))
	}
	if text = strings.TrimSpace(unescape(slackURL.ReplaceAllString(text, "$1"))); text == "" {
		return ""
	}
	return `"` + firstLine(text) + `"`
}

// passOnButton sends r to the agent for step, and ends the approval that kept r back, and no other.
func passOnButton(run inbox.RunDetail, r reply, step string) *slack.ButtonBlockElement {
	what := fmt.Sprintf("The agent for %s gets your message as it reads now. After that, I'll ask for the decision again. This doesn't approve anything.", step)
	return slack.NewButtonBlockElement(passOnKey, r.ts+" "+r.held+" "+run.ID, plainText("Send my message to the agent")).
		WithConfirm(slack.NewConfirmationBlockObject(plainText("Ask for changes?"), plainText(what), plainText("Send"), plainText("Don't send")))
}

// readPassOn reads a pass-on button's value: the reply to send, the approval to end, and the run.
func readPassOn(value string) (ts, approval, run string, ok bool) {
	parts := strings.Split(value, " ")
	if len(parts) != 3 {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

// answerPosted is a post of ownPost as Slack has it. Its reply is replies[0].
type answerPosted struct {
	threadPost
	blocks []slack.Block
	// line says what became of a reply that an approval kept back, once that is certain.
	line string
}

// asOf is the post after what its writer did to the reply, and once there is a line. It has none of
// the words that a person changed or deleted. ok says that it differs from what was posted.
func (a *answerPosted) asOf(did change) (p threadPost, ok bool) {
	var blocks []slack.Block
	for _, block := range a.blocks {
		switch id := block.ID(); {
		case id == quoteBlock && did != "":
			who, _, _ := strings.Cut(block.(*slack.ContextBlock).ContextElements.Elements[0].(*slack.TextBlockObject).Text, ":")
			block, ok = hint(who+insteadOf[did]), true
		case id == fateBlock && a.line != "":
			block, ok = slack.NewContextBlock(fateBlock, mrkdwn(a.line)), true
		case id == passOnKey && a.line != "":
			ok = true
			continue
		}
		blocks = append(blocks, block)
	}
	p = a.threadPost
	if a.line != "" {
		p.text = cutLast(p.text, "\n\n") + "\n\n" + a.line
	}
	p.replies = slices.Clone(p.replies)
	p.opts = []slack.MsgOption{slack.MsgOptionText(p.text, false), slack.MsgOptionBlocks(blocks...)}
	p.shown = string(did) + " " + a.line
	return p, ok
}

// revise keeps the answers in t true: what they quote, and what they say of a reply that an approval
// kept back (TestWhatAPersonDeletesGoes, TestAButtonIsForOneDecision).
func (b *Bridge) revise(ctx context.Context, t *thread, run inbox.RunDetail) {
	b.mu.Lock()
	over := map[*answerPosted]reply{}
	for _, a := range t.answerPosts {
		r := &a.replies[0]
		switch {
		case r.held == "" || a.line != "":
		case t.changed[r.ts] == deleted && r.number == 0:
			a.line = messageGone
		case run.Close != nil || run.Stopping || run.Current().Discussed() != r.held:
			over[a] = *r
		}
	}
	b.mu.Unlock()
	for a, r := range over {
		if r.number == 0 && run.Close == nil {
			var known bool
			if r.number, known = b.taken(ctx, t, r); !known {
				continue
			}
		}
		if r.number > run.Messages && run.Close == nil {
			continue
		}
		b.mu.Lock()
		if r.number > 0 {
			r.held = ""
		}
		a.replies[0], a.line = r, strings.TrimSpace(became(run, []reply{r}))
		if r.number > 0 || a.line == unsure {
			delete(t.kept, r.ts)
		}
		b.mu.Unlock()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for ts, a := range t.answerPosts {
		if p, ok := a.asOf(t.changed[a.replies[0].ts]); ok {
			b.updates.want(ctx, t, ts, p)
		}
	}
}

// taken asks t's run for the number of r, which an approval kept back and its writer may have passed
// on, or 0 when the run never got it. A press can come just before a restart, or get no answer. The
// question can't pass r on: the run refuses it unless it has r's ID, and a blank text asks no agent
// (TestARunsAgentAnswersAMessage).
func (b *Bridge) taken(ctx context.Context, t *thread, r reply) (number int, known bool) {
	body := map[string]any{"text": " ", "id": t.channel + "/" + r.ts, "answer": true, "approval": r.held}
	var sent inbox.AskedMessage
	err := b.inbox.call(ctx, http.MethodPost, runPath(t.run)+"/messages", r.person, body, &sent)
	if err != nil {
		return 0, !unconfirmedBy(err)
	}
	return sent.Number, sent.Held != r.held
}

// passOnClicked sends the run the reply that value names, for the person who wrote it, when the
// approval that kept it back is still open. It sends the reply as Slack has it now, which is what
// the person sees (TestAskingForChanges). The next poll says under the answer what became of it.
func (b *Bridge) passOnClicked(ctx context.Context, value, channel, root, user string, person Person) {
	ts, approval, run, ok := readPassOn(value)
	if !ok {
		conclude(ctx, ignored, "no_answer_in_button")
		return
	}
	refuse := func(reason, why string) {
		conclude(ctx, refused, reason)
		b.tell(ctx, channel, root, user, why)
	}
	read, err := b.readThread(ctx, channel, root)
	i := slices.IndexFunc(read.all, func(m slack.Message) bool { return m.Timestamp == ts })
	switch {
	case err != nil:
		b.logger.ErrorContext(ctx, "read a thread", "channel", channel, "thread", root, "error", err)
		refuse(causeOf(err), "I couldn't read your message. Try again in a minute.")
		return
	case i < 0 || !byPerson(read.all[i].BotID, read.all[i].User, read.all[i].SubType) || read.all[i].Text == "":
		refuse("message_gone", "That message is gone, so I didn't pass it on.")
		return
	case read.all[i].User != user:
		refuse("not_the_writer", "Only <@"+read.all[i].User+"> can pass that message on. Reply with your own.")
		return
	}
	body := map[string]string{"text": unescape(read.all[i].Text), "id": channel + "/" + ts, "approval": approval}
	var sent inbox.SentMessage
	if err := b.inbox.call(ctx, http.MethodPost, runPath(run)+"/messages", person, body, &sent); err != nil {
		b.refusedBy(ctx, "pass a message on", user, err)
		why := messageRefusal(err)
		switch statusOf(err) {
		case http.StatusConflict:
			why = noMore
		case http.StatusPreconditionFailed:
			why = "That decision is over, so I didn't pass your message on. Reply here if you still want to say it."
		}
		b.tell(ctx, channel, root, user, why)
		return
	}
	conclude(ctx, accepted, "")
	b.mu.Lock()
	defer b.mu.Unlock()
	if t := b.threads[run]; t != nil {
		for _, a := range t.answerPosts {
			if a.replies[0].ts == ts {
				a.replies[0].number = sent.Number
			}
		}
	}
}

// cutLast is s up to the last sep.
func cutLast(s, sep string) string {
	if i := strings.LastIndex(s, sep); i >= 0 {
		return s[:i]
	}
	return s
}
