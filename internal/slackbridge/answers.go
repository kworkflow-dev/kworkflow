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
	// did is what became of the reply since the agent got it.
	did change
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
	// editedAfter and editedBefore follow a person's name.
	editedAfter  = ", this is about your message from before you changed it."
	editedBefore = ", you changed your message before I answered, and I got only the old text. Send the new text as a new message."
	replyRemoved = "The message I replied to was deleted, so I removed my reply."
	notPassedOn  = "I didn't pass your message on."
	// maybePassedOn is for a message that is gone, whose writer a restarted bridge doesn't know.
	maybePassedOn = "If you pressed the button, the agent may have your message."
)

// ask sends msg to the run and to its agent.
func (b *Bridge) ask(ctx context.Context, run, channel string, msg slack.Msg, person Person, thread func() ([]slack.Message, error)) (sent inbox.AskedMessage, err error) {
	body := map[string]any{"text": unescape(msg.Text), "id": channel + "/" + msg.Timestamp, "answer": true}
	b.mu.Lock()
	t := b.threads[run]
	// Before the first poll the bridge doesn't know the run's agent, and a run without one ignores the
	// context (TestAskingWhereARunStarted).
	answers := t == nil || t.answers
	b.mu.Unlock()
	if answers {
		if me, err := b.self(ctx); err == nil {
			msgs, unread := thread()
			around, _ := b.around(ctx, me.TeamID, channel, msg, msgs, unread, nil)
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
// (TestAnAnswerAfterAStop). An answer to a text that its writer changed can repeat what they took out
// (TestAnEditBeforeTheAnswer).
func (r *reply) settle(turns map[int]engine.Turn, stopping bool) bool {
	switch {
	case r.turn == 0:
		return true
	case stopping:
		r.why = "stopping"
		return true
	}
	turn := turns[r.turn]
	if turn.Text != "" && turn.Text != unescape(r.text) {
		r.did = edited
	}
	switch {
	case r.did == edited:
	case turn.State == engine.TurnDone:
		if r.words = strings.TrimSpace(turn.Reply); r.words == "" {
			r.why = "blank_answer"
		}
	case turn.State == engine.TurnFailed:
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
	b.mu.Lock()
	under := t.latest <= r.ts
	r.did = cmp.Or(t.changed[r.ts], r.did)
	b.mu.Unlock()
	if r.did != "" {
		r.words, r.why = "", "message_"+string(r.did)
	}
	if r.words == "" {
		conclude(ctx, "fixed", r.why)
	} else {
		conclude(ctx, "answered", "")
	}
	if r.did == deleted {
		return
	}
	if err := b.post(ctx, t, []threadPost{b.ownPost(ctx, run, r, under)}); err != nil {
		fail(span, causeOf(err))
	}
}

// ownPost is the post that answers r alone. When it won't be right under r, it says whose message
// it answers (TestWhichReplyAnAnswerIsFor). Its small line tells what happened to r, and not where
// the run is. Its text, which Slack shows without the blocks, quotes nobody.
func (b *Bridge) ownPost(ctx context.Context, run inbox.RunDetail, r reply, under bool) threadPost {
	fate := strings.TrimSpace(became(run, []reply{r}))
	who := "<@" + r.user + ">"
	line, title := standing(run, ""), ""
	if r.did == edited {
		line = who + editedBefore
	} else if r.unanswered(run) {
		line = "I couldn't answer that. " + line
	}
	said, words := unbold(line), []slack.Block{slack.NewSectionBlock(mrkdwn(line), nil, nil)}
	var plain, foot []slack.Block
	if r.words != "" {
		parts, whole := b.render(ctx, r.words)
		said, words, title = parts[0].text, parts[0].blocks, agentsWords
		// shortcut: a section holds 3,000 characters, so a longer answer that Slack won't format loses its end.
		plain = []slack.Block{slack.NewSectionBlock(plainText(truncate(unescape(said), maxText)), nil, nil)}
		if !whole || len(parts) > 1 {
			foot = append(foot, hint(wordsCut))
		}
	}
	foot = append(foot, slack.NewContextBlock(fateBlock, mrkdwn(fate)))
	if with := run.Current(); r.held != "" && r.held == with.Discussed() {
		foot = append(foot, slack.NewActionBlock(passOnKey, passOnButton(r, named(run.Descriptions, with.DiscussWith))))
	}
	var top []slack.Block
	if quote := b.quote(r.text); r.did == "" && !under && quote != "" {
		top = []slack.Block{slack.NewContextBlock(quoteBlock, mrkdwn(who+": "+escape(quote)))}
		fate = who + ": " + fate
	}
	p := styledPost(heardKey+r.ts, said+"\n\n"+unbold(fate), slices.Concat(top, words, foot)...)
	p.title, p.replies = title, []reply{r}
	if len(plain) > 0 {
		p.plain = slices.Concat(top, plain, foot)
	}
	return p
}

// change is what a person did to their message since the bridge took it.
type change string

const (
	edited  change = "edited"
	deleted change = "deleted"
)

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
func passOnButton(r reply, step string) *slack.ButtonBlockElement {
	what := fmt.Sprintf("The agent for %s gets your message as it reads now. After that, I'll ask for the decision again. This doesn't approve anything.", step)
	return slack.NewButtonBlockElement(passOnKey, r.ts, plainText("Send my message to the agent")).
		WithConfirm(slack.NewConfirmationBlockObject(plainText("Ask for changes?"), plainText(what), plainText("Send"), plainText("Don't send")))
}

// answerPosted is a post of ownPost as Slack has it. Its reply is replies[0]. It has no blocks when
// Slack took only its text.
type answerPosted struct {
	threadPost
	blocks []slack.Block
	// line says what became of a reply that an approval kept back, once that is certain.
	line string
}

// asOf is the post after what its writer did to the reply, and once there is a line. It quotes no
// words that a person changed or deleted. The agent's answer to a deleted message can repeat it, so
// that goes too (TestADeletionTakesTheAnswer). ok says that the post differs from what was posted.
func (a *answerPosted) asOf(did change) (p threadPost, ok bool) {
	said, title := cutLast(a.text, "\n\n"), a.title
	fate := a.text[len(said):]
	if a.line != "" {
		fate = "\n\n" + unbold(a.line)
	}
	var blocks []slack.Block
	gone := did == deleted && (a.title == agentsWords || hasBlock(a.blocks, quoteBlock))
	if gone {
		said, title, ok = replyRemoved, "", true
		blocks = append(blocks, slack.NewSectionBlock(mrkdwn(said), nil, nil))
	}
	for _, block := range a.blocks {
		switch id := block.ID(); {
		case gone && id != fateBlock && id != passOnKey:
			continue
		case id == quoteBlock && did == edited:
			who, _, _ := strings.Cut(block.(*slack.ContextBlock).ContextElements.Elements[0].(*slack.TextBlockObject).Text, ":")
			block, ok = hint(who+editedAfter), true
		case id == fateBlock && a.line != "":
			block, ok = slack.NewContextBlock(fateBlock, mrkdwn(a.line)), true
		case id == passOnKey && a.line != "":
			ok = true
			continue
		}
		blocks = append(blocks, block)
	}
	p = styledPost(a.key, said+fate)
	if len(a.blocks) > 0 {
		p.opts = append(p.opts, slack.MsgOptionBlocks(blocks...))
	}
	p.title, p.replies, p.shown = title, slices.Clone(a.replies), string(did)+" "+a.line
	return p, ok
}

// answersOne says that p is a post of ownPost. The run's last post can also have one reply.
func (p threadPost) answersOne() bool {
	return strings.HasPrefix(p.key, heardKey) && len(p.replies) == 1
}

// keep has t's posts that answer one reply, for revise.
func (b *Bridge) keep(t *thread, ts string, p threadPost, blocks []slack.Block) {
	if !p.answersOne() {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	t.answerPosts[ts] = &answerPosted{threadPost: p, blocks: blocks}
}

func hasBlock(blocks []slack.Block, id string) bool {
	return slices.ContainsFunc(blocks, func(block slack.Block) bool { return block.ID() == id })
}

// revise keeps the answers in t true: what they quote, and what they say of a reply that an approval
// kept back (TestWhatAPersonDeletesGoes, TestAButtonIsForOneDecision).
func (b *Bridge) revise(ctx context.Context, t *thread, run inbox.RunDetail) {
	b.mu.Lock()
	over := map[*answerPosted]reply{}
	for _, a := range t.answerPosts {
		r := a.replies[0]
		r.did = t.changed[r.ts]
		if r.held != "" && a.line == "" && (r.did == deleted || run.Close != nil || run.Stopping || run.Current().Discussed() != r.held) {
			over[a] = r
		}
	}
	b.mu.Unlock()
	for a, r := range over {
		stranger := r.person.User == ""
		if r.number == 0 && run.Close == nil && !stranger {
			var known bool
			if r.number, known = b.taken(ctx, t, r); !known {
				continue
			}
		}
		if r.number > run.Messages && run.Close == nil {
			continue
		}
		b.mu.Lock()
		if r.number == 0 && a.replies[0].number > 0 {
			b.mu.Unlock()
			continue // A press came since, so the next poll has its number.
		}
		if r.number > 0 {
			r.held = ""
		}
		switch {
		case r.number == 0 && stranger:
			a.line = maybePassedOn
		case r.number == 0 && r.did == deleted && run.Close == nil:
			a.line = notPassedOn
		default:
			a.line = strings.TrimSpace(became(run, []reply{r}))
		}
		if r.number > 0 || a.line == unsure {
			delete(t.kept, r.ts)
		} else if r.did == deleted {
			r.held = "" // The line stands, also after a restart.
		}
		a.replies[0] = r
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
	// The run can't get a deleted message any more. Any other may still be sent.
	return sent.Number, sent.Held != r.held || r.did == deleted
}

// passOnClicked sends the run the reply at ts, for the person who wrote it, when the approval that
// kept it back is still open. The metadata of the post with the button names the run and that
// approval. It sends the reply as Slack has it now, which is what the person sees
// (TestAskingForChanges). The next poll says under the answer what became of it.
func (b *Bridge) passOnClicked(ctx context.Context, ts, channel, root, user string, person Person) {
	refuse := func(reason, why string) {
		conclude(ctx, refused, reason)
		b.tell(ctx, channel, root, user, why)
	}
	read, err := b.readThread(ctx, channel, root)
	i := slices.IndexFunc(read.all, func(m slack.Message) bool { return m.Timestamp == ts })
	var run, approval string
	for _, m := range read.ours {
		for _, r := range repliesTo(m) {
			if r.ts == ts {
				run, _, _ = b.ours(m)
				approval = r.held
			}
		}
	}
	b.mu.Lock()
	t := b.threads[run]
	gone := t != nil && t.changed[ts] == deleted
	b.mu.Unlock()
	switch {
	case err != nil:
		b.logger.ErrorContext(ctx, "read a thread", "channel", channel, "thread", root, "error", err)
		refuse(causeOf(err), "I couldn't read your message. Try again in a minute.")
		return
	case gone || i < 0 || !byPerson(read.all[i].BotID, read.all[i].User, read.all[i].SubType) || read.all[i].Text == "":
		refuse("message_gone", "That message is gone, so I didn't pass it on.")
		return
	case read.all[i].User != user:
		refuse("not_the_writer", "Only <@"+read.all[i].User+"> can pass that message on. Reply with your own.")
		return
	case approval == "":
		conclude(ctx, ignored, "already_passed_on")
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
			if r := &a.replies[0]; r.ts == ts {
				r.number, r.held, a.line = sent.Number, approval, ""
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
