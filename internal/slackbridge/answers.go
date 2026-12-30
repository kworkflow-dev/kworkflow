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
	// turn is the agent's turn that answers the reply, or 0 when no agent does. discussed is
	// engine.MessageReceipt.Discussed.
	turn      int
	discussed bool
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
	// editedLate and deletedLate follow the name of somebody whose message closes an approval.
	editedLate  = ", you changed your message after I took it, so the change doesn't count. Send the new text as a new message."
	deletedLate = ", you deleted your message after I took it, so it still counts."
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
			around, _, _, err := b.around(ctx, me.TeamID, channel, msg, msgs, unread, nil)
			if err != nil {
				return sent, err
			}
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

// forAgent says whether run got r and its agent has to answer it.
func (r reply) forAgent(run inbox.RunDetail) bool {
	return run.Agent != "" && r.number > 0 && !r.discussed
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
	switch {
	case r.discussed:
		r.why = "discussed"
	case r.did != "":
		r.words, r.why = "", "message_"+string(r.did)
	}
	if r.words == "" {
		conclude(ctx, "fixed", r.why)
	} else {
		conclude(ctx, "answered", "")
	}
	if r.did == deleted && !r.discussed {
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
	var top []slack.Block
	if quote := b.quote(r.text); r.did == "" && !under && quote != "" {
		top = []slack.Block{slack.NewContextBlock(quoteBlock, mrkdwn(who+": "+escape(quote)))}
	}
	if r.discussed {
		return discussedPost(r, fate, top)
	}
	line, title := standing(run, ""), ""
	if r.did == edited {
		line = who + editedBefore
	} else if r.unanswered(run) {
		line = "I couldn't answer that. " + line
	}
	said, words := unbold(line), []slack.Block{slack.NewSectionBlock(mrkdwn(line), nil, nil)}
	var plain, foot []slack.Block
	if r.words != "" {
		parts, whole := b.render(ctx, r.words, false)
		said, words, title = parts[0].text, parts[0].blocks, agentsWords
		// shortcut: a section holds 3,000 characters, so a longer answer that Slack won't format loses its end.
		plain = []slack.Block{slack.NewSectionBlock(plainText(truncate(unescape(said), maxText)), nil, nil)}
		if !whole || len(parts) > 1 {
			foot = append(foot, hint(wordsCut))
		}
	}
	foot = append(foot, slack.NewContextBlock(fateBlock, mrkdwn(fate)))
	if len(top) > 0 {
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
func (b *apis) quote(text string) string {
	if me := b.me.Load(); me != nil {
		text = withNames(strings.ReplaceAll(text, "<@"+me.UserID+">", ""), b.config.names(me.TeamID))
	}
	if text = strings.TrimSpace(unescape(slackURL.ReplaceAllString(text, "$1"))); text == "" {
		return ""
	}
	return `"` + firstLine(text) + `"`
}

// discussedPost says what becomes of r, which closes an approval, under what top quotes of it.
func discussedPost(r reply, fate string, top []slack.Block) threadPost {
	switch r.did {
	case edited:
		fate += "\n<@" + r.user + ">" + editedLate
	case deleted:
		fate += "\n<@" + r.user + ">" + deletedLate
	}
	p := styledPost(heardKey+r.ts, unbold(fate), append(slices.Clone(top), slack.NewSectionBlock(mrkdwn(fate), nil, nil))...)
	p.replies, p.shown = []reply{r}, fate
	return p
}

// answerPosted is a post of ownPost as Slack has it. Its reply is replies[0]. It has no blocks when
// Slack took only its text.
type answerPosted struct {
	threadPost
	blocks []slack.Block
	// line says what became of a reply that closes an approval, and final that this won't change any more.
	line  string
	final bool
}

// asOf is the post after what its writer did to the reply, and as line says. It quotes no
// words that a person changed or deleted. The agent's answer to a deleted message can repeat it, so
// that goes too (TestADeletionTakesTheAnswer). ok says that the post differs from what was posted.
func (a *answerPosted) asOf(did change) (p threadPost, ok bool) {
	if r := a.replies[0]; r.discussed {
		r.did = did
		var top []slack.Block
		if did == "" && hasBlock(a.blocks, quoteBlock) {
			top = a.blocks[:1]
		}
		return discussedPost(r, a.line, top), a.line != ""
	}
	said, title := cutLast(a.text, "\n\n"), a.title
	fate := a.text[len(said):]
	var blocks []slack.Block
	gone := did == deleted && (a.title == agentsWords || hasBlock(a.blocks, quoteBlock))
	if gone {
		said, title, ok = replyRemoved, "", true
		blocks = append(blocks, slack.NewSectionBlock(mrkdwn(said), nil, nil))
	}
	for _, block := range a.blocks {
		switch id := block.ID(); {
		case gone && id != fateBlock:
			continue
		case id == quoteBlock && did == edited:
			who, _, _ := strings.Cut(block.(*slack.ContextBlock).ContextElements.Elements[0].(*slack.TextBlockObject).Text, ":")
			block, ok = hint(who+editedAfter), true
		}
		blocks = append(blocks, block)
	}
	if len(a.blocks) == 0 {
		blocks = nil
	}
	p = styledPost(a.key, said+fate, blocks...)
	p.title, p.replies, p.shown = title, slices.Clone(a.replies), string(did)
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

// revise keeps the answers in t true: what they quote, and what they say of a reply that closes an approval
// (TestWhatAPersonDeletesGoes, TestAReplyThatLosesToADecision).
func (b *Bridge) revise(ctx context.Context, t *thread, run inbox.RunDetail) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ts, a := range t.answerPosts {
		r := a.replies[0]
		if r.discussed && !a.final && (r.number <= run.Messages || run.Close != nil) {
			a.line, a.final = strings.TrimSpace(became(run, []reply{r})), run.Close != nil || !run.Waits(r.number) && !run.AsksAgain()
		}
		if p, ok := a.asOf(t.changed[r.ts]); ok {
			b.updates.want(ctx, t, ts, p)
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
