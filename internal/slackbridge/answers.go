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
}

const (
	passOnKey = "pass_on"
	// passedKey starts the key of the post on a reply that its writer passed on with the button.
	passedKey = "passed/"
	// maxConfirm is Slack's limit on the text of a confirm dialog.
	maxConfirm = 300
	// agentsWords is the title of a post that holds an agent's answer.
	agentsWords = "agent"
	wordsCut    = "_The rest of my answer is too long for Slack._"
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
			body["context"], _ = b.around(ctx, me.TeamID, channel, msg, msgs, unread)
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
	return r.forAgent(run) && !r.passed && r.words == ""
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
	b.mu.Unlock()
	if err := b.post(ctx, t, []threadPost{b.ownPost(ctx, run, r, under)}); err != nil {
		fail(span, causeOf(err))
	}
}

// ownPost is the post that answers r alone. When it won't be right under r, it says whose message
// it answers (TestWhichReplyAnAnswerIsFor). Its small line tells what happened to r, and not where
// the run is.
func (b *Bridge) ownPost(ctx context.Context, run inbox.RunDetail, r reply, under bool) threadPost {
	fate := strings.TrimSpace(became(run, []reply{r}))
	said, title := standing(run, ""), ""
	if r.unanswered(run) {
		said = "I couldn't answer that. " + said
	}
	words := []slack.Block{slack.NewSectionBlock(mrkdwn(said), nil, nil)}
	if r.words != "" {
		parts, whole := b.render(ctx, r.words)
		said, words, title = parts[0].text, parts[0].blocks, agentsWords
		if !whole || len(parts) > 1 {
			fate = wordsCut + " " + fate
		}
	}
	foot := []slack.Block{hint(fate)}
	if with := run.Current(); r.held != "" && r.held == with.Discussed() {
		foot = append(foot, slack.NewActionBlock(passOnKey, b.passOnButton(run, r, named(run.Descriptions, with.DiscussWith))))
	}
	var top []slack.Block
	if quote := b.quote(r.text); !under && quote != "" {
		asked := "<@" + r.user + ">: " + escape(quote)
		top, fate = []slack.Block{hint(asked)}, asked+" "+fate
	}
	p := linePost(r.key(), said+"\n\n"+fate)
	p.title, p.replies = title, []reply{r}
	p.styled = slices.Concat(top, words, foot)
	// shortcut: a section holds 3,000 characters, so a longer answer that Slack won't format loses its end.
	p.plain = slices.Concat(top, []slack.Block{slack.NewSectionBlock(mrkdwn(truncate(said, maxText)), nil, nil)}, foot)
	return p
}

// quote is the first line of a message, with names in place of mentions, or "" for one without text.
func (b *Bridge) quote(text string) string {
	if me := b.me.Load(); me != nil {
		text = b.withNames(me.TeamID, strings.ReplaceAll(text, "<@"+me.UserID+">", ""))
	}
	if text = strings.TrimSpace(unescape(slackURL.ReplaceAllString(text, "$1"))); text == "" {
		return ""
	}
	return `"` + oneLine(text) + `"`
}

// passOnButton sends r to the agent for step, and ends the approval that kept r back, and no other.
func (b *Bridge) passOnButton(run inbox.RunDetail, r reply, step string) *slack.ButtonBlockElement {
	what := fmt.Sprintf("%s\n\nThe agent for %s gets your message as it reads now. After that, I'll ask for the decision again. This doesn't approve anything.", b.quote(r.text), step)
	return slack.NewButtonBlockElement(passOnKey, r.ts+" "+r.held+" "+run.ID, plainText("Send my message to the agent")).
		WithConfirm(slack.NewConfirmationBlockObject(plainText("Ask for changes?"), plainText(truncate(what, maxConfirm)), plainText("Send"), plainText("Don't send")))
}

// offer is a post with a pass-on button, which goes when approval ends.
type offer struct {
	approval string
	// without is the post without the button.
	without threadPost
}

// offerIn finds the pass-on button in blocks, which Slack shows for p with text.
func offerIn(p threadPost, text string, blocks []slack.Block) (offer, bool) {
	for i, block := range blocks {
		actions, ok := block.(*slack.ActionBlock)
		if !ok || len(actions.Elements.ElementSet) != 1 {
			continue
		}
		if button, ok := actions.Elements.ElementSet[0].(*slack.ButtonBlockElement); ok && button.ActionID == passOnKey {
			_, approval, _, _ := readPassOn(button.Value)
			p.opts = []slack.MsgOption{slack.MsgOptionText(text, false), slack.MsgOptionBlocks(slices.Delete(slices.Clone(blocks), i, i+1)...)}
			p.shown = "without a button"
			return offer{approval, p}, true
		}
	}
	return offer{}, false
}

// readPassOn reads a pass-on button's value: the reply to send, the approval to end, and the run.
func readPassOn(value string) (ts, approval, run string, ok bool) {
	parts := strings.Split(value, " ")
	if len(parts) != 3 {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

// withdraw takes the pass-on buttons off the posts in t whose approval run no longer has open.
func (b *Bridge) withdraw(ctx context.Context, t *thread, run inbox.RunDetail) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ts, o := range t.offers {
		if run.Close != nil || run.Stopping || run.Current().Discussed() != o.approval {
			b.updates.want(ctx, t, ts, o.without)
			delete(t.offers, ts)
		}
	}
}

// passOnClicked sends the run the reply that value names, for the person who wrote it, when the
// approval that kept it back is still open. It sends the reply as Slack has it now, which is what
// the person sees (TestAskingForChanges). The next poll says in the thread what became of it.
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
	b.expectAnswer(ctx, run)
	b.owe(run, reply{ts: ts, user: user, text: read.all[i].Text, number: sent.Number, passed: true})
}

// cutLast is s up to the last sep.
func cutLast(s, sep string) string {
	if i := strings.LastIndex(s, sep); i >= 0 {
		return s[:i]
	}
	return s
}
