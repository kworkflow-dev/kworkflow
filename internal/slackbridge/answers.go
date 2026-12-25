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
	// turn is the agent's turn that answers the reply, or 0 when no agent does. held says that the
	// run kept the reply out, so that a decision stays open.
	turn int
	held bool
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
func (r *reply) settle(turns map[int]engine.Turn) bool {
	if r.turn == 0 {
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

// answerReply posts the agent's answer to r, or where run is without one, and under it what
// became of r. It posts in the trace of r.
func (b *Bridge) answerReply(ctx context.Context, t *thread, run inbox.RunDetail, stopper string, r reply) {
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
	if err := b.post(ctx, t, []threadPost{b.ownPost(ctx, run, stopper, r)}); err != nil {
		fail(span, causeOf(err))
	}
}

// ownPost is the post that answers r alone.
func (b *Bridge) ownPost(ctx context.Context, run inbox.RunDetail, stopper string, r reply) threadPost {
	run.Stopping = run.Stopping || stopper != ""
	fate := strings.TrimSpace(became(run, []reply{r}))
	said, title := standing(run, stopper), ""
	blocks := []slack.Block{slack.NewSectionBlock(mrkdwn(said), nil, nil)}
	if r.words != "" {
		parts, whole := b.render(ctx, r.words)
		said, blocks, title = parts[0].text, parts[0].blocks, agentsWords
		if !whole || len(parts) > 1 {
			fate = wordsCut + " " + fate
		}
	}
	p := linePost(heardKey+r.ts, said+"\n\n"+fate)
	p.title, p.replies, p.styled = title, []reply{r}, append(blocks, hint(fate))
	if r.held {
		label := "Pass it on"
		if open(run) {
			label = "Ask for changes with this"
		}
		p.styled = append(p.styled, slack.NewActionBlock(passOnKey, slack.NewButtonBlockElement(passOnKey, r.ts+" "+run.ID, plainText(label))))
	}
	return p
}

// open says whether run waits at an approval that a message would close.
func open(run inbox.RunDetail) bool {
	step := run.Current()
	return step != nil && step.DiscussWith != ""
}

func notPassed(run inbox.RunDetail) string {
	if open(run) {
		return "Not passed on, so the decision is still open."
	}
	return "Not passed on."
}

// passOnClicked sends the run the reply that value names, for the person who wrote it. It sends
// the reply as Slack has it now, which is what the person sees (TestAskingForChanges).
func (b *Bridge) passOnClicked(ctx context.Context, value, channel, root, at, user string, person Person) {
	ts, run, _ := strings.Cut(value, " ")
	refuse := func(reason, why string) {
		conclude(ctx, refused, reason)
		b.tell(ctx, channel, root, user, why)
	}
	read, err := b.readThread(ctx, channel, root)
	i := slices.IndexFunc(read.all, func(m slack.Message) bool { return m.Timestamp == ts })
	post := slices.IndexFunc(read.ours, func(m slack.Message) bool { return m.Timestamp == at })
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
	body := map[string]string{"text": unescape(read.all[i].Text), "id": channel + "/" + ts}
	if err := b.inbox.call(ctx, http.MethodPost, runPath(run)+"/messages", person, body, nil); err != nil {
		b.refusedBy(ctx, "pass a message on", user, err)
		why := messageRefusal(err)
		if statusOf(err) == http.StatusConflict {
			why = noMore
		}
		b.tell(ctx, channel, root, user, why)
		return
	}
	conclude(ctx, accepted, "")
	const passed = "Passed to the run."
	b.mu.Lock()
	t := b.threads[run]
	b.mu.Unlock()
	if t == nil || post < 0 {
		b.tell(ctx, channel, root, user, passed)
		return
	}
	old := read.ours[post]
	_, key, title := b.ours(old)
	said, _ := cutLast(old.Text, "\n\n")
	blocks := slices.DeleteFunc(old.Blocks.BlockSet, func(block slack.Block) bool {
		kind := block.BlockType()
		return kind == slack.MBTAction || kind == slack.MBTContext
	})
	p := linePost(key, said+"\n\n"+passed)
	p.title, p.replies = title, []reply{{ts: ts}}
	p.opts = append(p.opts, slack.MsgOptionBlocks(append(blocks, hint(passed))...))
	if b.update(ctx, t, at, p) != nil {
		b.tell(ctx, channel, root, user, passed)
	}
}

// cutLast is s up to the last sep, and what follows it.
func cutLast(s, sep string) (before, after string) {
	if i := strings.LastIndex(s, sep); i >= 0 {
		return s[:i], s[i+len(sep):]
	}
	return s, ""
}
