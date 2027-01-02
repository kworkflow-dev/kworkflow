package thread

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Ask is a message that the channel's agent has, until a post answers it.
type Ask struct {
	ID     string
	Person string
	At     time.Time
	// Turn is the message's in the conversation. The agent takes one turn after the other.
	Turn int
	// Near are the phrases that the message may have meant.
	Near []string `json:",omitempty"`
	// Direct and Alone are chat.Event.Direct and chat.AgentMessaged.Alone.
	Direct bool   `json:",omitempty"`
	Alone  bool   `json:",omitempty"`
	Cause  string `json:",omitempty"`
	// Text is what the last try to send the message said, when one before it may have worked with another text.
	Text string `json:",omitempty"`
	// Lost says that nobody can read the turn.
	Lost bool `json:",omitempty"`
	// Buttons are the ones that the reply shows.
	Buttons []chat.Button `json:",omitempty"`
}

// converse gives q's message to the channel's agent. The bridge adds what else the thread says, as
// background, so that this doesn't pass through Temporal.
func (t *thread) converse(ctx workflow.Context, q Queued, asked Asked) string {
	m := q.Message
	if m.Text == "" {
		t.tellOne(ctx, m.Person.ID, words(agentNoText), q.Cause)
		return "no_text"
	}
	if !t.catchAnswers(ctx, q) {
		return notYet
	}
	unsure := t.Unsure == m.ID
	t.Unsure = m.ID
	var a *Activities
	var out chat.AgentMessaged
	call := chat.AgentMessageCall{Place: t.in.Place, Person: m.Person.ID, Message: m.ID, Text: m.Text, Requests: asked.Phrases}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, t.patience(m.ID)), a.MessageAgent, Call[chat.AgentMessageCall]{Place: t.in.Place, Call: call, Cause: q.Cause}).Get(ctx, &out); err != nil {
		out.Result = lostAnswer
	}
	switch {
	case waits(ctx, out.Result, q):
		return notYet
	case out.Outcome != chat.Done:
		t.Unsure = ""
		t.tellOne(ctx, m.Person.ID, words(agentRefusal(out.Result)), q.Cause)
		return "refused"
	}
	t.Unsure = ""
	if out.Turn <= t.Turn {
		// It is a new conversation, which counts from 1 again.
		for len(t.Asked) > 0 {
			if !ended(t.turn()) {
				t.lose(ctx, chat.Gone)
			}
			t.answerFirst(ctx)
		}
	}
	t.Turn = out.Turn
	ask := Ask{ID: m.ID, Person: m.Person.ID, At: m.At, Turn: out.Turn, Near: asked.Near, Direct: q.Direct, Alone: out.Alone, Cause: q.Cause, Buttons: asked.Buttons}
	if unsure {
		ask.Text = m.Text
	}
	t.Asked = append(t.Asked, ask)
	t.Marks = append(t.Marks, Mark{ID: m.ID, Turn: out.Turn, Cause: q.Cause})
	if out.Elsewhere {
		t.tellOne(ctx, m.Person.ID, words(agentElsewhere), q.Cause)
	}
	return "taken"
}

// catchAnswers says whether q can go to the agent. A message to a conversation that ended starts another, and
// then nobody can read what the agent said last in the one before. So when the oldest message waits for longer
// than a turn takes, its answer and those after it come first (TestAConversationThatEnded).
func (t *thread) catchAnswers(ctx workflow.Context, q Queued) bool {
	for len(t.Asked) > 0 && workflow.Now(ctx).After(t.Asked[0].At.Add(engine.DefaultTurnTimeout)) {
		first := t.Asked[0].ID
		if waits(ctx, t.hearAgent(ctx), q) {
			return false
		}
		answered := func() bool { return len(t.Asked) == 0 || t.Asked[0].ID != first }
		if !answered() && !ended(t.turn()) {
			// The agent still works on it, so the conversation is open.
			return true
		}
		if _, err := workflow.AwaitWithTimeout(ctx, lateAfter, func() bool { return t.stopping || answered() }); err != nil || !answered() {
			// The chat service doesn't take the answer before it.
			return !waits(ctx, lostAnswer, q)
		}
	}
	return true
}

// talked says that the thread is one with the channel's agent.
func (t *thread) talked() bool {
	if t.Turn > 0 {
		return true
	}
	for key := range t.Told {
		if strings.HasPrefix(key, replyKey) {
			return true
		}
	}
	return false
}

// turn is that of the first message that waits, or nil when no read has it.
func (t *thread) turn() *engine.Turn {
	switch {
	case len(t.Asked) == 0:
		return nil
	case t.Asked[0].Lost:
		return &engine.Turn{N: t.Asked[0].Turn, State: engine.TurnFailed}
	case t.talk.ID == t.Asked[0].ID:
		return t.talk.Turn
	}
	return nil
}

func ended(turn *engine.Turn) bool {
	return turn != nil && (turn.State == engine.TurnDone || turn.State == engine.TurnFailed)
}

// followTalk reads what the channel's agent answered, after a signal and slowly without one, unless an
// answer waits to go out.
func (t *thread) followTalk(ctx workflow.Context) {
	for t.begin(ctx, func() bool { return t.readTalk && len(t.Asked) > 0 && !ended(t.turn()) }) {
		signaled := t.talkSignaled
		t.readTalk, t.talkSignaled = false, false
		t.hearAgent(ctx)
		if signaled && len(t.Asked) > 0 && !ended(t.turn()) {
			// The agent asks a person something, or got the answer. The inbox can list that late
			// (TestATaskThatTheInboxListsLate).
			readSoon(ctx, &t.readTalk)
		}
		t.busy--
	}
}

// hearAgent reads the turn of the first message that waits, as its writer, so that the thread shows nobody's
// answer that they may not read (TestAPersonWhoMayNotRead).
func (t *thread) hearAgent(ctx workflow.Context) chat.Result {
	first := t.Asked[0]
	var a *Activities
	var seen TalkSeen
	call := Call[TalkCall]{Place: t.in.Place, Call: TalkCall{Person: first.Person, Turn: first.Turn, Text: first.Text}, Cause: first.Cause}
	if err := t.await(ctx, workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, retried), a.ReadTalk, call), &seen, &t.talkUnread); err != nil {
		seen.Result = chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
	}
	t.talkUnread = seen.Outcome == chat.Later
	if len(t.Asked) == 0 || t.Asked[0].ID != first.ID {
		// Another conversation can have begun meanwhile, whose turns have the same numbers
		// (TestAReadOfTheConversationBefore).
		t.readTalk = true
		return seen.Result
	}
	switch {
	case seen.Outcome == chat.Done && seen.Turn != nil:
		t.talk, t.talk.ID = seen, first.ID
		if seen.Older {
			t.Asked[0].Text = ""
			t.tellOne(ctx, first.Person, line{person(first.Person), raw(editedBefore)}, first.Cause)
		}
	case seen.Outcome == chat.Done || seen.Reason == chat.Gone || seen.Reason == chat.NoAgent:
		t.lose(ctx, cmp.Or(seen.Reason, chat.Gone))
	case seen.Reason == chat.Forbidden || seen.Reason == chat.Unmapped || seen.Reason == chat.PersonRefused:
		t.Asked = slices.DeleteFunc(t.Asked, func(a Ask) bool {
			if a.Person != first.Person {
				return false
			}
			giveUp(ctx, t.in.Place, lostReply, seen.Reason, replyKey+a.ID, a.Cause)
			return true
		})
		t.readTalk = true
		note := agentNoReply
		if seen.Reason == chat.PersonRefused {
			note = personRefused
		}
		t.tellOne(ctx, first.Person, words(note), first.Cause)
	default:
		// The next slow read comes soon. After a day the answer counts as lost
		// (TestAnAnswerThatNobodyCanRead).
		t.stirred = true
		if !workflow.Now(ctx).Before(first.At.Add(keepFor)) {
			t.lose(ctx, seen.Reason)
		}
		workflow.GetLogger(ctx).Warn("read an agent's turns", "reason", seen.Reason)
	}
	t.decide = true
	return seen.Result
}

// lose has the thread answer the first message that waits as one whose turn failed, because nobody can read
// the turn.
func (t *thread) lose(ctx workflow.Context, why chat.Reason) {
	a := &t.Asked[0]
	giveUp(ctx, t.in.Place, lostReply, why, replyKey+a.ID, a.Cause)
	a.Lost = true
}

// sayTalk posts the next answer of the channel's agent, or what it asks a person before that. Answers
// come in the order of their messages, one at a time, so that the thread never holds the texts of many
// (TestManyLongAnswers).
func (t *thread) sayTalk(ctx workflow.Context) {
	if len(t.Asked) == 0 || len(t.Posts) > 0 {
		return
	}
	if ended(t.turn()) {
		t.answerFirst(ctx)
		t.readTalk = t.readTalk || len(t.Asked) > 0
		return
	}
	a := t.Asked[0]
	if t.talk.ID != a.ID {
		return
	}
	for _, item := range t.talk.Tasks {
		if t.Told[taskKey+item.ID] || !a.asks(item.ID) {
			continue
		}
		p, body := taskPost(inbox.RunDetail{}, item, nil)
		p.Parts = append(p.Parts, chat.Part{Line: line{raw("Only "), person(a.Person), raw(" can answer this.")}, Small: true})
		p.writers = []string{a.Person}
		t.Tasks = append(t.Tasks, Task{ID: item.ID, Title: cmp.Or(item.Title, item.Step), Body: body, Turn: a.Turn})
		t.queue(ctx, p, a.Cause)
	}
}

// asks says whether a's turn opened task. The conversation puts the turn's number in the IDs of the
// workflows under it.
func (a Ask) asks(task string) bool { return strings.Contains(task, fmt.Sprintf("/t%d/", a.Turn)) }

// endTurnTasks notes on each task of the channel's agent that it is over, once its turn is or its sender's
// read no longer lists it.
func (t *thread) endTurnTasks(ctx workflow.Context) {
	for i := range t.Tasks {
		task := &t.Tasks[i]
		if task.Turn == 0 || len(task.Note) > 0 {
			continue
		}
		open := false
		if len(t.Asked) > 0 && t.Asked[0].asks(task.ID) && !ended(t.turn()) {
			open = t.talk.ID != t.Asked[0].ID || t.talk.Truncated ||
				slices.ContainsFunc(t.talk.Tasks, func(item inbox.TaskItem) bool { return item.ID == task.ID })
		}
		if !open && !t.comes(ctx, task.ID) {
			task.Note = words(noLongerOpen)
		}
	}
}

// answerFirst posts the answer to the first message that waits, whose turn has ended.
func (t *thread) answerFirst(ctx workflow.Context) {
	a := t.Asked[0]
	p, outcome := a.post(*t.turn())
	t.Asked = t.Asked[1:]
	if t.Run == "" {
		// Once a run has the thread, the agent answers nothing more in it, and the run may be the one that
		// the message meant (TestARunStartsInAConversation).
		p.Parts = append(p.Parts, a.hints(!t.Called.IsZero() || t.in.Place.Whole())...)
		if outcome == "replied" {
			p.Buttons = a.Buttons
		}
	}
	count(ctx, replies, "outcome", outcome)
	t.queue(ctx, post{Post: p, writers: []string{a.Person}}, a.Cause)
}

// TalkCall reads Person's turn with the number Turn. Text, when set, is what the thread asked last.
type TalkCall struct {
	Person string
	Turn   int
	Text   string `json:",omitempty"`
}

// TalkSeen is a turn, or nil when the conversation lacks it, and the open tasks of its writer. The turn has only
// what the thread needs. Neither what people wrote nor what went wrong is in it. Older says that the agent got
// another text than TalkCall.Text.
type TalkSeen struct {
	chat.Result
	// ID is the message's whose turn this is.
	ID        string           `json:"id,omitempty"`
	Turn      *engine.Turn     `json:"turn,omitempty"`
	Older     bool             `json:"older,omitempty"`
	Tasks     []inbox.TaskItem `json:"tasks,omitempty"`
	Truncated bool             `json:"truncated,omitempty"`
}

func (a *Activities) ReadTalk(ctx context.Context, c Call[TalkCall]) (TalkSeen, error) {
	out, ok := do(ctx, a, "read talk", c, func(b *chat.Client, ctx context.Context, call TalkCall) chat.Turns {
		return b.ReadTurns(ctx, chat.TurnsCall{Place: c.Place, Person: call.Person, After: call.Turn - 1})
	})
	if !ok {
		out.Result = noBridge
	}
	seen := TalkSeen{Result: out.Result, Tasks: out.Conversation.Tasks, Truncated: out.Conversation.Truncated}
	for _, turn := range out.Conversation.Turns {
		if turn.N == c.Call.Turn {
			seen.Turn = &engine.Turn{N: turn.N, State: turn.State, Reply: turn.Reply, ErrorType: turn.ErrorType, NewSession: turn.NewSession}
			seen.Older = c.Call.Text != "" && turn.Text != "" && turn.Text != c.Call.Text
		}
	}
	return seen, retry(out.Result)
}

// MessageAgent can come again, because a conversation takes a message with one ID once.
func (a *Activities) MessageAgent(ctx context.Context, c Call[chat.AgentMessageCall]) (chat.AgentMessaged, error) {
	out, ok := do(ctx, a, "message agent", c, (*chat.Client).MessageAgent)
	if !ok {
		out.Result = noBridge
	}
	if out.Outcome == chat.Done && out.Turn < 1 {
		out.Result = lostAnswer
	}
	if out.Reason == chat.Full {
		// The writer hears that at once.
		return out, nil
	}
	return out, retry(out.Result)
}
