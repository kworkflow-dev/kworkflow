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
}

// converse gives q's message to the channel's agent. The bridge adds what else the thread says, as
// background, so that this doesn't pass through Temporal.
func (t *thread) converse(ctx workflow.Context, q Queued, asked Asked) string {
	m := q.Message
	if m.Text == "" {
		t.tellOne(ctx, m.Person.ID, words(agentNoText), q.Cause)
		return "no_text"
	}
	if len(t.Asked) > 0 && workflow.Now(ctx).After(t.Asked[0].At.Add(engine.DefaultTurnTimeout)) && waits(ctx, t.hearAgent(ctx), q) {
		// A message to a conversation that ended starts another, and then nobody can read what the agent
		// said last in the one before (TestAConversationThatEnded).
		return notYet
	}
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
		t.tellOne(ctx, m.Person.ID, words(agentRefusal(out.Result)), q.Cause)
		return "refused"
	}
	if out.Turn <= t.Turn {
		// It is a new conversation, which counts from 1 again.
		for _, a := range t.Asked {
			if !ended(t.turnOf(a)) {
				t.lose(ctx, a, chat.Gone)
			}
			t.reply(ctx, a, t.turnOf(a))
		}
		t.Asked, t.talk = nil, TalkSeen{}
	}
	t.Turn = out.Turn
	t.Asked = append(t.Asked, Ask{ID: m.ID, Person: m.Person.ID, At: m.At, Turn: out.Turn, Near: asked.Near, Direct: q.Direct, Alone: out.Alone, Cause: q.Cause})
	if out.Elsewhere {
		t.tellOne(ctx, m.Person.ID, words(agentElsewhere), q.Cause)
	}
	return "taken"
}

// talked says that the channel's agent has answered in the thread.
func (t *thread) talked() bool {
	for key := range t.Told {
		if strings.HasPrefix(key, replyKey) {
			return true
		}
	}
	return false
}

// turnOf is a's turn as the last read had it, or nil.
func (t *thread) turnOf(a Ask) *engine.Turn {
	if i := slices.IndexFunc(t.talk.Turns, func(turn engine.Turn) bool { return turn.N == a.Turn }); i >= 0 {
		return &t.talk.Turns[i]
	}
	return nil
}

func ended(turn *engine.Turn) bool {
	return turn != nil && (turn.State == engine.TurnDone || turn.State == engine.TurnFailed)
}

// followTalk reads what the channel's agent answered, after a signal and slowly without one, unless an
// answer waits to go out.
func (t *thread) followTalk(ctx workflow.Context) {
	for t.begin(ctx, func() bool { return t.readTalk && len(t.Asked) > 0 && !ended(t.turnOf(t.Asked[0])) }) {
		signaled := t.talkSignaled
		t.readTalk, t.talkSignaled = false, false
		t.hearAgent(ctx)
		if signaled && len(t.Asked) > 0 && !ended(t.turnOf(t.Asked[0])) {
			// The agent asks a person something, or got the answer. The inbox can list that late
			// (TestATaskThatTheInboxListsLate).
			workflow.Go(ctx, func(ctx workflow.Context) {
				if workflow.Sleep(ctx, clickWait) == nil {
					t.readTalk = true
				}
			})
		}
		t.busy--
	}
}

// hearAgent reads the turns that the thread waits for.
func (t *thread) hearAgent(ctx workflow.Context) chat.Result {
	first := t.Asked[0]
	call := TalkCall{After: first.Turn - 1}
	for _, a := range t.Asked {
		if !slices.Contains(call.People, a.Person) {
			call.People = append(call.People, a.Person)
		}
	}
	var a *Activities
	var seen TalkSeen
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, retried), a.ReadTalk, Call[TalkCall]{Place: t.in.Place, Call: call, Cause: first.Cause}).Get(ctx, &seen); err != nil {
		seen.Result = chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}
	}
	if len(t.Asked) == 0 || t.Asked[0].ID != first.ID {
		// Another conversation can have begun meanwhile, whose turns have the same numbers.
		t.readTalk = true
		return seen.Result
	}
	switch {
	case seen.Outcome == chat.Done:
		t.talk = seen
		if t.turnOf(first) == nil {
			t.lose(ctx, first, chat.Gone)
		}
	case seen.Reason == chat.Gone || seen.Reason == chat.NoAgent:
		t.talk = TalkSeen{}
		for _, a := range t.Asked {
			t.lose(ctx, a, seen.Reason)
		}
	case seen.Reason == chat.Forbidden || seen.Reason == chat.Unmapped:
		asked := t.Asked
		t.Asked = nil
		for i, a := range asked {
			giveUp(ctx, t.in.Place, lostReply, seen.Reason, replyKey+a.ID, a.Cause)
			if !slices.ContainsFunc(asked[:i], func(b Ask) bool { return b.Person == a.Person }) {
				t.tellOne(ctx, a.Person, words(agentNoReply), a.Cause)
			}
		}
	default:
		// The next slow read comes soon. After a day the answer counts as lost
		// (TestAnAnswerThatNobodyCanRead).
		t.stirred = true
		for _, a := range t.Asked {
			if !workflow.Now(ctx).Before(a.At.Add(keepFor)) {
				t.lose(ctx, a, seen.Reason)
			}
		}
		workflow.GetLogger(ctx).Warn("read an agent's turns", "reason", seen.Reason)
	}
	t.decide = true
	return seen.Result
}

// lose has the thread answer a as one whose turn failed, because the conversation no longer has it.
func (t *thread) lose(ctx workflow.Context, a Ask, why chat.Reason) {
	giveUp(ctx, t.in.Place, lostReply, why, replyKey+a.ID, a.Cause)
	t.talk.Turns = append(slices.DeleteFunc(t.talk.Turns, func(turn engine.Turn) bool { return turn.N == a.Turn }), engine.Turn{N: a.Turn, State: engine.TurnFailed})
}

// sayTalk posts the next answer of the channel's agent, or what it asks a person before that. Answers
// come in the order of their messages, one at a time.
func (t *thread) sayTalk(ctx workflow.Context) {
	if len(t.Asked) == 0 || len(t.Posts) > 0 {
		return
	}
	a := t.Asked[0]
	if turn := t.turnOf(a); ended(turn) {
		t.Asked = t.Asked[1:]
		t.reply(ctx, a, turn)
		// The read can have been before the agent ended the next turn, or too large for it.
		t.readTalk = t.readTalk || len(t.Asked) > 0 && t.turnOf(t.Asked[0]) == nil
		return
	}
	for _, item := range t.talk.Tasks {
		if t.Told[taskKey+item.ID] || !a.asks(item.ID) {
			continue
		}
		p, body := taskPost(inbox.RunDetail{}, item)
		p.Parts = append(p.Parts, chat.Part{Line: line{raw("Only "), person(a.Person), raw(" can answer this.")}, Small: true})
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
		if len(t.Asked) > 0 && t.Asked[0].asks(task.ID) && !ended(t.turnOf(t.Asked[0])) {
			open = t.talk.As != t.Asked[0].Person || t.talk.Truncated ||
				slices.ContainsFunc(t.talk.Tasks, func(item inbox.TaskItem) bool { return item.ID == task.ID })
		}
		if !open && !t.comes(ctx, task.ID) {
			task.Note = words(noLongerOpen)
		}
	}
}

// reply posts turn as the answer to a.
func (t *thread) reply(ctx workflow.Context, a Ask, turn *engine.Turn) {
	p, outcome := a.post(*turn)
	if t.Run == "" {
		// Once a run has the thread, the agent answers nothing more in it, and the run may be the one that
		// the message meant (TestARunStartsInAConversation).
		p.Parts = append(p.Parts, a.hints(!t.Called.IsZero())...)
	}
	count(ctx, replies, "outcome", outcome)
	t.queue(ctx, post{Post: p}, a.Cause)
}

// TalkCall reads the turns after After as the first of People whom the inbox lets.
type TalkCall struct {
	People []string
	After  int
}

// TalkSeen is what As read of a conversation. A turn has only what the thread needs. Neither what people
// wrote nor what went wrong is in it.
type TalkSeen struct {
	chat.Result
	As        string           `json:"as,omitempty"`
	Turns     []engine.Turn    `json:"turns,omitempty"`
	Tasks     []inbox.TaskItem `json:"tasks,omitempty"`
	Truncated bool             `json:"truncated,omitempty"`
}

func (a *Activities) ReadTalk(ctx context.Context, c Call[TalkCall]) (TalkSeen, error) {
	var refused chat.Result
	for _, who := range c.Call.People {
		out, ok := do(ctx, a, "read talk", c, func(b *chat.Client, ctx context.Context, call TalkCall) chat.Turns {
			return b.ReadTurns(ctx, chat.TurnsCall{Place: c.Place, Person: who, After: call.After})
		})
		if !ok {
			out.Result = noBridge
		}
		if out.Outcome == chat.Done {
			seen := TalkSeen{Result: out.Result, As: who, Tasks: out.Conversation.Tasks, Truncated: out.Conversation.Truncated}
			for _, turn := range out.Conversation.Turns {
				seen.Turns = append(seen.Turns, engine.Turn{N: turn.N, State: turn.State, Reply: turn.Reply, ErrorType: turn.ErrorType, NewSession: turn.NewSession})
			}
			return seen, nil
		}
		if err := retry(out.Result); err != nil {
			return TalkSeen{}, err
		}
		if refused.Outcome == "" {
			refused = out.Result
		}
	}
	return TalkSeen{Result: refused}, nil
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
