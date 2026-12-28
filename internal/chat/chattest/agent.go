package chattest

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// Elsewhere is a link to another channel.
const Elsewhere = "fake://another-channel/1"

// AgentAsk is a message that the agent got, and what people had written in the thread, which is its context.
type AgentAsk struct {
	chat.AgentMessageCall
	Around []string
}

// agent is the one that answers in the channels. over are the conversations that ended, and tasks are open
// ones, both by talk. barred are the people who may not read.
type agent struct {
	answers, alone bool
	// truncated leaves out open tasks, and single all turns but the first of a read.
	truncated, single bool
	asks              []AgentAsk
	over              map[string]bool
	tasks             map[string][]inbox.TaskItem
	barred            map[string]bool
}

// AgentAnswers has an agent answer in every channel.
func (f *Fake) AgentAnswers() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agent.answers = true
}

// AgentHearsOnly has the agent get no context.
func (f *Fake) AgentHearsOnly() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agent.alone = true
}

// Asked are the messages that the agent got, in order.
func (f *Fake) Asked() []AgentAsk {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.agent.asks)
}

// EndTalk ends the conversation at place. The next message starts another.
func (f *Fake) EndTalk(place chat.Place) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agent.over[talk(place, "")] = true
}

// ForgetTalk has the inbox no longer know the conversation at place.
func (f *Fake) ForgetTalk(place chat.Place) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forget(talk(place, ""))
}

func (f *Fake) forget(key string) {
	delete(f.turns, key)
	delete(f.sent, "turns of "+key)
	delete(f.agent.over, key)
	delete(f.agent.tasks, key)
}

// MayNotRead has the inbox let person send messages to the agent and read no replies.
func (f *Fake) MayNotRead(person string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agent.barred[person] = true
}

// HideTasks has the inbox leave out open tasks and say so.
func (f *Fake) HideTasks() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agent.truncated = true
}

// OneTurnARead has a read return one turn, as if the next were too large for it.
func (f *Fake) OneTurnARead() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agent.single = true
}

// AskPerson has turn n at place wait for its sender's answer to task, whose ID this returns.
func (f *Fake) AskPerson(place chat.Place, n int, task inbox.TaskItem) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := talk(place, "")
	task.ID = fmt.Sprintf("conv/team-a/coder/abc/r1/t%d/h%d", n, len(f.agent.tasks[key])+1)
	f.agent.tasks[key] = append(f.agent.tasks[key], task)
	return task.ID
}

// Answered has the task at place answered in the inbox.
func (f *Fake) Answered(place chat.Place, task string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answered(talk(place, ""), task)
}

func (f *Fake) answered(key, task string) {
	f.agent.tasks[key] = slices.DeleteFunc(f.agent.tasks[key], func(t inbox.TaskItem) bool { return t.ID == task })
}

func (f *Fake) MessageAgent(ctx context.Context, call chat.AgentMessageCall) chat.AgentMessaged {
	fault, r, stop := f.begin(ctx, "MessageAgent")
	if stop {
		return chat.AgentMessaged{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := talk(call.Place, "")
	if f.agent.over[key] {
		f.forget(key)
	}
	before := len(f.turns[key])
	out := chat.AgentMessaged{Result: fault.end(), Alone: f.agent.alone, Elsewhere: strings.Contains(call.Text, Elsewhere)}
	f.marked[call.Message] = true
	out.Turn = f.ask(call.Place, "", call.Person, call.Message, call.Text)
	if len(f.turns[key]) > before {
		ask := AgentAsk{AgentMessageCall: call}
		for _, m := range f.messages {
			if m.Place == call.Place && m.Person != nil && m.ID != call.Message && !f.agent.alone {
				ask.Around = append(ask.Around, m.Text)
			}
		}
		f.agent.asks = append(f.agent.asks, ask)
	}
	return out
}

// maxTurns is about how much of the turns an agent's conversation gives at once.
const maxTurns = 1536 << 10

// ReadTurns lists a turn's tasks only for its sender, as the inbox does.
func (f *Fake) ReadTurns(ctx context.Context, call chat.TurnsCall) (out chat.Turns) {
	fault, r, stop := f.begin(ctx, "ReadTurns")
	if stop {
		return chat.Turns{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := talk(call.Place, call.Run)
	turns := f.turns[key]
	switch {
	case call.Run == "" && f.agent.barred[call.Person]:
		return chat.Turns{Outcome: chat.Refused, Reason: chat.Forbidden}
	case call.Run == "" && len(turns) == 0:
		return chat.Turns{Outcome: chat.Refused, Reason: chat.Gone}
	}
	out.Result = fault.end()
	out.Conversation.Turns = slices.Clone(turns[min(call.After, len(turns)):])
	size := 0
	for i, turn := range out.Conversation.Turns {
		encoded, _ := json.Marshal(turn)
		if size += len(encoded); i > 0 && (f.agent.single || size > maxTurns) {
			out.Conversation.Turns = out.Conversation.Turns[:i]
			break
		}
	}
	if f.agent.truncated {
		out.Conversation.Truncated = true
		return out
	}
	for _, task := range f.agent.tasks[key] {
		if slices.ContainsFunc(turns, func(t engine.Turn) bool {
			return t.From == call.Person && strings.Contains(task.ID, fmt.Sprintf("/t%d/", t.N))
		}) {
			out.Conversation.Tasks = append(out.Conversation.Tasks, task)
		}
	}
	return out
}
