package chattest

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

func (f *Fake) ReadRun(ctx context.Context, call chat.RunCall) chat.RunRead {
	fault, r, stop := f.begin(ctx, "ReadRun")
	if stop {
		return chat.RunRead{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	run, ok := f.runs[call.Run]
	if !ok {
		return chat.RunRead{Outcome: chat.Refused, Reason: chat.Gone}
	}
	return chat.RunRead{Result: fault.end(), Run: run}
}

func (f *Fake) Requests(ctx context.Context, _ chat.RequestsCall) chat.Requests {
	fault, r, stop := f.begin(ctx, "Requests")
	if stop {
		return chat.Requests{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return chat.Requests{Result: fault.end(), Agent: f.agent, Requests: f.requests}
}

// StartRun starts one run for a message, whose title is its input.
func (f *Fake) StartRun(ctx context.Context, call chat.StartCall) chat.Started {
	fault, r, stop := f.begin(ctx, "StartRun")
	if stop {
		return chat.Started{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.started[call.Message]
	key := fmt.Sprint(call.Namespace, call.Workflow, call.Input)
	if open := f.open[key]; id == "" && f.keyed && open != "" && f.runs[open].Close == nil {
		return chat.Started{Result: fault.end(), Run: inbox.Started{ID: open, AlreadyOpen: true}}
	}
	if id == "" {
		id = fmt.Sprintf("run/%s/%s/%s-%d", call.Namespace, call.Workflow, call.Place.Channel, len(f.started)+1)
		f.started[call.Message], f.open[key] = id, id
		f.starts = append(f.starts, id)
		var run inbox.RunDetail
		run.ID, run.Workflow, run.Status = id, call.Workflow, string(engine.ExecutionRunning)
		run.Title = fmt.Sprint(call.Input)
		f.runs[id] = run
	}
	return chat.Started{Result: fault.end(), Run: inbox.Started{ID: id}}
}

func talk(place chat.Place, run string) string {
	if run != "" {
		return run
	}
	return place.Channel + "/" + place.Thread
}

// send is the number of message among those sent to key, which has each once.
func (f *Fake) send(key, message string) int {
	i := slices.Index(f.sent[key], message)
	if i < 0 {
		i = len(f.sent[key])
		f.sent[key] = append(f.sent[key], message)
	}
	return i + 1
}

func (f *Fake) ask(place chat.Place, run, person, message, text string) int {
	key := talk(place, run)
	n := f.send("turns of "+key, message)
	if n > len(f.turns[key]) {
		f.turns[key] = append(f.turns[key], engine.Turn{N: n, From: person, At: f.now(), Text: text, State: engine.TurnWaiting})
	}
	return n
}

func (f *Fake) MessageRun(ctx context.Context, call chat.RunMessageCall) (out chat.RunMessaged) {
	fault, r, stop := f.begin(ctx, "MessageRun")
	if stop {
		return chat.RunMessaged{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out.Result = fault.end()
	out.Sent.ID = call.Message
	run := f.runs[call.Run]
	open := run.Current().Discussed()
	switch {
	case slices.Contains(f.sent[call.Run], call.Message):
	case run.Close != nil || run.Stopping:
		return chat.RunMessaged{Outcome: chat.Refused, Reason: chat.Over}
	case call.Approval != "" && call.Approval != open:
		return chat.RunMessaged{Outcome: chat.Refused, Reason: chat.ApprovalOver}
	case call.Answer && run.Agent != "" && open != "":
		out.Sent.Held = open
	default:
		run.Messages++
		run.Waiting = append(slices.Clone(run.Waiting), run.Messages)
		f.runs[call.Run] = run
	}
	if out.Sent.Held == "" {
		out.Sent.Number = f.send(call.Run, call.Message)
		f.texts[call.Message] = cmp.Or(f.texts[call.Message], call.Text)
	}
	if call.Answer && run.Agent != "" {
		out.Sent.Turn = f.ask(call.Place, call.Run, call.Person, call.Message, call.Text)
	}
	return out
}

func (f *Fake) MessageAgent(ctx context.Context, call chat.AgentMessageCall) chat.AgentMessaged {
	fault, r, stop := f.begin(ctx, "MessageAgent")
	if stop {
		return chat.AgentMessaged{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return chat.AgentMessaged{Result: fault.end(), Turn: f.ask(call.Place, "", call.Person, call.Message, call.Text)}
}

func (f *Fake) ReadTurns(ctx context.Context, call chat.TurnsCall) (out chat.Turns) {
	fault, r, stop := f.begin(ctx, "ReadTurns")
	if stop {
		return chat.Turns{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out.Result = fault.end()
	turns := f.turns[talk(call.Place, call.Run)]
	out.Conversation.Turns = slices.Clone(turns[min(call.After, len(turns)):])
	return out
}
