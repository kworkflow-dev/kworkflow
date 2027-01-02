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

// ReadRun shows every run in Channel, or in the thread there whose ID the run has as its Thread.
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
	place := f.Channel()
	place.Thread = run.Thread
	return chat.RunRead{Result: fault.end(), Place: place, Run: run, Asker: f.askers[call.Run]}
}

func (f *Fake) Requests(ctx context.Context, _ chat.RequestsCall) chat.Requests {
	fault, r, stop := f.begin(ctx, "Requests")
	if stop {
		return chat.Requests{Result: r}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return chat.Requests{Result: fault.end(), Agent: f.agent.answers, Requests: f.requests}
}

// StartRun starts one run for a message, whose title is its input.
func (f *Fake) StartRun(ctx context.Context, call chat.StartCall) chat.Started {
	f.mu.Lock()
	f.askedRuns = append(f.askedRuns, call)
	f.mu.Unlock()
	fault, r, stop := f.begin(ctx, "StartRun")
	if stop {
		return chat.Started{Result: r, Why: fault.Why}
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
		if call.ThreadInput != "" {
			run.Title += " with the thread as " + call.ThreadInput
		}
		if f.Starts != nil {
			f.Starts(&run)
		}
		f.runs[id], f.askers[id] = run, call.Person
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

// InterruptRun gives the run's agent its messages, as if it had ended its turn at once.
func (f *Fake) InterruptRun(ctx context.Context, call chat.InterruptCall) chat.Result {
	fault, r, stop := f.begin(ctx, "InterruptRun")
	if stop {
		return r
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	run := f.runs[call.Run]
	if run.Fate(call.Message) != engine.FateTurnEnd {
		return chat.Result{Outcome: chat.Refused, Reason: chat.Over}
	}
	run.Waiting = nil
	f.runs[call.Run] = run
	return fault.end()
}

// Again is what Calls counts the messages under that a run got when it had them.
const Again = "MessageRun again"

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
	switch {
	case slices.Contains(f.sent[call.Run], call.Message):
		f.calls[Again]++
	case run.Close != nil || run.Stopping:
		return chat.RunMessaged{Outcome: chat.Refused, Reason: chat.Over}
	default:
		f.discussed[call.Message] = run.Current().EndsOnMessage() || run.AsksAgain()
		run.Messages++
		run.Waiting = append(slices.Clone(run.Waiting), run.Messages)
		f.runs[call.Run] = run
	}
	out.Sent.Number, out.Sent.Discussed = f.send(call.Run, call.Message), f.discussed[call.Message]
	f.texts[call.Message] = cmp.Or(f.texts[call.Message], call.Text)
	if call.Answer && run.Agent != "" && !out.Sent.Discussed {
		out.Sent.Turn = f.ask(call.Place, call.Run, call.Person, call.Message, call.Text)
	}
	return out
}
