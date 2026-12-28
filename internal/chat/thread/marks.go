package thread

import (
	"context"
	"slices"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// Mark is on a person's message while the bot has it and its answer isn't there. Number is the message's in the run,
// Turn its turn with the channel's agent, and neither is set for one that started the run.
type Mark struct {
	ID     string
	Number int `json:",omitempty"`
	Turn   int `json:",omitempty"`
	// Tried says that the chat service may show it, On that it does or refused to, and Settled that a post ended it.
	Tried   bool `json:",omitempty"`
	On      bool `json:",omitempty"`
	Settled bool `json:",omitempty"`
	// Failing is since when the chat service doesn't take the change, or zero.
	Failing time.Time `json:",omitzero"`
	Cause   string    `json:",omitempty"`
}

// marks says whether m belongs on its message now.
func (t *thread) marks(m Mark) bool {
	switch {
	case m.Turn > 0:
		return t.waiting(replyKey+m.ID) >= 0 || slices.ContainsFunc(t.Asked, func(a Ask) bool { return a.ID == m.ID })
	case t.over() && len(t.Posts) == 0:
		return false
	case m.Number > 0:
		return !m.Settled
	}
	return !t.Told[firstKey] || t.waiting(firstKey) >= 0
}

// endMarks settles the marks of replies that an agent took or p answers, once p is there or the thread gave up on it. A
// reply that waits in the run keeps its mark, whatever the thread says of it (TestAMarkStaysUntilTheRunReadsTheMessage).
func (t *thread) endMarks(p chat.Post) {
	for i := range t.Marks {
		m := &t.Marks[i]
		m.Settled = m.Settled || t.run != nil && !t.run.Waits(m.Number) || p.Kind == engine.KindAgent && slices.Contains(p.Answers, m.ID)
	}
}

// nextMark is the first that the chat service doesn't show as it should, or -1.
func (t *thread) nextMark() int {
	return slices.IndexFunc(t.Marks, func(m Mark) bool { return !m.On || !t.marks(m) })
}

// keepMarks puts the marks on and takes them off. It isn't busy while it waits for its next try, so nothing else waits
// for that (TestAStuckMarkHoldsUpNothing).
func (t *thread) keepMarks(ctx workflow.Context) {
	fails := 0
	for t.begin(ctx, func() bool { return t.nextMark() >= 0 }) {
		// The others only add to the list meanwhile, so i stays the mark's.
		i := t.nextMark()
		on, out := t.marks(t.Marks[i]), chat.Result{Outcome: chat.Done}
		if on || t.Marks[i].Tried {
			out = t.mark(ctx, i, on)
		}
		t.busy--
		m := t.Marks[i]
		if out.Outcome == chat.Done || out.Outcome == chat.Refused {
			fails = 0
			if m.On, m.Failing = on, (time.Time{}); on {
				t.Marks[i] = m
			} else {
				t.Marks = slices.Delete(t.Marks, i, i+1)
			}
			continue
		}
		fails++
		if m.Failing.IsZero() {
			m.Failing = workflow.Now(ctx)
		}
		t.Marks = slices.Delete(t.Marks, i, i+1)
		if (t.Run == "" || !t.Closed.IsZero()) && !workflow.Now(ctx).Before(m.Failing.Add(keepFor)) {
			workflow.GetLogger(ctx).Warn("a mark is given up", "message", m.ID, "on", on, "reason", out.Reason, traceKey, spanContext(m.Cause).TraceID())
			continue
		}
		// Last in the list, it doesn't hold up the others.
		t.Marks = append(t.Marks, m)
		if _, err := workflow.AwaitWithTimeout(ctx, max(out.Wait, min(time.Duration(fails)*5*time.Second, time.Minute)), func() bool { return t.stopping }); err != nil {
			return
		}
	}
}

func (t *thread) mark(ctx workflow.Context, i int, on bool) (out chat.Result) {
	var a *Activities
	m := &t.Marks[i]
	m.Tried = true
	call := chat.MarkCall{Place: t.in.Place, Message: m.ID, On: on}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.MarkMessage, Call[chat.MarkCall]{Place: t.in.Place, Call: call, Cause: m.Cause}).Get(ctx, &out); err != nil {
		return lostAnswer
	}
	return out
}

func (a *Activities) MarkMessage(ctx context.Context, c Call[chat.MarkCall]) (chat.Result, error) {
	out, ok := do(ctx, a, "mark", c, (*chat.Client).Mark)
	if !ok {
		out = noBridge
	}
	return out, nil
}
