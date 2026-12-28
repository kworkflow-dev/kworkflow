package thread

import (
	"context"
	"slices"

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
	// On says that the chat service may show it, and Settled that a post ended it.
	On      bool   `json:",omitempty"`
	Settled bool   `json:",omitempty"`
	Cause   string `json:",omitempty"`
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

// keepMarks puts the marks on and takes them off. One loop does both, so a late call can't put back a mark that is over
// (TestAStartThatIsTriedAfterTheFirstMessage).
func (t *thread) keepMarks(ctx workflow.Context) {
	var a *Activities
	for t.begin(ctx, func() bool { return t.nextMark() >= 0 }) {
		i := t.nextMark()
		m, on := t.Marks[i], t.marks(t.Marks[i])
		if t.Marks[i].On = true; !on {
			t.Marks = slices.Delete(t.Marks, i, i+1)
		}
		if on || m.On {
			call := chat.MarkCall{Place: t.in.Place, Message: m.ID, On: on}
			_ = workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, retried), a.MarkMessage, Call[chat.MarkCall]{Place: t.in.Place, Call: call, Cause: m.Cause}).Get(ctx, nil)
		}
		t.busy--
	}
}

// MarkMessage can come again, because a message has one mark.
func (a *Activities) MarkMessage(ctx context.Context, c Call[chat.MarkCall]) error {
	out, ok := do(ctx, a, "mark", c, (*chat.Client).Mark)
	if !ok {
		out = noBridge
	}
	return retry(out)
}
