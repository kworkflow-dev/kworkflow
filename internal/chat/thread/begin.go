package thread

import (
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

// maxButtons is how many buttons a reply shows. The phrases of the others still work.
const maxButtons = 3

// withoutButtons is p without the buttons that start a run.
func withoutButtons(p chat.Post) chat.Post {
	p.Buttons = slices.DeleteFunc(slices.Clone(p.Buttons), func(b chat.Button) bool { return b.Action == chat.Begin })
	return p
}

// press handles a press of a button as the message that its presser would have written: the button's phrase, in
// this thread, at the moment of the press. The run's key is my reply's message, so that presses on one reply start one
// run (TestAPressIsThePhrase). Whether the reply was my newest counts when the press arrives, and not at a retry.
func (t *thread) press(ctx workflow.Context, q Queued) string {
	m := chat.Message{ID: q.Message.ID, Person: &q.Click.Person, Text: q.Click.Value, At: q.Click.At, Mention: true}
	typed := q
	typed.Kind, typed.Click, typed.Message, typed.Pressed = chat.Written, nil, m, true
	switch {
	case t.began(m.ID):
		t.Starting = nil
		return "started"
	case q.Old:
		t.tellWriter(ctx, q, words(askOver))
		return "already_settled"
	case t.Run != "":
		t.tellWriter(ctx, q, words(askTaken))
		return "thread_of_a_run"
	}
	outcome := t.ask(ctx, typed)
	if g := t.Going; g != nil && g.Message == m.ID && (outcome == "started" || outcome == "already_open") {
		t.want(ctx, m.ID, withoutButtons(g.Post), q.Cause)
	}
	return outcome
}
