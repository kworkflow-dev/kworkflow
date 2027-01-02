package thread

import (
	"slices"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

func (t *thread) clicked(ctx workflow.Context, q Queued) string {
	who := q.Click.Person.ID
	switch q.Click.Action {
	case chat.Stop:
		if t.Stopper == "" {
			t.Stopper = who
			t.readRun = true
		}
	case chat.Answer:
		if q.Click.Answer == nil {
			return "invalid"
		}
		return t.decided(ctx, who, *q.Click.Answer, q.Cause)
	case chat.Start, chat.Cancel:
		return t.cardClicked(ctx, q)
	case chat.Begin:
		return t.press(ctx, q)
	case chat.Interrupt:
		return t.interrupt(ctx, q)
	default:
		return "ignored"
	}
	return "taken"
}

// decided notes who answered a task. The run can have shown that before the click came, and then the task's
// post gets their name late (TestALateClickNamesWhoDecided).
func (t *thread) decided(ctx workflow.Context, who string, a chat.TaskAnswer, cause string) string {
	if !a.Approved {
		t.Rejecters[a.Task] = who
	}
	t.readRun = true
	for _, list := range [][]Task{t.Tasks, t.Decided} {
		i := slices.IndexFunc(list, func(task Task) bool { return task.ID == a.Task })
		if i < 0 || list[i].By != "" {
			continue
		}
		task := &list[i]
		task.Note, task.By, task.Cause = answered(who, a), who, cause
		if task.Message != "" {
			t.want(ctx, task.Message, task.ended(), cause)
		}
		return "taken"
	}
	return "too_late"
}

// cardClicked starts or cancels what a card proposes.
func (t *thread) cardClicked(ctx workflow.Context, q Queued) string {
	who, c := q.person(), t.card(q.Click.Value)
	tell := func(l line, outcome string) string {
		t.tellWriter(ctx, q, l)
		return outcome
	}
	settle := func(note line) {
		t.want(ctx, q.Message.ID, chat.Post{Key: overKey + c.ID, Parts: c.body(), Note: note}, q.Cause)
		id := c.ID
		t.Cards = slices.DeleteFunc(t.Cards, func(c Card) bool { return c.ID == id })
	}
	switch {
	case q.Click.Person.User == "":
		return tell(words(unmapped), "unmapped")
	case c == nil:
		return tell(words(askOver), "already_settled")
	case c.Person != who:
		return tell(line{raw("Only "), person(c.Person), raw(" can answer this.")}, "not_the_asker")
	case c.Gone:
		return tell(words(cardGone), "message_deleted")
	case t.began(c.ID):
		settle(line{person(who), raw(" started this.")})
		t.Starting = nil
		return "started"
	case t.Run != "":
		settle(words("This thread has a run."))
		return tell(words(askTaken), "thread_of_a_run")
	case q.Click.Action == chat.Cancel:
		settle(line{person(who), raw(" cancelled this.")})
		return "taken"
	}
	r, outcome := t.start(ctx, q, c.Work, c.ID, q.Click.At)
	if c = t.card(q.Click.Value); c == nil || outcome == notYet {
		return outcome
	}
	if outcome == "started" {
		settle(line{person(who), raw(" started this.")})
	} else if r.Outcome != chat.Uncertain {
		settle(words(cardOver))
	}
	return outcome
}
