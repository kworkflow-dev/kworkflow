package thread

import (
	"strconv"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

const (
	canInterrupt = "The agent reads your message when it finishes what it's doing, which can take a while. If you interrupt it, " +
		"it reads your message now and then goes on with its work."
	interrupting   = "I'm interrupting the agent. It gets your message next, and then goes on with its work."
	notInterrupted = "I didn't interrupt anything."
	mayNotCutIn    = "I can't interrupt the agent for you."
	cantInterrupt  = "I couldn't interrupt the agent right now. Try again in a minute."
)

// offer shows the writer of each message that waits for the end of an agent's turn a button to end it now.
func (t *thread) offer(ctx workflow.Context, run inbox.RunDetail) {
	for i := range t.Owed {
		r := &t.Owed[i]
		if r.Offered || r.Number > run.Messages || run.Fate(r.Number, "") != engine.FateTurnEnd {
			continue
		}
		r.Offered = true
		who, cause, button := r.Person, r.Cause, chat.Button{Action: chat.Interrupt, Label: "Interrupt now", Value: strconv.Itoa(r.Number)}
		t.busy++
		workflow.Go(ctx, func(ctx workflow.Context) {
			t.tellOne(ctx, who, words(canInterrupt), cause, button)
			t.busy--
		})
	}
}

// interrupt ends the turn of the run's agent, and tells whoever pressed what became of that.
func (t *thread) interrupt(ctx workflow.Context, q Queued) string {
	number, err := strconv.Atoi(q.Click.Value)
	if err != nil {
		return "invalid"
	}
	var a *Activities
	var out chat.Result
	options := retried
	options.ScheduleToCloseTimeout = time.Minute // Somebody waits for the answer.
	call := Call[chat.InterruptCall]{Place: t.in.Place, Call: chat.InterruptCall{Place: t.in.Place, Person: q.person(), Run: t.Run, Message: number}, Cause: q.Cause}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), a.InterruptRun, call).Get(ctx, &out); err != nil {
		out = lostAnswer
	}
	said, outcome := words(interrupting), "taken"
	if out.Outcome != chat.Done {
		outcome = "refused"
		switch out.Reason {
		case chat.Unmapped:
			said = words(unmapped)
		case chat.Forbidden, chat.Gone:
			said = words(mayNotCutIn)
		case chat.Over:
			said = t.missedTurn(ctx, options, number)
		default:
			said = words(cantInterrupt)
		}
	}
	t.tellOne(ctx, q.person(), said, q.Cause)
	return outcome
}

// missedTurn says where the message with number is, when there was nothing to interrupt for it.
func (t *thread) missedTurn(ctx workflow.Context, options workflow.ActivityOptions, number int) line {
	if !t.see(ctx, options) || t.run == nil {
		return words(notInterrupted)
	}
	now := became(*t.run, []Reply{{Number: number}})
	if t.run.Fate(number, "") == engine.FateTaken {
		return now
	}
	return sentences(words(notInterrupted), now)
}
