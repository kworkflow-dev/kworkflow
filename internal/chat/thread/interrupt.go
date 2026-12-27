package thread

import (
	"slices"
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
	mayNotCutIn    = "I can't interrupt the agent for you. Only people who may send messages here can."
	nobodyToCutIn  = "I couldn't interrupt the agent: this is long over, or you don't have access to it."
	wontInterrupt  = "I couldn't interrupt the agent."
	cantInterrupt  = "I couldn't interrupt the agent right now. Try again in a minute."
)

// Offer is a message whose writer gets a button while it waits for the end of an agent's turn.
type Offer struct {
	Number int
	Person string
	Cause  string `json:",omitempty"`

	sending bool
}

// offer shows the writer of each message that waits for the end of an agent's turn a button to end it now. After
// an outage of the chat service the note goes out again (TestAButtonOutlivesAnOutage), but not after a refusal
// (TestARefusedButtonIsNotSentAgain).
func (t *thread) offer(ctx workflow.Context, run inbox.RunDetail) {
	t.Offers = slices.DeleteFunc(t.Offers, func(o Offer) bool {
		return !o.sending && o.Number <= run.Messages && run.Fate(o.Number, "") != engine.FateTurnEnd
	})
	for i := range t.Offers {
		o := &t.Offers[i]
		if o.sending || o.Number > run.Messages {
			continue
		}
		o.sending = true
		sent := *o
		t.busy++
		workflow.Go(ctx, func(ctx workflow.Context) {
			told := t.tellOne(ctx, sent.Person, words(canInterrupt), sent.Cause, chat.Button{Action: chat.Interrupt, Label: "Interrupt now", Value: strconv.Itoa(sent.Number)})
			at := slices.IndexFunc(t.Offers, func(o Offer) bool { return o.Number == sent.Number })
			if t.Offers[at].sending = false; told != chat.Later {
				t.Offers = slices.Delete(t.Offers, at, at+1)
			}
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
	if out.Outcome == chat.Done {
		t.dropAnswer(number)
	} else {
		outcome = "refused"
		switch {
		case out.Outcome != chat.Refused:
			said = words(cantInterrupt)
		case out.Reason == chat.Unmapped:
			said = words(unmapped)
		case out.Reason == chat.Forbidden:
			said = words(mayNotCutIn)
		case out.Reason == chat.Gone:
			said = words(nobodyToCutIn)
		case out.Reason == chat.Over:
			said = t.missedTurn(ctx, options, number)
		default:
			said = words(wontInterrupt)
		}
	}
	t.tellOne(ctx, q.person(), said, q.Cause)
	return outcome
}

// dropAnswer has the thread wait for no more words on the message with number. The step's agent has the message,
// and what another agent began to write before that can contradict it (TestAnInterruptEndsTheWaitForAnAnswer).
func (t *thread) dropAnswer(number int) {
	for i := range t.Owed {
		if r := &t.Owed[i]; r.Number == number {
			r.Turn, r.Quiet, t.decide, t.readRun = 0, true, true, true
		}
	}
}

// missedTurn says where the message with number is, when there was nothing to interrupt for it.
func (t *thread) missedTurn(ctx workflow.Context, options workflow.ActivityOptions, number int) line {
	if !t.see(ctx, options) || t.run == nil {
		return words(notInterrupted)
	}
	now := became(*t.run, []Reply{{Number: number}})
	if t.run.Fate(number, "") == engine.FateTaken {
		t.dropAnswer(number)
		return now
	}
	return sentences(words(notInterrupted), now)
}
