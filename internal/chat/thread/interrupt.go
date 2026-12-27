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
	stillWorks     = "The agent hasn't stopped yet. It gets your message when it does, if there's time."
	alreadyHas     = "The agent already has your message."
	cantInterrupt  = "I couldn't interrupt the agent right now. Try again in a minute."
)

// stopsWithin is how long an interrupted agent has to stop before the thread goes by what is so meanwhile.
const stopsWithin = time.Minute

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
		return !o.sending && o.Number <= run.Messages && run.Fate(o.Number) != engine.FateTurnEnd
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
		t.pressed(ctx, options, q.person(), number, q.Cause)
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

// pressed notes that the run ends the turn of the agent for the message with number, and tells its writer who when
// that takes longer than stopsWithin, once (TestAnAgentThatDoesNotStop). shortcut: when the thread continues as new
// meanwhile, the note is lost and the answer can come 5 minutes late, so keep the press in State when that shows.
func (t *thread) pressed(ctx workflow.Context, options workflow.ActivityOptions, who string, number int, cause string) {
	if t.pressing[number] {
		return
	}
	t.pressing[number] = true
	for i := range t.Owed {
		if r := &t.Owed[i]; r.Number == number {
			r.Pressed = workflow.Now(ctx)
		}
	}
	t.readRun = true
	workflow.Go(ctx, func(ctx workflow.Context) {
		if workflow.Sleep(ctx, stopsWithin) != nil {
			return
		}
		delete(t.pressing, number)
		if t.see(ctx, options) && t.run.Fate(number) == engine.FateTurnEnd {
			t.tellOne(ctx, who, words(stillWorks), cause)
		}
	})
}

// missedTurn says where the message with number is, when there was nothing to interrupt for it.
func (t *thread) missedTurn(ctx workflow.Context, options workflow.ActivityOptions, number int) line {
	if !t.see(ctx, options) || t.run == nil {
		return words(notInterrupted)
	}
	now := became(*t.run, []Reply{{Number: number}})
	if t.run.Fate(number) == engine.FateTaken {
		return words(alreadyHas)
	}
	return sentences(words(notInterrupted), now)
}
