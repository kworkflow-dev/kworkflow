package thread

import (
	"context"
	"errors"
	"net/url"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
)

const (
	// OpenerName is the workflow type that begins a run's thread.
	OpenerName = "ChatOpener_v1"
	// loadFor is how long an open run may go without steps, which it lacks until it has loaded its
	// Workflow, and loadEvery how often the opener looks for them.
	loadFor   = time.Minute
	loadEvery = 5 * time.Second
	// overEvery is how often an opener whose thread has begun looks whether the run is over.
	overEvery = time.Hour
)

// OpenerID is the workflow ID of the opener of run.
func OpenerID(run string) string { return "chat-run/" + url.PathEscape(run) }

// Opening is a run and the channel that shows it.
type Opening struct {
	Run   string
	Place chat.Place
	// Begun says that the run has its thread, from before a continue-as-new.
	Begun bool `json:",omitempty"`
}

// Open begins the thread of run at place, once. A second call for the same run does nothing.
func (s Threads) Open(ctx context.Context, run string, place chat.Place) error {
	_, err := s.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: OpenerID(run), TaskQueue: s.Queue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowExecutionErrorWhenAlreadyStarted: true}, OpenerName, Opening{Run: run, Place: place})
	if _, begun := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); begun {
		return nil
	}
	return err
}

// Open posts the first message of a run's thread when the run's Workflow wants one, and gives the thread
// its run. It stays until the run is over, so that no other opener has its ID meanwhile
// (TestTwoOpenersOfOneRun).
func Open(ctx workflow.Context, in Opening) error {
	o := &opener{in: in, signals: workflow.GetSignalChannel(ctx, RunChangedSignal)}
	if !in.Begun {
		if place, err := o.begin(ctx); err != nil || place.Thread == "" {
			return err
		}
	}
	for {
		run, err := o.read(ctx)
		if err != nil || o.lost || run != nil && run.Close != nil {
			return err
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, OpenerName, Opening{Run: in.Run, Place: in.Place, Begun: true})
		}
		if err := workflow.Sleep(ctx, overEvery); err != nil {
			return err
		}
	}
}

type opener struct {
	in      Opening
	signals workflow.ReceiveChannel
	// refusedAt is when the first read in a row was refused, and lost says that they went on for
	// loseAfter.
	refusedAt time.Time
	lost      bool
}

// begin posts the first message and tells the thread. It returns no thread for a run that gets none.
func (o *opener) begin(ctx workflow.Context) (chat.Place, error) {
	var a *Activities
	s := Sending{Since: workflow.Now(ctx)}
	for {
		run, err := o.read(ctx)
		switch {
		case err != nil || o.lost:
			return chat.Place{}, err
		case run == nil:
			if err := o.wait(ctx, time.Minute); err != nil {
				return chat.Place{}, err
			}
			continue
		}
		opens, never := wants(*run, workflow.Now(ctx))
		if s.Tries == 0 && never {
			return chat.Place{}, nil
		}
		if s.Tries == 0 && !opens {
			wait := slowRead
			if loads(*run, workflow.Now(ctx)) {
				wait = loadEvery
			}
			if err := o.wait(ctx, wait); err != nil {
				return chat.Place{}, err
			}
			continue
		}
		s.Post = firstMessage(*run, nil)
		call := chat.PostCall{Attempt: s.attempt(ctx), Place: o.in.Place, Post: s.Post}
		var out chat.Posted
		if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, once), a.PostMessage, Call[chat.PostCall]{Place: o.in.Place, Call: call}).Get(ctx, &out); err != nil {
			out.Result = lostAnswer
		}
		var closed time.Time
		if run.Close != nil {
			closed = *run.Close
		}
		done, why := s.after(ctx, call.Attempt, out.Result, closed)
		if why != "" {
			giveUp(ctx, o.in.Place, lostPost, why, firstKey, "")
			return chat.Place{}, nil
		}
		if done && len(out.Messages) > 0 {
			place := o.in.Place
			place.Thread = out.Messages[0]
			shows := Shows{Run: o.in.Run}
			if call.Unsure.IsZero() {
				// Else the message may be that of a try before, with an older text.
				shows.Digest = digestOf(s.Post)
			}
			return place, workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: sendFor}), a.ShowRun, Call[Shows]{Place: place, Call: shows}).Get(ctx, nil)
		}
		if err := workflow.Sleep(ctx, s.Next.Sub(workflow.Now(ctx))); err != nil {
			return chat.Place{}, err
		}
	}
}

// read returns the run, or nil when it can't be read now.
func (o *opener) read(ctx workflow.Context) (*inbox.RunDetail, error) {
	var a *Activities
	var seen RunSeen
	began := workflow.Now(ctx)
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, retried), a.ReadRun, Call[RunCall]{Place: o.in.Place, Call: RunCall{Run: o.in.Run}}).Get(ctx, &seen)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case err != nil:
		return nil, nil
	case seen.Outcome == chat.Done:
		o.refusedAt = time.Time{}
		return seen.Run, nil
	case o.refusedAt.IsZero():
		o.refusedAt = began
	case !began.Before(o.refusedAt.Add(loseAfter)):
		giveUp(ctx, o.in.Place, lostRun, seen.Reason, "", "")
		o.lost = true
	}
	return nil, nil
}

// wait waits for the run to change, and not longer than d. One wait covers all signals until then.
func (o *opener) wait(ctx workflow.Context, d time.Duration) error {
	if _, err := workflow.AwaitWithTimeout(ctx, d, func() bool { return o.signals.Len() > 0 }); err != nil {
		return err
	}
	for o.signals.ReceiveAsync(nil) {
		continue
	}
	return nil
}

func loads(run inbox.RunDetail, now time.Time) bool {
	return run.Close == nil && len(run.Steps) == 0 && now.Sub(run.Start) < loadFor
}

// wants says whether run gets a thread now, and never that it won't. Its Workflow's conversation.place
// decides.
func wants(run inbox.RunDetail, now time.Time) (opens, never bool) {
	switch {
	case run.Place == ir.PlaceNone:
		return false, true
	case loads(run, now):
		return false, false
	case run.Place != ir.PlaceWhenNeeded || needsPeople(run):
		return true, false
	}
	return false, run.Close != nil
}

// needsPeople says whether run waits for a person, or ended in a way that they should hear of.
func needsPeople(run inbox.RunDetail) bool {
	if run.Close != nil {
		return run.Declined || wentWrongAs(engine.ExecutionStatus(run.Status))
	}
	return !run.Stopping && (len(run.Tasks) > 0 || run.Elsewhere)
}
