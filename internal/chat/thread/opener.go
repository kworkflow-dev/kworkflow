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
	// overEvery is how often an opener whose thread has begun looks whether the run is over, for when it
	// got no signal. Nothing waits for that.
	overEvery = 24 * time.Hour
	// threadMemo is the memo with the place of the run's thread.
	threadMemo = "thread"
)

// OpenerID is the workflow ID of the opener of run.
func OpenerID(run string) string { return "chat-run/" + url.PathEscape(run) }

// Opening is a run and where it shows: a channel, or the thread in which somebody asked for it.
type Opening struct {
	Run   string
	Place chat.Place
	// First is the thread's first message once the opener posted it, and Digest what that shows, or ""
	// when nobody knows.
	First  string `json:",omitempty"`
	Digest string `json:",omitempty"`
	// Began is when the opener read the run that First shows.
	Began time.Time `json:",omitzero"`
	// Post is the first message on its way, when the opener continues as new before it is there.
	Post *Sending `json:",omitempty"`
}

// Open begins the thread of run at place, once. A second call for the same run does nothing. When
// somebody asked for the run in a thread, place is that thread, whoever calls this: the thread itself, or
// a bridge that lists the run. So a run has one thread, also when the answer to its start got lost
// (TestAnAskedRunHasOneThread).
func (s Threads) Open(ctx context.Context, run string, place chat.Place) error {
	_, err := s.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: OpenerID(run), TaskQueue: s.Queue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowExecutionErrorWhenAlreadyStarted: true}, OpenerName, Opening{Run: run, Place: place})
	if _, begun := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); begun {
		return nil
	}
	return err
}

// threadOf is the thread of run, or no place when it has none.
func (s Threads) threadOf(ctx context.Context, run string) (at chat.Place, err error) {
	d, err := s.Client.DescribeWorkflow(ctx, OpenerID(run), "")
	if _, none := errors.AsType[*serviceerror.NotFound](err); none {
		return at, nil
	}
	if err != nil {
		return at, err
	}
	// An opener without the memo has no thread yet.
	_ = d.GetMemoValue(threadMemo, &at)
	return at, nil
}

// Open is the workflow between a run and its thread. The run finds it by the run's own ID, and signals it.
// It posts the first message when the run has no thread yet and its Workflow wants one, gives the thread
// its run, and passes the run's signals on. It stays until the run is over, so that no other opener has its
// ID meanwhile (TestTwoOpenersOfOneRun).
func Open(ctx workflow.Context, in Opening) error {
	o := &opener{in: in, signals: workflow.GetSignalChannel(ctx, RunChangedSignal), turns: workflow.GetSignalChannel(ctx, TurnChangedSignal)}
	if o.in.Place.Thread == "" {
		if err := o.begin(ctx); err != nil || o.in.Place.Thread == "" {
			return err
		}
		o.in.Post = nil
	}
	if err := o.tell(ctx); err != nil {
		return err
	}
	for {
		run, err := o.read(ctx)
		if err != nil || o.lost {
			return err
		}
		if run != nil && run.Close != nil {
			// The signal can have come before the thread began to listen. A thread that ended knows it.
			_ = o.pass(ctx, RunChangedSignal)
			return nil
		}
		if err := o.forward(ctx, overEvery); err != nil {
			return err
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, OpenerName, o.in)
		}
	}
}

// tell gives the thread its run, and has the opener's memo name the thread.
func (o *opener) tell(ctx workflow.Context) error {
	if err := workflow.UpsertMemo(ctx, map[string]any{threadMemo: o.in.Place}); err != nil {
		return err
	}
	var a *Activities
	call := Call[Shows]{Place: o.in.Place, Call: Shows{Run: o.in.Run, First: o.in.First, Began: o.in.Began, Digest: o.in.Digest}}
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: sendFor}), a.ShowRun, call).Get(ctx, nil)
}

// forward passes the run's signals on to its thread for d, or until the workflow has to continue as new.
// A thread that doesn't run hears of its run again, which starts it (TestTheOpenerForwardsSignals).
func (o *opener) forward(ctx workflow.Context, d time.Duration) error {
	over := workflow.NewTimer(ctx, d)
	for !over.IsReady() && !workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
		if err := workflow.Await(ctx, func() bool { return over.IsReady() || o.signals.Len() > 0 || o.turns.Len() > 0 }); err != nil {
			return err
		}
		for _, c := range []workflow.ReceiveChannel{o.signals, o.turns} {
			if c.Len() == 0 {
				continue
			}
			drain(c)
			if o.pass(ctx, c.Name()) != nil {
				if err := o.tell(ctx); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (o *opener) pass(ctx workflow.Context, signal string) error {
	return workflow.SignalExternalWorkflow(ctx, ID(o.in.Place), "", signal, nil).Get(ctx, nil)
}

func drain(c workflow.ReceiveChannel) {
	for c.ReceiveAsync(nil) {
		continue
	}
}

type opener struct {
	in             Opening
	signals, turns workflow.ReceiveChannel
	// refusedAt is when the first read in a row was refused, and lost says that they went on for
	// loseAfter.
	refusedAt time.Time
	lost      bool
}

// begin posts the first message, which begins the thread, unless the run gets none.
func (o *opener) begin(ctx workflow.Context) error {
	var a *Activities
	if o.in.Post == nil {
		o.in.Post = &Sending{Since: workflow.Now(ctx)}
	}
	s := o.in.Post
	for every := slowRead; ; {
		if err := workflow.Sleep(ctx, s.Next.Sub(workflow.Now(ctx))); err != nil {
			return err
		}
		if workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
			return workflow.NewContinueAsNewError(ctx, OpenerName, o.in)
		}
		reads := workflow.Now(ctx)
		run, err := o.read(ctx)
		if err != nil || o.lost {
			return err
		}
		if run == nil {
			if _, err = o.wait(ctx, slowRead); err != nil {
				return err
			}
			continue
		}
		opens, never := wants(*run, workflow.Now(ctx))
		if s.Tries == 0 && never {
			return nil
		}
		if s.Tries == 0 && !opens {
			if loads(*run, workflow.Now(ctx)) {
				_, err = o.wait(ctx, loadEvery)
			} else {
				every, err = o.wait(ctx, every)
			}
			if err != nil {
				return err
			}
			continue
		}
		if s.Post = firstMessage(*run, nil); s.Unsure.IsZero() {
			o.in.Began = reads
		}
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
			return nil
		}
		if done && len(out.Messages) > 0 {
			o.in.Place.Thread, o.in.First = out.Messages[0], out.Messages[0]
			if call.Unsure.IsZero() {
				// Else the message may be that of a try before, with an older text.
				o.in.Digest = digestOf(s.Post)
			}
			return nil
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
	case !final(seen.Reason):
		workflow.GetLogger(ctx).Warn("an opener can't read its run", "run", o.in.Run, "reason", seen.Reason)
	case o.refusedAt.IsZero():
		o.refusedAt = began
	case !began.Before(o.refusedAt.Add(loseAfter)):
		giveUp(ctx, o.in.Place, lostRun, seen.Reason, "", "")
		o.lost = true
	}
	return nil, nil
}

// wait waits for the run to change, and not longer than d. One wait covers all signals until then. next is
// how long to wait after it: as a thread does, an opener reads less often while nothing changes.
func (o *opener) wait(ctx workflow.Context, d time.Duration) (next time.Duration, err error) {
	changed, err := workflow.AwaitWithTimeout(ctx, d, func() bool { return o.signals.Len() > 0 })
	if drain(o.signals); changed {
		return slowRead, err
	}
	return min(2*d, slowestRead), err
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
