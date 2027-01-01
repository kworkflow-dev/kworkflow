package thread

import (
	"context"
	"errors"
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
	OpenerName = engine.OpenerWorkflowName
	// loadFor is how long an open run may go without steps, which it lacks until it has loaded its
	// Workflow, and loadEvery how often the opener looks for them.
	loadFor   = time.Minute
	loadEvery = 5 * time.Second
	// overEvery is how often an opener whose thread has begun looks whether the run is over, for when it
	// got no signal. Nothing waits for that.
	overEvery = 24 * time.Hour
	// joinFor is how far apart the signals to a thread are at least, so that it reads its run once for what
	// comes together.
	joinFor = 3 * time.Second
	// threadMemo is the memo with the place of the run's thread.
	threadMemo = "thread"
)

// Opening is a run and where it shows: a channel, or the thread in which somebody asked for it. The run
// itself starts its opener without a place, because only a bridge knows it.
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
	// At is where the run shows once the opener chose: Place, or a channel of the run's own. Choosing is since when the
	// opener tries to open that channel. Asker is who asked for the run.
	At       chat.Place `json:",omitzero"`
	Choosing time.Time  `json:",omitzero"`
	Asker    string     `json:",omitempty"`
}

// Open shows run in the thread at place, where somebody asked for it. It does nothing when the run has an
// opener. The run starts one itself, which finds the same thread. So a run has one thread, also when the
// answer to its start got lost (TestAnAskedRunHasOneThread).
func (s Threads) Open(ctx context.Context, run string, place chat.Place) error {
	_, err := s.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: engine.OpenerID(run), TaskQueue: s.Queue,
		WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowExecutionErrorWhenAlreadyStarted: true}, OpenerName, Opening{Run: run, Place: place})
	if _, begun := errors.AsType[*serviceerror.WorkflowExecutionAlreadyStarted](err); begun {
		return nil
	}
	return err
}

// ThreadOf is the thread of run, or no place when it has none.
func (s Threads) ThreadOf(ctx context.Context, run string) (at chat.Place, err error) {
	d, err := s.describe(ctx, engine.OpenerID(run))
	if d == nil || err != nil {
		return at, err
	}
	// An opener without the memo has no thread yet.
	_ = d.GetMemoValue(threadMemo, &at)
	return at, nil
}

// Open is the workflow between a run and its thread. The run starts it and signals it by the run's own ID.
// It posts the first message when the run has no thread yet and its Workflow wants one, gives the thread
// its run, and passes the run's signals on. It stays until the run is over, so that no other opener has its
// ID meanwhile (TestTwoOpenersOfOneRun).
func Open(ctx workflow.Context, in Opening) error {
	o := &opener{in: in, signals: workflow.GetSignalChannel(ctx, engine.RunChangedSignal)}
	if o.in.Place.Thread == "" {
		if err := o.begin(ctx); err != nil || o.in.Place.Thread == "" {
			return err
		}
		o.in.Post = nil
	}
	switch {
	case o.in.At.Service != "":
	case o.began != nil && !wantsChannel(*o.began):
		// The first message read the run just now, and a run that the opener posts for has nobody who asked for it.
		o.in.At = o.in.Place
	default:
		if err := o.choose(ctx); err != nil || o.in.At.Service == "" {
			return err
		}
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
			_ = o.pass(ctx)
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

// tell has the opener's memo name where the run shows, and gives that thread its run. A run in a channel of its own
// is told there first, so that the thread where somebody asked for it never links to a channel that doesn't know it
// (TestWhereTheOpenerPutsARun).
func (o *opener) tell(ctx workflow.Context) error {
	if err := workflow.UpsertMemo(ctx, map[string]any{threadMemo: o.in.At}); err != nil {
		return err
	}
	var a *Activities
	options := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: sendFor})
	shows := Shows{Run: o.in.Run, At: o.in.At}
	if o.in.At == o.in.Place {
		shows.First, shows.Began, shows.Digest = o.in.First, o.in.Began, o.in.Digest
		return workflow.ExecuteActivity(options, a.ShowRun, Call[Shows]{Place: o.in.Place, Call: shows}).Get(ctx, nil)
	}
	there := shows
	there.Asker = o.in.Asker
	if err := workflow.ExecuteActivity(options, a.ShowRun, Call[Shows]{Place: o.in.At, Call: there}).Get(ctx, nil); err != nil {
		return err
	}
	return workflow.ExecuteActivity(options, a.ShowRun, Call[Shows]{Place: o.in.Place, Call: shows}).Get(ctx, nil)
}

// forward passes the run's signals on to its thread for d, or until the workflow has to continue as new.
// A thread that doesn't run hears of its run again, which starts it (TestTheOpenerForwardsSignals).
func (o *opener) forward(ctx workflow.Context, d time.Duration) error {
	over := workflow.NewTimer(ctx, d)
	for !over.IsReady() && !workflow.GetInfo(ctx).GetContinueAsNewSuggested() {
		if err := workflow.Await(ctx, func() bool { return over.IsReady() || o.signals.Len() > 0 }); err != nil {
			return err
		}
		if o.signals.Len() == 0 {
			continue
		}
		// The agents of a run signal too, and many can ask at once.
		if err := workflow.Sleep(ctx, o.passed.Add(joinFor).Sub(workflow.Now(ctx))); err != nil {
			return err
		}
		o.drain()
		if o.passed = workflow.Now(ctx); o.pass(ctx) != nil {
			if err := o.tell(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *opener) pass(ctx workflow.Context) error {
	there := workflow.SignalExternalWorkflow(ctx, o.in.At.ThreadID(), "", engine.RunChangedSignal, o.cause)
	if o.in.At == o.in.Place {
		return there.Get(ctx, nil)
	}
	// The thread where somebody asked tells how the run ended. When it ended already, the channel still hears of the
	// end (TestTheEndReachesTheChannel).
	home := workflow.SignalExternalWorkflow(ctx, o.in.Place.ThreadID(), "", engine.RunChangedSignal, o.cause)
	return errors.Join(there.Get(ctx, nil), home.Get(ctx, nil))
}

// drain takes the signals that came, and keeps the trace of the last one.
func (o *opener) drain() {
	for o.signals.ReceiveAsync(&o.cause) {
		continue
	}
}

type opener struct {
	in      Opening
	signals workflow.ReceiveChannel
	cause   string
	// passed is when the opener last passed signals on.
	passed time.Time
	// refusedAt is when the first read in a row was refused, and lost says that they went on for
	// loseAfter, or that no channel shows the run.
	refusedAt time.Time
	lost      bool
	// began is the run as the first message that the opener posted shows it.
	began *inbox.RunDetail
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
		if err != nil || o.lost || o.in.Place.Thread != "" {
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
		o.began = run
		if s.Post = firstMessage(*run, nil, workflow.Now(ctx)); s.Unsure.IsZero() {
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
		o.refusedAt, o.in.Asker = time.Time{}, seen.Asker
		if o.in.Place.Service == "" {
			o.in.Place = seen.Place
		}
		return seen.Run, nil
	case o.in.Place.Service == "" && seen.Reason == chat.NotShown:
		o.lost = true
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
	if o.drain(); changed {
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
