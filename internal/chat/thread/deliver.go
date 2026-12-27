package thread

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"golang.org/x/sync/errgroup"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

const (
	// maxHistory and maxHistoryBytes are the history from which on Deliver refuses more events. A thread that keeps up
	// continues as new before that. Temporal terminates a workflow at 51,200 events or 50 MiB. When a thread acts on a
	// message, that adds 10 to 20 events and several copies of the text.
	maxHistory      = 1500
	maxHistoryBytes = 8 << 20
	// missedAtOnce is how many threads Missed asks at once.
	missedAtOnce = 10
)

// Deliver returns these for an event that it didn't give to Temporal. After ErrFull the same event can work later.
var (
	ErrInvalid  = errors.New("the event isn't one of a chat thread")
	ErrTooLarge = errors.New("the event is too large")
	ErrFull     = errors.New("too many events wait for the thread")
)

// Threads delivers what happens to the workflows of chat threads.
type Threads struct {
	Client client.Client
	Queue  string
	// continueAfter is Input.ContinueAfter of the threads that this starts.
	continueAfter int
}

// Deliver gives e to its thread, and starts the thread's workflow when it doesn't run. When it returns no error, Temporal
// has e, also while no worker runs (TestEventsWithoutAWorker). A second delivery of e does nothing more, but it costs
// the thread some history.
func (s Threads) Deliver(ctx context.Context, e chat.Event) error {
	switch {
	case e.Place.Thread == "" || e.Message.ID == "" || !slices.Contains([]chat.Kind{chat.Written, chat.Edited, chat.Deleted, chat.Clicked}, e.Kind) || (e.Kind == chat.Clicked) != (e.Click != nil):
		return ErrInvalid
	case sizeOf(e) > MaxEvent:
		return ErrTooLarge
	}
	return s.signal(ctx, e.Place, eventSignal, Delivered{Event: e, Cause: causeOf(ctx)})
}

// Missed has the threads of a workspace look for messages that nobody delivered, because their bridge had no connection
// for a while. Those are the threads that run, and those that nobody wrote in for up to keepFor. serves leaves out what
// the bridge has no part in. A thread that ended counts from its last message, because it ends anew after each look
// (TestAThreadThatEndedIsReadForADay).
func (s Threads) Missed(ctx context.Context, service, workspace string, serves func(context.Context, chat.Place) (bool, error)) (asked int, err error) {
	since := time.Now().Add(-keepFor)
	in := strings.TrimSuffix(chat.Place{Service: service, Workspace: workspace}.ThreadID(), "/")
	found, err := engine.Executions(ctx, s.Client, fmt.Sprintf("WorkflowType = '%s' AND WorkflowId STARTS_WITH %s AND (ExecutionStatus = 'Running' OR CloseTime > '%s')",
		WorkflowName, engine.Quote(in), since.UTC().Format(time.RFC3339)))
	if err != nil {
		return 0, err
	}
	ids := map[string]bool{}
	for _, e := range found {
		ids[e.GetExecution().GetWorkflowId()] = true
	}
	var told atomic.Int64
	// One thread that fails keeps no other from its messages.
	var g errgroup.Group
	g.SetLimit(missedAtOnce)
	for id := range ids {
		g.Go(func() error {
			place, err := engine.PlaceOf(id)
			if err != nil {
				return err
			}
			if ok, err := serves(ctx, place); err != nil || !ok {
				return err
			}
			d, err := s.Client.DescribeWorkflow(ctx, id, "")
			if err != nil {
				return err
			}
			var latest time.Time
			if d.WorkflowCloseTime != nil && d.GetMemoValue(latestMemo, &latest) == nil && latest.Before(since) {
				return nil
			}
			told.Add(1)
			return s.signal(ctx, place, missedSignal, nil)
		})
	}
	err = g.Wait()
	return int(told.Load()), err
}

func (s Threads) signal(ctx context.Context, place chat.Place, name string, arg any) error {
	in := Input{Place: place, ContinueAfter: s.continueAfter}
	// The execution before a new one has the record that the new one loads. When this names one that
	// still runs, no new one starts, or it ends first and leaves the record.
	// shortcut: a thread that starts and ends between this and the start isn't seen, so its messages can
	// be taken again. The writer then hears twice that the run is over. The run gets no message twice,
	// because it takes each ID once. Compare with the visibility store if that ever happens.
	d, err := s.Client.DescribeWorkflow(ctx, place.ThreadID(), "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); err != nil && !gone {
		return err
	}
	if err == nil {
		info := d.RawResponse.GetWorkflowExecutionInfo()
		if d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING && (info.GetHistoryLength() >= maxHistory || info.GetHistorySizeBytes() >= maxHistoryBytes) {
			return ErrFull
		}
		in.Previous = d.WorkflowExecution.RunID
		if d.WorkflowCloseTime != nil {
			in.Ended = *d.WorkflowCloseTime
		}
	}
	_, err = s.Client.SignalWithStartWorkflow(ctx, place.ThreadID(), name, arg, client.StartWorkflowOptions{TaskQueue: s.Queue}, WorkflowName, in)
	return err
}
