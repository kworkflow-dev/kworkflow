package thread

import (
	"context"
	"errors"
	"slices"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
)

const (
	// maxHistory and maxHistoryBytes are the history from which on Deliver refuses more events. A thread that keeps up
	// continues as new before that. Temporal terminates a workflow at 51,200 events or 50 MiB. When a thread acts on a
	// message, that adds 10 to 20 events and several copies of the text.
	maxHistory      = 1500
	maxHistoryBytes = 8 << 20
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
	case sizeOf(e) > maxEvent:
		return ErrTooLarge
	}
	return s.signal(ctx, e.Place, eventSignal, Delivered{Event: e, Cause: causeOf(ctx)})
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
