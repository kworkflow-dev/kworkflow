package thread

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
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
	case e.Place.Thread == "" || e.Message.ID == "" || !slices.Contains([]chat.Kind{chat.Written, chat.Edited, chat.Deleted, chat.Clicked, chat.Closed}, e.Kind) || (e.Kind == chat.Clicked) != (e.Click != nil):
		return ErrInvalid
	case sizeOf(e) > MaxEvent:
		return ErrTooLarge
	case e.Kind == chat.Closed:
		return s.tellRunning(ctx, e)
	}
	return s.signal(ctx, e.Place, eventSignal, Delivered{Event: e, Cause: causeOf(ctx)})
}

// tellRunning gives e to its thread only while the thread runs. A channel that somebody archives after its thread
// ended starts nothing (TestAnArchivedChannel).
func (s Threads) tellRunning(ctx context.Context, e chat.Event) error {
	d, err := s.describe(ctx, e.Place.ThreadID())
	if d == nil || err != nil || d.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return err
	}
	err = s.Client.SignalWorkflow(ctx, e.Place.ThreadID(), "", eventSignal, Delivered{Event: e, Cause: causeOf(ctx)})
	if _, ended := errors.AsType[*serviceerror.NotFound](err); ended {
		return nil
	}
	return err
}

// Refuse tells the thread of e, a message or an edit of one, that the server refused its writer. The thread gets
// no text. Its workflow starts for that when it doesn't run, because nothing else notes the message
// (TestARefusedFirstMessageIsNoRequestLater in intake).
func (s Threads) Refuse(ctx context.Context, e chat.Event) error {
	m := chat.Message{ID: e.Message.ID, At: e.Message.At, Edited: e.Message.Edited}
	return s.signal(ctx, e.Place, eventSignal, Delivered{Event: chat.Event{Kind: e.Kind, Place: e.Place, Message: m}, Cause: causeOf(ctx), Refused: true})
}

// Look is what became of Missed. Left are the IDs of the threads that nobody asked, because their time was over or
// for a reason like Why.
type Look struct {
	Asked int
	Left  []string
	Why   error
}

// Missed has the threads of a workspace look for messages that nobody delivered, because their bridge had no connection
// for a while. Those are the threads that run, and those that nobody wrote in for up to keepFor. When only isn't empty,
// it has the threads that an earlier Look left, and Missed asks no others. serves leaves out what the bridge has no part
// in. A thread that ended counts from its last message, because it ends anew after each look
// (TestAThreadThatEndedIsReadForADay). One that fails holds up no other (TestAFullThreadHoldsUpNoOther).
func (s Threads) Missed(ctx context.Context, service, workspace string, only []string, serves func(p chat.Place, direct bool) bool) (look Look, err error) {
	since := time.Now().Add(-keepFor)
	in := strings.TrimSuffix(chat.Place{Service: service, Workspace: workspace}.ThreadID(), "/")
	ids := map[string]bool{}
	for _, id := range only {
		ids[id] = strings.HasPrefix(id, in)
	}
	if len(only) == 0 {
		found, err := engine.Executions(ctx, s.Client, fmt.Sprintf("WorkflowType = '%s' AND WorkflowId STARTS_WITH %s AND (ExecutionStatus = 'Running' OR CloseTime > '%s')",
			WorkflowName, engine.Quote(in), since.UTC().Format(time.RFC3339)))
		if err != nil {
			return look, err
		}
		for _, e := range found {
			ids[e.GetExecution().GetWorkflowId()] = true
		}
	}
	var mu sync.Mutex
	var g errgroup.Group
	g.SetLimit(missedAtOnce)
	for id, ours := range ids {
		place, err := engine.PlaceOf(id)
		if err != nil || !ours {
			continue
		}
		g.Go(func() error {
			asked, err := s.look(ctx, place, since, serves)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				look.Left, look.Why = append(look.Left, id), err
			} else if asked {
				look.Asked++
			}
			return nil
		})
	}
	return look, g.Wait()
}

func (s Threads) look(ctx context.Context, place chat.Place, since time.Time, serves func(p chat.Place, direct bool) bool) (asked bool, err error) {
	d, err := s.describe(ctx, place.ThreadID())
	if d == nil || err != nil {
		return false, err
	}
	var latest time.Time
	old := d.WorkflowCloseTime != nil && d.GetMemoValue(latestMemo, &latest) == nil && latest.Before(since)
	place.Home = homeIn(d)
	if old || !serves(place, isDirect(d)) {
		return false, nil
	}
	return true, s.signal(ctx, place, missedSignal, nil)
}

// Direct says whether the thread at place is in direct messages, as far as its workflow knows.
func (s Threads) Direct(ctx context.Context, place chat.Place) (bool, error) {
	d, err := s.describe(ctx, place.ThreadID())
	return d != nil && isDirect(d), err
}

// Home is the home in the memo of the whole channel's thread that p is in, or none without that thread.
func (s Threads) Home(ctx context.Context, p chat.Place) (chat.Home, error) {
	d, err := s.describe(ctx, p.WholeChannel().ThreadID())
	if d == nil || err != nil {
		return chat.Home{}, err
	}
	return homeIn(d), nil
}

// homeIn is the home in the memo of d, the description of a thread's workflow.
func homeIn(d *client.WorkflowExecutionDescription) chat.Home {
	var at chat.Place
	_ = d.GetMemoValue(threadMemo, &at)
	return at.Home
}

func isDirect(d *client.WorkflowExecutionDescription) (direct bool) {
	return d.GetMemoValue(directMemo, &direct) == nil && direct
}

// describe returns nil for a workflow that Temporal has no more.
func (s Threads) describe(ctx context.Context, id string) (*client.WorkflowExecutionDescription, error) {
	d, err := s.Client.DescribeWorkflow(ctx, id, "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); gone {
		return nil, nil
	}
	return d, err
}

func (s Threads) signal(ctx context.Context, place chat.Place, name string, arg any) error {
	in := Input{Place: place, ContinueAfter: s.continueAfter}
	// The execution before a new one has the record that the new one loads. When this names one that
	// still runs, no new one starts, or it ends first and leaves the record.
	// shortcut: a thread that starts and ends between this and the start isn't seen, so its messages can
	// be taken again. The writer then hears twice that the run is over. The run gets no message twice,
	// because it takes each ID once. Compare with the visibility store if that ever happens.
	d, err := s.describe(ctx, place.ThreadID())
	if err != nil {
		return err
	}
	if d != nil {
		info := d.RawResponse.GetWorkflowExecutionInfo()
		if d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING && (info.GetHistoryLength() >= maxHistory || info.GetHistorySizeBytes() >= maxHistoryBytes) {
			return ErrFull
		}
		in.Previous = d.WorkflowExecution.RunID
		if d.WorkflowCloseTime != nil {
			in.Ended = *d.WorkflowCloseTime
		}
		// The execution that ended had the home, and a new one under the same ID needs it again.
		if place.Home == (chat.Home{}) {
			place.Home = homeIn(d)
		}
	}
	in.Place = place
	opts := client.StartWorkflowOptions{TaskQueue: s.Queue}
	if place.Home != (chat.Home{}) {
		opts.Memo = map[string]any{threadMemo: place}
	}
	_, err = s.Client.SignalWithStartWorkflow(ctx, place.ThreadID(), name, arg, opts, WorkflowName, in)
	return err
}
