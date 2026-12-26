package thread

import (
	"context"
	"errors"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
)

const (
	// maxTries and retryAfter are for an update that meets a workflow as it ends, or one that takes too
	// many at once.
	maxTries   = 10
	retryAfter = 50 * time.Millisecond
)

// Threads delivers what happens to the workflows of chat threads.
type Threads struct {
	Client client.Client
	Queue  string
	// updatesPerRun is Input.UpdatesPerRun of the threads that this starts.
	updatesPerRun int
}

// Deliver has the thread of e store it, and starts the thread's workflow when it doesn't run. Whoever
// told of e may only take it as delivered when there is no error.
func (s Threads) Deliver(ctx context.Context, e chat.Event) error {
	return s.update(ctx, e.Place, eventUpdate, ids.Short(string(e.Kind)+"/"+idOf(e)+"/"+e.Message.Edited.UTC().Format(time.RFC3339Nano)), Delivered{Event: e, Cause: causeOf(ctx)})
}

func (s Threads) update(ctx context.Context, place chat.Place, name, id string, arg any) error {
	for try := 1; ; try++ {
		err := s.updateOnce(ctx, place, name, id, arg)
		if app, ok := errors.AsType[*temporal.ApplicationError](err); ok {
			if app.Type() == errKnown {
				return nil
			}
			if app.Type() == errInvalid || app.Type() == errFull {
				return err
			}
		}
		if err == nil || try == maxTries {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(retryAfter * time.Duration(try)):
		}
	}
}

func (s Threads) updateOnce(ctx context.Context, place chat.Place, name, id string, arg any) error {
	in := Input{Place: place, UpdatesPerRun: s.updatesPerRun}
	// The execution before a new one has the record that the new one loads. When this names one that
	// still runs, no new one starts, or it ends first and leaves the record.
	// shortcut: a thread that starts and ends between this and the start isn't seen, so its messages can
	// be taken again. The writer then hears twice that the run is over. The run gets no message twice,
	// because it takes each ID once. Compare with the visibility store if that ever happens.
	d, err := s.Client.DescribeWorkflow(ctx, ID(place), "")
	if _, gone := errors.AsType[*serviceerror.NotFound](err); err != nil && !gone {
		return err
	}
	if err == nil {
		in.Previous = d.WorkflowExecution.RunID
	}
	h, err := s.Client.UpdateWithStartWorkflow(ctx, client.UpdateWithStartWorkflowOptions{
		StartWorkflowOperation: s.Client.NewWithStartWorkflowOperation(client.StartWorkflowOptions{
			ID: ID(place), TaskQueue: s.Queue, WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
		}, WorkflowName, in),
		UpdateOptions: client.UpdateWorkflowOptions{WorkflowID: ID(place), UpdateID: id, UpdateName: name, WaitForStage: client.WorkflowUpdateStageCompleted, Args: []any{arg}},
	})
	if err != nil {
		return err
	}
	return h.Get(ctx, nil)
}
