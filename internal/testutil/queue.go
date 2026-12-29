package testutil

import (
	"context"

	"go.temporal.io/sdk/client"
)

// OnQueue starts every workflow on the test's own task queue.
type OnQueue struct {
	client.Client
	Queue string
}

func (c OnQueue) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	o.TaskQueue = c.Queue
	return c.Client.ExecuteWorkflow(ctx, o, wf, args...)
}

func (c OnQueue) SignalWithStartWorkflow(ctx context.Context, id, signal string, arg any, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	o.TaskQueue = c.Queue
	return c.Client.SignalWithStartWorkflow(ctx, id, signal, arg, o, wf, args...)
}

func (c OnQueue) NewWithStartWorkflowOperation(o client.StartWorkflowOptions, wf any, args ...any) client.WithStartWorkflowOperation {
	o.TaskQueue = c.Queue
	return c.Client.NewWithStartWorkflowOperation(o, wf, args...)
}
