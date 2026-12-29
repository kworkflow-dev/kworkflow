package metrics

import (
	"context"
	"strings"
	"sync"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

type workflowID struct{ namespace, id string }

// tasks holds what each open workflow task recorded so far.
var (
	tasksMu sync.Mutex
	tasks   = map[workflowID][]func(){}
)

// InWorkflow calls record once Temporal has the result of the workflow task that ctx runs in, and drops it
// when Temporal refuses that result, because the task then runs again (TestARunWhoseLastTaskRunsAgainCountsOnce).
// Without HoldUntilAccepted on the client's connection, it calls record at once. A replay records nothing.
func InWorkflow(ctx workflow.Context, record func()) {
	if workflow.IsReplaying(ctx) {
		return
	}
	info := workflow.GetInfo(ctx)
	key := workflowID{info.Namespace, info.WorkflowExecution.ID}
	tasksMu.Lock()
	held, ok := tasks[key]
	if ok {
		tasks[key] = append(held, record)
	}
	tasksMu.Unlock()
	if !ok {
		record()
	}
}

// HoldUntilAccepted is a gRPC interceptor for a worker's connection to Temporal. It calls or drops what
// InWorkflow holds.
func HoldUntilAccepted(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	var held []func()
	switch req := req.(type) {
	case *workflowservice.RespondWorkflowTaskCompletedRequest:
		if !req.GetIntermediatePage() {
			// Before the call, because the next task can arrive before this one's reply.
			held = closeTask(req.GetNamespace(), req.GetResourceId())
		}
	case *workflowservice.RespondWorkflowTaskFailedRequest:
		closeTask(req.GetNamespace(), req.GetResourceId())
	}
	err := invoke(ctx, method, req, reply, cc, opts...)
	// These two refuse the result. After any other error, Temporal may have it.
	if code := serviceerror.ToStatus(err).Code(); code != codes.InvalidArgument && code != codes.NotFound {
		for _, record := range held {
			record()
		}
	}
	if err != nil {
		return err
	}
	switch reply := reply.(type) {
	case *workflowservice.PollWorkflowTaskQueueResponse:
		openTask(req.(*workflowservice.PollWorkflowTaskQueueRequest).GetNamespace(), reply)
	case *workflowservice.RespondWorkflowTaskCompletedResponse:
		openTask(req.(*workflowservice.RespondWorkflowTaskCompletedRequest).GetNamespace(), reply.GetWorkflowTask())
	}
	return nil
}

// openTask also forgets what an earlier try of the task recorded without an answer to Temporal.
func openTask(namespace string, task *workflowservice.PollWorkflowTaskQueueResponse) {
	if id := task.GetWorkflowExecution().GetWorkflowId(); id != "" && task.GetQuery() == nil {
		tasksMu.Lock()
		defer tasksMu.Unlock()
		tasks[workflowID{namespace, id}] = nil
	}
}

func closeTask(namespace, resource string) []func() {
	key := workflowID{namespace, strings.TrimPrefix(resource, "workflow:")}
	tasksMu.Lock()
	defer tasksMu.Unlock()
	held := tasks[key]
	delete(tasks, key)
	return held
}
