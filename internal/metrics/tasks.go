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
// shortcut: when a try panics, is throttled until it times out or gets cut off, and another worker gets the next try,
// the entry stays until the process ends. It takes about 150 bytes and what it holds. Remove old entries if a worker
// runs out of memory over them.
var (
	tasksMu sync.Mutex
	tasks   = map[workflowID][]func(){}
)

// InWorkflow calls record once Temporal has the result of the workflow task that ctx runs in, and drops it
// when Temporal refuses that result, because the task then runs again (TestARunWhoseLastTaskRunsAgainCountsOnce).
// A try that starts while an earlier one still runs can lose its entry to that one, and then it records at once.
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
// InWorkflow holds. The SDK retries around it, so it sees each send of a result.
func HoldUntilAccepted(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	result, ok := req.(*workflowservice.RespondWorkflowTaskCompletedRequest)
	ok = ok && !result.GetIntermediatePage()
	var key workflowID
	var held []func()
	if ok {
		key = workflowID{result.GetNamespace(), strings.TrimPrefix(result.GetResourceId(), "workflow:")}
		// Before the call, because the next task can arrive before this one's reply.
		held = closeTask(key)
	}
	err := invoke(ctx, method, req, reply, cc, opts...)
	if ok {
		switch serviceerror.ToStatus(err).Code() {
		case codes.ResourceExhausted:
			// Temporal didn't take the result, and the SDK sends it again.
			holdAgain(key, held)
		case codes.InvalidArgument, codes.NotFound, codes.FailedPrecondition, codes.PermissionDenied, codes.Unauthenticated:
			// Temporal didn't take the result, and the SDK gives up.
		default:
			// Temporal took the result, or may have.
			for _, record := range held {
				record()
			}
		}
	}
	if err != nil {
		return err
	}
	switch reply := reply.(type) {
	case *workflowservice.PollWorkflowTaskQueueResponse:
		openTask(req.(*workflowservice.PollWorkflowTaskQueueRequest).GetNamespace(), reply)
	case *workflowservice.RespondWorkflowTaskCompletedResponse:
		openTask(result.GetNamespace(), reply.GetWorkflowTask())
	}
	return nil
}

// openTask also forgets what an earlier try of the task recorded and Temporal never took
// (TestATryThatPanicsCountsNothing).
func openTask(namespace string, task *workflowservice.PollWorkflowTaskQueueResponse) {
	if id := task.GetWorkflowExecution().GetWorkflowId(); id != "" && task.GetQuery() == nil {
		tasksMu.Lock()
		defer tasksMu.Unlock()
		tasks[workflowID{namespace, id}] = nil
	}
}

func closeTask(key workflowID) []func() {
	tasksMu.Lock()
	defer tasksMu.Unlock()
	held := tasks[key]
	delete(tasks, key)
	return held
}

// holdAgain does nothing when the task's next try has arrived since.
func holdAgain(key workflowID, held []func()) {
	tasksMu.Lock()
	defer tasksMu.Unlock()
	if _, ok := tasks[key]; !ok {
		tasks[key] = held
	}
}
