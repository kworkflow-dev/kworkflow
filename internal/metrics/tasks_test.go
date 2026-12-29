package metrics_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

func TestWhatTemporalAnswersDecidesTheCount(t *testing.T) {
	type send struct {
		page bool
		// again says that the task times out during the send, and the worker gets it again.
		again  bool
		answer codes.Code
	}
	for _, tt := range []struct {
		name  string
		sends []send
		want  int
	}{
		{"accepted", []send{{answer: codes.OK}}, 1},
		{"refused", []send{{answer: codes.InvalidArgument}}, 0},
		{"no permission", []send{{answer: codes.PermissionDenied}}, 0},
		{"credentials expired", []send{{answer: codes.Unauthenticated}}, 0},
		{"namespace moved to another cluster", []send{{answer: codes.FailedPrecondition}}, 0},
		{"throttled, then accepted", []send{{answer: codes.ResourceExhausted}, {answer: codes.OK}}, 1},
		{"throttled twice, then refused", []send{{answer: codes.ResourceExhausted}, {answer: codes.ResourceExhausted}, {answer: codes.NotFound}}, 0},
		{"throttled after the next try began", []send{{again: true, answer: codes.ResourceExhausted}, {answer: codes.OK}}, 0},
		{"no answer, then refused", []send{{answer: codes.Unavailable}, {answer: codes.NotFound}}, 1},
		{"in pages, then accepted", []send{{page: true, answer: codes.OK}, {answer: codes.OK}}, 1},
		{"in pages, then refused", []send{{page: true, answer: codes.OK}, {answer: codes.InvalidArgument}}, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const namespace = "default-test-namespace"
			answer := func(req, reply any, code codes.Code, during func()) {
				err := metrics.HoldUntilAccepted(t.Context(), "", req, reply, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					during()
					return status.Error(code, "test")
				})
				require.Equal(t, code, status.Code(err))
			}
			poll := func() {
				answer(&workflowservice.PollWorkflowTaskQueueRequest{Namespace: namespace},
					&workflowservice.PollWorkflowTaskQueueResponse{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: t.Name()}}, codes.OK, func() {})
			}
			poll()
			var counted int
			env := new(testsuite.WorkflowTestSuite).NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: t.Name()})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				metrics.InWorkflow(ctx, func() { counted++ })
				return nil
			})
			require.NoError(t, env.GetWorkflowError())
			require.Zero(t, counted)
			for _, s := range tt.sends {
				answer(&workflowservice.RespondWorkflowTaskCompletedRequest{Namespace: namespace, ResourceId: "workflow:" + t.Name(), IntermediatePage: s.page},
					&workflowservice.RespondWorkflowTaskCompletedResponse{}, s.answer, func() {
						if s.again {
							poll()
						}
					})
			}
			require.Equal(t, tt.want, counted)
		})
	}
}

// The SDK tells Temporal of the first try that panics, and leaves the second to time out.
func TestATryThatPanicsCountsNothing(t *testing.T) {
	t.Parallel()
	c := testutil.Temporal(t, client.Options{})
	queue := testutil.Queue(t)
	var tries, counted atomic.Int32
	w := worker.New(c, queue, worker.Options{WorkerStopTimeout: testutil.Scale(10 * time.Second)})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
		metrics.InWorkflow(ctx, func() { counted.Add(1) })
		if tries.Add(1) < 3 {
			panic("try again")
		}
		return nil
	}, workflow.RegisterOptions{Name: "panics"})
	require.NoError(t, w.Start())
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: queue, TaskQueue: queue, WorkflowTaskTimeout: time.Second}, "panics")
	require.NoError(t, err)
	require.NoError(t, run.Get(t.Context(), nil))
	w.Stop()
	require.EqualValues(t, 3, tries.Load())
	require.EqualValues(t, 1, counted.Load())
}
