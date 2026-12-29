package thread

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

func TestARefusedTaskOfAThreadCountsNothing(t *testing.T) {
	const namespace = "default-test-namespace"
	for code, want := range map[codes.Code]float64{codes.OK: 1, codes.InvalidArgument: 0} {
		id := t.Name() + code.String()
		answer := func(req, reply any, code codes.Code) {
			_ = metrics.HoldUntilAccepted(t.Context(), "", req, reply, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				return status.Error(code, "test")
			})
		}
		answer(&workflowservice.PollWorkflowTaskQueueRequest{Namespace: namespace},
			&workflowservice.PollWorkflowTaskQueueResponse{WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id}}, codes.OK)
		env := testutil.WorkflowEnv(new(testsuite.WorkflowTestSuite))
		env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: id})
		env.ExecuteWorkflow(func(ctx workflow.Context) error {
			count(ctx, gaveUp, "kind", id)
			return nil
		})
		require.NoError(t, env.GetWorkflowError())
		answer(&workflowservice.RespondWorkflowTaskCompletedRequest{Namespace: namespace, ResourceId: "workflow:" + id}, &workflowservice.RespondWorkflowTaskCompletedResponse{}, code)
		require.InDelta(t, want, metricstest.Value(t, "kw_chat_gave_up_total", map[string]string{"kind": id}), 0, code)
	}
}
