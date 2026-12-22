package authoring

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
)

// creatingApproval answers each withdrawal as an approval whose CreateTool still runs. With
// slow set, it answers the first and then holds each until ctx ends.
type creatingApproval struct {
	Approvals
	slow  bool
	calls int
}

func (c *creatingApproval) UpdateWorkflow(ctx context.Context, _ temporalclient.UpdateWorkflowOptions) (temporalclient.WorkflowUpdateHandle, error) {
	c.calls++
	if c.slow && c.calls > 1 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return nil, temporal.NewApplicationError("the approved tool is being created", toolBeingCreated)
}

// A deleteTool that outlasts the approval's CreateTool says so plainly, without the SDK's error
// type, wherever the minute runs out.
func TestADeleteToolThatOutlastsTheApprovedWriteSaysTryAgain(t *testing.T) {
	for _, slow := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			d := &directApply{temporal: &creatingApproval{slow: slow}, namespace: "ns"}
			_, err := d.DeleteTool(t.Context(), "assistant", "jira")
			require.EqualError(t, err, "the approved tool is still being created; try again")
		})
	}
}

// unansweredApproval holds each withdrawal until ctx ends, as an approval no worker runs does.
type unansweredApproval struct{ Approvals }

func (unansweredApproval) UpdateWorkflow(ctx context.Context, _ temporalclient.UpdateWorkflowOptions) (temporalclient.WorkflowUpdateHandle, error) {
	<-ctx.Done()
	return nil, fmt.Errorf("timeout or cancellation waiting for update: %w", ctx.Err())
}

// A deleteTool that no worker answers within the minute says so plainly, without the SDK's text.
func TestADeleteToolNoWorkerAnswersSaysTryAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &directApply{temporal: unansweredApproval{}, namespace: "ns"}
		_, err := d.DeleteTool(t.Context(), "assistant", "jira")
		require.EqualError(t, err, "no worker answered within a minute; try again")
	})
}

// oldWorkerApproval rejects the withdrawal as a worker from before the update does, and
// cannot be described.
type oldWorkerApproval struct{ Approvals }

type rejectedUpdate struct {
	temporalclient.WorkflowUpdateHandle
}

func (rejectedUpdate) Get(context.Context, any) error {
	return temporal.NewApplicationError("unknown update "+withdrawToolUpdate+". KnownUpdates=[]", "")
}

func (rejectedUpdate) RunID() string { return "run" }

func (oldWorkerApproval) UpdateWorkflow(context.Context, temporalclient.UpdateWorkflowOptions) (temporalclient.WorkflowUpdateHandle, error) {
	return rejectedUpdate{}, nil
}

func (oldWorkerApproval) DescribeWorkflow(context.Context, string, string) (*temporalclient.WorkflowExecutionDescription, error) {
	return nil, errors.New("PermissionDenied")
}

// A deleteTool that can't describe an old worker's approval says so, and not that the tool is
// being created, because no CreateTool is known to exist.
func TestADeleteToolThatCantDescribeAnOldWorkersApprovalSaysSo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &directApply{temporal: oldWorkerApproval{}, namespace: "ns", logger: slog.New(slog.DiscardHandler)}
		_, err := d.DeleteTool(t.Context(), "assistant", "jira")
		require.EqualError(t, err, "couldn't check whether the approved tool is being written; try again")
	})
}
