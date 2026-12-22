package authoring

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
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

// oldWorkerApproval answers each withdrawal through update, which defaults to the rejection
// of a worker from before the update, and each describe through describe.
type oldWorkerApproval struct {
	Approvals
	update   func(ctx context.Context) (temporalclient.WorkflowUpdateHandle, error)
	describe func(ctx context.Context) (*temporalclient.WorkflowExecutionDescription, error)
}

type rejectedUpdate struct {
	temporalclient.WorkflowUpdateHandle
}

func (rejectedUpdate) Get(context.Context, any) error {
	return temporal.NewApplicationError("unknown update "+withdrawToolUpdate+". KnownUpdates=[]", "")
}

func (rejectedUpdate) RunID() string { return "run" }

func (a oldWorkerApproval) UpdateWorkflow(ctx context.Context, _ temporalclient.UpdateWorkflowOptions) (temporalclient.WorkflowUpdateHandle, error) {
	if a.update == nil {
		return rejectedUpdate{}, nil
	}
	return a.update(ctx)
}

func (a oldWorkerApproval) DescribeWorkflow(ctx context.Context, _, _ string) (*temporalclient.WorkflowExecutionDescription, error) {
	return a.describe(ctx)
}

func writingApproval() *temporalclient.WorkflowExecutionDescription {
	return &temporalclient.WorkflowExecutionDescription{RawResponse: &workflowservice.DescribeWorkflowExecutionResponse{
		PendingActivities: []*workflowpb.PendingActivityInfo{{
			ActivityType: &commonpb.ActivityType{Name: "CreateTool"},
			State:        enumspb.PENDING_ACTIVITY_STATE_STARTED,
		}},
	}}
}

// deleteToolErr runs DeleteTool for a minute of fake time against approval and returns its
// error and what it logged.
func deleteToolErr(t *testing.T, approval oldWorkerApproval) (logged string, err error) {
	var log bytes.Buffer
	synctest.Test(t, func(t *testing.T) {
		d := &directApply{temporal: approval, namespace: "ns", logger: slog.New(slog.NewTextHandler(&log, nil))}
		_, err = d.DeleteTool(t.Context(), "assistant", "jira")
	})
	return log.String(), err
}

const (
	unchecked = "couldn't check whether the approved tool is being written; try again"
	creating  = "the approved tool is still being created; try again"
)

// A deleteTool that can't describe an old worker's approval says so and logs the error, and
// does not say that the tool is being created, because no CreateTool is known to exist.
func TestADeleteToolThatCantDescribeAnOldWorkersApprovalSaysSo(t *testing.T) {
	logged, err := deleteToolErr(t, oldWorkerApproval{describe: func(context.Context) (*temporalclient.WorkflowExecutionDescription, error) {
		return nil, errors.New("PermissionDenied")
	}})
	require.EqualError(t, err, unchecked)
	require.Contains(t, logged, "could not describe an old worker's tool approval")
	require.Contains(t, logged, "PermissionDenied")
}

// A describe that hangs until the minute ends learned nothing, so deleteTool says so.
func TestADeleteToolWhoseDescribeHangsSaysItCouldntCheck(t *testing.T) {
	_, err := deleteToolErr(t, oldWorkerApproval{describe: func(ctx context.Context) (*temporalclient.WorkflowExecutionDescription, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	require.EqualError(t, err, unchecked)
}

// When every describe that finished showed the write and the minute ends inside the last,
// deleteTool says the tool is being created.
func TestADeleteToolCutOffInADescribeAfterSeeingTheWriteSaysItIsBeingCreated(t *testing.T) {
	_, err := deleteToolErr(t, oldWorkerApproval{describe: func(ctx context.Context) (*temporalclient.WorkflowExecutionDescription, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(170 * time.Millisecond):
			return writingApproval(), nil
		}
	}})
	require.EqualError(t, err, creating)
}

// A describe error is forgotten once a worker that knows the update answers that the tool is
// being created.
func TestAnEarlierDescribeErrorDoesNotOutliveProofThatTheToolIsBeingCreated(t *testing.T) {
	calls := 0
	_, err := deleteToolErr(t, oldWorkerApproval{
		update: func(context.Context) (temporalclient.WorkflowUpdateHandle, error) {
			if calls++; calls == 1 {
				return rejectedUpdate{}, nil
			}
			return nil, temporal.NewApplicationError("the approved tool is being created", toolBeingCreated)
		},
		describe: func(context.Context) (*temporalclient.WorkflowExecutionDescription, error) {
			return nil, errors.New("Unavailable")
		},
	})
	require.EqualError(t, err, creating)
}
