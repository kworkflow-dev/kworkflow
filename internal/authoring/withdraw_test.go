package authoring

import (
	"context"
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
