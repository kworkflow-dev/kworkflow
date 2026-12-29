package engine

import (
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// A question read after the step's deadline times the step out. It opens no human task,
// which would otherwise wait for the policy deadline or the session budget.
func TestAQuestionAfterTheStepDeadlineTimesTheStepOut(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := testutil.WorkflowEnv(&suite)
	asked := false
	env.RegisterWorkflowWithOptions(func(workflow.Context, TaskInput) (*Decision, error) {
		asked = true
		return &Decision{}, nil
	}, workflow.RegisterOptions{Name: HumanTaskWorkflowName})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		in := AgentStepInput{Agent: "agent", Timeout: time.Hour, Policy: &ir.Policy{Users: []string{"alice"}}}
		req := &kagent.Request{Type: kagent.TypeAskUserRequest, ID: "r1"}
		_, err := askHuman(ctx, "run/a1", in, req, "k", workflow.Now(ctx).Add(-time.Second))
		return err
	})
	if got := ErrorType(env.GetWorkflowError()); got != ErrTimedOut {
		t.Fatalf("error type = %q, want %q", got, ErrTimedOut)
	}
	if asked {
		t.Error("a human task opened after the step's deadline")
	}
}
