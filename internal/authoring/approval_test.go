package authoring_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// approvalEnv detects a deadlock after the same time the worker does. The SDK's 1-second
// default failed a test under the race detector in CI.
func approvalEnv() *testsuite.TestWorkflowEnvironment {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(worker.Options{DeadlockDetectionTimeout: 5 * expr.EvalTimeout})
	return env
}

// The approval asks the engine's human task, on the engine's queue, with the server's policy,
// and hands the decision to Settle unchanged.
func TestTriggerApprovalAsksTheEngineAndSettles(t *testing.T) {
	env := approvalEnv()
	a := &authoring.Activities{Namespace: "kagent"}
	authoring.Register(env, a)
	env.RegisterWorkflowWithOptions(func(workflow.Context, engine.TaskInput) (*engine.Decision, error) { return nil, nil }, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})

	req := authoring.ApprovalRequest{ID: "approval-1", Namespace: "kagent", Name: "watch", TriggerUID: "trigger-uid", TriggerSpecHash: "sha256:spec",
		Workflow: "workflow-uid/1", Agent: "assistant",
		Policy: ir.Policy{Users: []string{"alice"}, Deadline: time.Hour},
		Shown:  []kagent.Tool{{ID: "workflow-uid/1", Name: "Workflow watch at generation 1", Args: map[string]any{"steps": []any{}}}}}
	decision := engine.Decision{Responder: "alice", Approved: true}
	var asked engine.TaskInput
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		asked = args.Get(1).(engine.TaskInput)
	}).Return(&decision, nil)
	env.OnActivity(a.Settle, mock.Anything, req, decision, mock.AnythingOfType("string")).Return(nil)

	env.ExecuteWorkflow(authoring.ApprovalWorkflowName, req)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, engine.KindApproval, asked.Kind)
	require.Equal(t, "Set watch live?", asked.Title)
	require.Equal(t, req.Shown, asked.Tools)
	require.Equal(t, []string{"alice"}, asked.Policy.Users)
	require.Equal(t, time.Hour, asked.Deadline)
	require.Equal(t, "assistant", asked.Initiator)
	env.AssertExpectations(t)
}

// The tool approval shows the approver where the tool points, and creates the tool only when
// they approve.
func TestToolApprovalCreatesOnlyOnApproval(t *testing.T) {
	tool, err := authoring.ParseTool(jiraTool, "assistant", "kagent", toolHosts)
	require.NoError(t, err)
	req := authoring.ToolRequest{Tool: tool, Policy: ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}}
	for _, approved := range []bool{true, false} {
		env := approvalEnv()
		a := &authoring.Activities{Namespace: "kagent"}
		authoring.Register(env, a)
		env.RegisterWorkflowWithOptions(func(workflow.Context, engine.TaskInput) (*engine.Decision, error) { return nil, nil }, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})
		var asked engine.TaskInput
		env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
			asked = args.Get(1).(engine.TaskInput)
		}).Return(&engine.Decision{Responder: "alice", Approved: approved}, nil)
		if approved {
			env.OnActivity(a.CreateTool, mock.Anything, req).Return(nil).Once()
		}

		env.ExecuteWorkflow(authoring.ToolApprovalWorkflowName, req)
		require.True(t, env.IsWorkflowCompleted())
		require.NoError(t, env.GetWorkflowError())
		require.Equal(t, engine.KindApproval, asked.Kind)
		require.Equal(t, "Add the tool jira for assistant?", asked.Title)
		require.Equal(t, []kagent.Tool{{ID: "jira", Name: "RemoteMCPServer jira", Args: map[string]any{
			"url": "https://mcp.example.com/jira", "description": "Jira, read-only"}}}, asked.Tools)
		require.Equal(t, "assistant", asked.Initiator)
		require.Equal(t, []string{"alice"}, asked.Policy.Users)
		env.AssertExpectations(t)
	}
}

// A tool approval withdrawn before the decision creates nothing, even when the person
// approves it.
func TestAWithdrawnToolApprovalCreatesNothing(t *testing.T) {
	tool, err := authoring.ParseTool(jiraTool, "assistant", "kagent", toolHosts)
	require.NoError(t, err)
	env := approvalEnv()
	a := &authoring.Activities{Namespace: "kagent"}
	authoring.Register(env, a)
	env.RegisterWorkflowWithOptions(func(workflow.Context, engine.TaskInput) (*engine.Decision, error) { return nil, nil }, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})
	env.OnWorkflow(engine.HumanTaskWorkflowName, mock.Anything, mock.Anything).After(time.Minute).Return(&engine.Decision{Responder: "alice", Approved: true}, nil)
	withdrawn := errors.New("the withdrawal never completed")
	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow("withdraw", "", &testsuite.TestUpdateCallback{
			OnAccept: func() {}, OnReject: func(err error) { withdrawn = err }, OnComplete: func(_ any, err error) { withdrawn = err }})
	}, time.Second)

	env.ExecuteWorkflow(authoring.ToolApprovalWorkflowName, authoring.ToolRequest{Tool: tool})
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.NoError(t, withdrawn)
	env.AssertActivityNotCalled(t, "CreateTool", mock.Anything, mock.Anything)
}

// The worker settles approvals only in the namespace its --namespace names, and a request for
// another fails without a retry.
func TestActivitiesRefuseAnotherNamespace(t *testing.T) {
	a := &authoring.Activities{Namespace: "agents"}
	tool, err := authoring.ParseTool(jiraTool, "assistant", "kube-system", toolHosts)
	require.NoError(t, err)
	for _, err := range []error{
		a.Settle(t.Context(), authoring.ApprovalRequest{Namespace: "kube-system", Name: "watch"}, engine.Decision{Approved: true}, "run"),
		a.CreateTool(t.Context(), authoring.ToolRequest{Tool: tool}),
	} {
		var app *temporal.ApplicationError
		require.ErrorAs(t, err, &app)
		require.True(t, app.NonRetryable())
		require.ErrorContains(t, err, `the approval is for namespace "kube-system", and this worker settles approvals only in "agents"`)
	}
}

// A request started straight on the worker's queue for another namespace fails before it
// opens a task in the inbox, so no approver sees what it shows.
func TestAnApprovalForAnotherNamespaceNeverReachesTheInbox(t *testing.T) {
	tool, err := authoring.ParseTool(jiraTool, "assistant", "kube-system", toolHosts)
	require.NoError(t, err)
	for name, args := range map[string]any{
		authoring.ApprovalWorkflowName:     authoring.ApprovalRequest{Namespace: "kube-system", Name: "victim", Agent: "mallory"},
		authoring.ToolApprovalWorkflowName: authoring.ToolRequest{Tool: tool},
	} {
		env := approvalEnv()
		authoring.Register(env, &authoring.Activities{Namespace: "agents"})
		asked := false
		env.RegisterWorkflowWithOptions(func(workflow.Context, engine.TaskInput) (*engine.Decision, error) {
			asked = true
			return &engine.Decision{Approved: true}, nil
		}, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})

		env.ExecuteWorkflow(name, args)
		require.True(t, env.IsWorkflowCompleted(), name)
		var app *temporal.ApplicationError
		require.ErrorAs(t, env.GetWorkflowError(), &app, name)
		require.Equal(t, "WrongNamespace", app.Type(), name)
		require.False(t, asked, name)
	}
}

func TestParseApprovers(t *testing.T) {
	p, err := authoring.ParseApprovers("users=alice,bob,groups=sre", 0)
	require.NoError(t, err)
	require.Equal(t, []string{"alice", "bob"}, p.Users)
	require.Equal(t, []string{"sre"}, p.Groups)
	for _, bad := range []string{"", "alice", "owners=alice", "users=", "users=,groups= "} {
		_, err := authoring.ParseApprovers(bad, 0)
		require.Error(t, err, bad)
	}
}
