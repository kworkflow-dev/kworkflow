package authoring_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// ownTemporal connects to a Temporal namespace of the test's own, so a worker on the product's
// task queue runs only this test's approvals, even while another process runs the same tests.
func ownTemporal(t *testing.T) temporalclient.Client {
	t.Helper()
	ns := testNamespace + "-" + strings.ToLower(rand.Text()[:8])
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: ns})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), ns))
	return tc
}

// mainToolApproval is ToolApproval as it was before the withdraw update.
func mainToolApproval(ctx workflow.Context, req authoring.ToolRequest) error {
	var a *authoring.Activities
	t, agent := req.Tool, req.Tool.Labels[authoring.AuthoredBy]
	opts := workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: time.Minute}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), a.CheckNamespace, t.Namespace).Get(ctx, nil); err != nil {
		return err
	}
	d, err := engine.ExecuteHumanTask(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        "approve-tool/" + t.Namespace + "/" + agent + "/" + t.Name + "/" + workflow.GetInfo(ctx).WorkflowExecution.RunID,
		TaskQueue:         engine.TaskQueue,
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_TERMINATE,
	}, engine.TaskInput{Namespace: t.Namespace, Workflow: t.Name, Step: "add-tool", Kind: engine.KindApproval,
		Tools: []kagent.Tool{{ID: t.Name}}, Policy: req.Policy, Deadline: req.Policy.Deadline, Initiator: agent})
	if err != nil || !d.Approved {
		return err
	}
	so := workflow.ActivityOptions{ScheduleToCloseTimeout: time.Hour, StartToCloseTimeout: 30 * time.Second}
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, so), a.CreateTool, req).Get(ctx, nil)
}

// failingGets fails each Get while fail is set.
type failingGets struct {
	client.Client
	fail atomic.Bool
}

func (f *failingGets) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if f.fail.Load() {
		return errors.New("the API server is unreachable")
	}
	return f.Client.Get(ctx, key, obj, opts...)
}

// toolRig serves the agent's MCP tools on a real worker that runs approval as ToolApproval, with
// a person who decides once signalled "decide" and a CreateTool that only counts its calls.
type toolRig struct {
	tc      temporalclient.Client
	agent   *mcp.ClientSession
	kube    *failingGets
	creates atomic.Int32
}

func newToolRig(t *testing.T, approval any) *toolRig {
	t.Helper()
	_, kube := cluster(t)
	r := &toolRig{tc: ownTemporal(t), kube: &failingGets{Client: kube}}
	w := worker.New(r.tc, engine.TaskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(approval, workflow.RegisterOptions{Name: authoring.ToolApprovalWorkflowName})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, _ engine.TaskInput) (*engine.Decision, error) {
		var approved bool
		workflow.GetSignalChannel(ctx, "decide").Receive(ctx, &approved)
		return &engine.Decision{Responder: "alice", Approved: approved}, nil
	}, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})
	w.RegisterActivityWithOptions(func(context.Context, string) error { return nil }, activity.RegisterOptions{Name: "CheckNamespace"})
	w.RegisterActivityWithOptions(func(context.Context, authoring.ToolRequest) error { r.creates.Add(1); return nil }, activity.RegisterOptions{Name: "CreateTool"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	srv := authoring.NewDirect(r.kube, r.tc, testNS, ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}, nil, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	r.agent = connect(t, web.URL, "assistant-token")
	return r
}

const jiraApproval = "approve-tool/" + testNS + "/assistant/jira"

// pending applies jiraTool and returns the approval run it opened, once the person's task waits.
func (r *toolRig) pending(t *testing.T) string {
	t.Helper()
	got, msg := call(t, r.agent, "applyTool", map[string]any{"yaml": jiraTool})
	require.Empty(t, msg)
	require.Equal(t, authoring.StatePending, got.State)
	d, err := r.tc.DescribeWorkflow(t.Context(), jiraApproval, "")
	require.NoError(t, err)
	run := d.WorkflowExecution.RunID
	require.Eventually(t, func() bool {
		d, err := r.tc.DescribeWorkflow(t.Context(), jiraApproval+"/"+run, "")
		return err == nil && d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	return run
}

func (r *toolRig) status(t *testing.T, id, run string) enumspb.WorkflowExecutionStatus {
	t.Helper()
	d, err := r.tc.DescribeWorkflow(t.Context(), id, run)
	require.NoError(t, err)
	return d.Status
}

// A deleteTool that fails after it withdrew the approval leaves nothing in the inbox, and
// listMine stops saying a change waits for approval.
func TestADeleteToolThatFailsAfterTheWithdrawalLeavesNoApproval(t *testing.T) {
	r := newToolRig(t, authoring.ToolApproval)
	run := r.pending(t)

	r.kube.fail.Store(true)
	_, msg := call(t, r.agent, "deleteTool", map[string]any{"name": "jira"})
	require.Contains(t, msg, "unreachable")
	r.kube.fail.Store(false)

	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, r.status(t, jiraApproval, run))
	require.NotEqual(t, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, r.status(t, jiraApproval+"/"+run, ""), "the person's task stays in the inbox")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Empty(c, list(t, r.agent).Tools)
	}, testutil.Scale(30*time.Second), 200*time.Millisecond)
	require.Zero(t, r.creates.Load())
}

// The approval closes in the workflow task that accepts the withdrawal, so no open run holds
// an accepted withdrawal for a worker from before the update to fail to replay.
func TestAWithdrawnToolApprovalClosesAtOnce(t *testing.T) {
	r := newToolRig(t, authoring.ToolApproval)
	run := r.pending(t)

	got, msg := call(t, r.agent, "deleteTool", map[string]any{"name": "jira"})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateDeleted, got.State)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED, r.status(t, jiraApproval, run))

	var types []enumspb.EventType
	it := r.tc.GetWorkflowHistory(t.Context(), jiraApproval, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		e, err := it.Next()
		require.NoError(t, err)
		types = append(types, e.GetEventType())
	}
	accepted := slices.Index(types, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED)
	require.Positive(t, accepted, "no withdrawal in %v", types)
	for _, e := range types[accepted:] {
		require.NotEqual(t, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, e, "the run outlived the task that accepted the withdrawal: %v", types[accepted:])
	}
	require.Equal(t, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, types[len(types)-1])
}

// In a rollout, the new server's deleteTool and applyTool still close an approval that a worker
// from before the withdraw update runs, as that release's server did.
func TestDeleteToolWithAnOldWorker(t *testing.T) {
	r := newToolRig(t, mainToolApproval)
	run := r.pending(t)

	got, msg := call(t, r.agent, "deleteTool", map[string]any{"name": "jira"})
	require.Empty(t, msg)
	require.Equal(t, authoring.StateDeleted, got.State)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, r.status(t, jiraApproval, run))

	run = r.pending(t)
	got, msg = call(t, r.agent, "applyTool", map[string]any{"yaml": strings.Replace(jiraTool, "mcp.example.com/jira", "mcp.example.com/jira-2", 1)})
	require.Empty(t, msg)
	require.Equal(t, authoring.StatePending, got.State)
	require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED, r.status(t, jiraApproval, run))
	require.Zero(t, r.creates.Load())
}

// A worker with the withdraw update replays the approvals that a worker from before it ran,
// open and closed.
func TestToolApprovalReplaysAnOldWorkersHistory(t *testing.T) {
	r := newToolRig(t, mainToolApproval)
	replay := func(run string) {
		t.Helper()
		h := &historypb.History{}
		it := r.tc.GetWorkflowHistory(t.Context(), jiraApproval, run, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, e)
		}
		replayer := worker.NewWorkflowReplayer()
		replayer.RegisterWorkflowWithOptions(authoring.ToolApproval, workflow.RegisterOptions{Name: authoring.ToolApprovalWorkflowName})
		require.NoError(t, replayer.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{
			OriginalExecution: workflow.Execution{ID: jiraApproval, RunID: run}}))
	}
	run := r.pending(t)
	replay(run)

	require.NoError(t, r.tc.SignalWorkflow(t.Context(), jiraApproval+"/"+run, "", "decide", true))
	require.NoError(t, r.tc.GetWorkflow(t.Context(), jiraApproval, run).Get(t.Context(), nil))
	require.EqualValues(t, 1, r.creates.Load())
	replay(run)
}
