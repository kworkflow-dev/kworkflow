package authoring_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// approvals are the approval of a watch and of a tool, as testdata/<name>.json records them.
func approvals(t *testing.T) map[string]struct {
	workflow, id string
	request      any
} {
	t.Helper()
	tool, err := authoring.ParseTool(jiraTool, "assistant", testNS, toolHosts)
	require.NoError(t, err)
	policy := ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}
	return map[string]struct {
		workflow, id string
		request      any
	}{
		"trigger_approval_v1": {authoring.ApprovalWorkflowName, "approve/" + testNS + "/watch", authoring.ApprovalRequest{
			ID: "approval-1", Namespace: testNS, Name: "watch", TriggerUID: "trigger-uid", TriggerSpecHash: "sha256:spec",
			Workflow: "workflow-uid/1", Agent: "assistant", Policy: policy,
			Shown: []kagent.Tool{{ID: "workflow-uid/1", Name: "Workflow watch at generation 1", Args: map[string]any{"steps": []any{}}}},
		}},
		"tool_approval_v1": {authoring.ToolApprovalWorkflowName, jiraApproval, authoring.ToolRequest{Tool: tool, Policy: policy}},
	}
}

// Alice approves a watch and a tool. With KW_E2E_RECORD_DIR set, the test keeps each
// approval's history for TestReplayRecordedApprovals.
func TestApprovalsOnTheDevServer(t *testing.T) {
	tc := ownTemporal(t)
	w := testutil.Worker(tc, engine.TaskQueue, worker.Options{})
	written := make(chan string, 2)
	w.RegisterWorkflowWithOptions(authoring.TriggerApproval, workflow.RegisterOptions{Name: authoring.ApprovalWorkflowName})
	w.RegisterWorkflowWithOptions(authoring.ToolApproval, workflow.RegisterOptions{Name: authoring.ToolApprovalWorkflowName})
	w.RegisterWorkflowWithOptions(func(workflow.Context, engine.TaskInput) (*engine.Decision, error) {
		return &engine.Decision{Responder: "alice", Approved: true}, nil
	}, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})
	w.RegisterActivity((&authoring.Activities{Namespace: testNS}).CheckNamespace)
	w.RegisterActivityWithOptions(func(context.Context, authoring.ApprovalRequest, engine.Decision, string) error {
		written <- "trigger_approval_v1"
		return nil
	}, activity.RegisterOptions{Name: authoring.SettleActivity})
	w.RegisterActivityWithOptions(func(context.Context, authoring.ToolRequest) error {
		written <- "tool_approval_v1"
		return nil
	}, activity.RegisterOptions{Name: "CreateTool"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	for name, a := range approvals(t) {
		run, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: a.id, TaskQueue: engine.TaskQueue}, a.workflow, a.request)
		require.NoError(t, err)
		require.NoError(t, run.Get(t.Context(), nil))
		require.Equal(t, name, <-written)
		dir := os.Getenv("KW_E2E_RECORD_DIR")
		if dir == "" {
			continue
		}
		h := &historypb.History{}
		iter := tc.GetWorkflowHistory(t.Context(), a.id, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for iter.HasNext() {
			e, err := iter.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, e)
		}
		data, err := protojson.MarshalOptions{Indent: "  "}.Marshal(h)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".json"), data, 0o644))
	}
}

// The approval is cancelled while alice's decision is being audited. The task still returns
// it, and the cancelled approval writes nothing to the cluster.
func TestACancelledApprovalDoesNotActOnItsDecision(t *testing.T) {
	tc := ownTemporal(t)
	w := testutil.Worker(tc, engine.TaskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(authoring.TriggerApproval, workflow.RegisterOptions{Name: authoring.ApprovalWorkflowName})
	w.RegisterWorkflowWithOptions(authoring.ToolApproval, workflow.RegisterOptions{Name: authoring.ToolApprovalWorkflowName})
	asked := make(chan struct{}, 2)
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, _ engine.TaskInput) (*engine.Decision, error) {
		asked <- struct{}{}
		_ = workflow.Await(ctx, func() bool { return false })
		return &engine.Decision{Responder: "alice", Approved: true}, nil
	}, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})
	w.RegisterActivity((&authoring.Activities{Namespace: testNS}).CheckNamespace)
	var writes atomic.Int32
	w.RegisterActivityWithOptions(func(context.Context, authoring.ApprovalRequest, engine.Decision, string) error {
		writes.Add(1)
		return nil
	}, activity.RegisterOptions{Name: authoring.SettleActivity})
	w.RegisterActivityWithOptions(func(context.Context, authoring.ToolRequest) error {
		writes.Add(1)
		return nil
	}, activity.RegisterOptions{Name: "CreateTool"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	for name, a := range approvals(t) {
		run, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: a.id, TaskQueue: engine.TaskQueue}, a.workflow, a.request)
		require.NoError(t, err)
		<-asked
		require.NoError(t, tc.CancelWorkflow(t.Context(), a.id, run.GetRunID()))
		err = run.Get(t.Context(), nil)
		require.True(t, temporal.IsCanceledError(err), "%s ended with %v", name, err)
	}
	require.Zero(t, writes.Load(), "a cancelled approval wrote to the cluster")
}

// TestReplayRecordedApprovals replays the approvals' recorded histories through the current
// code, as TestReplayRecordedHistories in internal/engine does for the engine's workflows.
// hack/record-histories.sh re-records them.
func TestReplayRecordedApprovals(t *testing.T) {
	replayer := testutil.Replayer(t)
	replayer.RegisterWorkflowWithOptions(authoring.TriggerApproval, workflow.RegisterOptions{Name: authoring.ApprovalWorkflowName})
	replayer.RegisterWorkflowWithOptions(authoring.ToolApproval, workflow.RegisterOptions{Name: authoring.ToolApprovalWorkflowName})
	for name, a := range approvals(t) {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("testdata", name+".json"))
			require.NoError(t, err)
			history, err := temporalclient.HistoryFromJSON(bytes.NewReader(data), temporalclient.HistoryJSONOptions{})
			require.NoError(t, err)
			// The human task's workflow ID holds the approval's run ID, so replay needs both.
			started := history.Events[0].GetWorkflowExecutionStartedEventAttributes()
			require.NoError(t, replayer.ReplayWorkflowHistoryWithOptions(nil, history, worker.ReplayWorkflowHistoryOptions{
				OriginalExecution: workflow.Execution{ID: a.id, RunID: started.GetOriginalExecutionRunId()},
			}))
		})
	}
}
