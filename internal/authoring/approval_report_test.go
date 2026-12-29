package authoring_test

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// testNamespace is this package's Temporal namespace.
var testNamespace = cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow-test-authoring")

// A worker started without --namespace, or one mid-rollout, fails every attempt at an
// approval's workflow task, so no task reaches the inbox. listMine says so, and names both
// causes.
func TestListMineSaysWhenNoWorkerRunsTheApproval(t *testing.T) {
	_, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	applyPending(t, agent, watch)
	require.Equal(t, "suspended until approved in the inbox", list(t, agent).Items[0].Detail)

	approvals.attempts = map[string]int32{"approve/" + testNS + "/jira-dashboard-watch": 4}
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StatePending, item.State)
	require.Contains(t, item.Detail, "the worker has failed 3 times to run the approval")
	require.Contains(t, item.Detail, "mid-rollout")
	require.Contains(t, item.Detail, "--namespace")
}

// Once the approvers decide, the trigger stays suspended until the worker records the
// decision on it. listMine says so, and says why while the record keeps failing.
func TestListMineSaysWhenTheDecisionIsBeingRecorded(t *testing.T) {
	_, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	applyPending(t, agent, watch)
	id := "approve/" + testNS + "/jira-dashboard-watch"
	recording := &workflowpb.PendingActivityInfo{ActivityType: &commonpb.ActivityType{Name: authoring.SettleActivity}, Attempt: 1}
	approvals.activities = map[string][]*workflowpb.PendingActivityInfo{id: {recording}}
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StatePending, item.State)
	require.Equal(t, "suspended while the decision in the inbox is recorded on the trigger", item.Detail)

	recording.Attempt, recording.LastFailure = 3, &failurepb.Failure{Message: "etcd leader changed"}
	item = list(t, agent).Items[0]
	require.Equal(t, authoring.StatePending, item.State)
	require.Equal(t, "suspended while the decision in the inbox is recorded on the trigger; attempt 2 failed with: etcd leader changed", item.Detail)
}

// rejectedThenReapplied rejects a watch, applies it again unchanged, and leaves that approval
// open on a queue nothing polls. It returns the approval and the agent's listMine.
func rejectedThenReapplied(t *testing.T, name string) (tc temporalclient.Client, run temporalclient.WorkflowRun, item func() authoring.Receipt) {
	t.Helper()
	_, kube, worker := clusterWithWorker(t)
	tc = testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	old := &starts{}
	before := serve(t, kube, old, nil)
	after := serve(t, kube, tc, nil)
	yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", name)
	applyPending(t, before, yaml)
	require.NoError(t, settle(t.Context(), worker, old, old.started[0], engine.Decision{Responder: "alice", Reason: "not yet"}))
	applyPending(t, before, yaml)
	run, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: "approve/" + testNS + "/" + name, TaskQueue: "unpolled-" + t.Name()},
		authoring.ApprovalWorkflowName, old.started[1])
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), "", "test over") })
	return tc, run, func() authoring.Receipt { return list(t, after).Items[0] }
}

// toolWorker runs a stand-in for ToolApproval that creates the tool at once, through the
// real activity, on a queue of its own. It returns a function that runs the approval of a
// tool to its end.
func toolWorker(t *testing.T, tc temporalclient.Client, kube client.Client) func(authoring.Tool) error {
	t.Helper()
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context, req authoring.ToolRequest) error {
		var a *authoring.Activities
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		return workflow.ExecuteActivity(ctx, a.CreateTool, req).Get(ctx, nil)
	}, workflow.RegisterOptions{Name: authoring.ToolApprovalWorkflowName})
	w.RegisterActivity(&authoring.Activities{Kube: kube, Namespace: testNS})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return func(tool authoring.Tool) error {
		run, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: "approve-tool/" + testNS + "/" + tool.Labels[authoring.AuthoredBy] + "/" + tool.Name, TaskQueue: queue},
			authoring.ToolApprovalWorkflowName, authoring.ToolRequest{Tool: tool})
		require.NoError(t, err)
		return run.Get(t.Context(), nil)
	}
}

// The admission policy refuses an approved tool whose host the operator doesn't allow. The
// approval fails at once, and listMine reports why: a new tool as rejected, and a change to
// a live tool on the live tool. The agent has a name of its own, so the approvals that stay
// in Temporal don't reach other tests' listMine.
func TestAToolTheClusterRefusesIsReportedNotApplied(t *testing.T) {
	_, kube, worker := clusterWithWorker(t)
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	srv := authoring.NewDirect(kube, tc, testNS, ir.Policy{}, nil, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"refused-token": "refused"}.Verify))
	t.Cleanup(web.Close)
	agent := connect(t, web.URL, "refused-token")
	approve := toolWorker(t, tc, worker)
	tool := func(name, host string) authoring.Tool {
		yaml := strings.NewReplacer("name: jira", "name: "+name, "mcp.example.com", host).Replace(jiraTool)
		tool, err := authoring.ParseTool(yaml, "refused", testNS, []string{host})
		require.NoError(t, err)
		return tool
	}
	refusedBy := "only http or https on these hosts"

	var app *temporal.ApplicationError
	err := (&authoring.Activities{Kube: worker, Namespace: testNS}).CreateTool(t.Context(), authoring.ToolRequest{Tool: tool("forged", "evil.example.com")})
	require.ErrorAs(t, err, &app)
	require.True(t, app.NonRetryable())
	require.Equal(t, "Refused", app.Type())

	require.Error(t, approve(tool("forged", "evil.example.com")))
	require.NoError(t, approve(tool("changed", "mcp.example.com")))
	require.Error(t, approve(tool("changed", "evil.example.com")))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		states := map[string]authoring.State{}
		for _, tool := range list(t, agent).Tools {
			if tool.Name == "changed" || tool.Name == "forged" {
				states[tool.Name] = tool.State
				assert.Contains(c, tool.Detail, "the requested spec was not applied: ")
				assert.Contains(c, tool.Detail, refusedBy)
			}
		}
		assert.Equal(c, map[string]authoring.State{"changed": authoring.StateLive, "forged": authoring.StateRejected}, states)
	}, 10*time.Second, 200*time.Millisecond)

	later, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: "approve-tool/" + testNS + "/refused/forged", TaskQueue: "unpolled-" + t.Name()},
		authoring.ToolApprovalWorkflowName, authoring.ToolRequest{})
	require.NoError(t, err)
	require.NoError(t, tc.TerminateWorkflow(t.Context(), later.GetID(), later.GetRunID(), "test over"))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, tool := range list(t, agent).Tools {
			assert.NotEqual(c, "forged", tool.Name, "a later approval replaced the failed one")
		}
	}, 10*time.Second, 200*time.Millisecond)
}

// A rejection stays on the trigger's generation when the agent applies the same spec again.
// When that second approval fails, listMine reports the failure, the newer outcome. When the
// third approval can't be opened, listMine reports that instead.
func TestAFailedApprovalAfterARejectionReportsTheFailure(t *testing.T) {
	_, kube, worker := clusterWithWorker(t)
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	queue := elsewhere(t, tc, kube)
	old := &starts{}
	before := serve(t, kube, old, nil)
	yaml := strings.ReplaceAll(watch, "jira-dashboard-watch", "rejected-then-failed")
	applyPending(t, before, yaml)
	require.NoError(t, settle(t.Context(), worker, old, old.started[0], engine.Decision{Responder: "alice", Reason: "not yet"}))
	applyPending(t, before, yaml)
	run, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: "approve/" + testNS + "/rejected-then-failed", TaskQueue: queue},
		authoring.ApprovalWorkflowName, old.started[1])
	require.NoError(t, err)
	require.Error(t, run.Get(t.Context(), nil))

	agent := serve(t, kube, tc, nil)
	item := list(t, agent).Items[0]
	require.Equal(t, authoring.StateRejected, item.State)
	require.Contains(t, item.Detail, `this worker settles approvals only in "elsewhere"`)

	// A condition's time has whole seconds, so apply again from the next second on.
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second)))
	_, msg := call(t, serve(t, kube, startFails{tc}, nil), "applyWorkflow", map[string]any{"yaml": yaml})
	require.Contains(t, msg, "could not be opened")
	item = list(t, agent).Items[0]
	require.Equal(t, authoring.StateSuperseded, item.State)
	require.Contains(t, item.Detail, "could not be opened")
}

// heldPatch holds the first patch until release closes, like a slow API server.
type heldPatch struct {
	client.Client
	held, release chan struct{}
	once          sync.Once
}

func (h *heldPatch) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	h.once.Do(func() {
		close(h.held)
		<-h.release
	})
	return h.Client.Patch(ctx, obj, patch, opts...)
}

// The worker checks that the approval is open, and then its write of the rejection stalls.
// Meanwhile the agent's next approval opens and fails. The rejection lands seconds later,
// and listMine still reports the failure, the newer outcome.
func TestAStaleSettleDoesNotHideANewerFailure(t *testing.T) {
	_, kube, worker := clusterWithWorker(t)
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	queue := elsewhere(t, tc, kube)
	old := &starts{}
	applyPending(t, serve(t, kube, old, nil), strings.ReplaceAll(watch, "jira-dashboard-watch", "stale-settle"))
	req := old.started[0]
	id := "approve/" + testNS + "/stale-settle"
	first, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: id, TaskQueue: "unpolled-" + t.Name()}, authoring.ApprovalWorkflowName, req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })

	slow := &heldPatch{Client: worker, held: make(chan struct{}), release: make(chan struct{})}
	settled := make(chan error, 1)
	go func() {
		d := engine.Decision{Responder: "alice", Reason: "not yet", DecidedAt: time.Now()}
		settled <- (&authoring.Activities{Kube: slow, Temporal: tc, Namespace: testNS}).Settle(t.Context(), req, d, first.GetRunID())
	}()
	select {
	case <-slow.held:
	case err := <-settled:
		t.Fatalf("Settle returned before its write: %v", err)
	}
	second, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: id, TaskQueue: queue,
		WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING}, authoring.ApprovalWorkflowName, req)
	require.NoError(t, err)
	require.Error(t, second.Get(t.Context(), nil))

	// A condition's time has whole seconds, so the rejection lands from the next second on.
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second)))
	close(slow.release)
	require.NoError(t, <-settled)
	item := list(t, serve(t, kube, tc, nil)).Items[0]
	require.Equal(t, authoring.StateRejected, item.State)
	require.Contains(t, item.Detail, `this worker settles approvals only in "elsewhere"`)
}

// startFails is a Temporal client whose workflow starts fail, as in a Temporal outage.
type startFails struct{ temporalclient.Client }

func (startFails) ExecuteWorkflow(context.Context, temporalclient.StartWorkflowOptions, any, ...any) (temporalclient.WorkflowRun, error) {
	return nil, errors.New("temporal frontend unavailable")
}

// A person terminates the approval that the agent opened after a rejection. listMine reports
// that approval, the newer outcome, instead of the rejection.
func TestAnApprovalTerminatedAfterARejectionIsReported(t *testing.T) {
	tc, run, item := rejectedThenReapplied(t, "terminated")
	require.NoError(t, tc.TerminateWorkflow(t.Context(), run.GetID(), run.GetRunID(), "closed by an operator"))
	got := item()
	require.Equal(t, authoring.StateSuperseded, got.State, got.Detail)
	require.Equal(t, "suspended, and its approval closed without a decision; apply it again to ask for approval", got.Detail)
}

// elsewhere runs a worker that settles approvals for another namespace, and returns its task
// queue.
func elsewhere(t *testing.T, tc temporalclient.Client, kube client.Client) string {
	t.Helper()
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	authoring.Register(w, &authoring.Activities{Kube: kube, Temporal: tc, Namespace: "elsewhere"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return queue
}

// A worker that settles approvals for another namespace fails each at once. listMine
// reports the watch rejected with the cause, instead of asking the agent to apply again.
func TestAnApprovalTheWorkerFailsIsReportedWithItsCause(t *testing.T) {
	_, kube := cluster(t)
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	queue := elsewhere(t, tc, kube)
	old := &starts{}
	applyPending(t, serve(t, kube, old, nil), strings.ReplaceAll(watch, "jira-dashboard-watch", "wrong-namespace"))
	run, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: "approve/" + testNS + "/wrong-namespace", TaskQueue: queue},
		authoring.ApprovalWorkflowName, old.started[0])
	require.NoError(t, err)
	require.Error(t, run.Get(t.Context(), nil))

	item := list(t, serve(t, kube, tc, nil)).Items[0]
	require.Equal(t, authoring.StateRejected, item.State)
	require.Contains(t, item.Detail, `the approval is for namespace "kagent", and this worker settles approvals only in "elsewhere"`)
}
