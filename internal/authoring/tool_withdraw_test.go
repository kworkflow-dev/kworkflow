package authoring_test

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// toolWriteGate holds the worker's first tool write after armed is set until release
// closes, and closes writing when that write starts.
type toolWriteGate struct {
	client.Client
	armed            atomic.Bool
	once             sync.Once
	writing, release chan struct{}
}

func (g *toolWriteGate) hold() {
	if g.armed.Load() {
		g.once.Do(func() { close(g.writing); <-g.release })
	}
}

func (g *toolWriteGate) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	g.hold()
	return g.Client.Create(ctx, obj, opts...)
}

func (g *toolWriteGate) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	g.hold()
	return g.Client.Apply(ctx, obj, opts...)
}

// toolApprovals serves agent's MCP tools with approvals on a real worker, where a person
// approves every tool agent asks for at once. Its CreateTool writes through gate.
func toolApprovals(t *testing.T, agent string) (admin client.Client, cs *mcp.ClientSession, gate *toolWriteGate) {
	t.Helper()
	admin, kube, workerKube := clusterWithWorker(t)
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), testNamespace))
	gate = &toolWriteGate{Client: workerKube, writing: make(chan struct{}), release: make(chan struct{})}
	w := worker.New(tc, engine.TaskQueue, worker.Options{})
	authoring.Register(w, &authoring.Activities{Kube: gate, Temporal: tc, Namespace: testNS})
	w.RegisterWorkflowWithOptions(func(_ workflow.Context, in engine.TaskInput) (*engine.Decision, error) {
		// The person rejects approvals that other tests left in the namespace.
		return &engine.Decision{Responder: "alice", Approved: in.Initiator == agent}, nil
	}, workflow.RegisterOptions{Name: engine.HumanTaskWorkflowName})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	t.Cleanup(func() {
		select {
		case <-gate.release:
		default:
			close(gate.release)
		}
		_ = tc.TerminateWorkflow(context.Background(), "approve-tool/"+testNS+"/"+agent+"/jira", "", "test over")
	})
	srv := authoring.NewDirect(kube, tc, testNS, ir.Policy{Users: []string{"alice"}, Deadline: time.Hour}, nil, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{agent + "-token": agent}.Verify))
	t.Cleanup(web.Close)
	return admin, connect(t, web.URL, agent+"-token"), gate
}

// callWhileWriting calls tool while the approved CreateTool holds its write, and lets the
// write go once the call returns, or after a while if the call waits for it.
func callWhileWriting(t *testing.T, cs *mcp.ClientSession, gate *toolWriteGate, tool string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	select {
	case <-gate.writing:
	case <-time.After(testutil.Scale(30 * time.Second)):
		t.Fatal("the approved CreateTool never wrote")
	}
	done := make(chan *mcp.CallToolResult, 1)
	go func() {
		res, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
		assert.NoError(t, err)
		done <- res
	}()
	select {
	case res := <-done:
		close(gate.release)
		return res
	case <-time.After(testutil.Scale(2 * time.Second)):
	}
	close(gate.release)
	select {
	case res := <-done:
		return res
	case <-time.After(testutil.Scale(time.Minute)):
		t.Fatalf("%s never returned", tool)
		return nil
	}
}

// deleteTool on a tool a person approved, while the worker is writing it, removes the tool
// it reports deleted.
func TestDeleteToolDuringAnApprovedWriteLeavesNoTool(t *testing.T) {
	admin, agent, gate := toolApprovals(t, "deletes-while-writing")
	gate.armed.Store(true)
	r, msg := call(t, agent, "applyTool", map[string]any{"yaml": jiraTool})
	require.Empty(t, msg)
	require.Equal(t, authoring.StatePending, r.State)

	res := callWhileWriting(t, agent, gate, "deleteTool", map[string]any{"name": "jira"})
	require.False(t, res.IsError, res.Content)
	err := admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: "jira"}, remoteMCPServer(t, "jira", ""))
	require.True(t, apierrors.IsNotFound(err), "the tool exists after deleteTool answered deleted: %v", err)
}

// Asking for the live spec while the worker writes an approved change doesn't answer
// unchanged and then let the change land. The spec asked for last is the one that stays.
func TestAskingForTheLiveSpecDuringAnApprovedWriteKeepsIt(t *testing.T) {
	admin, agent, gate := toolApprovals(t, "withdraws-while-writing")
	key := client.ObjectKey{Namespace: testNS, Name: "jira"}
	url := func() string {
		got := remoteMCPServer(t, "jira", "")
		if err := admin.Get(t.Context(), key, got); err != nil {
			return err.Error()
		}
		u, _, _ := unstructured.NestedString(got.Object, "spec", "url")
		return u
	}
	call(t, agent, "applyTool", map[string]any{"yaml": jiraTool})
	require.Eventually(t, func() bool { return url() == "https://mcp.example.com/jira" }, testutil.Scale(30*time.Second), 100*time.Millisecond)

	gate.armed.Store(true)
	change := strings.Replace(jiraTool, "mcp.example.com/jira", "mcp.example.com/jira-write", 1)
	r, msg := call(t, agent, "applyTool", map[string]any{"yaml": change})
	require.Empty(t, msg)
	require.Equal(t, authoring.StatePending, r.State)

	res := callWhileWriting(t, agent, gate, "applyTool", map[string]any{"yaml": jiraTool})
	require.False(t, res.IsError, res.Content)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, "https://mcp.example.com/jira", url(), "the withdrawn change stayed")
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
}

// With no worker to withdraw a waiting tool approval, deleteTool fails and leaves the
// approval open, since a worker that comes back could still be creating the tool.
func TestDeleteToolFailsWhenTheApprovalCannotBeWithdrawn(t *testing.T) {
	_, kube := cluster(t)
	approvals := &starts{}
	agent := serve(t, kube, approvals, nil)
	r, msg := call(t, agent, "applyTool", map[string]any{"yaml": jiraTool})
	require.Empty(t, msg)
	require.Equal(t, authoring.StatePending, r.State)

	approvals.updateErr = context.DeadlineExceeded
	_, msg = call(t, agent, "deleteTool", map[string]any{"name": "jira"})
	require.Contains(t, msg, "the waiting approval could not be withdrawn; try again")
	require.True(t, approvals.open["approve-tool/"+testNS+"/assistant/jira"])
}
