package authoring_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// runsWatch fails in its step diff, inside the forEach each, for any item, and succeeds
// for none, without calling an agent.
const runsWatch = `
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata: {name: NAME}
spec:
  steps:
    - name: each
      forEach:
        items: "${{ input.items }}"
        steps:
          - name: diff
            agent:
              agentRef: {name: assistant}
              message: Read ${{ item.missing }}.
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata: {name: NAME}
spec:
  workflowRef: {name: NAME}
  sources:
    - schedule: {cron: "0 0 1 1 *"}
`

// secret is in a failed run's input, which listRuns must never return.
const secret = "s3cret-token"

// testListRuns runs real runs on Temporal and reads them through a direct-mode server whose
// Temporal client is real. It skips without a server at TEMPORAL_ADDRESS.
func testListRuns(t *testing.T, admin, kube client.Client, assistant *mcp.ClientSession) {
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	queue := testutil.Queue(t)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	srv := authoring.NewDirect(kube, tc, testNS, ir.Policy{}, nil, toolHosts, 0, slog.Default())
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant", "intruder-token": "intruder"}.Verify))
	t.Cleanup(web.Close)
	reader, intruder := connect(t, web.URL, "assistant-token"), connect(t, web.URL, "intruder-token")

	// Unique, because the Temporal server outlives the test.
	name := fmt.Sprintf("runs-%d", time.Now().UnixNano())
	yaml := strings.ReplaceAll(runsWatch, "NAME", name)
	b, err := authoring.Parse(yaml, "assistant", testNS, 0)
	require.NoError(t, err)
	def, err := compiler.Compile(&b.Workflow, 0)
	require.NoError(t, err)
	run := func(suffix string, items []any) {
		r, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: engine.RunID(testNS, name, suffix), TaskQueue: queue},
			engine.RunWorkflowName, engine.RunInput{Definition: *def, Input: map[string]any{"items": items}})
		require.NoError(t, err)
		_ = r.Get(t.Context(), nil)
	}

	// A run from before the agent's Workflow existed belongs to whoever held the name then.
	run("earlier", []any{})
	// A run no worker answers, so a query sent to it would wait out runStatus's timeout.
	_, err = tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: engine.RunID(testNS, name, "earlier-stuck"), TaskQueue: "nobody-polls-" + queue, WorkflowExecutionTimeout: time.Hour},
		engine.RunWorkflowName, engine.RunInput{Definition: *def, Input: map[string]any{"items": []any{}}})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = tc.TerminateWorkflow(context.Background(), engine.RunID(testNS, name, "earlier-stuck"), "", "test over")
	})
	time.Sleep(1100 * time.Millisecond) // creationTimestamp has whole seconds
	_, msg := call(t, assistant, "applyWorkflow", map[string]any{"yaml": yaml})
	require.Empty(t, msg)
	run("ok", []any{})
	run("bad", []any{map[string]any{"token": secret}})
	// Another trigger whose name starts with this one's.
	_, err = tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: engine.RunID(testNS, name+"-2", "x"), TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: *def})
	require.NoError(t, err)

	var got authoring.Runs
	var raw string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, raw, msg = listRuns(t, reader, map[string]any{"name": name})
		assert.Empty(c, msg)
		assert.Len(c, got.Runs, 2)
		// Visibility lists a finished run with no close time until it indexes the close.
		for _, r := range got.Runs {
			assert.NotNil(c, r.Close, r.ID)
		}
	}, 10*time.Second, 200*time.Millisecond)
	require.NotContains(t, raw, secret, "no step input or output")
	byID := map[string]authoring.Run{}
	for _, r := range got.Runs {
		byID[r.ID] = r
		require.NotNil(t, r.Close)
		require.False(t, r.Start.IsZero())
	}
	ok, bad := byID[engine.RunID(testNS, name, "ok")], byID[engine.RunID(testNS, name, "bad")]
	require.Equal(t, authoring.Run{ID: ok.ID, Status: "completed", Start: ok.Start, Close: ok.Close}, ok)
	require.Equal(t, "failed", bad.Status)
	require.Equal(t, "diff", bad.FailedStep, "the step inside the forEach, not the forEach")
	require.Equal(t, engine.ErrExpression, bad.FailureType)
	require.Equal(t, "step each failed: step diff: message: ${{ item.missing }}: no such key: missing", bad.Failure)

	v, raw, msg := statusOf(t, reader, ok.ID)
	require.Empty(t, msg)
	require.Equal(t, authoring.RunDetail{ID: ok.ID, Status: "completed", Start: v.Start, Close: v.Close}, v)
	v, raw, msg = statusOf(t, reader, bad.ID)
	require.Empty(t, msg)
	require.Equal(t, [4]string{"failed", "diff", engine.ErrExpression, bad.Failure}, [4]string{v.Status, v.FailedStep, v.FailureType, v.Failure})
	require.NotContains(t, raw, secret, "no step input or output")
	// A run from before the agent's Workflow reads as no run at all, decided before any
	// query, so it answers as fast as a missing run does.
	for _, suffix := range []string{"earlier", "earlier-stuck", "never-existed"} {
		id := engine.RunID(testNS, name, suffix)
		start := time.Now()
		_, _, msg = statusOf(t, reader, id)
		require.Equal(t, "no run "+id, msg)
		require.Less(t, time.Since(start), 5*time.Second, suffix)
	}
	_, _, msg = statusOf(t, reader, engine.RunID("other", name, "ok"))
	require.Contains(t, msg, "is not a run of a workflow in "+testNS)
	_, _, msg = statusOf(t, intruder, ok.ID)
	require.Contains(t, msg, "was not authored by you")

	t.Run("a task listing past the read's deadline fails the call", func(t *testing.T) {
		approval := ir.Stage{Name: "s", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1,
			Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: "t"}, Next: []ir.Transition{{To: ir.End}}}
		id := engine.RunID(testNS, name, "open")
		_, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName,
			engine.RunInput{Definition: ir.Definition{Version: ir.GraphVersion, Namespace: testNS, Name: name, Digest: "sha256:test", Start: "s", Stages: []ir.Stage{approval}}})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
		slow := httptest.NewServer(authoring.NewDirect(kube, slowTasks{tc}, testNS, ir.Policy{}, nil, toolHosts, 0, slog.Default()).
			Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
		t.Cleanup(slow.Close)
		began := time.Now()
		_, _, msg := statusOf(t, connect(t, slow.URL, "assistant-token"), id)
		require.Contains(t, msg, "deadline exceeded")
		require.Less(t, time.Since(began), engine.ReadTimeout+testutil.Scale(5*time.Second))
	})

	got, _, _ = listRuns(t, reader, map[string]any{"name": name, "limit": 1})
	require.Len(t, got.Runs, 1)

	_, _, msg = listRuns(t, intruder, map[string]any{"name": name})
	require.Contains(t, msg, "was not authored by you")
	unlabelled := &v1alpha1.Workflow{Namespace: testNS, Name: name + "-2", Spec: b.Workflow.Spec}
	require.NoError(t, admin.Create(t.Context(), unlabelled))
	_, _, msg = listRuns(t, reader, map[string]any{"name": unlabelled.Name})
	require.Contains(t, msg, "was not authored by you", "a Workflow nobody labelled is no agent's")
	_, _, msg = listRuns(t, reader, map[string]any{"name": "never-applied"})
	require.Contains(t, msg, "nothing named")
}

// listRuns calls listRuns and returns the runs, the JSON the agent reads, and the error text
// it would read instead.
func listRuns(t *testing.T, cs *mcp.ClientSession, args map[string]any) (authoring.Runs, string, string) {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "listRuns", Arguments: args})
	require.NoError(t, err)
	if res.IsError {
		return authoring.Runs{}, "", res.Content[0].(*mcp.TextContent).Text
	}
	data, err := json.Marshal(res.StructuredContent)
	require.NoError(t, err)
	var runs authoring.Runs
	require.NoError(t, json.Unmarshal(data, &runs))
	return runs, string(data), ""
}

// statusOf calls runStatus and returns the run, the JSON the agent reads, and the error
// text it would read instead.
func statusOf(t *testing.T, cs *mcp.ClientSession, id string) (authoring.RunDetail, string, string) {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "runStatus", Arguments: map[string]any{"id": id}})
	require.NoError(t, err)
	if res.IsError {
		return authoring.RunDetail{}, "", res.Content[0].(*mcp.TextContent).Text
	}
	data, err := json.Marshal(res.StructuredContent)
	require.NoError(t, err)
	var v authoring.RunDetail
	require.NoError(t, json.Unmarshal(data, &v))
	return v, string(data), ""
}

// noRuns is a Temporal server with no runs.
type noRuns struct{ temporalclient.Client }

func (noRuns) ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return &workflowservice.ListWorkflowExecutionsResponse{}, nil
}

func (noRuns) GetWorkflowHistory(context.Context, string, string, bool, enumspb.HistoryEventFilterType) temporalclient.HistoryEventIterator {
	panic("no runs")
}

// slowTasks is a Temporal client whose human task listing answers only after the caller's
// deadline, or after a minute when the caller has none.
type slowTasks struct{ temporalclient.Client }

func (s slowTasks) ListWorkflow(ctx context.Context, r *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	if strings.Contains(r.Query, engine.HumanTaskWorkflowName) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Minute):
		}
	}
	return s.Client.ListWorkflow(ctx, r)
}
