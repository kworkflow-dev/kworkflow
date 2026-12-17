package authoring_test

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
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

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/authoring"
	"github.com/jayaras/kagent-workflows/internal/compiler"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/ir"
	"github.com/jayaras/kagent-workflows/test/inboxkey"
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
	if os.Getenv("TEMPORAL_ADDRESS") == "" {
		t.Skip("needs a Temporal dev server at TEMPORAL_ADDRESS")
	}
	tc, err := temporalclient.Dial(temporalclient.Options{HostPort: os.Getenv("TEMPORAL_ADDRESS"), Namespace: cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kagent-workflows")})
	require.NoError(t, err)
	t.Cleanup(tc.Close)
	queue := "authoring-runs-" + t.Name()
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

// noRuns is a Temporal server with no runs.
type noRuns struct{}

func (noRuns) ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return &workflowservice.ListWorkflowExecutionsResponse{}, nil
}

func (noRuns) GetWorkflowHistory(context.Context, string, string, bool, enumspb.HistoryEventFilterType) temporalclient.HistoryEventIterator {
	panic("no runs")
}
