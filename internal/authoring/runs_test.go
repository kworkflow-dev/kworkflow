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
	sigsyaml "sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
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
	require.Contains(t, msg, "isn't a Workflow whose runs you may read")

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
	require.Contains(t, msg, "isn't a Workflow whose runs you may read")
	unlabelled := &v1alpha1.Workflow{Namespace: testNS, Name: name + "-2", Spec: b.Workflow.Spec}
	require.NoError(t, admin.Create(t.Context(), unlabelled))
	_, _, msg = listRuns(t, reader, map[string]any{"name": unlabelled.Name})
	require.Contains(t, msg, "isn't a Workflow whose runs you may read", "a Workflow nobody labelled is no agent's")
	_, _, msg = listRuns(t, reader, map[string]any{"name": "never-applied"})
	require.Contains(t, msg, "isn't a Workflow whose runs you may read")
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

// onQueue starts every workflow on the test's own task queue.
type onQueue struct {
	temporalclient.Client
	queue string
}

func (c onQueue) ExecuteWorkflow(ctx context.Context, o temporalclient.StartWorkflowOptions, wf any, args ...any) (temporalclient.WorkflowRun, error) {
	o.TaskQueue = c.queue
	return c.Client.ExecuteWorkflow(ctx, o, wf, args...)
}

// testRunTools starts, follows and messages runs through a direct-mode server whose Temporal
// client is real, as the agent factory that allowedStarters.agents names. It skips without
// a server at TEMPORAL_ADDRESS.
func testRunTools(t *testing.T, admin, kube client.Client) {
	tc := testutil.Temporal(t, temporalclient.Options{Namespace: testNamespace})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), testNamespace))
	queue := testutil.Queue(t)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	web := httptest.NewServer(authoring.NewDirect(kube, onQueue{tc, queue}, testNS, ir.Policy{}, nil, toolHosts, 0, slog.Default()).
		Handler(authoring.Tokens{"factory-token": "factory", "helper-token": "helper"}.Verify))
	t.Cleanup(web.Close)
	factory, helper := connect(t, web.URL, "factory-token"), connect(t, web.URL, "helper-token")

	// Unique, because the Temporal server outlives the test.
	name := fmt.Sprintf("start-%d", time.Now().UnixNano())
	workflow := func(suffix, starters string, annotations map[string]string) {
		wf := &v1alpha1.Workflow{}
		require.NoError(t, sigsyaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    maintainers: {users: [alice]}
  start: ship
  stages:
    ship:
      approval: {policy: maintainers, title: "Ship ${{ input.issue }}?"}
      next: [{to: end}]
`+starters), wf))
		wf.Namespace, wf.Name, wf.Annotations = testNS, name+suffix, annotations
		require.NoError(t, admin.Create(t.Context(), wf))
	}
	// Runs of another Workflow, started before this one exists. One has the inbox's ID prefix,
	// one a trigger's event ID and one a trigger's schedule ID.
	other := engine.RunInput{Definition: ir.Definition{Version: ir.GraphVersion, Namespace: testNS, Name: "other", Digest: "sha256:test", Start: "s",
		Stages: []ir.Stage{{Name: "s", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1,
			Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: "t"}, Next: []ir.Transition{{To: ir.End}}}}}}
	byEarlierHolder, byEvent, bySchedule := engine.RunID(testNS, name, inbox.AgentRunIDPrefix("factory")+"earlier"), engine.EventRunID(testNS, name, "source", "event"), engine.RunID(testNS, name, "sched1")
	for _, id := range []string{byEarlierHolder, byEvent, bySchedule} {
		_, err := tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, other)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
	}
	time.Sleep(1100 * time.Millisecond) // creationTimestamp has whole seconds
	workflow("", "  allowedStarters: {agents: [factory]}\n", nil)
	workflow("-people", "  allowedStarters: {users: [factory], groups: [factory]}\n", nil)
	workflow("-closed", "", nil)
	workflow("-gated", "  allowedStarters: {agents: [factory]}\n", map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"})
	workflow("-separated", "  allowedStarters: {agents: [factory]}\n", nil)
	var separated v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: name + "-separated"}, &separated))
	policy := separated.Spec.HumanPolicies["maintainers"]
	policy.SeparationOfDuties = v1alpha1.SeparationExcludeInitiator
	separated.Spec.HumanPolicies["maintainers"] = policy
	require.NoError(t, admin.Update(t.Context(), &separated))

	start := func(cs *mcp.ClientSession, args map[string]any) (string, string) {
		t.Helper()
		res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "startRun", Arguments: args})
		require.NoError(t, err)
		if res.IsError {
			return "", res.Content[0].(*mcp.TextContent).Text
		}
		var out authoring.StartedRun
		data, _ := json.Marshal(res.StructuredContent)
		require.NoError(t, json.Unmarshal(data, &out))
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), out.ID, "", "test over") })
		return out.ID, ""
	}
	send := func(cs *mcp.ClientSession, args map[string]any) (string, string) {
		t.Helper()
		res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "sendToRun", Arguments: args})
		require.NoError(t, err)
		if res.IsError {
			return "", res.Content[0].(*mcp.TextContent).Text
		}
		var out authoring.SentMessage
		data, _ := json.Marshal(res.StructuredContent)
		require.NoError(t, json.Unmarshal(data, &out))
		return out.ID, ""
	}

	id, msg := start(factory, map[string]any{"name": name, "input": map[string]any{"issue": 7}, "id": "k1"})
	require.Empty(t, msg)
	require.True(t, strings.HasPrefix(id, engine.RunID(testNS, name, inbox.AgentRunIDPrefix("factory"))), id)
	iter := tc.GetWorkflowHistory(t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	event, err := iter.Next()
	require.NoError(t, err)
	var in engine.RunInput
	require.NoError(t, engine.DataConverter().FromPayloads(event.GetWorkflowExecutionStartedEventAttributes().GetInput(), &in))
	require.Equal(t, [3]string{"factory", engine.SystemAgent, ""}, [3]string{in.Initiator, in.InitiatorSystem, in.Via})
	require.Equal(t, map[string]any{"issue": float64(7)}, in.Input)

	again, msg := start(factory, map[string]any{"name": name, "input": map[string]any{"issue": 8}, "id": "k1"})
	require.Empty(t, msg)
	require.Equal(t, id, again, "a retry with the same id returns the same run")

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		v, _, msg := statusOf(t, factory, id)
		assert.Empty(c, msg)
		if assert.Len(c, v.Tasks, 1) {
			assert.Equal(c, "ship", v.Tasks[0].Step)
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, _, msg := listRuns(t, factory, map[string]any{"name": name})
		assert.Empty(c, msg)
		assert.Len(c, got.Runs, 1)
	}, 10*time.Second, 200*time.Millisecond)

	sent, msg := send(factory, map[string]any{"run": id, "text": "use the staging cluster", "id": "m1"})
	require.Empty(t, msg)
	resent, msg := send(factory, map[string]any{"run": id, "text": "use the staging cluster", "id": "m1"})
	require.Empty(t, msg)
	require.Equal(t, sent, resent, "a retry with the same id sends nothing new")

	// A run a person started, which only its starter and the approval's users may message.
	byPerson := engine.RunID(testNS, name, inbox.RunIDPrefix+"person")
	var wf v1alpha1.Workflow
	require.NoError(t, admin.Get(t.Context(), client.ObjectKey{Namespace: testNS, Name: name}, &wf))
	personDef, err := compiler.Compile(&wf, 0)
	require.NoError(t, err)
	_, err = tc.ExecuteWorkflow(t.Context(), temporalclient.StartWorkflowOptions{ID: byPerson, TaskQueue: queue}, engine.RunWorkflowName,
		engine.RunInput{Definition: *personDef, Input: map[string]any{"issue": 1}, Initiator: "factory", InitiatorSystem: engine.SystemInbox})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), byPerson, "", "test over") })
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		resp, err := tc.ListWorkflow(t.Context(), &workflowservice.ListWorkflowExecutionsRequest{Query: "WorkflowId = '" + byPerson + "'"})
		assert.NoError(c, err)
		assert.Len(c, resp.GetExecutions(), 1)
	}, 10*time.Second, 200*time.Millisecond)
	got, _, msg := listRuns(t, factory, map[string]any{"name": name})
	require.Empty(t, msg)
	require.Len(t, got.Runs, 1, "the agent lists only the runs it started")
	require.Equal(t, id, got.Runs[0].ID)

	const refused = "isn't a Workflow whose runs you may read"
	for _, tt := range []struct {
		name string
		cs   *mcp.ClientSession
		tool string
		args map[string]any
		want string
	}{
		{"an agent allowedStarters doesn't name", helper, "startRun", map[string]any{"name": name, "input": map[string]any{}}, "not allowed to start"},
		{"a workflow that names the agent only as a person", factory, "startRun", map[string]any{"name": name + "-people", "input": map[string]any{}}, "not allowed to start"},
		{"a workflow without allowedStarters", factory, "startRun", map[string]any{"name": name + "-closed", "input": map[string]any{}}, "not allowed to start"},
		{"a workflow an agent applied", factory, "startRun", map[string]any{"name": name + "-gated", "input": map[string]any{}}, "only an approved trigger starts it"},
		{"a workflow whose policy excludes the initiator", factory, "startRun", map[string]any{"name": name + "-separated", "input": map[string]any{}}, "excludeInitiator"},
		{"a workflow that doesn't exist", factory, "startRun", map[string]any{"name": name + "-none", "input": map[string]any{}}, "not allowed to start"},
		{"a workflow an agent applied that doesn't name the agent", helper, "startRun", map[string]any{"name": name + "-gated", "input": map[string]any{}}, "not allowed to start"},
		{"no input", factory, "startRun", map[string]any{"name": name}, "input"},
		{"input over 64 KiB", factory, "startRun", map[string]any{"name": name, "input": map[string]any{"x": strings.Repeat("<", inbox.MaxStartInput/5)}}, "as stored JSON"},
		{"another agent's run", helper, "sendToRun", map[string]any{"run": id, "text": "hi"}, refused},
		{"a run of a workflow that doesn't exist", helper, "sendToRun", map[string]any{"run": engine.RunID(testNS, name+"-none", "api1"), "text": "hi"}, refused},
		{"a message to a run a trigger's event started", factory, "sendToRun", map[string]any{"run": byEvent, "text": "hi"}, "no run " + byEvent},
		{"a message to a run from before the workflow", factory, "sendToRun", map[string]any{"run": byEarlierHolder, "text": "hi"}, "no such run"},
		{"a message to a run that doesn't exist", factory, "sendToRun", map[string]any{"run": engine.RunID(testNS, name, inbox.AgentRunIDPrefix("factory")+"none"), "text": "hi"}, "no such run"},
		{"a run a person of the agent's name started", factory, "sendToRun", map[string]any{"run": byPerson, "text": "hi"}, "no run " + byPerson},
		{"a run in another namespace", factory, "sendToRun", map[string]any{"run": engine.RunID("other", name, "x"), "text": "hi"}, "is not a run of a workflow in " + testNS},
		{"a message over 4 KiB", factory, "sendToRun", map[string]any{"run": id, "text": strings.Repeat("x", engine.MaxMessageSize)}, "over 4 KiB"},
		{"runs of a workflow that names another agent", helper, "runStatus", map[string]any{"id": id}, refused},
		{"runs of a workflow that doesn't exist", helper, "runStatus", map[string]any{"id": engine.RunID(testNS, name+"-none", "api1")}, refused},
		{"runs of a workflow that names the agent only as a person", factory, "listRuns", map[string]any{"name": name + "-people"}, refused},
		{"runs of a workflow an agent applied", factory, "listRuns", map[string]any{"name": name + "-gated"}, refused},
		{"a run of a workflow an agent applied", factory, "runStatus", map[string]any{"id": engine.RunID(testNS, name+"-gated", "api1")}, refused},
		{"a message to a run of a workflow an agent applied", factory, "sendToRun", map[string]any{"run": engine.RunID(testNS, name+"-gated", "api1"), "text": "hi"}, refused},
		{"a run a trigger's event started", factory, "runStatus", map[string]any{"id": byEvent}, "no run " + byEvent},
		{"a run a trigger's schedule started", factory, "runStatus", map[string]any{"id": bySchedule}, "no run " + bySchedule},
		{"a run from before the workflow", factory, "runStatus", map[string]any{"id": byEarlierHolder}, "no run " + byEarlierHolder},
		{"a run a person started", factory, "runStatus", map[string]any{"id": byPerson}, "no run " + byPerson},
	} {
		t.Run(tt.name, func(t *testing.T) {
			res, err := tt.cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tt.tool, Arguments: tt.args})
			require.NoError(t, err)
			require.True(t, res.IsError, "%s succeeded", tt.tool)
			require.Contains(t, res.Content[0].(*mcp.TextContent).Text, tt.want)
		})
	}
}
