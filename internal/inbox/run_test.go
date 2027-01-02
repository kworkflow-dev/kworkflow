package inbox

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/encryption"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// current is the name of the step that runs, or "".
func current(v RunDetail) string {
	if now := v.Current(); now != nil {
		return now.Name
	}
	return ""
}

func statuses(v RunDetail) []engine.StepStatus {
	var out []engine.StepStatus
	for _, s := range v.Steps {
		out = append(out, s.Status)
	}
	return out
}

func approve(name string) ir.Stage {
	return ir.Stage{
		Name: name, Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
		Approval:  &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: name + "?"},
		MaxVisits: 1,
	}
}

// TestGetRun reads runs through the inbox while they wait on people and after they close,
// on the Temporal dev server.
func TestGetRun(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	mux := http.NewServeMux()
	(&Inbox{
		Temporal:      tc,
		Tokens:        Tokens{"alice-token": {User: "alice"}, "eve-token": {User: "eve"}, "carol-token": {User: "carol"}, "bridge-token": {User: "bridge"}},
		Access:        readableBy{"alice": {"team-a"}, "eve": {"team-a"}},
		Impersonation: impersonates{"bridge": {"user:alice", "user:eve", "user:carol"}},
		People:        named("alice", "eve", "carol"),
		SigningKey:    inboxkey.Key,
		Logger:        slog.New(slog.DiscardHandler),
	}).Routes(mux)

	first, ok := approve("first"), approve("ok")
	ok.Approval.ContinueOnReject = true
	first.Next, ok.Next = []ir.Transition{{To: "ok"}}, []ir.Transition{{To: ir.End}}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Start: "first",
		Stages: []ir.Stage{first, ok}, Output: map[string]string{"approved": "${{ steps.ok.output.approved }}"}}
	trigger := strings.ToLower(queue)
	start := func(suffix string) (string, client.WorkflowRun) {
		id := engine.RunID("team-a", trigger, suffix)
		r, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
		require.NoError(t, err)
		return "/v1/runs/team-a/" + trigger + "/" + suffix, r
	}
	// get returns the status, the run, and the JSON the client reads.
	get := func(path, token string) (int, RunDetail, string) {
		w := call(mux, http.MethodGet, path, token, "")
		var v RunDetail
		if w.Code == http.StatusOK {
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
		}
		return w.Code, v, w.Body.String()
	}
	// await reads path as alice until the run waits on the task for stage, and returns what
	// she read.
	await := func(path, stage string) RunDetail {
		var v RunDetail
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var code int
			code, v, _ = get(path, "alice-token")
			assert.Equal(c, http.StatusOK, code)
			assert.Equal(c, stage, current(v))
			assert.Len(c, v.Tasks, 1)
		}, testutil.Scale(30*time.Second), 100*time.Millisecond)
		return v
	}
	respond := func(task string, approved bool) {
		w := call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": %t}`, task, approved))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}

	path, run := start("1")
	v := await(path, "first")
	respond(v.Tasks[0].ID, true)
	v = await(path, "ok")
	require.Equal(t, "Running", v.Status)
	require.Equal(t, []engine.StepStatus{engine.StatusSucceeded, engine.StatusRunning}, statuses(v))
	decided := engine.TaskDecision{Task: engine.RunID("team-a", trigger, "1") + "/s/first/v1/h", Step: "first", Outcome: engine.OutcomeApproved}
	require.Equal(t, []engine.TaskDecision{decided}, undated(t, v.Decisions))
	require.False(t, v.Truncated)
	task := v.Tasks[0]
	require.NotNil(t, task.DeadlineAt, "the step's timeout")
	require.Equal(t, [4]string{engine.RunID("team-a", trigger, "1") + "/s/ok/v1/h", engine.KindApproval, "ok?", "ok"},
		[4]string{task.ID, task.Kind, task.Title, task.Step})

	t.Run("a reader who isn't assigned sees where the run is but none of its tasks", func(t *testing.T) {
		code, v, _ := get(path, "eve-token")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "ok", current(v))
		require.Empty(t, v.Tasks)
	})

	t.Run("a read asks visibility one query", func(t *testing.T) {
		counted, mux := &countedLists{Client: tc}, http.NewServeMux()
		(&Inbox{Temporal: counted, Tokens: Tokens{"alice-token": {User: "alice"}}, Access: readableBy{"alice": {"team-a"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
		require.Equal(t, http.StatusOK, call(mux, http.MethodGet, path, "alice-token", "").Code)
		require.Equal(t, 1, counted.n)
	})

	t.Run("an approval that the run waits for and visibility doesn't list", func(t *testing.T) {
		mux := http.NewServeMux()
		(&Inbox{Temporal: noTasks{tc}, Tokens: Tokens{"alice-token": {User: "alice"}}, Access: readableBy{"alice": {"team-a"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
		w := call(mux, http.MethodGet, path, "alice-token", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got RunDetail
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		require.Equal(t, []string{task.ID}, got.Closing)
	})

	t.Run("a bridge reads the run as the person it names", func(t *testing.T) {
		as := func(person string) (int, RunDetail) {
			r := httptest.NewRequest(http.MethodGet, path, nil)
			r.Header.Set("Authorization", "Bearer bridge-token")
			r.Header.Set("Impersonate-User", person)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			var v RunDetail
			if w.Code == http.StatusOK {
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
			}
			return w.Code, v
		}
		code, v := as("alice")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, []TaskItem{task}, v.Tasks)
		code, v = as("eve")
		require.Equal(t, http.StatusOK, code)
		require.Empty(t, v.Tasks)
		code, _ = as("carol")
		require.Equal(t, http.StatusNotFound, code, "carol may not read team-a")
	})

	t.Run("a task's detail is the assignee's alone", func(t *testing.T) {
		w := call(mux, http.MethodGet, "/v1/tasks/"+task.ID, "alice-token", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got TaskItem
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		require.Equal(t, task.ID, got.ID)
		require.Equal(t, "ok?", got.Title)
		require.Equal(t, http.StatusNotFound, call(mux, http.MethodGet, "/v1/tasks/"+task.ID, "eve-token", "").Code)
		require.Equal(t, http.StatusNotFound, call(mux, http.MethodGet, "/v1/tasks/"+task.ID+"x", "alice-token", "").Code)
	})
	t.Run("another namespace's run, an unknown run and a run's child are all 404", func(t *testing.T) {
		for _, tt := range []struct{ path, token string }{
			{path, "carol-token"},
			{"/v1/runs/team-a/" + trigger + "/unknown", "alice-token"},
			{"/v1/runs/team-b/" + trigger + "/1", "alice-token"},
			{path + "/s/ok/v1/h", "alice-token"},
		} {
			code, _, _ := get(tt.path, tt.token)
			require.Equal(t, http.StatusNotFound, code, "%s as %s", tt.path, tt.token)
		}
	})

	respond(task.ID, true)
	require.NoError(t, run.Get(t.Context(), nil))
	code, v, raw := get(path, "alice-token")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "Completed", v.Status)
	require.NotNil(t, v.Close)
	require.Equal(t, []engine.StepStatus{engine.StatusSucceeded, engine.StatusSucceeded}, statuses(v))
	require.Empty(t, v.Tasks)
	require.NotContains(t, raw, "output", "a completed run's output is a payload")
	require.Equal(t, []engine.TaskDecision{decided, {Task: task.ID, Step: "ok", Outcome: engine.OutcomeApproved}}, undated(t, v.Decisions))
	require.False(t, v.Declined)
	require.NotContains(t, raw, "alice", "who decided is step output")

	t.Run("a run that a rejection ends", func(t *testing.T) {
		path, run := start("4")
		respond(await(path, "first").Tasks[0].ID, true)
		w := call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": false, "reason": "too risky"}`, await(path, "ok").Tasks[0].ID))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NoError(t, run.Get(t.Context(), nil))
		_, v, raw := get(path, "alice-token")
		require.True(t, v.Declined)
		require.Len(t, v.Decisions, 2)
		require.Equal(t, engine.OutcomeRejected, v.Decisions[1].Outcome)
		require.NotContains(t, raw, "alice")
		require.NotContains(t, raw, "too risky")
	})

	t.Run("a failed run says which step failed, but not the message", func(t *testing.T) {
		path, run := start("2")
		respond(await(path, "first").Tasks[0].ID, false)
		require.Error(t, run.Get(t.Context(), nil))
		code, v, raw := get(path, "alice-token")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "Failed", v.Status)
		require.Equal(t, "first", v.FailedStep)
		require.Equal(t, engine.ErrRejected, v.FailureType)
		require.Empty(t, v.Failure)
		require.Len(t, v.Decisions, 1)
		require.Equal(t, engine.OutcomeRejected, v.Decisions[0].Outcome)
		require.NotContains(t, raw, "alice")
	})

	t.Run("a run's tasks follow the rules of GET /v1/tasks", func(t *testing.T) {
		path, run := start("3")
		await(path, "first")
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), "", "test over") })
		// Each task workflow waits on a queue no worker polls, so only its memo and
		// assignees matter.
		addTask := func(name string, memo any) string {
			id := run.GetID() + "/" + name
			_, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{
				ID: id, TaskQueue: "nobody-polls-" + queue, WorkflowExecutionTimeout: time.Hour, Memo: map[string]any{engine.TaskMemoField: memo},
				TypedSearchAttributes: temporal.NewSearchAttributes(engine.AssigneesKey.ValueSet([]string{"user:alice"})),
			}, engine.HumanTaskWorkflowName)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
			return id
		}
		question := addTask("question", engine.TaskMemo{Kind: engine.KindQuestion, Title: "Which one?", Step: "first"})
		addTask("excluded", engine.TaskMemo{Kind: engine.KindApproval, Step: "first", Initiator: "alice", ExcludeInitiator: true})
		addTask("unreadable", "not a task memo")
		// indexed waits until visibility lists n open tasks under the run, so a task the
		// inbox leaves out is left out by its rules and not because it isn't indexed yet.
		indexed := func(n int) {
			query := fmt.Sprintf("WorkflowType = '%s' AND ExecutionStatus = 'Running' AND WorkflowId STARTS_WITH %s", engine.HumanTaskWorkflowName, engine.Quote(run.GetID()+"/"))
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				resp, err := tc.CountWorkflow(t.Context(), &workflowservice.CountWorkflowExecutionsRequest{Query: query})
				assert.NoError(c, err)
				assert.Equal(c, int64(n), resp.GetCount())
			}, testutil.Scale(30*time.Second), 100*time.Millisecond)
		}
		indexed(4)
		_, v, _ := get(path, "alice-token")
		var ids []string
		for _, task := range v.Tasks {
			ids = append(ids, task.ID)
		}
		require.Equal(t, []string{question, run.GetID() + "/s/first/v1/h"}, ids)
		require.False(t, v.Truncated)

		for i := range maxRunTasks {
			addTask(fmt.Sprintf("more-%02d", i), engine.TaskMemo{Kind: engine.KindApproval, Step: "first"})
		}
		indexed(4 + maxRunTasks)
		_, v, _ = get(path, "alice-token")
		require.Len(t, v.Tasks, maxRunTasks)
		require.True(t, v.Truncated)
	})

	t.Run("a task listing past the read's deadline is 503", func(t *testing.T) {
		path, run := start("4")
		await(path, "first")
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), "", "test over") })
		slow := http.NewServeMux()
		(&Inbox{Temporal: slowTasks{tc}, Tokens: Tokens{"alice-token": {User: "alice"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler)}).Routes(slow)
		began := time.Now()
		require.Equal(t, http.StatusServiceUnavailable, call(slow, http.MethodGet, path, "alice-token", "").Code)
		require.Less(t, time.Since(began), engine.ReadTimeout+testutil.Scale(5*time.Second))
	})

	t.Run("an approval that ends during a read or without a worker", func(t *testing.T) {
		path, run := start("5")
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), "", "test over") })
		first := await(path, "first")
		require.Empty(t, first.Closing, "an open task")
		task := first.Tasks[0].ID
		ends := endsAfterQuery{tc, func() { respond(task, true); await(path, "ok") }}
		during, err := engine.ReadRun(t.Context(), ends, run.GetID(), time.Time{})
		require.NoError(t, err)
		open, _, err := engine.ReadAsked(t.Context(), ends, &during)
		require.NoError(t, err)
		require.Empty(t, during.Decisions)
		require.Equal(t, []string{task}, during.Unlisted(open))

		after := await(path, "ok")
		require.Empty(t, after.Closing)
		require.Len(t, after.Decisions, 1)

		w.Stop()
		require.NoError(t, tc.TerminateWorkflow(t.Context(), after.Tasks[0].ID, "", "it ends without the worker"))
		require.Eventually(t, func() bool {
			d, err := tc.DescribeWorkflow(t.Context(), run.GetID(), "")
			return err == nil && len(d.RawResponse.GetPendingChildren()) == 0
		}, testutil.Scale(30*time.Second), 100*time.Millisecond, "the run's history has the end")
		code, _, _ := get(path, "alice-token")
		require.Equal(t, http.StatusServiceUnavailable, code, "the run can't say how it ended")
	})
}

// countedLists counts the visibility queries.
type countedLists struct {
	client.Client
	n int
}

func (c *countedLists) ListWorkflow(ctx context.Context, r *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	c.n++
	return c.Client.ListWorkflow(ctx, r)
}

// noTasks is a Temporal client that lists no open task.
type noTasks struct{ client.Client }

func (noTasks) ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	return &workflowservice.ListWorkflowExecutionsResponse{}, nil
}

// endsAfterQuery is a Temporal client that calls end after it asked a run for its status.
type endsAfterQuery struct {
	client.Client
	end func()
}

func (c endsAfterQuery) QueryWorkflow(ctx context.Context, id, run, query string, args ...any) (converter.EncodedValue, error) {
	v, err := c.Client.QueryWorkflow(ctx, id, run, query, args...)
	c.end()
	return v, err
}

// slowTasks is a Temporal client whose human task listing answers only after the caller's
// deadline, or after a minute when the caller has none.
type slowTasks struct{ client.Client }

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

// TestRespondRefusesAResponseOverItsEncodedLimit sends reasons that fit the 1 MiB body but
// encode past Temporal's 2 MiB payload limit, on the Temporal dev server. Sent on, they
// would fail every later workflow task of the task. The inbox refuses them, and a short
// response still decides it.
func TestRespondRefusesAResponseOverItsEncodedLimit(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	mux := http.NewServeMux()
	(&Inbox{
		Temporal:   tc,
		Tokens:     Tokens{"alice-token": {User: "alice"}},
		SigningKey: inboxkey.Key,
		Logger:     slog.New(slog.DiscardHandler),
	}).Routes(mux)
	id := queue + "/h"
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.HumanTaskWorkflowName,
		engine.TaskInput{Namespace: "team-a", Workflow: "wf", Step: "ok", Kind: engine.KindApproval, Title: "ok?",
			Policy: ir.Policy{Users: []string{"alice"}}, Deadline: time.Minute})
	require.NoError(t, err)

	respond := func(reason string) *httptest.ResponseRecorder {
		body, err := json.Marshal(respondRequest{ID: id, Approved: true, Reason: reason})
		require.NoError(t, err)
		return call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", string(body))
	}
	for name, reason := range map[string]string{
		"< escaped to six bytes":      strings.Repeat("<", 350<<10),
		"U+2028 escaped to six bytes": strings.Repeat("\u2028", (1<<20-100)/3),
		"just over the limit":         strings.Repeat("<", engine.MaxResponseSize/6),
		"over the 1 MiB body":         strings.Repeat("x", 1<<20),
	} {
		got := respond(reason)
		assert.Equal(t, http.StatusRequestEntityTooLarge, got.Code, "%s: %s", name, got.Body)
		assert.Contains(t, got.Body.String(), "the response is over 64 KiB as JSON", name)
	}
	got := respond("lgtm")
	require.Equal(t, http.StatusOK, got.Code, got.Body.String())
	var d engine.Decision
	require.NoError(t, run.Get(t.Context(), &d))
	assert.Equal(t, "lgtm", d.Reason)
	assert.Equal(t, "alice", d.Responder)
}

// TestGetRunCountsTheAgentsAtWork holds two agents, one of which asks bob for a tool. That one
// isn't at work, whoever reads the run.
func TestGetRunCountsTheAgentsAtWork(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	var released sync.Map
	until := func(name string) fakea2a.Stage {
		return fakea2a.Stage{State: "TASK_STATE_WORKING", Until: func() bool { _, ok := released.Load(name); return ok }}
	}
	done := fakea2a.Stage{State: string(kagent.StateCompleted), Text: "done"}
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	fake.PlanText = func(text string) []fakea2a.Stage {
		if text == "ask" {
			return []fakea2a.Stage{{State: string(kagent.StateInputRequired), Request: fakea2a.ToolApproval("tool-1", "delete_file")}, until("asked"), done}
		}
		return []fakea2a.Stage{until(text), done}
	}
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	mux := http.NewServeMux()
	(&Inbox{
		Temporal:   tc,
		Tokens:     Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}},
		Access:     readableBy{"alice": {"team-a"}, "bob": {"team-a"}},
		SigningKey: inboxkey.Key,
		Logger:     slog.New(slog.DiscardHandler),
	}).Routes(mux)

	agent := func(name string) ir.Step {
		return ir.Step{Name: name, Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour,
			Agent: &ir.AgentStep{Agent: "agent", Message: name, Policy: &ir.Policy{Users: []string{"bob"}}}}
	}
	plan := agent("plan")
	plan.If = "false"
	def := ir.Definition{Version: ir.Version, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Steps: []ir.Step{
		plan,
		{Name: "both", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: time.Hour, Parallel: &ir.ParallelStep{Branches: [][]ir.Step{{agent("ask")}, {agent("build")}}}},
		approve("ship").Step,
	}}
	def.Steps[0].Description = "Write the plan"
	described := map[string]string{"plan": "Write the plan"}
	name := strings.ToLower(queue)
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: engine.RunID("team-a", name, "1"), TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	require.NoError(t, err)
	reads := func(token, step string, agents, tasks int) (v RunDetail) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			r := call(mux, http.MethodGet, "/v1/runs/team-a/"+name+"/1", token, "")
			v = RunDetail{}
			assert.NoError(c, json.Unmarshal(r.Body.Bytes(), &v))
			assert.Equal(c, step, current(v))
			if now := v.Current(); now != nil {
				assert.Equal(c, agents, now.Agents)
			}
			assert.Len(c, v.Tasks, tasks)
		}, testutil.Scale(30*time.Second), 100*time.Millisecond)
		return v
	}

	asked := reads("bob-token", "both", 1, 1)
	require.False(t, asked.Elsewhere)
	task := asked.Tasks[0]
	open := reads("alice-token", "both", 1, 0)
	require.True(t, open.Elsewhere, "only bob may answer")
	require.Equal(t, []engine.StepStatus{engine.StatusSkipped, engine.StatusRunning, engine.StatusPending}, statuses(open))
	require.Equal(t, described, open.Descriptions)
	released.Store("build", true)
	reads("alice-token", "both", 0, 0)
	require.Equal(t, http.StatusOK, call(mux, http.MethodPost, "/v1/tasks/respond", "bob-token", fmt.Sprintf(`{"id": %q, "approved": true}`, task.ID)).Code)
	reads("bob-token", "both", 1, 0)
	released.Store("asked", true)
	ship := reads("alice-token", "ship", 0, 1).Tasks[0]
	require.Equal(t, http.StatusOK, call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": true}`, ship.ID)).Code)
	require.NoError(t, run.Get(t.Context(), nil))
	ended := reads("alice-token", "", 0, 0)
	require.Equal(t, []engine.StepStatus{engine.StatusSkipped, engine.StatusSucceeded, engine.StatusSucceeded}, statuses(ended))
	require.Equal(t, described, ended.Descriptions)
}

// turnless can't read an agent's turn.
type turnless struct{ client.Client }

func (c turnless) DescribeWorkflow(ctx context.Context, id, run string) (*client.WorkflowExecutionDescription, error) {
	if strings.Contains(id, "/s/") {
		return nil, errors.New("no turns today")
	}
	return c.Client.DescribeWorkflow(ctx, id, run)
}

// together reads two agents' turns at the same time, or none. It lists the turns by ID, because
// Temporal's order varies.
type together struct {
	client.Client
	met chan struct{}
}

func (c together) DescribeWorkflow(ctx context.Context, id, run string) (*client.WorkflowExecutionDescription, error) {
	if strings.Contains(id, "/s/") {
		select {
		case c.met <- struct{}{}:
		case <-c.met:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	d, err := c.Client.DescribeWorkflow(ctx, id, run)
	if err == nil {
		slices.SortFunc(d.RawResponse.GetPendingChildren(), func(a, b *workflowpb.PendingChildExecutionInfo) int {
			return strings.Compare(a.GetWorkflowId(), b.GetWorkflowId())
		})
	}
	return d, err
}

// TestGetRunCountsToolCalls reads a run while two agents work, with payload encryption on. Temporal
// holds the count and the time in plain text all the same.
func TestGetRunCountsToolCalls(t *testing.T) {
	keys := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(keys, "k1"), []byte(base64.StdEncoding.EncodeToString(make([]byte, 32))), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(keys, "current"), []byte("k1"), 0o600))
	codec, err := encryption.Load(keys, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	dc := engine.DataConverter(codec)
	tc := testutil.Temporal(t, client.Options{DataConverter: dc})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))

	at := time.Date(2030, 1, 2, 9, 0, 0, 0, time.UTC)
	var polling, begun, moved, down atomic.Bool
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	fake.PlanText = func(text string) []fakea2a.Stage {
		first, second := fakea2a.Stage{State: "TASK_STATE_WORKING", Until: moved.Load}, fakea2a.Stage{State: "TASK_STATE_WORKING", Artifacts: fakea2a.ToolCalls(at)}
		if text == "one" {
			first.Artifacts, second.Artifacts = fakea2a.ToolCalls(at, at.Add(time.Minute)), fakea2a.ToolCalls(at, at.Add(time.Minute), at.Add(time.Hour))
		}
		return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: begun.Load}, first, second}
	}
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		for !begun.Load() && strings.HasSuffix(r.URL.Path, "/two") && bytes.Contains(body, []byte(`"GetTask"`)) && r.Context().Err() == nil {
			polling.Store(true)
			time.Sleep(10 * time.Millisecond)
		}
		if down.Load() && strings.HasSuffix(r.URL.Path, "/two") {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fake.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(gateway.Close)
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: gateway.URL}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	ib := &Inbox{
		Temporal: tc, DataConverter: dc, Tokens: Tokens{"alice-token": {User: "alice"}},
		Access: readableBy{"alice": {"team-a"}}, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler),
	}
	mux := http.NewServeMux()
	ib.Routes(mux)

	agent := func(name string) []ir.Step {
		return []ir.Step{{Name: name, Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, Agent: &ir.AgentStep{Agent: name, Message: name}}}
	}
	def := ir.Definition{Version: ir.Version, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Steps: []ir.Step{
		{Name: "both", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: time.Hour, Parallel: &ir.ParallelStep{Branches: [][]ir.Step{agent("one"), agent("two")}}},
	}}
	name := strings.ToLower(queue)
	_, err = tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: engine.RunID("team-a", name, "1"), TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	require.NoError(t, err)
	reads := func(what string, want *engine.ToolCalls) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			r := call(mux, http.MethodGet, "/v1/runs/team-a/"+name+"/1", "alice-token", "")
			var v RunDetail
			assert.NoError(c, json.Unmarshal(r.Body.Bytes(), &v))
			if now := v.Current(); assert.NotNil(c, now) {
				assert.Equal(c, 2, now.Agents)
				assert.Equal(c, want, now.ToolCalls)
			}
			assert.NotContains(c, r.Body.String(), "secret")
			assert.NotContains(c, r.Body.String(), `"tasks"`, "a task of an agent is no part of the run's answer")
		}, testutil.Scale(30*time.Second), 100*time.Millisecond, what)
	}
	require.Eventually(t, polling.Load, testutil.Scale(30*time.Second), 10*time.Millisecond)
	reads("no calls yet, and a first poll under way", &engine.ToolCalls{})
	begun.Store(true)
	reads("one agent made calls", &engine.ToolCalls{Count: 2, Latest: at.Add(time.Minute)})
	moved.Store(true)
	reads("both made calls", &engine.ToolCalls{Count: 4, Latest: at.Add(time.Hour)})
	work, err := engine.ReadAgentTasks(t.Context(), tc, engine.RunID("team-a", name, "1"))
	require.NoError(t, err)
	require.Equal(t, "both", work.Step)
	require.True(t, work.Parts)
	var agents []string
	for _, task := range work.Tasks {
		agents = append(agents, task.Agent)
	}
	require.ElementsMatch(t, []string{"one", "two"}, agents, "the tasks that a thread reads, through the engine")
	alone := def
	alone.Steps = agent("one")
	_, err = tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: engine.RunID("team-a", name, "2"), TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: alone})
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		work, err := engine.ReadAgentTasks(t.Context(), tc, engine.RunID("team-a", name, "2"))
		assert.NoError(c, err)
		assert.Equal(c, "one", work.Step)
		assert.False(c, work.Parts)
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	down.Store(true)
	reads("one agent can't be reached", nil)
	down.Store(false)
	reads("both can", &engine.ToolCalls{Count: 4, Latest: at.Add(time.Hour)})
	ib.Temporal = together{tc, make(chan struct{})}
	reads("both read at the same time", &engine.ToolCalls{Count: 4, Latest: at.Add(time.Hour)})
	ib.Temporal = turnless{tc}
	reads("Temporal can't say", nil)
}

// TestAClickAfterAMessageOnTheDevServer sends a message to an approval, waits until the task has closed on it, and
// then clicks, on the Temporal dev server. Somebody assigned to the task is told a message came first, and
// somebody else is told no more than that it is over.
func TestAClickAfterAMessageOnTheDevServer(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	mux := http.NewServeMux()
	(&Inbox{
		Temporal:   tc,
		Tokens:     Tokens{"alice-token": {User: "alice"}, "eve-token": {User: "eve"}},
		SigningKey: inboxkey.Key,
		Logger:     slog.New(slog.DiscardHandler),
	}).Routes(mux)
	id := queue + "/h"
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue,
		TypedSearchAttributes: temporal.NewSearchAttributes(engine.AssigneesKey.ValueSet(engine.Assignees([]string{"alice"}, nil)))}, engine.HumanTaskWorkflowName,
		engine.TaskInput{Namespace: "team-a", Workflow: "wf", Step: "ok", Kind: engine.KindApproval, Title: "ok?",
			Policy: ir.Policy{Users: []string{"alice"}}, Deadline: time.Minute, DiscussWith: "plan"})
	require.NoError(t, err)
	require.NoError(t, tc.SignalWorkflow(t.Context(), id, run.GetRunID(), engine.RepliedSignal, engine.Message{From: "bob"}))
	var d engine.Decision
	require.NoError(t, run.Get(t.Context(), &d))
	require.True(t, d.Replied)

	click := func(token string) *httptest.ResponseRecorder {
		return call(mux, http.MethodPost, "/v1/tasks/respond", token, fmt.Sprintf(`{"id": %q, "approved": true}`, id))
	}
	w1 := click("alice-token")
	require.Equal(t, http.StatusConflict, w1.Code)
	require.Contains(t, w1.Body.String(), engine.MessageFirst)
	w2 := click("eve-token")
	require.Equal(t, http.StatusConflict, w2.Code)
	require.Contains(t, w2.Body.String(), errNoTask.Error())
}

// TestRunDocumentsAreForWhoeverMayReadTheRun reads a run's plan three ways on the dev server: its list, the
// approval that shows it and the texts. The texts are for whoever may read the run's namespace, and for nobody else.
func TestRunDocumentsAreForWhoeverMayReadTheRun(t *testing.T) {
	agent := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "Step one.\nStep two."}}
	})
	t.Cleanup(agent.Close)
	r := newCallRig(t, &engine.Activities{Kagent: &kagent.Client{BaseURL: agent.URL}}, parsed(t, "team-a", "planned", `
allowedStarters: {users: [alice]}
humanPolicies: {team: {users: [alice]}}
conversation: {messagesTo: [plan], allowedSenders: {starter: true}}
start: plan
stages:
  plan:
    agent: {agentRef: {name: planner}, message: Plan it.}
    report: ${{ steps.plan.output.text }}
    document:
      name: Plan
      text: ${{ steps.plan.output.text }}
    next:
      - to: approve
  approve:
    approval:
      policy: team
      title: Go ahead with this plan?
    next:
      - to: end
`), parsed(t, "team-a", "plain", `
allowedStarters: {users: [alice]}
steps: [{name: work, agent: {agentRef: {name: planner}, message: Work.}}]
`))
	id := r.start(t, "team-a", "planned", `{}`)
	task := r.asks(t, id, "alice-token")
	require.Equal(t, &engine.TaskDocument{Step: "plan", Name: "Plan", Version: 1}, task.Document)

	path := "/v1/runs/" + strings.TrimPrefix(id, "run/")
	w := call(r.mux, http.MethodGet, path, "alice-token", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body)
	var run RunDetail
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &run))
	require.Len(t, run.Documents, 1)
	require.Equal(t, [3]any{"plan", "Plan", 1}, [3]any{run.Documents[0].Step, run.Documents[0].Name, run.Documents[0].Version})
	require.Empty(t, run.Documents[0].Versions, "the list has no texts")

	w = call(r.mux, http.MethodGet, path+"/documents", "eve-token", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body)
	var got struct{ Documents []engine.RunDocument }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	require.Len(t, got.Documents, 1)
	require.Equal(t, []engine.DocumentText{{Version: 1, At: got.Documents[0].At, Text: "Step one.\nStep two."}}, got.Documents[0].Versions)

	plain := r.start(t, "team-a", "plain", `{}`)
	w = call(r.mux, http.MethodGet, "/v1/runs/"+strings.TrimPrefix(plain, "run/")+"/documents", "alice-token", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body)
	require.JSONEq(t, `{"documents": []}`, w.Body.String(), "a run without a document has an empty list")

	require.Equal(t, http.StatusNotFound, call(r.mux, http.MethodGet, path+"/documents", "carol-token", "").Code, "carol can't read team-a")
	require.Equal(t, http.StatusNotFound, call(r.mux, http.MethodGet, "/v1/runs/team-a/nobody/1/documents", "alice-token", "").Code)
	require.Equal(t, http.StatusUnauthorized, call(r.mux, http.MethodGet, path+"/documents", "nobody", "").Code)
	require.Equal(t, http.StatusNotFound, call(r.mux, http.MethodGet, path+"/s/plan/documents", "alice-token", "").Code, "a step isn't a run")
	require.Equal(t, http.StatusNotFound, call(r.mux, http.MethodGet, "/v1/runs/"+strings.TrimPrefix(task.ID, "run/")+"/documents", "alice-token", "").Code, "an approval's workflow isn't a run")

	w = call(r.mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": true}`, task.ID))
	require.Equal(t, http.StatusOK, w.Code, w.Body)
	require.NoError(t, r.result(id, new(any)))
	w = call(r.mux, http.MethodGet, path+"/documents", "alice-token", "")
	require.Equal(t, http.StatusOK, w.Code, "a closed run answers as an open one does")
	var closed struct{ Documents []engine.RunDocument }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &closed))
	require.Len(t, closed.Documents, 1)
	require.Equal(t, "Step one.\nStep two.", closed.Documents[0].Versions[0].Text)
}

// undated is decisions without their times, each of which it wants set.
func undated(t *testing.T, decisions []engine.TaskDecision) []engine.TaskDecision {
	t.Helper()
	out := slices.Clone(decisions)
	for i := range out {
		require.False(t, out[i].At.IsZero(), "a decision has its time")
		out[i].At = time.Time{}
	}
	return out
}
