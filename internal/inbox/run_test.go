package inbox

import (
	"cmp"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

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
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	mux := http.NewServeMux()
	(&Inbox{
		Temporal:   tc,
		Tokens:     Tokens{"alice-token": {User: "alice"}, "eve-token": {User: "eve"}},
		Access:     readableBy{"alice": {"team-a"}},
		SigningKey: inboxkey.Key,
		Logger:     slog.New(slog.DiscardHandler),
	}).Routes(mux)

	first, ok := approve("first"), approve("ok")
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
	get := func(path, token string) (int, engine.RunView) {
		w := call(mux, http.MethodGet, path, token, "")
		var v engine.RunView
		if w.Code == http.StatusOK {
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
		}
		return w.Code, v
	}
	// await reads path until the run waits on the task for stage, and returns what it read.
	await := func(path, stage string) engine.RunView {
		var v engine.RunView
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var code int
			code, v = get(path, "alice-token")
			assert.Equal(c, http.StatusOK, code)
			assert.Equal(c, stage, v.Stage)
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
	require.Equal(t, map[string]int{"first": 1, "ok": 1}, v.Visits)
	require.Equal(t, []engine.Transition{{From: "first", To: "ok"}}, v.Transitions)
	task := v.Tasks[0]
	require.NotNil(t, task.DeadlineAt, "the step's timeout")
	task.DeadlineAt = nil
	require.Equal(t, engine.OpenTask{ID: engine.RunID("team-a", trigger, "1") + "/s/ok/v1/h", Kind: engine.KindApproval, Title: "ok?", Step: "ok",
		Assignees: []string{"user:alice"}}, task)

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
			{path, "eve-token"},
			{"/v1/runs/team-a/" + trigger + "/unknown", "alice-token"},
			{"/v1/runs/team-b/" + trigger + "/1", "alice-token"},
			{path + "/s/ok/v1/h", "alice-token"},
		} {
			code, _ := get(tt.path, tt.token)
			require.Equal(t, http.StatusNotFound, code, "%s as %s", tt.path, tt.token)
		}
	})

	respond(task.ID, true)
	require.NoError(t, run.Get(t.Context(), nil))
	code, v := get(path, "alice-token")
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "Completed", v.Status)
	require.NotNil(t, v.Close)
	require.Equal(t, map[string]any{"approved": true}, v.Output)
	require.Equal(t, map[string]int{"first": 1, "ok": 1}, v.Visits)
	require.Empty(t, v.Tasks)

	t.Run("a failed run says which step failed and why", func(t *testing.T) {
		path, run := start("2")
		respond(await(path, "first").Tasks[0].ID, false)
		require.Error(t, run.Get(t.Context(), nil))
		code, v := get(path, "alice-token")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, "Failed", v.Status)
		require.Equal(t, "first", v.FailedStep)
		require.Equal(t, engine.ErrRejected, v.FailureType)
		require.Equal(t, "step first failed: rejected by alice", v.Failure)
		require.Nil(t, v.Output)
	})
}
