package inbox

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// onQueue starts every workflow on the test's own task queue.
type onQueue struct {
	client.Client
	queue string
}

func (c onQueue) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, wf any, args ...any) (client.WorkflowRun, error) {
	o.TaskQueue = c.queue
	return c.Client.ExecuteWorkflow(ctx, o, wf, args...)
}

// startable is a Workflow with one approval stage for the maintainers, and spec
// merged over it.
func startable(t *testing.T, ns, name, spec string, annotations ...string) *v1alpha1.Workflow {
	t.Helper()
	wf := &v1alpha1.Workflow{}
	require.NoError(t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    maintainers: {users: [alice]}
  start: ship
  stages:
    ship:
      approval: {policy: maintainers, title: "Ship ${{ input.issue }}?"}
      next: [{to: end}]
`+spec), wf))
	wf.Namespace, wf.Name = ns, name
	if len(annotations) > 0 {
		wf.Annotations = map[string]string{annotations[0]: "true"}
	}
	return wf
}

// TestStartRun starts runs through the inbox on the Temporal dev server.
func TestStartRun(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	// The workflow's name is unique to the test, because Temporal keeps run IDs.
	name := strings.ToLower(queue)
	allowed := "  allowedStarters: {policies: [maintainers]}\n"
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(
		startable(t, "team-a", name, allowed),
		startable(t, "team-a", name+"-closed", ""),
		startable(t, "team-a", name+"-broken", allowed+"  output: {x: '${{ nope.a }}'}\n"),
		startable(t, "team-a", name+"-gated", allowed, v1alpha1.ApprovalGatedAnnotation),
		startable(t, "team-b", name, allowed),
	).Build()
	const bridge = "kworkflow:slack-bridge"
	mux := http.NewServeMux()
	(&Inbox{
		Temporal:      onQueue{tc, queue},
		Workflows:     kube,
		Tokens:        Tokens{"alice-token": {User: "alice"}, "eve-token": {User: "eve"}, "bridge-token": {User: bridge}},
		Access:        readableBy{"alice": {"team-a"}, "eve": {"team-a"}},
		Impersonation: impersonates{bridge: {"user:alice", "user:eve"}},
		SigningKey:    inboxkey.Key,
		Logger:        slog.New(slog.DiscardHandler),
	}).Routes(mux)

	start := func(path, token, body string, impersonate string) (int, string) {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		if impersonate != "" {
			r.Header.Set("Impersonate-User", impersonate)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var out struct{ ID string }
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		if out.ID != "" {
			t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), out.ID, "", "test over") })
		}
		return w.Code, cmp.Or(out.ID, w.Body.String())
	}
	// started is the input the run under id started with.
	started := func(id string) engine.RunInput {
		iter := tc.GetWorkflowHistory(t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		event, err := iter.Next()
		require.NoError(t, err)
		var in engine.RunInput
		require.NoError(t, engine.DataConverter().FromPayloads(event.GetWorkflowExecutionStartedEventAttributes().GetInput(), &in))
		return in
	}
	path := "/v1/runs/team-a/" + name

	code, id := start(path, "alice-token", `{"id": "k1", "input": {"issue": 7}}`, "")
	require.Equal(t, http.StatusCreated, code, id)
	require.True(t, strings.HasPrefix(id, engine.RunID("team-a", name, "api")), id)
	in := started(id)
	require.Equal(t, map[string]any{"issue": float64(7)}, in.Input)
	require.Equal(t, [3]string{"alice", engine.SystemInbox, ""}, [3]string{in.Initiator, in.InitiatorSystem, in.Via})
	// The run reads its input, and the inbox shows it under the ID it returned.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := call(mux, http.MethodGet, "/v1/runs/"+strings.TrimPrefix(id, "run/"), "alice-token", "")
		var v RunDetail
		assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &v))
		if assert.Len(c, v.Tasks, 1) {
			assert.Equal(c, "Ship 7?", v.Tasks[0].Title)
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)

	t.Run("a retry with the same id returns the same run", func(t *testing.T) {
		code, again := start(path, "alice-token", `{"id": "k1", "input": {"issue": 8}}`, "")
		require.Equal(t, http.StatusOK, code, again)
		require.Equal(t, id, again)
	})

	t.Run("a bridge starts a run as a person, who is its verified initiator", func(t *testing.T) {
		code, viaBridge := start(path, "bridge-token", `{"id": "k1", "input": {"issue": 9}}`, "alice")
		require.Equal(t, http.StatusCreated, code, viaBridge)
		require.NotEqual(t, id, viaBridge, "the id is scoped to the caller")
		in := started(viaBridge)
		require.Equal(t, [3]string{"alice", engine.SystemInbox, bridge}, [3]string{in.Initiator, in.InitiatorSystem, in.Via})
	})

	t.Run("without an id, each start is a new run", func(t *testing.T) {
		_, first := start(path, "alice-token", `{}`, "")
		code, second := start(path, "alice-token", `{}`, "")
		require.Equal(t, http.StatusCreated, code, second)
		require.NotEqual(t, first, second)
		require.Equal(t, map[string]any{}, started(second).Input)
	})

	for _, tt := range []struct {
		name, path, token, body, impersonate string
		want                                 int
	}{
		{"a reader the workflow doesn't list", path, "eve-token", `{}`, "", http.StatusForbidden},
		{"a bridge for a person the workflow doesn't list", path, "bridge-token", `{}`, "eve", http.StatusForbidden},
		{"a workflow without allowedStarters", path + "-closed", "alice-token", `{}`, "", http.StatusForbidden},
		{"a namespace the caller can't read", "/v1/runs/team-b/" + name, "alice-token", `{}`, "", http.StatusNotFound},
		{"a workflow that doesn't exist", path + "-none", "alice-token", `{}`, "", http.StatusNotFound},
		{"a workflow that doesn't compile", path + "-broken", "alice-token", `{}`, "", http.StatusConflict},
		{"a workflow an agent applied", path + "-gated", "alice-token", `{}`, "", http.StatusConflict},
		{"input over 64 KiB as JSON", path, "alice-token", fmt.Sprintf(`{"input": {"x": %q}}`, strings.Repeat("<", MaxStartInput/5)), "", http.StatusRequestEntityTooLarge},
		{"input that isn't an object", path, "alice-token", `{"input": [1]}`, "", http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, body := start(tt.path, tt.token, tt.body, tt.impersonate)
			require.Equal(t, tt.want, code, body)
		})
	}
}
