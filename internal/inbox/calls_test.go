package inbox

import (
	"cmp"
	"context"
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
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// TestWhoMayDoWhatThroughACall starts Workflows that call others, as people and agents do,
// and checks who starts what and who may read, answer and message the called run. The
// Workflows are YAML, and the worker reads and compiles them as in production.
func TestWhoMayDoWhatThroughACall(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	suffix := "-" + strings.ToLower(queue)

	caller := func(name, target, timeout string) *v1alpha1.Workflow {
		return parsed(t, "team-a", name+suffix, `
allowedStarters: {users: [alice], agents: [coder]}
steps:
  - name: call
    timeout: `+timeout+`
    workflow: {workflowRef: {name: `+target+suffix+`}, onFailure: continue}
output:
  status: ${{ steps.call.status }}
  type: "${{ has(steps.call.output.failure) ? steps.call.output.failure.type : '' }}"
`)
	}
	target := func(ns, name, policy string, callers ...string) *v1alpha1.Workflow {
		for i := range callers {
			callers[i] += suffix
		}
		return parsed(t, ns, name+suffix, `
humanPolicies: {owners: {users: [alice, bob]`+policy+`}}
allowedStarters: {workflows: [`+strings.Join(callers, ", ")+`]}
conversation: {allowedSenders: {starter: true}}
steps: [{name: ship, approval: {policy: owners, title: "Ship?"}}]
`)
	}
	const separated = ", separationOfDuties: excludeInitiator"
	byName := target("team-a", "by-name", "", "nobody")
	wave := "to-by-name" + suffix
	byName.Spec.AllowedStarters = &v1alpha1.Starters{Users: []string{"bob", wave}, Groups: []string{wave}, Agents: []string{wave}}
	authored, gated := target("team-a", "authored", "", "to-authored"), target("team-a", "gated", "", "to-gated")
	authored.Labels = map[string]string{v1alpha1.AuthoredByLabel: "coder"}
	gated.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}
	agentsOwn := caller("agents-own", "open", "1h")
	agentsOwn.Labels = map[string]string{v1alpha1.AuthoredByLabel: "coder"}

	objects := []ctrlclient.Object{
		caller("to-open", "open", "1h"), target("team-a", "open", "", "to-open", "agents-own"),
		caller("to-separated", "separated", "1h"), target("team-a", "separated", separated, "to-separated"),
		caller("to-by-name", "by-name", "1h"), byName,
		caller("to-other", "other", "1h"), target("team-a", "other", "", "to-open"),
		caller("to-authored", "authored", "1h"), authored,
		caller("to-gated", "gated", "1h"), gated,
		caller("to-far", "far", "3s"), target("team-b", "far", "", "to-far"),
		agentsOwn,
	}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(objects...).Build()

	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Temporal: tc, LoadWorkflow: func(ctx context.Context, ns, name string, budget time.Duration) (*ir.Definition, error) {
		return compiler.Load(ctx, kube, ns, name, budget)
	}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	mux := http.NewServeMux()
	ib := &Inbox{
		Temporal: onQueue{tc, queue}, Workflows: kube, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler),
		Tokens: Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}, "eve-token": {User: "eve"}, "carol-token": {User: "carol"}},
		Access: readableBy{"alice": {"team-a", "team-b"}, "bob": {"team-a"}, "eve": {"team-a"}, "carol": {"team-b"}},
	}
	ib.Routes(mux)

	stop := func(id string) {
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
	}
	start := func(name string) string {
		t.Helper()
		w := call(mux, http.MethodPost, "/v1/runs/team-a/"+name+suffix, "alice-token", `{"input": {}}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body)
		var out struct{ ID string }
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		stop(out.ID)
		return out.ID
	}
	asAgent := func(name string) string {
		t.Helper()
		ib := *ib
		ib.Access = nil
		id, _, err := ib.StartRun(t.Context(), Agent("coder"), "team-a", name+suffix, map[string]any{}, "")
		require.NoError(t, err)
		stop(id)
		return id
	}
	called := func(parent string) string {
		t.Helper()
		var id string
		require.Eventually(t, func() bool {
			iter := tc.GetWorkflowHistory(t.Context(), parent, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for iter.HasNext() {
				e, err := iter.Next()
				if err != nil {
					return false
				}
				if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
					id = a.WorkflowExecution.WorkflowId
				}
			}
			return id != ""
		}, testutil.Scale(30*time.Second), 50*time.Millisecond)
		return id
	}
	get := func(id, token string) (int, RunDetail) {
		w := call(mux, http.MethodGet, "/v1/runs/"+strings.TrimPrefix(id, "run/"), token, "")
		var v RunDetail
		if w.Code == http.StatusOK {
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
		}
		return w.Code, v
	}
	// asks waits for the called run's approval, as bob, and returns its task's ID.
	asks := func(run string) (task string) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			_, v := get(run, "bob-token")
			if assert.Len(c, v.Tasks, 1) {
				task = v.Tasks[0].ID
			}
		}, testutil.Scale(30*time.Second), 50*time.Millisecond)
		return task
	}
	respond := func(task, token string) int {
		return call(mux, http.MethodPost, "/v1/tasks/respond", token, fmt.Sprintf(`{"id": %q, "approved": true}`, task)).Code
	}
	message := func(run, token string) int {
		return call(mux, http.MethodPost, "/v1/runs/"+strings.TrimPrefix(run, "run/")+"/messages", token, `{"text": "go"}`).Code
	}
	outcome := func(id string) (out struct{ Status, Type string }) {
		t.Helper()
		var res struct{ Output struct{ Status, Type string } }
		require.NoError(t, tc.GetWorkflow(t.Context(), id, "").Get(t.Context(), &res))
		return res.Output
	}

	t.Run("a person", func(t *testing.T) {
		require.Equal(t, http.StatusForbidden, call(mux, http.MethodPost, "/v1/runs/team-a/open"+suffix, "alice-token", `{"input": {}}`).Code,
			"the called Workflow lists no person, so alice can't start it herself")
		parent := start("to-open")
		run := called(parent)
		task := asks(run)
		code, v := get(run, "eve-token")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, parent, v.Parent)
		require.Empty(t, v.Tasks, "eve is no owner")
		code, _ = get(run, "carol-token")
		require.Equal(t, http.StatusNotFound, code, "carol can't read team-a")
		_, v = get(parent, "alice-token")
		require.Empty(t, v.Parent)

		require.Equal(t, http.StatusForbidden, message(run, "bob-token"), "only the starter may send, and bob didn't start the caller")
		require.Equal(t, http.StatusAccepted, message(run, "alice-token"))
		require.NotEqual(t, http.StatusOK, respond(task, "eve-token"))
		require.Equal(t, http.StatusOK, respond(task, "alice-token"))
		require.Equal(t, "succeeded", outcome(parent).Status)
	})

	t.Run("the person who started the caller can't approve what excludes the initiator", func(t *testing.T) {
		parent := start("to-separated")
		run := called(parent)
		task := asks(run)
		_, v := get(run, "alice-token")
		require.Empty(t, v.Tasks)
		require.NotEqual(t, http.StatusOK, respond(task, "alice-token"))
		require.Equal(t, http.StatusOK, respond(task, "bob-token"))
		require.Equal(t, "succeeded", outcome(parent).Status)
	})

	t.Run("an agent that starts the caller", func(t *testing.T) {
		out := outcome(asAgent("to-separated"))
		require.Equal(t, engine.ErrCallRefused, out.Type, "the called run can't say which person to exclude")
		run := called(asAgent("to-open"))
		asks(run)
		require.Equal(t, http.StatusForbidden, message(run, "alice-token"), "alice started nothing here")
	})

	for name, want := range map[string]string{
		"to-by-name":  engine.ErrCallRefused,
		"to-other":    engine.ErrCallRefused,
		"to-authored": engine.ErrCallRefused,
		"to-gated":    engine.ErrCallRefused,
		"to-far":      engine.ErrWorkflowUnavailable,
	} {
		t.Run(name, func(t *testing.T) {
			parent := start(name)
			require.Equal(t, want, outcome(parent).Type)
			require.True(t, strings.HasPrefix(called(parent), "run/team-a/"), "a call stays in its namespace")
		})
	}

	t.Run("a Workflow an agent wrote can't start a run that calls", func(t *testing.T) {
		w := call(mux, http.MethodPost, "/v1/runs/team-a/agents-own"+suffix, "alice-token", `{"input": {}}`)
		require.Equal(t, http.StatusConflict, w.Code, w.Body)
	})

	t.Run("the list counts at each call, and not when the caller started", func(t *testing.T) {
		require.Equal(t, engine.ErrCallRefused, outcome(start("to-other")).Type)
		var wf v1alpha1.Workflow
		key := ctrlclient.ObjectKey{Namespace: "team-a", Name: "other" + suffix}
		set := func(callers ...string) {
			require.NoError(t, kube.Get(t.Context(), key, &wf))
			wf.Spec.AllowedStarters.Workflows = callers
			require.NoError(t, kube.Update(t.Context(), &wf))
		}
		set("to-other" + suffix)
		parent := start("to-other")
		require.Equal(t, http.StatusOK, respond(asks(called(parent)), "bob-token"))
		require.Equal(t, "succeeded", outcome(parent).Status)
		set("another")
		require.Equal(t, engine.ErrCallRefused, outcome(start("to-other")).Type)
	})
}

func parsed(t *testing.T, ns, name, spec string) *v1alpha1.Workflow {
	t.Helper()
	wf := &v1alpha1.Workflow{Namespace: ns, Name: name}
	require.NoError(t, yaml.UnmarshalStrict([]byte(spec), &wf.Spec))
	return wf
}
