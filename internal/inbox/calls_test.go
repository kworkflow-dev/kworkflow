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
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// TestWhoMayDoWhatThroughACall starts Workflows that call others, as people and agents do,
// and checks who starts what and who may read, answer and message the called run. The
// Workflows are YAML, and the worker reads and compiles them as in production.
func TestWhoMayDoWhatThroughACall(t *testing.T) {
	caller := func(name, target, timeout string) *v1alpha1.Workflow {
		return parsed(t, "team-a", name, `
allowedStarters: {users: [alice], agents: [coder]}
steps:
  - name: call
    timeout: `+timeout+`
    workflow: {workflowRef: {name: `+target+`}, onFailure: continue}
output:
  status: ${{ steps.call.status }}
  type: "${{ has(steps.call.output.failure) ? steps.call.output.failure.type : '' }}"
`)
	}
	target := func(ns, name, policy string, callers ...string) *v1alpha1.Workflow {
		return parsed(t, ns, name, `
humanPolicies: {owners: {users: [alice, bob]`+policy+`}}
allowedStarters: {workflows: [`+strings.Join(callers, ", ")+`]}
conversation: {allowedSenders: {starter: true}}
steps: [{name: ship, approval: {policy: owners, title: "Ship?"}}]
`)
	}
	const separated = ", separationOfDuties: excludeInitiator"
	byName := target("team-a", "by-name", "", "nobody")
	wave := "to-by-name"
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
	r := newCallRig(t, &engine.Activities{}, objects...)
	tc, kube, ib, mux := r.tc, r.kube, r.ib, r.mux

	start := func(name string) string {
		t.Helper()
		return r.start(t, "team-a", name, `{}`)
	}
	asAgent := func(name string) string {
		t.Helper()
		ib := *ib
		ib.Access = nil
		run, err := ib.StartRun(t.Context(), Agent("coder"), Start{Namespace: "team-a", Workflow: name, Input: map[string]any{}})
		require.NoError(t, err)
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.ID, "", "test over") })
		return run.ID
	}
	called := func(parent string) string {
		t.Helper()
		return r.called(t, parent)
	}
	get := func(id, token string) (int, RunDetail) {
		w := call(mux, http.MethodGet, "/v1/runs/"+strings.TrimPrefix(id, "run/"), token, "")
		var v RunDetail
		if w.Code == http.StatusOK {
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
		}
		return w.Code, v
	}
	asks := func(run string) string {
		t.Helper()
		return r.asks(t, run, "bob-token").ID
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
		require.NoError(t, r.result(id, &res))
		return res.Output
	}

	t.Run("a person", func(t *testing.T) {
		require.Equal(t, http.StatusForbidden, call(mux, http.MethodPost, "/v1/runs/team-a/open", "alice-token", `{"input": {}}`).Code,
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
		w := call(mux, http.MethodPost, "/v1/runs/team-a/agents-own", "alice-token", `{"input": {}}`)
		require.Equal(t, http.StatusConflict, w.Code, w.Body)
	})

	t.Run("the list counts at each call, and not when the caller started", func(t *testing.T) {
		require.Equal(t, engine.ErrCallRefused, outcome(start("to-other")).Type)
		var wf v1alpha1.Workflow
		key := ctrlclient.ObjectKey{Namespace: "team-a", Name: "other"}
		set := func(callers ...string) {
			require.NoError(t, kube.Get(t.Context(), key, &wf))
			wf.Spec.AllowedStarters.Workflows = callers
			require.NoError(t, kube.Update(t.Context(), &wf))
		}
		set("to-other")
		parent := start("to-other")
		require.Equal(t, http.StatusOK, respond(asks(called(parent)), "bob-token"))
		require.Equal(t, "succeeded", outcome(parent).Status)
		set("another")
		require.Equal(t, engine.ErrCallRefused, outcome(start("to-other")).Type)
	})
}

// callRig is an inbox and a worker over the same Workflows.
type callRig struct {
	tc   client.Client
	kube ctrlclient.Client
	ib   *Inbox
	mux  *http.ServeMux
}

func newCallRig(t *testing.T, acts *engine.Activities, objects ...ctrlclient.Object) *callRig {
	t.Helper()
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(objects...).Build()
	acts.Temporal = tc
	acts.LoadWorkflow = func(ctx context.Context, ns, name string, budget time.Duration) (*ir.Definition, error) {
		return compiler.Load(ctx, kube, ns, name, budget)
	}
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, acts, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	ib := &Inbox{
		Temporal: testutil.OnQueue{Client: tc, Queue: queue}, Workflows: kube, SigningKey: inboxkey.Key, Logger: slog.New(slog.DiscardHandler),
		Tokens: Tokens{"alice-token": {User: "alice"}, "bob-token": {User: "bob"}, "eve-token": {User: "eve"}, "carol-token": {User: "carol"}},
		Access: readableBy{"alice": {"team-a", "team-b"}, "bob": {"team-a"}, "eve": {"team-a"}, "carol": {"team-b"}},
	}
	mux := http.NewServeMux()
	ib.Routes(mux)
	return &callRig{tc, kube, ib, mux}
}

// start starts a run as alice and returns its ID.
func (r *callRig) start(t *testing.T, ns, name, input string) string {
	t.Helper()
	w := call(r.mux, http.MethodPost, "/v1/runs/"+ns+"/"+name, "alice-token", `{"input": `+input+`}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body)
	var out struct{ ID string }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	t.Cleanup(func() { _ = r.tc.TerminateWorkflow(context.Background(), out.ID, "", "test over") })
	return out.ID
}

// called waits for the run that run parent calls, and returns its ID.
func (r *callRig) called(t *testing.T, parent string) string {
	t.Helper()
	var id string
	require.Eventually(t, func() bool {
		iter := r.tc.GetWorkflowHistory(t.Context(), parent, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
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

// result waits for run id to end. The bound makes a run that never ends fail its test here.
func (r *callRig) result(id string, out any) error {
	ctx, cancel := context.WithTimeout(context.Background(), testutil.Scale(30*time.Second))
	defer cancel()
	return r.tc.GetWorkflow(ctx, id, "").Get(ctx, out)
}

// asks waits for run id to have one task that token's person may answer.
func (r *callRig) asks(t *testing.T, id, token string) (task TaskItem) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := call(r.mux, http.MethodGet, "/v1/runs/"+strings.TrimPrefix(id, "run/"), token, "")
		var v RunDetail
		assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &v))
		if assert.Len(c, v.Tasks, 1) {
			task = v.Tasks[0]
		}
	}, testutil.Scale(30*time.Second), 50*time.Millisecond)
	return task
}

type tokenFor func(namespace string) string

func (f tokenFor) Token(_ context.Context, namespace, _ string) (string, error) {
	return f(namespace), nil
}

// TestTheRefactorExampleAsksALeadHowItWent runs examples/refactor in the ways that call no
// repository, or lose the last wave's list. A gate tells a lead how each went.
func TestTheRefactorExampleAsksALeadHowItWent(t *testing.T) {
	r := newCallRig(t, &engine.Activities{}, refactorExample(t)...)
	set := func(name string, callers ...string) {
		var wf v1alpha1.Workflow
		require.NoError(t, r.kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "team-a", Name: name}, &wf))
		wf.Spec.AllowedStarters.Workflows = callers
		require.NoError(t, r.kube.Update(t.Context(), &wf))
	}
	for name, tt := range map[string]struct {
		waves string
		edit  func()
		want  string
	}{
		"no waves":                    {`[]`, func() {}, "The input lists no waves. End the refactor?"},
		"the only wave is refused":    {`[[{"repo": "acme/protos", "issue": 1}]]`, func() { set("refactor-wave", "other") }, "Wave 1 of 1 failed and returned no list. End the refactor?"},
		"a unit has no issue":         {`[[{"repo": "acme/protos"}]]`, func() {}, "Wave 1 of 1 left 1 repositories open: acme/protos. End the refactor?"},
		"each repository is refused":  {`[[{"repo": "acme/protos", "issue": 1}, {"repo": "acme/orders", "issue": 2}], []]`, func() { set("change-repo", "other") }, "Wave 1 of 2 left 2 repositories open: acme/protos, acme/orders. Start the next wave?"},
		"over ten repositories fail":  {"[[" + strings.TrimSuffix(strings.Repeat(`{"repo": "a/b", "issue": 1},`, 11), ",") + "]]", func() { set("change-repo", "other") }, "Wave 1 of 1 left 11 repositories open: " + strings.Repeat("a/b, ", 10) + "and more. End the refactor?"},
		"a wave without repositories": {`[[]]`, func() {}, "Wave 1 of 1 left 0 repositories open. End the refactor?"},
	} {
		t.Run(name, func(t *testing.T) {
			set("refactor-wave", "refactor")
			set("change-repo", "refactor-wave")
			tt.edit()
			id := r.start(t, "team-a", "refactor", `{"waves": `+tt.waves+`}`)
			task := r.asks(t, id, "alice-token")
			require.Equal(t, tt.want, task.Title)
			if !strings.HasSuffix(tt.want, "End the refactor?") {
				return
			}
			w := call(r.mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": true}`, task.ID))
			require.Equal(t, http.StatusOK, w.Code, w.Body)
			require.NoError(t, r.result(id, nil))
		})
	}
}

func refactorExample(t *testing.T) (out []ctrlclient.Object) {
	t.Helper()
	for _, name := range []string{"refactor", "refactor-wave", "change-repo"} {
		src, err := os.ReadFile("../../examples/refactor/" + name + ".yaml")
		require.NoError(t, err)
		wf := &v1alpha1.Workflow{}
		require.NoError(t, yaml.UnmarshalStrict(src, wf))
		wf.Namespace = "team-a"
		out = append(out, wf)
	}
	return out
}

// TestACalledRunsAgentGetsTheSameCredentials runs an agent step in a Workflow that alice starts
// and in the same Workflow when another calls it, with tenancy off and on.
func TestACalledRunsAgentGetsTheSameCredentials(t *testing.T) {
	for tenancy, want := range map[bool]string{false: "Bearer worker", true: "Bearer invoker-of-team-a"} {
		t.Run(fmt.Sprintf("tenancy %t", tenancy), func(t *testing.T) {
			agents := fakea2a.New(func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: string(kagent.StateCompleted)}} })
			t.Cleanup(agents.Close)
			kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).Build()
			acts := &engine.Activities{Kagent: &kagent.Client{BaseURL: agents.URL, Kube: kube, Tokens: tokenFor(func(string) string { return "worker" })}}
			if tenancy {
				acts.TenantKagent = &kagent.Client{BaseURL: agents.URL, Kube: kube, Tokens: tokenFor(func(ns string) string { return "invoker-of-" + ns })}
			}
			r := newCallRig(t, acts,
				parsed(t, "team-a", "top", `{allowedStarters: {users: [alice]}, steps: [{name: call, workflow: {workflowRef: {name: work}}}]}`),
				parsed(t, "team-a", "work", `{allowedStarters: {users: [alice], workflows: [top]}, steps: [{name: do, agent: {agentRef: {name: coder}, message: go}}]}`))
			for i, name := range []string{"work", "top"} {
				require.NoError(t, r.result(r.start(t, "team-a", name, `{}`), nil))
				require.Len(t, agents.Opens(), i+1)
				require.Equal(t, want, agents.LastHeaders().Get("Authorization"), name)
			}
		})
	}
}

func parsed(t *testing.T, ns, name, spec string) *v1alpha1.Workflow {
	t.Helper()
	wf := &v1alpha1.Workflow{Namespace: ns, Name: name}
	require.NoError(t, yaml.UnmarshalStrict([]byte(spec), &wf.Spec))
	return wf
}
