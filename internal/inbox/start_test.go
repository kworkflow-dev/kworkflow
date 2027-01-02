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
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/ids"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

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
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Temporal: tc}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	// The workflow's name is unique to the test, because Temporal keeps run IDs.
	name := strings.ToLower(queue)
	allowed := "  allowedStarters: {policies: [maintainers]}\n"
	asked := "  allowedStarters: {policies: [maintainers], requests: [{text: 'fix issue <issue:number>', input: {repo: a/b}}, {text: ship it, threadInput: talk, button: Ship it}]}\n"
	broken := "  output: {x: '${{ nope.a }}'}\n"
	authored := startable(t, "team-a", name+"-authored", "  allowedStarters: {policies: [maintainers], concurrencyKey: all}\n")
	authored.Labels = map[string]string{v1alpha1.AuthoredByLabel: "assistant"}
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(
		startable(t, "team-a", name, allowed),
		startable(t, "team-a", name+"-keyed", "  allowedStarters: {policies: [maintainers], agents: [factory], concurrencyKey: \"${{ 'issue ' + string(input.issue) }}\"}\n"),
		authored,
		startable(t, "team-a", name+"-quiet", allowed+"  conversation: {place: whenNeeded}\n"),
		startable(t, "team-a", name+"-closed", ""),
		startable(t, "team-a", name+"-closed-broken", broken),
		startable(t, "team-a", name+"-closed-gated", "", v1alpha1.ApprovalGatedAnnotation),
		startable(t, "team-a", name+"-broken", allowed+broken),
		startable(t, "team-a", name+"-gated", allowed, v1alpha1.ApprovalGatedAnnotation),
		startable(t, "team-a", name+"-asked", asked),
		startable(t, "team-a", name+"-asked-broken", asked+broken),
		startable(t, "team-a", name+"-asked-gated", asked, v1alpha1.ApprovalGatedAnnotation),
		startable(t, "team-a", name+"-declared", "  inputs: [{name: issue, type: number}, {name: repo, default: a/b}]\n  allowedStarters: {policies: [maintainers], agents: [factory], concurrencyKey: \"${{ input.repo }}\"}\n"),
		startable(t, "team-a", name+"-large-default", "  inputs: [{name: issue, default: "+strings.Repeat("x", 70<<10)+"}]\n  allowedStarters: {policies: [maintainers]}\n"),
		startable(t, "team-b", name, asked),
		startable(t, "team-a", name+"-agents", "  allowedStarters: {users: [alice], agents: [alice]}\n"),
		startable(t, "team-a", name+"-only-agents", "  allowedStarters: {agents: [alice]}\n"),
		startable(t, "team-a", name+"-only-workflows", "  allowedStarters: {workflows: [alice]}\n"),
		startable(t, "team-a", name+"-only-workflows-broken", "  allowedStarters: {workflows: [alice]}\n"+broken),
	).WithInterceptorFuncs(interceptor.Funcs{
		// client-go refuses a name with a / before it sends the request.
		Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			if strings.Contains(key.Name, "/") {
				return fmt.Errorf("invalid resource name %q", key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
	const bridge = "kworkflow:slack-bridge"
	mux := http.NewServeMux()
	ib := &Inbox{
		Temporal:      testutil.OnQueue{Client: tc, Queue: queue},
		Workflows:     kube,
		Tokens:        Tokens{"alice-token": {User: "alice"}, "eve-token": {User: "eve"}, "bridge-token": {User: bridge}},
		Access:        readableBy{"alice": {"team-a"}, "eve": {"team-a"}},
		Impersonation: impersonates{bridge: {"user:alice", "user:eve", "accounts:slack"}},
		People: records{answers: named("alice", "eve").answers, accounts: map[v1alpha1.Account]people.Answer{slackAccount("T1/UALICE"): record("alice",
			slackAccount("T1/UALICE"), slackAccount("T2/UALICE"), gitHubAccount("583231"))}},
		SigningKey: inboxkey.Key,
		Logger:     slog.New(slog.DiscardHandler),
	}
	ib.Routes(mux)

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
	// A retry that spans an upgrade gets the same run only while these IDs don't change.
	require.Equal(t, engine.RunID("team-a", name, "api"+ids.Short("alice\x00alice\x00k1")), id)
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

	t.Run("a retry returns the run of a person who may no longer start one", func(t *testing.T) {
		ib := *ib
		ib.Access = readableBy{}
		run, err := ib.StartRun(t.Context(), Person(Identity{User: "alice"}, ""), Start{Namespace: "team-a", Workflow: name, Input: map[string]any{}, Key: "k1", Version: "old/0"})
		require.NoError(t, err)
		require.Equal(t, Started{ID: id}, run)
	})

	t.Run("the answer says that the run gets no thread yet", func(t *testing.T) {
		w := call(mux, http.MethodPost, path+"-quiet", "alice-token", `{"id": "q", "input": {"issue": 7}}`)
		var out Started
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), out.ID, "", "test over") })
		require.Equal(t, http.StatusCreated, w.Code)
		require.Equal(t, ir.PlaceWhenNeeded, out.Place)
	})

	t.Run("a second start with a concurrency key gets the open run", func(t *testing.T) {
		keyed := path + "-keyed"
		code, first := start(keyed, "alice-token", `{"id": "a", "input": {"issue": 7}}`, "")
		require.Equal(t, http.StatusCreated, code, first)
		in := started(first)
		require.Equal(t, [2]string{"alice", engine.SystemInbox}, [2]string{in.Initiator, in.InitiatorSystem})
		desc, err := tc.DescribeWorkflow(t.Context(), first, "")
		require.NoError(t, err)
		var memo engine.RunMemo
		require.NoError(t, desc.GetMemoValue(engine.RunMemoField, &memo))
		require.Equal(t, engine.RunMemo{Initiator: "alice", InitiatorSystem: engine.SystemInbox}, memo)

		for range 2 {
			w := call(mux, http.MethodPost, keyed, "alice-token", `{"id": "b", "input": {"issue": 7}}`)
			require.Equal(t, http.StatusOK, w.Code, w.Body)
			require.JSONEq(t, `{"id": "`+first+`", "alreadyOpen": true}`, w.Body.String(), "a retry gets the same answer")
		}
		code, again := start(keyed, "alice-token", `{"id": "a", "input": {"issue": 7}}`, "")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, first, again)

		agent := *ib
		agent.Access = nil
		byAgent, err := agent.StartRun(t.Context(), Agent("factory"), Start{Namespace: "team-a", Workflow: name + "-keyed", Input: map[string]any{"issue": 7}, Key: "k"})
		require.NoError(t, err)
		require.Equal(t, Started{ID: first, AlreadyOpen: true}, byAgent)

		// A trigger of the Workflow's name joins the same lane.
		lane := engine.LaneKey{Namespace: "team-a", Group: name + "-keyed", Key: "issue 7"}.ID()
		require.Equal(t, lane, in.Lane)

		code, other := start(keyed, "alice-token", `{"id": "c", "input": {"issue": 8}}`, "")
		require.Equal(t, http.StatusCreated, code, "another key")
		require.NotEqual(t, first, other)
		code, body := start(keyed, "alice-token", `{"input": {}}`, "")
		require.Equal(t, http.StatusBadRequest, code, body)
		require.Contains(t, body, "allowedStarters.concurrencyKey")

		// A terminated run doesn't tell its lane that it closed.
		require.NoError(t, tc.TerminateWorkflow(t.Context(), first, "", "over"))
		code, next := start(keyed, "alice-token", `{"input": {"issue": 7}}`, "")
		require.Equal(t, http.StatusCreated, code, next)
		require.NotEqual(t, first, next)
	})

	t.Run("an event of a trigger that shares the key follows its own policy", func(t *testing.T) {
		keyed := path + "-keyed"
		status := func(id string) enumspb.WorkflowExecutionStatus {
			desc, err := tc.DescribeWorkflow(t.Context(), id, "")
			if err != nil {
				return enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
			}
			return desc.Status
		}
		for issue, policy := range map[int]ir.ConcurrencyPolicy{31: ir.Queue, 32: ir.Replace, 33: ir.Skip} {
			input := fmt.Sprintf(`{"input": {"issue": %d}}`, issue)
			code, asked := start(keyed, "alice-token", input, "")
			require.Equal(t, http.StatusCreated, code, asked)
			in := started(asked)
			lane := engine.LaneKey{Namespace: "team-a", Group: name + "-keyed", Key: fmt.Sprint("issue ", issue)}
			event := engine.DispatchTarget{WorkflowID: asked + "-event", Lane: &engine.Lane{LaneKey: lane, Policy: policy},
				Run: engine.RunInput{Definition: in.Definition, Input: in.Input}}
			require.NoError(t, tc.SignalWorkflow(t.Context(), lane.ID(), "", engine.StartSignal, event))
			t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), event.WorkflowID, "", "test over") })
			if policy == ir.Replace {
				require.Eventually(t, func() bool { return status(event.WorkflowID) == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING }, testutil.Scale(30*time.Second), 100*time.Millisecond)
				require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, status(asked), "the event cancels the run that alice asked for")
				w := call(mux, http.MethodPost, keyed, "alice-token", input)
				require.JSONEq(t, `{"id": "`+event.WorkflowID+`", "alreadyOpen": true}`, w.Body.String(), "a person never cancels the event's run")
				continue
			}
			// The lane has read the event once it answers a later start.
			w := call(mux, http.MethodPost, keyed, "alice-token", input)
			require.JSONEq(t, `{"id": "`+asked+`", "alreadyOpen": true}`, w.Body.String())
			require.Equal(t, enumspb.WORKFLOW_EXECUTION_STATUS_UNSPECIFIED, status(event.WorkflowID), policy)
			require.NoError(t, tc.TerminateWorkflow(t.Context(), asked, "", "over"))
			if policy == ir.Queue {
				w := call(mux, http.MethodPost, keyed, "alice-token", input)
				require.JSONEq(t, `{"id": "`+event.WorkflowID+`", "alreadyOpen": true}`, w.Body.String(), "the event waited, so its run comes first")
			}
		}
	})

	t.Run("a run of a Workflow that an agent wrote takes no lane of a person's trigger", func(t *testing.T) {
		code, id := start(path+"-authored", "alice-token", `{"input": {"issue": 7}}`, "")
		require.Equal(t, http.StatusCreated, code, id)
		_, err := tc.DescribeWorkflow(t.Context(), engine.LaneKey{Namespace: "team-a", Group: name + "-authored", Key: "all"}.ID(), "")
		require.ErrorAs(t, err, new(*serviceerror.NotFound))
		_, err = tc.DescribeWorkflow(t.Context(), engine.LaneKey{Namespace: "team-a", Group: "assistant/" + name + "-authored", Key: "all"}.ID(), "")
		require.NoError(t, err)
	})

	t.Run("runs that one caller starts in one trace each get their own", func(t *testing.T) {
		spans := tracetest.NewSpanRecorder()
		ctx, caller := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test").Start(t.Context(), "caller")
		traces := map[trace.TraceID]bool{caller.SpanContext().TraceID(): true}
		for range 2 {
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(`{"input": {"issue": 7}}`))
			r.Header.Set("Authorization", "Bearer alice-token")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			require.Equal(t, http.StatusCreated, w.Code, w.Body)
		}
		for _, s := range spans.Ended() {
			traces[s.SpanContext().TraceID()] = true
		}
		require.Len(t, traces, 3)
	})

	t.Run("a bridge starts a run as a person, who is its verified initiator", func(t *testing.T) {
		code, viaBridge := start(path, "bridge-token", `{"id": "k1", "input": {"issue": 9}}`, "alice")
		require.Equal(t, http.StatusCreated, code, viaBridge)
		require.Equal(t, engine.RunID("team-a", name, "api"+ids.Short(bridge+"\x00alice\x00k1")), viaBridge, "the id is scoped to the caller")
		in := started(viaBridge)
		require.Equal(t, [3]string{"alice", engine.SystemInbox, bridge}, [3]string{in.Initiator, in.InitiatorSystem, in.Via})
	})

	t.Run("a run that a bridge starts for an account knows every account of the record", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"id": "k2", "input": {"issue": 9}}`))
		r.Header.Set("Authorization", "Bearer bridge-token")
		r.Header.Set(AccountHeader, "slack:T1/UALICE")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		require.Equal(t, http.StatusCreated, w.Code, w.Body)
		var out struct{ ID string }
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), out.ID, "", "test over") })
		require.Equal(t, []string{"githubID:583231", "slack:T1/UALICE", "slack:T2/UALICE"}, started(out.ID).InitiatorAccounts)
	})

	t.Run("a person gets the phrases of what they may start", func(t *testing.T) {
		ask := func(ns, token, person string) (int, []RequestItem) {
			r := httptest.NewRequest(http.MethodGet, "/v1/requests/"+ns, nil)
			r.Header.Set("Authorization", "Bearer "+token)
			if person != "" {
				r.Header.Set("Impersonate-User", person)
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			var out struct{ Requests []RequestItem }
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
			return w.Code, out.Requests
		}
		var wf v1alpha1.Workflow
		require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "team-a", Name: name + "-asked"}, &wf))
		version := compiler.WorkflowVersion(&wf)
		for _, person := range [][2]string{{"alice-token", ""}, {"bridge-token", "alice"}} {
			code, got := ask("team-a", person[0], person[1])
			require.Equal(t, http.StatusOK, code)
			require.Equal(t, []RequestItem{
				{Workflow: wf.Name, Version: version, Text: "fix issue <issue:number>", Input: map[string]string{"repo": "a/b"}},
				{Workflow: wf.Name, Version: version, Text: "ship it", ThreadInput: "talk", Button: "Ship it"},
			}, got, "not those that StartRun refuses")
		}
		code, got := ask("team-a", "bridge-token", "eve")
		require.Equal(t, http.StatusOK, code)
		require.Empty(t, got)
		code, _ = ask("team-b", "alice-token", "")
		require.Equal(t, http.StatusNotFound, code)
	})

	t.Run("a start gives the inputs that the workflow declares", func(t *testing.T) {
		for input, want := range map[string]string{
			`{"issue": "7"}`:             `the input "issue" is of type string, not number`,
			`{"issue": null, "isue": 7}`: `the input "issue" is missing; there is no input "isue", only issue, repo`,
		} {
			code, body := start(path+"-declared", "alice-token", `{"input": `+input+`}`, "")
			require.Equal(t, http.StatusBadRequest, code, body)
			require.JSONEq(t, `{"error": `+strconv.Quote(want)+`}`, body)
		}
		ib := *ib
		ib.Access = nil
		_, err := ib.StartRun(t.Context(), Agent("factory"), Start{Namespace: "team-a", Workflow: name + "-declared", Input: map[string]any{"issue": "7"}})
		require.EqualError(t, err, `the input "issue" is of type string, not number`)

		code, id := start(path+"-declared", "alice-token", `{"input": {"issue": 7, "repo": null}}`, "")
		require.Equal(t, http.StatusCreated, code, id)
		in := started(id)
		require.Equal(t, map[string]any{"issue": 7.0, "repo": "a/b"}, in.Input)
		require.Equal(t, engine.LaneKey{Namespace: "team-a", Group: name + "-declared", Key: "a/b"}.ID(), in.Lane, "the key reads the default")
	})

	t.Run("a start for an earlier version of the workflow", func(t *testing.T) {
		code, body := start(path+"-asked", "alice-token", `{"input": {}, "version": "old/0"}`, "")
		require.Equal(t, http.StatusConflict, code, body)
		require.Contains(t, body, "the workflow changed since then")
	})

	t.Run("a bridge says which thread a run was asked for in", func(t *testing.T) {
		code, asked := start(path+"-asked", "bridge-token", `{"input": {}, "thread": "C1:17.1:17.1"}`, "alice")
		require.Equal(t, http.StatusCreated, code, asked)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var out struct{ Runs []RunItem }
			assert.NoError(c, json.Unmarshal(call(mux, http.MethodGet, "/v1/runs?limit=500", "alice-token", "").Body.Bytes(), &out))
			i := slices.IndexFunc(out.Runs, func(r RunItem) bool { return r.ID == asked })
			if assert.GreaterOrEqual(c, i, 0) {
				assert.Equal(c, "C1:17.1:17.1", out.Runs[i].Thread)
			}
		}, testutil.Scale(30*time.Second), 100*time.Millisecond)
		code, body := start(path+"-asked", "alice-token", `{"input": {}, "thread": "C1:17.1:17.1"}`, "")
		require.Equal(t, http.StatusForbidden, code, body)
		code, body = start(path+"-asked", "bridge-token", `{"input": {}, "thread": "`+strings.Repeat("a", maxThread+1)+`"}`, "alice")
		require.Equal(t, http.StatusBadRequest, code, body)
	})

	t.Run("a caller can't choose its initiator", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(
			`{"input": {"Initiator": "factory", "InitiatorSystem": "agent", "run": {"Initiator": "factory", "InitiatorSystem": "agent"}}}`))
		for name, value := range map[string]string{"Authorization": "Bearer alice-token", "Initiator": "factory", "Initiator-System": "agent", "Memo": "run=factory",
			"X-Forwarded-User": "factory", "X-Remote-User": "factory"} {
			r.Header.Set(name, value)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		require.Equal(t, http.StatusCreated, w.Code, w.Body)
		var out struct{ ID string }
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), out.ID, "", "test over") })
		in := started(out.ID)
		require.Equal(t, [2]string{"alice", engine.SystemInbox}, [2]string{in.Initiator, in.InitiatorSystem})
		desc, err := tc.DescribeWorkflow(t.Context(), out.ID, "")
		require.NoError(t, err)
		var memo engine.RunMemo
		require.NoError(t, desc.GetMemoValue(engine.RunMemoField, &memo))
		require.Equal(t, engine.RunMemo{Initiator: "alice", InitiatorSystem: engine.SystemInbox}, memo)

		code, body := start(path, "alice-token", `{"input": {}, "initiator": "factory"}`, "")
		require.Equal(t, http.StatusBadRequest, code, body)
		code, body = start(path, "alice-token", `{"input": {}}`, "eve")
		require.Equal(t, http.StatusForbidden, code, body)
	})

	t.Run("an agent never matches a person of its name", func(t *testing.T) {
		// As the authoring server builds it, with no namespace check, which reads people.
		ib := *ib
		ib.Access = nil
		_, err := ib.StartRun(t.Context(), Agent("alice"), Start{Namespace: "team-a", Workflow: name, Input: map[string]any{}, Key: "k1"})
		require.Equal(t, errStartRefused, err, "allowedStarters names alice only as a person")
		code, byPerson := start(path+"-agents", "alice-token", `{"id": "k1", "input": {}}`, "")
		require.Equal(t, http.StatusCreated, code, byPerson)
		by, err := ib.StartRun(t.Context(), Agent("alice"), Start{Namespace: "team-a", Workflow: name + "-agents", Input: map[string]any{}, Key: "k1"})
		require.NoError(t, err)
		byAgent := by.ID
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), byAgent, "", "test over") })
		require.True(t, by.created)
		require.NotEqual(t, byPerson, byAgent, "the same id from a person and an agent of one name names two runs")
		in := started(byAgent)
		require.Equal(t, [3]string{"alice", engine.SystemAgent, ""}, [3]string{in.Initiator, in.InitiatorSystem, in.Via})
	})

	t.Run("an agent's id starts a new run once the workflow is created again", func(t *testing.T) {
		ib := *ib
		ib.Access = nil
		start := func(uid string) (string, bool) {
			wf := startable(t, "team-a", name+"-recreated", "  allowedStarters: {agents: [factory]}\n")
			wf.UID = types.UID(uid)
			ib.Workflows = fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf).Build()
			run, err := ib.StartRun(t.Context(), Agent("factory"), Start{Namespace: "team-a", Workflow: wf.Name, Input: map[string]any{}, Key: "k1"})
			require.NoError(t, err)
			t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.ID, "", "test over") })
			return run.ID, run.created
		}
		first, created := start("uid-1")
		require.True(t, created)
		again, created := start("uid-1")
		require.False(t, created)
		require.Equal(t, first, again)
		recreated, created := start("uid-2")
		require.True(t, created, "the first run belongs to the deleted Workflow, which the agent can't read")
		require.NotEqual(t, first, recreated)
	})

	t.Run("an agent learns nothing of a workflow that doesn't name it", func(t *testing.T) {
		ib := *ib
		ib.Access = nil
		for _, workflow := range []string{name + "-none", name + "-broken", name + "-gated", name + "-closed-broken", name + "-only-workflows", name + "-only-workflows-broken", name + "%2Fstatus"} {
			_, err := ib.StartRun(t.Context(), Agent("alice"), Start{Namespace: "team-a", Workflow: workflow, Input: map[string]any{}})
			require.Equal(t, errStartRefused, err, workflow)
		}
	})

	t.Run("an agent may not start a workflow whose policy excludes the initiator", func(t *testing.T) {
		const steps = `
spec:
  allowedStarters: {agents: [factory]}
  humanPolicies:
    maintainers: {users: [alice], separationOfDuties: excludeInitiator}
`
		const agent = "agent: {agentRef: {name: coder}, message: Work., policy: maintainers}"
		ib := *ib
		ib.Access = nil
		for spec, body := range map[string]string{
			"an agent step's policy": steps + "  steps:\n  - name: work\n    " + agent + "\n",
			"inside parallel": steps + `  steps:
  - name: both
    parallel:
      branches:
      - steps: [{name: a, ` + agent + `}]
      - steps: [{name: b, agent: {agentRef: {name: coder}, message: Work.}}]
`,
			"inside forEach": steps + `  steps:
  - name: each
    forEach:
      items: "${{ [1, 2] }}"
      steps: [{name: one, approval: {policy: maintainers, title: "Item ${{ item }}?"}}]
`,
			"in a stage": steps + `  start: ship
  stages:
    ship:
      approval: {policy: maintainers, title: Ship}
      next: [{to: end}]
`,
		} {
			wf := &v1alpha1.Workflow{}
			require.NoError(t, yaml.Unmarshal([]byte(body), wf), spec)
			wf.Namespace, wf.Name = "team-a", name+"-separated"
			ib.Workflows = fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf).Build()
			_, err := ib.StartRun(t.Context(), Agent("factory"), Start{Namespace: "team-a", Workflow: wf.Name, Input: map[string]any{}})
			var se *httpx.StatusError
			require.ErrorAs(t, err, &se, spec)
			require.Equal(t, http.StatusConflict, se.Status, spec)
			require.Contains(t, err.Error(), "excludeInitiator", spec)
		}
	})

	t.Run("without an id, each start is a new run", func(t *testing.T) {
		_, first := start(path, "alice-token", `{"input": {}}`, "")
		code, second := start(path, "alice-token", `{"input": {}}`, "")
		require.Equal(t, http.StatusCreated, code, second)
		require.NotEqual(t, first, second)
		require.Equal(t, map[string]any{}, started(second).Input)
	})

	const empty = `{"input": {}}`
	for _, tt := range []struct {
		name, path, token, body, impersonate string
		want                                 int
		message                              string
	}{
		{"a reader the workflow doesn't list", path, "eve-token", empty, "", http.StatusForbidden, ""},
		{"a bridge for a person the workflow doesn't list", path, "bridge-token", empty, "eve", http.StatusForbidden, ""},
		{"a person named only in agents", path + "-only-agents", "alice-token", empty, "", http.StatusForbidden, ""},
		{"a person named only in workflows", path + "-only-workflows", "alice-token", empty, "", http.StatusForbidden, ""},
		{"a workflow without allowedStarters", path + "-closed", "alice-token", empty, "", http.StatusForbidden, ""},
		{"a workflow without allowedStarters that doesn't compile", path + "-closed-broken", "alice-token", empty, "", http.StatusForbidden, ""},
		{"a workflow without allowedStarters that an agent applied", path + "-closed-gated", "alice-token", empty, "", http.StatusForbidden, ""},
		{"a namespace the caller can't read", "/v1/runs/team-b/" + name, "alice-token", empty, "", http.StatusNotFound, ""},
		{"a workflow that doesn't exist", path + "-none", "alice-token", empty, "", http.StatusNotFound, ""},
		{"a workflow name with an escaped /", path + "%2Fstatus", "alice-token", empty, "", http.StatusNotFound, ""},
		{"a workflow that doesn't compile", path + "-broken", "alice-token", empty, "", http.StatusConflict, ""},
		{"a workflow an agent applied", path + "-gated", "alice-token", empty, "", http.StatusConflict, ""},
		{"input over 64 KiB as stored JSON, where < counts 6 bytes", path, "alice-token", fmt.Sprintf(`{"input": {"x": %q}}`, strings.Repeat("<", MaxStartInput/5)), "", http.StatusRequestEntityTooLarge, "as stored JSON"},
		{"a default over 64 KiB", path + "-large-default", "alice-token", empty, "", http.StatusRequestEntityTooLarge, "the input with its defaults is over 64 KiB"},
		{"a body over 1 MiB", path, "alice-token", fmt.Sprintf(`{"input": {"x": %q}}`, strings.Repeat("a", 1<<20)), "", http.StatusRequestEntityTooLarge, "the body is over 1 MiB"},
		{"input that isn't an object", path, "alice-token", `{"input": [1]}`, "", http.StatusBadRequest, ""},
		{"no input", path, "alice-token", `{"id": "k2"}`, "", http.StatusBadRequest, ""},
		{"a null input", path, "alice-token", `{"input": null}`, "", http.StatusBadRequest, ""},
		{"a body that isn't an object", path, "alice-token", `[]`, "", http.StatusBadRequest, ""},
		{"an unknown field", path, "alice-token", `{"input": {}, "inputs": {}}`, "", http.StatusBadRequest, ""},
		{"a second value after the object", path, "alice-token", empty + ` {}`, "", http.StatusBadRequest, ""},
		{"a brace after the object", path, "alice-token", empty + `}`, "", http.StatusBadRequest, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, body := start(tt.path, tt.token, tt.body, tt.impersonate)
			require.Equal(t, tt.want, code, body)
			require.Contains(t, body, tt.message)
		})
	}
}
