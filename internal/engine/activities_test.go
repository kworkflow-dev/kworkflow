package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

func activityEnv(a *engine.Activities) *testsuite.TestActivityEnvironment {
	env := newSuite().NewTestActivityEnvironment()
	env.RegisterActivity(a)
	return env
}

func deliver(a *engine.Activities, ref *engine.TaskRef, key, requestID string) error {
	return deliverMessage(a, ref, "answer-1", key, requestID)
}

func deliverMessage(a *engine.Activities, ref *engine.TaskRef, messageID, key, requestID string) error {
	_, err := activityEnv(a).ExecuteActivity(a.DeliverAnswer, engine.DeliverInput{
		Namespace:  "n",
		Agent:      "a",
		TaskID:     ref.TaskID,
		ContextID:  ref.ContextID,
		MessageID:  messageID,
		RequestKey: key,
		Answer:     kagent.Answer{Type: kagent.TypeAskUserResponse, RequestID: requestID, Answers: [][]string{{"A"}}},
	})
	return err
}

// pendingKey is the Key of the request the task is paused on, as AwaitTask reports it.
func pendingKey(t *testing.T, a *engine.Activities, ref *engine.TaskRef) string {
	t.Helper()
	snap, err := await(a, ref, "")
	if err != nil {
		t.Fatal(err)
	}
	if snap.Request == nil {
		t.Fatalf("snapshot %+v has no pending request", snap)
	}
	return snap.Request.Key()
}

func setup(t *testing.T, stages ...fakea2a.Stage) (*fakea2a.Server, *engine.Activities, *engine.TaskRef) {
	t.Helper()
	fake := fakea2a.New(always(stages...))
	t.Cleanup(fake.Close)
	a := &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}
	v, err := activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "n", Agent: "a", MessageID: "open", Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	var ref engine.TaskRef
	if err := v.Get(&ref); err != nil {
		t.Fatal(err)
	}
	return fake, a, &ref
}

func TestDeliverRefusesWhenThePendingRequestChanged(t *testing.T) {
	// The claude and codex runtimes fail the task on an answer to the wrong request, so a
	// stale answer must never be sent at all.
	fake, a, ref := setup(t, fakea2a.Stage{State: paused, Request: fakea2a.AskUser("current", "Q?", "A")})
	err := deliver(a, ref, "stale", "stale")
	if engine.ErrorType(err) != engine.ErrRequestChanged {
		t.Fatalf("error = %v", err)
	}
	if len(fake.Answers()) != 0 {
		t.Error("a stale answer was sent")
	}
	if got := fake.TaskState(ref.TaskID); got != paused {
		t.Errorf("task state = %s, the task must stay answerable", got)
	}
}

func TestFakeMatchesObservedWrongIDBehaviour(t *testing.T) {
	// Guards the fake itself: without this behaviour, the test above proves nothing.
	fake, a, ref := setup(t, fakea2a.Stage{State: paused, Request: fakea2a.AskUser("current", "Q?", "A")}, fakea2a.Stage{State: completed})
	if err := a.Kagent.SendAnswer(t.Context(), "n", "a", ref.TaskID, ref.ContextID, "m", kagent.Answer{Type: kagent.TypeAskUserResponse, RequestID: "wrong", Answers: [][]string{{"A"}}}); err != nil {
		t.Fatal(err)
	}
	if got := fake.TaskState(ref.TaskID); got != failed {
		t.Errorf("state = %s", got)
	}
}

func TestDeliverIsIdempotent(t *testing.T) {
	fake, a, ref := setup(t,
		fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")},
		fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r2", "Next?", "A")},
	)
	key := pendingKey(t, a, ref)
	if err := deliver(a, ref, key, "r1"); err != nil {
		t.Fatal(err)
	}
	// A retry finds our message in history and stops, even though a new request is pending.
	if err := deliver(a, ref, key, "r1"); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if n := len(fake.Answers()); n != 1 {
		t.Errorf("answers = %d", n)
	}
}

func TestDeliverRetryAfterLostResponseSucceeds(t *testing.T) {
	fake, a, ref := setup(t,
		fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")},
		fakea2a.Stage{State: working},
	)
	fake.AnswerFault = []fakea2a.Fault{{Accept: true, Code: -32000, Message: "connection reset"}}
	key := pendingKey(t, a, ref)
	if err := deliver(a, ref, key, "r1"); err == nil {
		t.Fatal("first attempt should report the lost response")
	}
	if err := deliver(a, ref, key, "r1"); err != nil {
		t.Fatalf("retry should find the answer in history: %v", err)
	}
	if n := len(fake.Answers()); n != 1 {
		t.Errorf("answers = %d", n)
	}
}

func TestDeliverToEndedTaskIsFinal(t *testing.T) {
	_, a, ref := setup(t, fakea2a.Stage{State: failed})
	if err := deliver(a, ref, "r1", "r1"); engine.ErrorType(err) != engine.ErrTaskEnded {
		t.Fatalf("error = %v", err)
	}
}

func TestDeliverToALockedSessionAsksForARetry(t *testing.T) {
	// A locked session (kagent #3312) reads as paused but refuses every send. The decision
	// must survive, so the activity asks for a retry instead of failing the step as ended.
	fake, a, ref := setup(t, fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A"), Locked: true})
	err := deliver(a, ref, pendingKey(t, a, ref), "r1")
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	if engine.ErrorType(err) != engine.ErrSessionLocked || !ok || app.NonRetryable() {
		t.Fatalf("want a retryable %s, got %v", engine.ErrSessionLocked, err)
	}
	if app.NextRetryDelay() != engine.LockedRetryDelay {
		t.Errorf("delay = %s", app.NextRetryDelay())
	}
	if app.Category() != temporal.ApplicationErrorCategoryBenign {
		t.Errorf("category = %v, want benign", app.Category())
	}
	if len(fake.Answers()) != 0 || fake.TaskState(ref.TaskID) != paused {
		t.Errorf("answers = %v, state = %s", fake.Answers(), fake.TaskState(ref.TaskID))
	}
}

func TestDeliverFindsAnEarlierAnswerBeforeHittingTheLock(t *testing.T) {
	fake, a, ref := setup(t,
		fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")},
		fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A"), Locked: true},
	)
	key := pendingKey(t, a, ref)
	if err := deliver(a, ref, key, "r1"); err != nil {
		t.Fatal(err)
	}
	// The answer landed before the lock. A retry sees it in history and sends nothing.
	if err := deliver(a, ref, key, "r1"); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if n := len(fake.Answers()); n != 1 {
		t.Errorf("answers = %d", n)
	}
}

func await(a *engine.Activities, ref *engine.TaskRef, lastKey string) (*engine.TaskSnapshot, error) {
	v, err := activityEnv(a).ExecuteActivity(a.AwaitTask, engine.AwaitTaskInput{Namespace: "n", Agent: "a", TaskID: ref.TaskID, LastKey: lastKey})
	if err != nil {
		return nil, err
	}
	var snap engine.TaskSnapshot
	if err := v.Get(&snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func TestAwaitTaskIgnoresTheRequestAlreadyHandled(t *testing.T) {
	_, a, ref := setup(t, fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")})
	_, err := await(a, ref, pendingKey(t, a, ref))
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	if !ok || app.NonRetryable() {
		t.Fatalf("want a retryable no-change error, got %v", err)
	}
	if app.NextRetryDelay() != engine.PollInterval {
		t.Errorf("delay = %s", app.NextRetryDelay())
	}
	// Polling is not a failure: benign keeps it out of the worker's error log and metrics.
	if app.Category() != temporal.ApplicationErrorCategoryBenign {
		t.Errorf("category = %v, want benign", app.Category())
	}
}

func TestAwaitTaskServesASecondPauseWithTheSameRequestID(t *testing.T) {
	for _, tt := range []struct {
		name  string
		first string
		again string
	}{
		{"different text", "First?", "Second?"},
		{"same text", "First?", "First?"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fake, a, ref := setup(t,
				fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", tt.first, "A")},
				fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", tt.again, "A")},
			)
			first, err := await(a, ref, "")
			if err != nil {
				t.Fatal(err)
			}
			if first.Request == nil || first.Request.ID != "r1" {
				t.Fatalf("first snapshot = %+v", first)
			}
			firstKey := first.Request.Key()
			if err := deliver(a, ref, firstKey, "r1"); err != nil {
				t.Fatal(err)
			}
			second, err := await(a, ref, firstKey)
			if err != nil {
				t.Fatalf("second pause was not served with the first key as LastKey: %v", err)
			}
			if second.Request == nil || second.Request.ID != "r1" || second.Request.Questions[0].Question != tt.again {
				t.Fatalf("second snapshot = %+v", second)
			}
			if second.Request.Key() == firstKey {
				t.Errorf("second pause has the first pause's key %q", firstKey)
			}
			if err := deliverMessage(a, ref, "answer-2", firstKey, "r1"); engine.ErrorType(err) != engine.ErrRequestChanged {
				t.Fatalf("stale answer error = %v, want %s", err, engine.ErrRequestChanged)
			}
			if n := len(fake.Answers()); n != 1 {
				t.Errorf("answers = %d, want 1: the stale answer must not be sent", n)
			}
		})
	}
}

// TestAwaitTaskTellsOnlyTheCountTheTimeAndTheTask polls an agent whose task holds words, tool names,
// arguments and results, and wants none of them in what reaches Temporal.
func TestAwaitTaskTellsOnlyTheCountTheTimeAndTheTask(t *testing.T) {
	at := time.Date(2030, 1, 2, 9, 0, 0, 0, time.UTC)
	for _, stage := range []fakea2a.Stage{
		{State: working, Artifacts: fakea2a.ToolCalls(at, at.Add(time.Minute))},
		{State: paused, Request: fakea2a.AskUser("r1", "secret question?", "A"), Artifacts: fakea2a.ToolCalls(at, at.Add(time.Minute))},
	} {
		_, a, ref := setup(t, stage)
		snap, err := await(a, ref, "")
		if err == nil {
			if snap.Request == nil {
				t.Fatalf("snapshot %+v has no pending request", snap)
			}
			_, err = await(a, ref, snap.Request.Key())
		}
		app, ok := errors.AsType[*temporal.ApplicationError](err)
		if !ok || app.NonRetryable() {
			t.Fatalf("want a retryable no-change error, got %v", err)
		}
		failure := temporal.GetDefaultFailureConverter().ErrorToFailure(app)
		details := failure.GetApplicationFailureInfo().GetDetails().GetPayloads()
		require.Len(t, details, 1)
		require.JSONEq(t, `{"count": 2, "latest": "2030-01-02T09:01:00Z", "task": {"namespace": "n", "agent": "a", "id": "`+ref.TaskID+`"}}`, string(details[0].GetData()))
		require.NotContains(t, failure.String(), "secret")
	}
}

func TestAwaitTaskReportsOnlyOutcomesTheWorkflowCanAct(t *testing.T) {
	nested := fakea2a.AskUser("r1", "Q?", "A")
	nested["nested"] = map[string]any{"subagent_name": "child"}
	mixedTools := map[string]any{
		"type": "tool_approval_request",
		"tools": []map[string]any{
			{"id": "t1", "name": "x", "args": map[string]any{}},
			{"id": "", "name": "y", "args": map[string]any{}},
		},
	}
	tests := []struct {
		name    string
		stage   fakea2a.Stage
		outcome engine.TaskOutcome
		errType string
	}{
		{"completed", fakea2a.Stage{State: completed, Text: "done"}, engine.OutcomeCompleted, ""},
		{"new request", fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}, engine.OutcomeNeedsHuman, ""},
		{"failed", fakea2a.Stage{State: failed}, engine.OutcomeEnded, ""},
		{"auth required", fakea2a.Stage{State: string(kagent.StateAuthRequired)}, "", engine.ErrUnanswerable},
		{"prose pause", fakea2a.Stage{State: paused}, "", engine.ErrUnanswerable},
		{"nested request", fakea2a.Stage{State: paused, Request: nested}, "", engine.ErrNested},
		{"request with no id and no tools", fakea2a.Stage{State: paused, Request: fakea2a.AskUser("", "Q?", "A")}, "", engine.ErrUnanswerable},
		{"tool approval with no tool ID", fakea2a.Stage{State: paused, Request: fakea2a.ToolApproval("", "x")}, "", engine.ErrUnanswerable},
		{"tool approval with one tool with no ID", fakea2a.Stage{State: paused, Request: mixedTools}, "", engine.ErrUnanswerable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, a, ref := setup(t, tt.stage)
			snap, err := await(a, ref, "")
			if tt.errType != "" {
				if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != tt.errType || !ok || !app.NonRetryable() {
					t.Fatalf("error = %v, want non-retryable %s", err, tt.errType)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if snap.Outcome != tt.outcome {
				t.Errorf("outcome = %q, want %q", snap.Outcome, tt.outcome)
			}
			if tt.outcome == engine.OutcomeCompleted && snap.Text != "done" {
				t.Errorf("text = %q", snap.Text)
			}
			if tt.outcome == engine.OutcomeNeedsHuman && (snap.Request == nil || snap.Request.ID != "r1" || snap.Request.Key() == "") {
				t.Errorf("request = %+v", snap.Request)
			}
		})
	}
}

func TestDeliverToAnUnservablePauseIsFinal(t *testing.T) {
	// The answer can't be applied and no retry will change that, so the step fails now
	// instead of after the delivery timeout.
	_, a, ref := setup(t, fakea2a.Stage{State: paused})
	if err := deliver(a, ref, "r1", "r1"); engine.ErrorType(err) != engine.ErrUnanswerable {
		t.Fatalf("error = %v", err)
	}
}

func TestNotifyKeepsDetailsOutOfChat(t *testing.T) {
	var got map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
	}))
	defer srv.Close()
	a := &engine.Activities{NotifyURL: srv.URL, InboxURL: "https://inbox"}
	_, err := activityEnv(a).ExecuteActivity(a.Notify, engine.TaskInput{
		Namespace: "n", Workflow: "w", Step: "s", Kind: engine.KindToolApproval,
		Tools: []kagent.Tool{{ID: "t", Name: "x", Args: map[string]any{"password": "hunter2"}}},
	}, "task-id")
	if err != nil {
		t.Fatal(err)
	}
	text := got["text"]
	if text == "" {
		t.Fatal("nothing was sent")
	}
	for _, leak := range []string{"hunter2", "password"} {
		if strings.Contains(text, leak) {
			t.Errorf("notification leaked %q: %s", leak, text)
		}
	}
	if !strings.Contains(text, "https://inbox") {
		t.Errorf("no inbox link: %s", text)
	}
	// A receiver answers through the inbox by task ID, so the post names the task.
	want := map[string]string{"task": "task-id", "kind": engine.KindToolApproval, "namespace": "n", "workflow": "w", "step": "s"}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	for k, v := range got {
		for _, leak := range []string{"hunter2", "password"} {
			if strings.Contains(v, leak) {
				t.Errorf("field %s leaked %q", k, leak)
			}
		}
	}
}

// tokenOf is a kagent.TokenSource whose token names who is calling.
type tokenOf func(namespace string) string

func (f tokenOf) Token(_ context.Context, namespace, _ string) (string, error) {
	return f(namespace), nil
}

// A session opened as the namespace's invoker is polled, answered and cancelled as that
// invoker. A session from before tenancy stays with the worker identity that opened it.
func TestASessionKeepsTheIdentityThatOpenedIt(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}, fakea2a.Stage{State: completed}))
	t.Cleanup(fake.Close)
	var mu sync.Mutex
	var callers []string
	gateway := fake.Config.Handler
	fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		callers = append(callers, r.Header.Get("Authorization"))
		mu.Unlock()
		gateway.ServeHTTP(w, r)
	})
	seen := func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := slices.Clone(callers)
		callers = nil
		return out
	}
	worker := &kagent.Client{BaseURL: fake.URL, Kube: kagentCluster(t), Tokens: tokenOf(func(string) string { return "worker" })}
	tenant := &kagent.Client{BaseURL: fake.URL, Kube: kagentCluster(t), Tokens: tokenOf(func(ns string) string { return "invoker-of-" + ns })}

	a := &engine.Activities{Kagent: worker, TenantKagent: tenant}
	v, err := activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "team-a", Agent: "a", MessageID: "open", Text: "hi"})
	require.NoError(t, err)
	var ref engine.TaskRef
	require.NoError(t, v.Get(&ref))
	require.True(t, ref.Tenant)
	v, err = activityEnv(a).ExecuteActivity(a.AwaitTask, engine.AwaitTaskInput{Namespace: "team-a", Agent: "a", TaskID: ref.TaskID, Tenant: ref.Tenant})
	require.NoError(t, err)
	var snap engine.TaskSnapshot
	require.NoError(t, v.Get(&snap))
	require.NotNil(t, snap.Request)
	_, err = activityEnv(a).ExecuteActivity(a.DeliverAnswer, engine.DeliverInput{Namespace: "team-a", Agent: "a", TaskID: ref.TaskID, Tenant: ref.Tenant, ContextID: ref.ContextID, MessageID: "answer-1", RequestKey: snap.Request.Key(),
		Answer: kagent.Answer{Type: kagent.TypeAskUserResponse, RequestID: "r1", Answers: [][]string{{"A"}}}})
	require.NoError(t, err)
	_, err = activityEnv(a).ExecuteActivity(a.CancelTask, "team-a", "a", ref.TaskID, ref.Tenant)
	require.NoError(t, err)
	for _, caller := range seen() {
		require.Equal(t, "Bearer invoker-of-team-a", caller)
	}

	before := &engine.Activities{Kagent: worker}
	v, err = activityEnv(before).ExecuteActivity(before.SendOpening, engine.SendOpeningInput{Namespace: "team-a", Agent: "a", MessageID: "open-2", Text: "hi"})
	require.NoError(t, err)
	var old engine.TaskRef
	require.NoError(t, v.Get(&old))
	require.False(t, old.Tenant)
	_, err = activityEnv(a).ExecuteActivity(a.AwaitTask, engine.AwaitTaskInput{Namespace: "team-a", Agent: "a", TaskID: old.TaskID})
	require.NoError(t, err)
	_, err = activityEnv(a).ExecuteActivity(a.CancelTask, "team-a", "a", old.TaskID, old.Tenant)
	require.NoError(t, err)
	for _, caller := range seen() {
		require.Equal(t, "Bearer worker", caller)
	}

	// A continuation sends as the identity that opened the session, whatever the worker
	// opens new sessions as.
	for _, opened := range []engine.TaskRef{ref, old} {
		_, err = activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "team-a", Agent: "a", MessageID: "next-" + opened.TaskID, Text: "again", ContextID: opened.ContextID, Tenant: opened.Tenant})
		require.NoError(t, err)
		want := map[bool]string{true: "Bearer invoker-of-team-a", false: "Bearer worker"}[opened.Tenant]
		require.Equal(t, []string{want}, seen())
	}

	// An opening pinned to the invoker isn't sent as the worker by a worker without tenancy,
	// which would open a second task.
	_, err = activityEnv(before).ExecuteActivity(before.SendOpening, engine.SendOpeningInput{Namespace: "team-a", Agent: "a", MessageID: "open-3", Text: "hi", Tenant: true, Pinned: true})
	require.Error(t, err)
	require.Empty(t, seen())
}

func TestNotifyErrorsLeaveOutTheURL(t *testing.T) {
	closed := httptest.NewServer(nil)
	closed.Close()
	for _, base := range []string{closed.URL, "http://bad host"} {
		a := &engine.Activities{NotifyURL: base + "/services/hunter2"}
		_, err := activityEnv(a).ExecuteActivity(a.Notify, engine.TaskInput{Kind: engine.KindApproval}, "task-id")
		if err == nil {
			t.Fatalf("a notifier at %s: no error", base)
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("the error has the webhook's URL: %v", err)
		}
	}
}

// A notifier that refuses the post fails the activity, so Temporal tries it again.
func TestNotifyFailsWhenTheNotifierRefuses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()
	a := &engine.Activities{NotifyURL: srv.URL}
	if _, err := activityEnv(a).ExecuteActivity(a.Notify, engine.TaskInput{Namespace: "n", Workflow: "w", Step: "s", Kind: engine.KindApproval}, "task-id"); err == nil {
		t.Fatal("expected an error for HTTP 502")
	}
}

func TestDeliverToATaskThatEndsDuringTheSendIsFinal(t *testing.T) {
	// The task was paused when checked and had ended by the time the answer arrived.
	fake, a, ref := setup(t, fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")})
	fake.AnswerFault = []fakea2a.Fault{{Code: -32004, Message: "task is in a terminal state"}}
	err := deliver(a, ref, pendingKey(t, a, ref), "r1")
	if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != engine.ErrTaskEnded || !ok || !app.NonRetryable() {
		t.Fatalf("error = %v, want non-retryable %s", err, engine.ErrTaskEnded)
	}
}

func TestDeliverToACrashedRuntimeFailsTheAttempt(t *testing.T) {
	// ErrRuntimeCrashed in go/core/internal/service/session/interactions.go at kagent v1.1.0.
	fake, a, ref := setup(t, fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")})
	fake.AnswerFault = []fakea2a.Fault{{Code: -32603, Message: "The runtime crashed before this turn completed.", Metadata: map[string]string{"reason": "KAGENT_RUNTIME_CRASHED"}}}
	err := deliver(a, ref, pendingKey(t, a, ref), "r1")
	if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != engine.ErrAgentFailed || !ok || !app.NonRetryable() {
		t.Fatalf("error = %v, want non-retryable %s, which retries the step", err, engine.ErrAgentFailed)
	}
}

func TestDeliverToARunningTaskIsRetried(t *testing.T) {
	// No request is pending yet, so the answer waits for the next check rather than failing.
	fake, a, ref := setup(t, fakea2a.Stage{State: working})
	err := deliver(a, ref, "r1", "r1")
	if err == nil {
		t.Fatal("expected a retryable error")
	}
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok && app.NonRetryable() {
		t.Fatalf("error = %v, want a retryable one", err)
	}
	if len(fake.Answers()) != 0 {
		t.Errorf("answers = %v", fake.Answers())
	}
}

// kagentCluster is a fake API server that holds kagent objects written as YAML.
func kagentCluster(t *testing.T, docs ...string) client.Reader {
	t.Helper()
	mapper := meta.NewDefaultRESTMapper(nil)
	for _, kind := range []string{"Agent", "AgentTemplate", "RemoteMCPServer", "ModelConfig", "Harness"} {
		mapper.Add(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: kind}, meta.RESTScopeNamespace)
	}
	b := ctrlfake.NewClientBuilder().WithRESTMapper(mapper)
	for _, doc := range docs {
		obj := &unstructured.Unstructured{}
		require.NoError(t, yaml.Unmarshal([]byte(doc), &obj.Object))
		b = b.WithObjects(obj)
	}
	return b.Build()
}

// An agent that would forward our token to an MCP server fails its step without a retry,
// whether the opening or an answer to a session opened before the agent changed would
// carry the token.
func TestAnAgentThatForwardsTheTokenFailsTheStep(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: paused, Request: fakea2a.AskUser("r1", "Q?", "A")}))
	t.Cleanup(fake.Close)
	kube := kagentCluster(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata: {name: github, namespace: "n"}
spec: {description: GitHub, url: "https://mcp.example.com", tokenPassthrough: true}`, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: a, namespace: "n"}
spec:
  template:
    inline:
      tools:
        - mcp: {server: {kind: RemoteMCPServer, name: github}}`)
	a := &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, Kube: kube, Tokens: tokenOf(func(string) string { return "worker" })}}
	refused := func(err error) {
		t.Helper()
		app, ok := errors.AsType[*temporal.ApplicationError](err)
		require.True(t, ok, "error = %v", err)
		require.Equal(t, engine.ErrForwardsToken, app.Type())
		require.True(t, app.NonRetryable())
		require.Contains(t, app.Error(), "RemoteMCPServer n/github")
	}

	_, err := activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "n", Agent: "a", MessageID: "open", Text: "hi"})
	refused(err)
	require.Empty(t, fake.Opens(), "the opening reached the gateway")

	before := &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}
	v, err := activityEnv(before).ExecuteActivity(before.SendOpening, engine.SendOpeningInput{Namespace: "n", Agent: "a", MessageID: "open", Text: "hi"})
	require.NoError(t, err)
	var ref engine.TaskRef
	require.NoError(t, v.Get(&ref))
	refused(deliver(a, &ref, pendingKey(t, a, &ref), "r1"))
	require.Empty(t, fake.Answers(), "the answer reached the gateway")
}

// An opening to an agent whose current spec kagent doesn't run yet fails with an error the
// engine retries, since a rollout settles.
func TestAnOpeningWaitsForTheAgentToSettle(t *testing.T) {
	fake := fakea2a.New(always(fakea2a.Stage{State: string(kagent.StateCompleted), Text: "done"}))
	t.Cleanup(fake.Close)
	kube := kagentCluster(t, `
apiVersion: api.kagent.dev/v1alpha3
kind: Agent
metadata: {name: a, namespace: "n", generation: 1}
status: {observedGeneration: 1, desiredRevision: r2, latestSuccessfulRevision: r1}
spec:
  template:
    inline: {}`)
	a := &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL, Kube: kube, Tokens: tokenOf(func(string) string { return "worker" })}}
	_, err := activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "n", Agent: "a", MessageID: "open", Text: "hi"})
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	require.True(t, ok, "error = %v", err)
	require.False(t, app.NonRetryable())
	require.Empty(t, fake.Opens(), "the opening reached the gateway")
}

func TestAnOpeningThatReusesAMessageIDWithAnotherBodyIsNotRetried(t *testing.T) {
	_, a, _ := setup(t, fakea2a.Stage{State: working})
	_, err := activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "n", Agent: "a", MessageID: "open", Text: "something else"})
	if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != engine.ErrOpeningRefused || !ok || !app.NonRetryable() {
		t.Fatalf("error = %v, want non-retryable %s", err, engine.ErrOpeningRefused)
	}
}

// gatewayReturning is a kagent gateway that answers every call with body.
func gatewayReturning(t *testing.T, body string) *engine.Activities {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return &engine.Activities{Kagent: &kagent.Client{BaseURL: srv.URL}}
}

func TestAnOpeningToACrashedRuntimeFailsTheAttempt(t *testing.T) {
	// ErrRuntimeCrashed in go/core/internal/service/session/interactions.go at kagent v1.1.0.
	a := gatewayReturning(t, `{"error":{"code":-32603,"message":"The runtime crashed before this turn completed.","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"reason":"KAGENT_RUNTIME_CRASHED"},"reason":"INTERNAL_ERROR"}]}}`)
	_, err := activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "n", Agent: "a", MessageID: "open", Text: "hi"})
	if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != engine.ErrAgentFailed || !ok || !app.NonRetryable() {
		t.Fatalf("error = %v, want non-retryable %s, which retries the step", err, engine.ErrAgentFailed)
	}
}

func TestACancelThatConflictsIsRetried(t *testing.T) {
	// kagent v1.1.0 returned this conflict, captured for a second message to a busy task.
	a := gatewayReturning(t, `{"error":{"code":-32004,"message":"resource conflict","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"reason":"KAGENT_TURN_ACTIVE"},"reason":"UNSUPPORTED_OPERATION"}]}}`)
	_, err := activityEnv(a).ExecuteActivity(a.CancelTask, "n", "a", "t", false)
	if err == nil {
		t.Fatal("a conflict counted as a cancelled task")
	}
	if app, ok := errors.AsType[*temporal.ApplicationError](err); ok && app.NonRetryable() {
		t.Fatalf("error = %v, want a retryable one", err)
	}
}

// continueOn sends a new turn into ref's session as the activity would for continueFrom.
func continueOn(a *engine.Activities, ref *engine.TaskRef, messageID string) (*engine.TaskRef, error) {
	v, err := activityEnv(a).ExecuteActivity(a.SendOpening, engine.SendOpeningInput{Namespace: "n", Agent: "a", MessageID: messageID, Text: "revise it", ContextID: ref.ContextID})
	if err != nil {
		return nil, err
	}
	var next engine.TaskRef
	return &next, v.Get(&next)
}

// A turn after a completed task is a new task in the same session. It names the session and
// not the ended task, which kagent would refuse as terminal, and a retry gets the same task.
func TestAContinuationIsANewTaskInTheSameSession(t *testing.T) {
	fake, a, first := setup(t, fakea2a.Stage{State: completed, Text: "done"})
	next, err := continueOn(a, first, "turn-2")
	require.NoError(t, err)
	require.Equal(t, first.ContextID, next.ContextID)
	require.NotEqual(t, first.TaskID, next.TaskID)
	again, err := continueOn(a, first, "turn-2")
	require.NoError(t, err)
	require.Equal(t, next, again)
	opens := fake.Opens()
	require.Len(t, opens, 2)
	require.Equal(t, first.ContextID, opens[1]["contextId"])
}

// kagent refuses a turn while another runs in the session and stores nothing, so the same
// send, retried as SessionBusy, succeeds once the earlier turn ends.
func TestAContinuationToABusySessionIsSentAgain(t *testing.T) {
	fake, a, first := setup(t, fakea2a.Stage{State: working, Polls: 1}, fakea2a.Stage{State: completed})
	_, err := continueOn(a, first, "turn-2")
	app, ok := errors.AsType[*temporal.ApplicationError](err)
	require.True(t, ok, "error = %v", err)
	require.False(t, app.NonRetryable(), "a busy session must be retried: %v", err)
	require.Equal(t, engine.ErrSessionBusy, app.Type())
	require.Len(t, fake.Opens(), 1)

	for range 2 {
		_, _ = await(a, first, "")
	}
	next, err := continueOn(a, first, "turn-2")
	require.NoError(t, err)
	require.Equal(t, first.ContextID, next.ContextID)
}

func TestAContinuationToAGoneSessionIsConversationLost(t *testing.T) {
	fake, a, first := setup(t, fakea2a.Stage{State: completed})
	fake.DeleteSession(first.ContextID)
	_, err := continueOn(a, first, "turn-2")
	if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != engine.ErrConversationLost || !ok || !app.NonRetryable() {
		t.Fatalf("error = %v, want non-retryable %s", err, engine.ErrConversationLost)
	}
}

func TestAContinuationWithAnInvalidSessionIDFails(t *testing.T) {
	// Captured from kagent v1.1.0 on 2026-12-19, for a contextId that is not a UUID.
	a := gatewayReturning(t, `{"jsonrpc":"2.0","id":"q4-m2","error":{"code":-32600,"message":"Session identifier is invalid","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","domain":"a2a-protocol.org","metadata":{"timestamp":"2026-12-19T07:59:21Z"},"reason":"INVALID_REQUEST"}]}}`)
	_, err := continueOn(a, &engine.TaskRef{ContextID: "not-a-context"}, "turn-2")
	if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != engine.ErrStepFailed || !ok || !app.NonRetryable() {
		t.Fatalf("error = %v, want non-retryable %s", err, engine.ErrStepFailed)
	}
}

// kagent v1.1.0, called by hand on 2026-12-19: a resent turn returns its task even while
// it runs, a different turn meanwhile is refused, and a cancelled or failed turn leaves the
// session open to the next one.
func TestAContinuationFollowsKagentsSessionRules(t *testing.T) {
	fake := fakea2a.New(func(i int) []fakea2a.Stage {
		switch i {
		case 1:
			return []fakea2a.Stage{{State: working, Until: func() bool { return false }}}
		case 2:
			return []fakea2a.Stage{{State: failed}}
		}
		return []fakea2a.Stage{{State: completed}}
	})
	t.Cleanup(fake.Close)
	a := &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}
	first, err := continueOn(a, &engine.TaskRef{}, "open")
	require.NoError(t, err)

	running, err := continueOn(a, first, "turn-2")
	require.NoError(t, err)
	again, err := continueOn(a, first, "turn-2")
	require.NoError(t, err)
	require.Equal(t, running, again)
	_, err = continueOn(a, first, "other")
	require.Equal(t, engine.ErrSessionBusy, engine.ErrorType(err), "error = %v", err)

	_, err = activityEnv(a).ExecuteActivity(a.CancelTask, "n", "a", running.TaskID, false)
	require.NoError(t, err)
	_, err = continueOn(a, first, "turn-3")
	require.NoError(t, err)
	next, err := continueOn(a, first, "turn-4")
	require.NoError(t, err)
	require.Equal(t, first.ContextID, next.ContextID)
}

// kagent refuses a continuation it can't take yet as not accepted, and the activity retries
// it as SessionBusy like a running turn.
func TestANotAcceptedContinuationIsSessionBusy(t *testing.T) {
	for name, body := range map[string]string{
		"recovering": `{"jsonrpc":"2.0","id":"1","error":{"code":-32004,"message":"input was not accepted; the runtime is recovering from a crash","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"UNSUPPORTED_OPERATION","domain":"a2a-protocol.org","metadata":{"reason":"KAGENT_SEND_NOT_ACCEPTED","state":"RECOVERING","retryAfterMs":"1000"}}]}}`,
		"locked":     `{"jsonrpc":"2.0","id":"1","error":{"code":-32004,"message":"input was not accepted; retry after the session becomes available","data":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"UNSUPPORTED_OPERATION","domain":"a2a-protocol.org","metadata":{"reason":"KAGENT_SEND_NOT_ACCEPTED","retryAfterMs":"100"}}]}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := continueOn(gatewayReturning(t, body), &engine.TaskRef{ContextID: "c1"}, "turn-2")
			if app, ok := errors.AsType[*temporal.ApplicationError](err); engine.ErrorType(err) != engine.ErrSessionBusy || !ok || app.NonRetryable() {
				t.Fatalf("error = %v, want retryable %s", err, engine.ErrSessionBusy)
			}
		})
	}
}
