package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/internal/wiring"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

var testNamespace = cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow-test-kw")

func TestAgainstTheServer(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	queue := testutil.Queue(t)
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace, Logger: sdklog.NewStructuredLogger(logger), DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), testNamespace))
	onQueue := testutil.OnQueue{Client: tc, Queue: queue}

	wf := &v1alpha1.Workflow{}
	require.NoError(t, yaml.Unmarshal([]byte(`
spec:
  humanPolicies:
    reviewers: {users: [alice]}
  allowedStarters:
    policies: [reviewers]
  steps:
    - name: ask
      agent: {agentRef: {name: coder}, message: "Work.", policy: reviewers}
    - name: ship
      approval: {policy: reviewers, title: "Ship it?"}
`), wf))
	wf.Namespace, wf.Name = "team-a", strings.ToLower(queue)
	kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(wf).Build()
	server := wiring.NewServer(onQueue, queue, kube, inboxkey.Key, logger)
	server.Inbox.Tokens = inbox.Tokens{"alice-token": {User: "alice"}}
	mux := http.NewServeMux()
	server.Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	w := testutil.Worker(tc, queue, worker.Options{WorkerStopTimeout: time.Millisecond})
	const hidden = "blue\u200b"
	agent := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{
			{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("q1", "Which color?", "red", hidden)},
			{State: string(kagent.StateCompleted), Text: "done"},
		}
	})
	t.Cleanup(agent.Close)
	wiring.Register(w, &engine.Activities{Temporal: onQueue, Kagent: &kagent.Client{BaseURL: agent.URL}}, inboxkey.Keys, nil)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	kw, err := newInboxClient(srv.URL, "alice-token", false)
	require.NoError(t, err)
	var started inbox.Started
	require.NoError(t, kw.do(t.Context(), http.MethodPost, "v1/runs/team-a/"+wf.Name, json.RawMessage(`{"input":{},"id":"one"}`), &started))
	id := text(started.ID)
	t.Cleanup(func() { _ = tc.TerminateWorkflow(t.Context(), started.ID, "", "the test ended") })

	s := &screen{t: t, m: newModel(t.Context(), kw, time.Millisecond)}
	s.run(s.m.Init())
	waitFor := func(kind text) {
		require.Eventually(t, func() bool {
			s.press("r")
			for i := range s.m.tasks {
				if s.m.tasks[i].run() == id && s.m.tasks[i].Kind == kind {
					s.m.selected[tabTasks] = s.m.tasks[i].ID
					return true
				}
			}
			return false
		}, testutil.Scale(30*time.Second), 100*time.Millisecond, "alice's %s is listed", kind)
	}
	waitFor("question")
	s.press("a", "2", "enter")
	require.Contains(t, s.text(), "- blue<U+200B>")
	s.press("enter")
	require.Contains(t, s.text(), "Answered: ")
	waitFor("approval")
	require.Len(t, agent.Answers(), 1)
	require.Contains(t, fmt.Sprint(agent.Answers()[0].Payload["answers"]), hidden)
	require.Contains(t, s.text(), "Approve: Ship it?")
	require.Contains(t, s.text(), "alice")

	s.press("enter")
	require.Equal(t, id, s.m.opened)
	require.Contains(t, s.text(), "[>] ship")
	require.Contains(t, s.text(), "Waits for you: Ship it?")

	s.press("m", "wait for the tests", "enter")
	require.Contains(t, s.text(), "Sent. It is message 1 to this run.")
	require.Equal(t, 1, s.m.detail.Messages)

	first, err := kw.send(t.Context(), id, "key", "once")
	require.NoError(t, err)
	again, err := kw.send(t.Context(), id, "key", "once")
	require.NoError(t, err)
	require.Equal(t, 2, first.Number)
	require.Equal(t, first, again)

	for path, keys := range map[string][]string{"v1/tasks": {"user", "tasks"}, "v1/runs": {"runs", "truncated"}} {
		var answer map[string]any
		require.NoError(t, kw.do(t.Context(), http.MethodGet, path, nil, &answer))
		for _, key := range keys {
			require.Contains(t, answer, key)
		}
	}
	runs, err := kw.runs(t.Context())
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(runs.Runs, func(r run) bool { return r.ID == id }))

	s.press("esc", "1", "a", "yes", "tab", "looks good", "enter")
	require.Contains(t, s.text(), "Approved: Ship it?")
	refused := response{ID: string(id) + "/s/ship/h", Approved: false}
	_, err = kw.respond(t.Context(), refused)
	require.ErrorContains(t, err, "the inbox answered 409")
	require.Eventually(t, func() bool {
		d, err := kw.run(t.Context(), id)
		return err == nil && d.Status == "Completed"
	}, testutil.Scale(30*time.Second), 100*time.Millisecond, "the approved run ends")

	stranger, err := newInboxClient(srv.URL, "wrong", false)
	require.NoError(t, err)
	_, err = stranger.tasks(t.Context())
	require.ErrorContains(t, err, "the inbox answered 401")
}
