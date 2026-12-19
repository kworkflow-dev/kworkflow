//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// TestInboxListsFromSearchAttributes runs the engine and the inbox in-process on real
// Temporal, so the list query, the memo and the overdue count meet a real visibility store.
func TestInboxListsFromSearchAttributes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	tc := dial(t)
	if err := engine.RegisterSearchAttributes(ctx, tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	queue := testutil.Queue(t)
	startWorker := func() worker.Worker {
		w := worker.New(tc, queue, worker.Options{})
		engine.Register(w, &engine.Activities{Temporal: tc}, inboxkey.Keys)
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		return w
	}
	w := startWorker()
	t.Cleanup(func() { w.Stop() })

	ib := &inbox.Inbox{Temporal: tc, Logger: slog.New(slog.DiscardHandler), Tokens: inbox.Tokens{
		"alice":   {User: "alice", Accounts: map[string]string{"github": "alice-gh"}},
		"carol":   {User: "carol", Groups: []string{"o'brien"}, Accounts: map[string]string{"github": "carol-gh"}},
		"bob":     {User: "bob", Accounts: map[string]string{"github": "octobob"}},
		"mallory": {User: "mallory", Groups: []string{"o"}},
	}}
	mux := http.NewServeMux()
	ib.Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	tasks := func(token, run string) []inbox.TaskItem {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/tasks", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		status, body := do(t, req)
		if status != http.StatusOK {
			t.Fatalf("list tasks as %s: %d %s", token, status, body)
		}
		var out struct{ Tasks []inbox.TaskItem }
		if err := json.Unmarshal([]byte(body), &out); err != nil {
			t.Fatal(err)
		}
		var mine []inbox.TaskItem
		for _, task := range out.Tasks {
			if strings.HasPrefix(task.ID, run+"/") {
				mine = append(mine, task)
			}
		}
		return mine
	}
	overdue := func() float64 { return promtestutil.ToFloat64(ib.OverdueTasks()) }
	suffix := fmt.Sprint(time.Now().UnixNano())
	approve := func(id string, deadline time.Duration) {
		t.Helper()
		policy := ir.Policy{Users: []string{"alice", "bob"}, Groups: []string{"o'brien"}, ExcludeInitiator: true, Deadline: deadline}
		_, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{
			Definition: ir.Definition{Version: ir.Version, Namespace: "ns", Name: "inbox", Digest: "sha256:inbox", Steps: []ir.Step{{
				Name: "ship", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
				Approval: &ir.ApprovalStep{Policy: policy, Title: "Ship it?"},
			}}},
			Initiator: "octobob", InitiatorSystem: engine.SystemGitHub,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	t.Run("assignees see the task and others don't", func(t *testing.T) {
		run := "inbox-list-" + suffix
		approve(run, time.Hour)
		var listed []inbox.TaskItem
		waitFor(t, 30*time.Second, "alice to see the task", func() bool { listed = tasks("alice", run); return len(listed) == 1 })
		task := listed[0]
		if task.ID != run+"/s/ship/h" || task.Kind != engine.KindApproval || task.Title != "Ship it?" || task.Namespace != "ns" || task.Workflow != "inbox" || task.Step != "ship" {
			t.Errorf("task = %+v", task)
		}
		if task.DeadlineAt == nil || !task.DeadlineAt.Equal(task.CreatedAt.Add(time.Hour)) || time.Since(task.CreatedAt) > time.Minute {
			t.Errorf("created %v, deadline %v", task.CreatedAt, task.DeadlineAt)
		}
		if got := tasks("carol", run); len(got) != 1 {
			t.Errorf("a member of the assigned group sees %+v", got)
		}
		if got := tasks("bob", run); len(got) != 0 {
			t.Errorf("the excluded initiator sees %+v", got)
		}
		if got := tasks("mallory", run); len(got) != 0 {
			t.Errorf("someone unassigned sees %+v", got)
		}
		if got := overdue(); got != 0 {
			t.Errorf("overdue = %v with a running worker", got)
		}
		if err := tc.TerminateWorkflow(ctx, run, "", "test done"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("a task past its deadline counts as overdue while the worker is down", func(t *testing.T) {
		run := "inbox-overdue-" + suffix
		approve(run, 10*time.Second)
		waitFor(t, 30*time.Second, "the task to start", func() bool { return len(tasks("alice", run)) == 1 })
		w.Stop()
		waitFor(t, 30*time.Second, "the task to be overdue", func() bool { return overdue() == 1 })
		w = startWorker()
		waitFor(t, time.Minute, "the timed-out task to close", func() bool { return overdue() == 0 })
		_ = tc.TerminateWorkflow(ctx, run, "", "test done")
	})
}
