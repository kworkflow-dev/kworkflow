//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// withFake runs the engine in-process against a fake gateway on real Temporal, for
// behaviour the SDK's test environment can't show: it caps retries at 10 attempts.
func withFake(t *testing.T, tc client.Client, stages func(int) []fakea2a.Stage) *fakea2a.Server {
	t.Helper()
	fake := fakea2a.New(stages)
	t.Cleanup(fake.Close)
	w := testutil.Worker(tc, engine.TaskQueue, worker.Options{})
	// The worker's transport, so a test with a traced tc sees the calls to the fake.
	kc := &kagent.Client{BaseURL: fake.URL, HTTP: &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)}}
	engine.Register(w, &engine.Activities{Kagent: kc, Temporal: tc}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	return fake
}

func agentRun(step time.Duration) engine.RunInput {
	return engine.RunInput{
		Definition: ir.Definition{
			Version:   ir.Version,
			Namespace: "ns",
			Name:      "semantics",
			Digest:    "sha256:semantics",
			Steps: []ir.Step{{
				Name:        "a",
				Kind:        ir.KindAgent,
				MaxAttempts: 1,
				Timeout:     step,
				Agent:       &ir.AgentStep{Agent: "agent", Message: "go"},
			}},
		},
	}
}

func TestRealTemporalSemantics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	tc := dial(t)
	if err := engine.RegisterSearchAttributes(ctx, tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	working := func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: "TASK_STATE_WORKING"}} }

	t.Run("a stuck task hits its real deadline and is cancelled", func(t *testing.T) {
		fake := withFake(t, tc, working)
		started := time.Now()
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "semantics-stuck-" + suffix, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, agentRun(20*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		err = run.Get(ctx, nil)
		if app, ok := errors.AsType[*temporal.ApplicationError](err); !ok || app.Type() != engine.ErrTimedOut {
			t.Fatalf("error = %v, want %s", err, engine.ErrTimedOut)
		}
		if took := time.Since(started); took < 15*time.Second || took > 90*time.Second {
			t.Errorf("took %s for a 20s timeout", took)
		}
		if fake.Gets() < 3 {
			t.Errorf("gets = %d: polling should have continued until the deadline", fake.Gets())
		}
		if len(fake.Cancels()) != 1 {
			t.Errorf("cancels = %v", fake.Cancels())
		}
		recordHistory(t, ctx, tc, run.GetID(), "workflow_run_timed_out_v1")
		recordHistory(t, ctx, tc, run.GetID()+"/s/a/a1", "agent_step_timed_out_v1")
	})

	t.Run("cancelling during a poll backoff cancels promptly and cleans up", func(t *testing.T) {
		fake := withFake(t, tc, working)
		id := "semantics-cancel-" + suffix
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, agentRun(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, 30*time.Second, "polling to start", func() bool { return fake.Gets() >= 2 })
		started := time.Now()
		if err := tc.CancelWorkflow(ctx, id, ""); err != nil {
			t.Fatal(err)
		}
		err = run.Get(ctx, nil)
		if _, ok := errors.AsType[*temporal.CanceledError](err); !ok {
			t.Fatalf("error = %v, want cancellation", err)
		}
		if took := time.Since(started); took > 30*time.Second {
			t.Errorf("cancellation took %s", took)
		}
		if len(fake.Cancels()) != 1 {
			t.Errorf("cancels = %v", fake.Cancels())
		}
		recordHistory(t, ctx, tc, id, "workflow_run_cancelled_v1")
		recordHistory(t, ctx, tc, id+"/s/a/a1", "agent_step_cancelled_v1")
	})

	t.Run("concurrent responders produce exactly one decision", func(t *testing.T) {
		withFake(t, tc, func(int) []fakea2a.Stage { return nil })
		id := "semantics-human-" + suffix
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.HumanTaskWorkflowName, engine.TaskInput{
			Namespace: "ns", Workflow: "semantics", Step: "s", Kind: engine.KindApproval, Title: "T",
			Policy: ir.Policy{Users: []string{"u0", "u1", "u2", "u3", "u4", "u5"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		type answer struct {
			user string
			d    *engine.Decision
			err  error
		}
		results := make(chan answer, 6)
		for i := range 6 {
			user := fmt.Sprintf("u%d", i)
			go func() {
				h, err := tc.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
					WorkflowID: id, UpdateID: user, UpdateName: engine.RespondUpdate,
					WaitForStage: client.WorkflowUpdateStageCompleted,
					Args:         []any{inboxkey.Sign(workflow.Execution{ID: id, RunID: run.GetRunID()}, engine.Response{Responder: user, Approved: i%2 == 0})},
				})
				if err != nil {
					results <- answer{user: user, err: err}
					return
				}
				var d engine.Decision
				err = h.Get(ctx, &d)
				results <- answer{user: user, d: &d, err: err}
			}()
		}
		var final engine.Decision
		if err := run.Get(ctx, &final); err != nil {
			t.Fatal(err)
		}
		for range 6 {
			r := <-results
			if r.err == nil && r.d.Responder != final.Responder {
				t.Errorf("%s was told %s decided, but the task recorded %s", r.user, r.d.Responder, final.Responder)
			}
		}
		t.Logf("decided by %s", final.Responder)
		recordHistory(t, ctx, tc, id, "human_task_contended_v1")
	})

	t.Run("an open task reminds through its notifier agent until it is decided", func(t *testing.T) {
		fake := withFake(t, tc, func(int) []fakea2a.Stage { return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: "told u0"}} })
		id := "semantics-remind-" + suffix
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.HumanTaskWorkflowName, engine.TaskInput{
			Namespace: "ns", Workflow: "semantics", Step: "s", Kind: engine.KindApproval, Title: "T",
			Policy:   ir.Policy{Users: []string{"u0"}, Remind: &ir.Remind{Every: 2 * time.Second, Agent: "notifier"}},
			Deadline: time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, 30*time.Second, "two reminders", func() bool { return len(fake.Opens()) >= 2 })
		if _, err := tc.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
			WorkflowID: id, UpdateName: engine.RespondUpdate, WaitForStage: client.WorkflowUpdateStageCompleted,
			Args: []any{inboxkey.Sign(workflow.Execution{ID: id, RunID: run.GetRunID()}, engine.Response{Responder: "u0", Approved: true})},
		}); err != nil {
			t.Fatal(err)
		}
		var d engine.Decision
		if err := run.Get(ctx, &d); err != nil {
			t.Fatal(err)
		}
		if d.Responder != "u0" {
			t.Errorf("decision = %+v", d)
		}
		recordHistory(t, ctx, tc, id, "human_task_reminded_v1")
	})

	t.Run("a run waits for an answer, an approval and an event", func(t *testing.T) {
		withFake(t, tc, func(int) []fakea2a.Stage {
			return []fakea2a.Stage{
				{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser("r1", "Which database?", "PostgreSQL", "MySQL")},
				{State: string(kagent.StateCompleted), Text: "PostgreSQL"},
			}
		})
		alice := ir.Policy{Users: []string{"alice"}}
		commit := engine.MailboxKey{Namespace: "ns", Source: "ci", Key: "commit", Value: suffix}
		in := agentRun(time.Minute)
		in.Definition.Steps[0].Agent.Policy = &alice
		in.Definition.Steps = append(in.Definition.Steps,
			ir.Step{Name: "approve", Kind: ir.KindApproval, If: "steps.a.output.text == 'PostgreSQL'", MaxAttempts: 1, Timeout: time.Minute,
				Approval: &ir.ApprovalStep{Policy: alice, Title: "Ship ${{ steps.a.output.text }}?"}},
			ir.Step{Name: "ci", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: time.Minute,
				WaitEvent: &ir.WaitEventStep{Source: commit.Source, Key: commit.Key, Value: commit.Value, Filter: "event.data.conclusion == 'success'", Early: true}},
		)
		in.Definition.Output = map[string]string{"approvedBy": "${{ steps.approve.output.responder }}", "ci": "${{ steps.ci.output.event.id }}"}
		id := "semantics-people-" + suffix
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, in)
		if err != nil {
			t.Fatal(err)
		}
		// The question's human task is keyed by the pause's message ID, so find it by its
		// prefix rather than deriving the key from the request.
		approval := id + "/s/approve/h"
		question := ""
		waitFor(t, time.Minute, "the question task", func() bool {
			list, err := tc.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: temporalNS})
			if err != nil {
				return false
			}
			for _, e := range list.Executions {
				if strings.HasPrefix(e.Execution.WorkflowId, id+"/s/a/a1/h/") {
					question = e.Execution.WorkflowId
					return true
				}
			}
			return false
		})
		respondTask(t, ctx, tc, question, engine.Response{Responder: "alice", Answers: [][]string{{"PostgreSQL"}}})
		respondTask(t, ctx, tc, approval, approved)
		if err := tc.SignalWorkflow(ctx, commit.ID(), "", engine.EventSignal, engine.MailboxEvent{Event: ciEvent("e1", "success"), Retention: time.Minute}); err != nil {
			t.Fatal(err)
		}
		var res engine.RunResult
		if err := run.Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		if res.Output["approvedBy"] != "alice" || res.Output["ci"] != "e1" {
			t.Errorf("output = %v, want alice's approval and e1", res.Output)
		}
		recordHistory(t, ctx, tc, id, "workflow_run_v1")
		recordHistory(t, ctx, tc, id+"/s/a/a1", "agent_step_v1")
		recordHistory(t, ctx, tc, question, "human_task_question_v1")
		recordHistory(t, ctx, tc, approval, "human_task_approval_v1")
	})
}
