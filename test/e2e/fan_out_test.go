//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// fanOut is the engine on real Temporal with the fake gateway, on a task queue of its own.
type fanOut struct {
	ctx   context.Context
	tc    client.Client
	queue string
	fake  *fakea2a.Server

	mu      sync.Mutex
	started []string
}

func newFanOut(t *testing.T, ctx context.Context, plan func(int) []fakea2a.Stage) *fanOut {
	t.Helper()
	tc := dial(t)
	f := &fanOut{ctx: ctx, tc: tc, fake: fakea2a.New(plan)}
	t.Cleanup(f.fake.Close)
	f.queue = queueWorker(t, ctx, tc, "fan-out-", &engine.Activities{Kagent: &kagent.Client{BaseURL: f.fake.URL, HTTP: http.DefaultClient}, Temporal: tc})
	// A run or mailbox still open when the worker stops would stay open with no worker.
	t.Cleanup(func() {
		for _, id := range f.started {
			_ = tc.TerminateWorkflow(context.Background(), id, "", "test over")
		}
	})
	return f
}

func (f *fanOut) start(t *testing.T, def ir.Definition, input map[string]any) client.WorkflowRun {
	t.Helper()
	id := fmt.Sprintf("run/ns/%s/%s", def.Name, uuid.NewString()[:8])
	run, err := f.tc.ExecuteWorkflow(f.ctx, client.StartWorkflowOptions{ID: id, TaskQueue: f.queue}, engine.RunWorkflowName, engine.RunInput{Definition: def, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	f.track(id)
	return run
}

func (f *fanOut) track(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, id)
}

// events is the length of a closed run's history.
func (f *fanOut) events(t *testing.T, id string) int64 {
	t.Helper()
	desc, err := f.tc.DescribeWorkflow(f.ctx, id, "")
	if err != nil {
		t.Fatal(err)
	}
	return desc.RawResponse.GetWorkflowExecutionInfo().GetHistoryLength()
}

func fanOutDefinition(name string, concurrency int, body ...ir.Step) ir.Definition {
	return ir.Definition{Version: ir.Version, Namespace: "ns", Name: name, Digest: "sha256:" + name, Output: map[string]string{"items": "${{ steps.each.output.items }}"}, Steps: []ir.Step{{
		Name: "each", Kind: ir.KindForEach, MaxAttempts: 1, Timeout: 10 * time.Minute,
		ForEach: &ir.ForEachStep{Items: "${{ input.prs }}", Concurrency: concurrency, Steps: body},
	}}}
}

func review(message string) ir.Step {
	return ir.Step{Name: "analyze", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: 5 * time.Minute, Agent: &ir.AgentStep{Agent: "agent", Message: message}}
}

// pullRequests is n items numbered from 0, each with a head commit of its own.
func pullRequests(n int, run string) map[string]any {
	prs := make([]any, n)
	for i := range prs {
		prs[i] = map[string]any{"number": i, "headSha": fmt.Sprintf("%s-%d", run, i)}
	}
	return map[string]any{"prs": prs}
}

// TestFanOutRespectsLimits is the phase 4 criterion "a 50-branch fan-out respects limits":
// 50 items at concurrency 10 never hold more than 10 kagent sessions open at once. It also
// measures how many history events an item costs, which sets the item cap.
func TestFanOutRespectsLimits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	t.Run("50 items at concurrency 10", func(t *testing.T) {
		// One poll before each task completes, so each session stays open for a poll interval
		// and ten of them overlap.
		f := newFanOut(t, ctx, func(int) []fakea2a.Stage {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Polls: 1}, {State: "TASK_STATE_COMPLETED", Text: "ok"}}
		})
		run := f.start(t, fanOutDefinition("limits", 10, review("PR ${{ item.number }}")), pullRequests(50, "limits"))
		var res engine.RunResult
		if err := run.Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		if n := f.fake.MaxOpen(); n != 10 {
			t.Errorf("at most %d sessions were open at once, want 10", n)
		}
		items := res.Output["items"].([]any)
		if len(items) != 50 || len(f.fake.Opens()) != 50 {
			t.Fatalf("%d items, %d sessions", len(items), len(f.fake.Opens()))
		}
		for i, it := range items {
			if m := it.(map[string]any); m["index"] != float64(i) || m["status"] != "succeeded" {
				t.Errorf("items[%d] = %v", i, m)
			}
		}
		events := f.events(t, run.GetID())
		t.Logf("history: %d events for 50 one-agent items, %.1f per item with the run's fixed events included", events, float64(events)/50)
		recordHistory(t, ctx, f.tc, run.GetID(), "for_each_v1")
	})

	t.Run("a timeout with onFailure continue", func(t *testing.T) {
		f := newFanOut(t, ctx, nil)
		f.fake.PlanText = func(text string) []fakea2a.Stage {
			if text == "PR 1" {
				return []fakea2a.Stage{{State: "TASK_STATE_WORKING"}}
			}
			return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: "ok"}}
		}
		def := fanOutDefinition("timeout", 1, review("PR ${{ item.number }}"))
		def.Steps[0].Timeout, def.Steps[0].ForEach.ContinueOnFailure = 15*time.Second, true
		def.Steps = append(def.Steps, review("${{ steps.each.output.items.map(i, i.status) }}"))
		var res engine.RunResult
		if err := f.start(t, def, pullRequests(3, "timeout")).Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		opens := f.fake.Opens()
		text := opens[len(opens)-1]["parts"].([]map[string]any)[0]["text"]
		if res.Steps["each"].Status != engine.StatusTimedOut || text != `["succeeded","timed_out","skipped"]` {
			t.Errorf("each = %s, and the next step read %q", res.Steps["each"].Status, text)
		}
		if state := f.fake.TaskState("task-1"); state == "TASK_STATE_WORKING" {
			t.Errorf("item 1's kagent task is %s after the run ended", state)
		}
	})

	t.Run("50 items waiting on one commit", func(t *testing.T) {
		// The mailbox forwards its whole buffer to each subscriber, so the run must subscribe
		// once and receive the three buffered events in one signal, not one per item.
		f := newFanOut(t, ctx, nil)
		source := "fan-out-" + uuid.NewString()[:8]
		key := engine.MailboxKey{Namespace: "ns", Source: source, Key: "commit", Value: "abc"}
		for _, ev := range []map[string]any{ciEvent("e1", "failure"), ciEvent("e2", "failure"), ciEvent("e3", "success")} {
			f.send(t, key, ev)
		}
		ci := ir.Step{Name: "ci", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: 5 * time.Minute, WaitEvent: &ir.WaitEventStep{
			Source: source, Key: "commit", Value: "${{ input.sha }}", Filter: "event.data.conclusion == 'success'", Early: true,
		}}
		input := pullRequests(50, source)
		input["sha"] = "abc"
		run := f.start(t, fanOutDefinition("one-commit", 10, ci), input)
		var res engine.RunResult
		if err := run.Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		for i, it := range res.Output["items"].([]any) {
			ev := it.(map[string]any)["steps"].(map[string]any)["ci"].(map[string]any)["output"].(map[string]any)["events"].([]any)
			if len(ev) != 1 || ev[0].(map[string]any)["id"] != "e3" {
				t.Errorf("item %d matched %v", i, ev)
			}
		}
		if forwards, err := signals(ctx, f.tc, run.GetID(), engine.WaitEventSignal); err != nil || forwards != 1 {
			t.Errorf("the run received %d forwards, want one with the 3 buffered events: %v", forwards, err)
		}
		t.Logf("history: %d events for 50 items waiting on one commit", f.events(t, run.GetID()))
	})

	t.Run("events per item of the release review's body", func(t *testing.T) {
		f := newFanOut(t, ctx, func(int) []fakea2a.Stage {
			return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: `{"risk":"high"}`}}
		})
		// The run's fixed events cancel out of the difference between two item counts. Items
		// running at once share workflow tasks. One at a time, with each CI event arriving
		// while its item waits, every completion and signal takes a workflow task of its own,
		// which is the most an item costs, about 40 events. The item cap keeps either case
		// 10% under Temporal's 10,240-event warning.
		const budget = 10240 * 0.9
		for _, c := range []struct {
			concurrency int
			late        bool
		}{{10, false}, {1, true}} {
			small, large := f.review(t, 10, c.concurrency, c.late), f.review(t, 30, c.concurrency, c.late)
			perItem := float64(large-small) / 20
			atCap := float64(small) + perItem*(ir.MaxItems-10)
			t.Logf("concurrency %d, CI events late %v: %d events for 10 items and %d for 30, so %.1f per item of review, approval and CI wait, and about %.0f for %d items",
				c.concurrency, c.late, small, large, perItem, atCap, ir.MaxItems)
			if atCap >= budget {
				t.Errorf("%d items would pass %.0f events", ir.MaxItems, budget)
			}
		}
	})
}

// review runs a parallel of two agents and then n items of the release review's body: an
// agent, an approval answered here, and a wait for CI on the item's commit, whose event is
// delivered as the gateway would. The events go out when the run starts, or with late,
// each after its item's approval, while the item waits. It returns the run's history length.
func (f *fanOut) review(t *testing.T, n, concurrency int, late bool) int64 {
	t.Helper()
	source := "fan-out-" + uuid.NewString()[:8]
	approve := ir.Step{Name: "approve", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: 5 * time.Minute, Approval: &ir.ApprovalStep{
		Policy: ir.Policy{Users: []string{"alice"}}, Title: "Merge PR ${{ item.number }}?",
	}}
	ci := ir.Step{Name: "ci", Kind: ir.KindWaitEvent, MaxAttempts: 1, Timeout: 5 * time.Minute, WaitEvent: &ir.WaitEventStep{
		Source: source, Key: "commit", Value: "${{ item.headSha }}", Filter: "event.data.conclusion == 'success'", Early: true,
	}}
	def := fanOutDefinition("review", concurrency, review("PR ${{ item.number }}"), approve, ci)
	security, docs := review("security"), review("docs")
	security.Name, docs.Name = "security", "docs"
	def.Steps = append([]ir.Step{{Name: "checks", Kind: ir.KindParallel, MaxAttempts: 1, Timeout: 5 * time.Minute, Parallel: &ir.ParallelStep{
		Branches: [][]ir.Step{{security}, {docs}},
	}}}, def.Steps...)
	name := fmt.Sprintf("review of %d at %d, late %v", n, concurrency, late)
	run := f.start(t, def, pullRequests(n, source))

	deliver := func(i int) {
		f.send(t, engine.MailboxKey{Namespace: "ns", Source: source, Key: "commit", Value: fmt.Sprintf("%s-%d", source, i)}, ciEvent(fmt.Sprint("ci-", i), "success"))
	}
	for i := range n {
		if !late {
			deliver(i)
		}
	}
	for i := range n {
		respondTask(t, f.ctx, f.tc, fmt.Sprintf("%s/s/each/%d/s/approve/h", run.GetID(), i), approved)
		if late {
			time.Sleep(300 * time.Millisecond)
			deliver(i)
		}
	}
	var res engine.RunResult
	if err := run.Get(f.ctx, &res); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	for i, it := range res.Output["items"].([]any) {
		if m := it.(map[string]any); m["status"] != "succeeded" {
			t.Errorf("%s: items[%d] = %v", name, i, m)
		}
	}
	if n == 10 && concurrency > 1 {
		recordHistory(t, f.ctx, f.tc, run.GetID(), "for_each_review_v1")
	}
	return f.events(t, run.GetID())
}

// send delivers an event to key's mailbox, as the gateway would.
func (f *fanOut) send(t *testing.T, key engine.MailboxKey, event map[string]any) {
	t.Helper()
	f.track(key.ID())
	_, err := f.tc.SignalWithStartWorkflow(f.ctx, key.ID(), engine.EventSignal, engine.MailboxEvent{Event: event, Retention: time.Minute},
		client.StartWorkflowOptions{ID: key.ID(), TaskQueue: f.queue}, engine.MailboxWorkflowName,
		engine.MailboxState{Namespace: key.Namespace, Source: key.Source, Key: key.Key, Retention: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
}

func ciEvent(id, conclusion string) map[string]any {
	return map[string]any{"id": id, "data": map[string]any{"conclusion": conclusion}}
}

var approved = engine.Response{Responder: "alice", Approved: true}

// respondTask responds to a human task once it exists, signed as the inbox signs it.
func respondTask(t *testing.T, ctx context.Context, tc client.Client, id string, resp engine.Response) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
		task, err := tc.DescribeWorkflow(ctx, id, "")
		var h client.WorkflowUpdateHandle
		if err == nil {
			h, err = tc.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: id, RunID: task.WorkflowExecution.RunID, UpdateName: engine.RespondUpdate, WaitForStage: client.WorkflowUpdateStageCompleted,
				Args: []any{inboxkey.Sign(task.WorkflowExecution, resp)},
			})
		}
		if err == nil {
			err = h.Get(ctx, nil)
		}
		if _, missing := errors.AsType[*serviceerror.NotFound](err); !missing || time.Now().After(deadline) {
			if err != nil {
				t.Fatalf("respond to %s: %v", id, err)
			}
			return
		}
	}
}
