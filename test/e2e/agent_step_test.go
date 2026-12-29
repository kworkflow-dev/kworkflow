//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// TestAgentStepOutcomesThroughTheBinaries runs the worker and server binaries against the
// fake gateway. A tool approval shows the tool in the inbox and alice's decision reaches the
// agent. The inbox says whether an agent works and which step was skipped. A failed attempt
// opens a new task. A revisited stage with continueFrom continues
// its session, or follows onMissing when it is gone. A failed run writes the one ERROR line the
// runbook looks for. The worker's metrics count each. It runs in a Temporal namespace of
// its own.
func TestAgentStepOutcomesThroughTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	ns, tc := temporalNamespace(t, "kw-e2e-agent-step-")

	completed := func(text string) fakea2a.Stage {
		return fakea2a.Stage{State: string(kagent.StateCompleted), Text: text}
	}
	failed := fakea2a.Stage{State: string(kagent.StateFailed)}
	// Two tools in one request, so a regression that handles only the first shows.
	toolApproval := fakea2a.Stage{State: string(kagent.StateInputRequired), Request: map[string]any{
		"type": "tool_approval_request",
		"tools": []map[string]any{
			{"id": "tool-1", "name": "delete_file", "args": map[string]any{"path": "/tmp/x"}},
			{"id": "tool-2", "name": "move_file", "args": map[string]any{"path": "/tmp/y"}},
		},
	}}
	// Each workflow's prompt is its name. sessions holds, for each prompt, the stages of each
	// task opened with it, in order.
	sessions := map[string][][]fakea2a.Stage{
		"approve": {{toolApproval, completed("deleted")}},
		"reject":  {{toolApproval, completed("kept")}},
		"retry":   {{failed}, {completed("second try")}},
		"fail":    {{failed}},
		"long":    {{{State: "TASK_STATE_WORKING", Until: func() bool { return false }}}},
	}
	var released sync.Map
	called := time.Date(2030, 1, 2, 9, 0, 0, 0, time.UTC)
	sessions["busy"] = [][]fakea2a.Stage{{
		{State: "TASK_STATE_WORKING", Artifacts: fakea2a.ToolCalls(called, called.Add(time.Minute)), Until: func() bool { _, ok := released.Load("busy"); return ok }},
		toolApproval, completed("done"),
	}}
	// A continueFrom loop's two visits of coder, with a held stage between them.
	for _, name := range []string{"kept", "fresh", "lost"} {
		sessions["coder "+name+" 1"] = [][]fakea2a.Stage{{completed("first")}}
		sessions["coder "+name+" 2"] = [][]fakea2a.Stage{{completed("second")}}
		sessions["hold "+name] = [][]fakea2a.Stage{{
			{State: "TASK_STATE_WORKING", Until: func() bool { _, ok := released.Load(name); return ok }},
			completed("held"),
		}}
	}
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	// An attempt the plan doesn't expect gets a failed task, and the test fails at the end,
	// rather than the fake indexing past the plan.
	var mu sync.Mutex
	unplanned := map[string]int{}
	fake.PlanText = func(text string) []fakea2a.Stage {
		mu.Lock()
		defer mu.Unlock()
		if strings.HasPrefix(text, "The person interrupted you") {
			return []fakea2a.Stage{completed("used a channel")}
		}
		if len(sessions[text]) == 0 {
			unplanned[text]++
			return []fakea2a.Stage{failed}
		}
		next := sessions[text][0]
		sessions[text] = sessions[text][1:]
		return next
	}
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		if len(unplanned) > 0 {
			t.Errorf("kagent was opened more often than planned: %v", unplanned)
		}
	})

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	temporal := "TEMPORAL_NAMESPACE=" + ns
	// The inbox lets nobody in until the server has listed the Person records.
	_, kubeconfig := testCluster(t)
	worker, server := startPair(t, bin, "agent-step",
		procSpec{[]string{temporal}, []string{"--kagent-url", fake.URL}},
		procSpec{[]string{temporal, "KUBECONFIG=" + kubeconfig}, []string{"--inbox-tokens", tokensFile}})
	workerMetrics, serverURL := worker.addr("metrics"), "http://"+server.addr("http")

	start := func(t *testing.T, name string, maxAttempts int) client.WorkflowRun {
		t.Helper()
		def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: name, Digest: "sha256:" + name, Output: map[string]string{"text": "${{ steps.a.output.text }}"}, Steps: []ir.Step{{
			Name: "a", Kind: ir.KindAgent, MaxAttempts: maxAttempts, Timeout: 2 * time.Minute,
			Agent: &ir.AgentStep{Agent: "agent", Message: name, Policy: &ir.Policy{Users: []string{"alice"}}},
		}}, Starters: &ir.Senders{Users: []string{"alice"}}}
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/ns/" + name, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	counted := func(t *testing.T, series string, labels map[string]string) {
		t.Helper()
		if n := metric(t, workerMetrics, series, labels); n != 1 {
			t.Errorf("%s%v = %v, want 1", series, labels, n)
		}
	}

	t.Run("a tool approval shows the tool in the inbox and the decision reaches the agent", func(t *testing.T) {
		alice := inboxClient{t, serverURL, aliceToken}
		for i, tt := range []struct {
			workflow, reply string
			response        map[string]any
			decision        string
			// sent is the answer kagent must receive.
			sent string
		}{
			{"approve", "deleted", map[string]any{"approved": true}, "approved",
				`{"type": "tool_approval_response", "approvals": [{"id": "tool-1", "approved": true}, {"id": "tool-2", "approved": true}]}`},
			{"reject", "kept", map[string]any{"approved": false, "reason": "keep it"}, "rejected",
				`{"type": "tool_approval_response", "approvals": [{"id": "tool-1", "approved": false, "rejection_reason": "keep it"}, {"id": "tool-2", "approved": false, "rejection_reason": "keep it"}]}`},
		} {
			run := start(t, tt.workflow, 1)
			task := alice.WaitFor(engine.KindToolApproval, tt.workflow)
			if len(task.Tools) != 2 || task.Tools[0].Name != "delete_file" || task.Tools[0].Args["path"] != "/tmp/x" ||
				task.Tools[1].Name != "move_file" || task.Tools[1].Args["path"] != "/tmp/y" {
				t.Fatalf("%s: the inbox shows tools %+v, want delete_file on /tmp/x and move_file on /tmp/y", tt.workflow, task.Tools)
			}
			if status, body := alice.Respond(task.ID, tt.response); status != http.StatusOK {
				t.Fatalf("%s: respond: %d %s", tt.workflow, status, body)
			}
			var res engine.RunResult
			if err := run.Get(ctx, &res); err != nil {
				t.Fatal(err)
			}
			if text, _ := res.Output["text"].(string); text != tt.reply {
				t.Errorf("%s: the run's output is %q, want %q", tt.workflow, text, tt.reply)
			}
			var want map[string]any
			if err := json.Unmarshal([]byte(tt.sent), &want); err != nil {
				t.Fatal(err)
			}
			if answers := fake.Answers(); len(answers) != i+1 || !reflect.DeepEqual(answers[i].Payload, want) {
				t.Errorf("%s: kagent got answers %+v, want one more with %s", tt.workflow, answers, tt.sent)
			}
			counted(t, "kw_human_tasks_total", map[string]string{"namespace": "ns", "workflow": tt.workflow, "step": "a", "kind": engine.KindToolApproval, "decision": tt.decision})
		}
	})

	t.Run("the inbox says how many agents work, how many tool calls they made, and which step was skipped", func(t *testing.T) {
		alice := inboxClient{t, serverURL, aliceToken}
		agent := &ir.AgentStep{Agent: "agent", Message: "busy", Policy: &ir.Policy{Users: []string{"alice"}}}
		def := ir.Definition{Version: ir.Version, Namespace: "ns", Name: "busy", Digest: "sha256:busy", Steps: []ir.Step{
			{Name: "plan", If: "false", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: 2 * time.Minute, Agent: agent},
			{Name: "a", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: 2 * time.Minute, Agent: agent},
		}}
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/ns/busy/1", TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
		if err != nil {
			t.Fatal(err)
		}
		var got inbox.RunDetail
		reads := func(what string, status engine.StepStatus, agents, tasks int, calls *engine.ToolCalls) {
			t.Helper()
			waitFor(t, 30*time.Second, what, func() bool {
				var code int
				got, code = alice.Run(run.GetID())
				return code == http.StatusOK && len(got.Steps) == 2 && got.Steps[0].Status == engine.StatusSkipped &&
					got.Steps[1].Status == status && got.Steps[1].Agents == agents && len(got.Tasks) == tasks &&
					reflect.DeepEqual(got.Steps[1].ToolCalls, calls)
			})
		}
		reads("the agent to work", engine.StatusRunning, 1, 0, &engine.ToolCalls{Count: 2, Latest: called.Add(time.Minute)})
		released.Store("busy", true)
		reads("the agent to wait for alice", engine.StatusRunning, 0, 1, nil)
		if status, body := alice.Respond(got.Tasks[0].ID, map[string]any{"approved": true}); status != http.StatusOK {
			t.Fatalf("respond: %d %s", status, body)
		}
		if err := run.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
		reads("the run to end", engine.StatusSucceeded, 0, 0, nil)
	})

	t.Run("an interrupt gives the agent its message now", func(t *testing.T) {
		alice := inboxClient{t, serverURL, aliceToken}
		opens := len(fake.Opens())
		run := start(t, "long", 1)
		waitFor(t, 30*time.Second, "the agent to work", func() bool { return len(fake.Opens()) == opens+1 })
		if status, body := alice.Interrupt(run.GetID(), 1); status != http.StatusConflict {
			t.Fatalf("an interrupt without a message: %d %s, want 409", status, body)
		}
		if status, body := alice.Message(run.GetID(), "Use a channel."); status != http.StatusAccepted {
			t.Fatalf("message: %d %s", status, body)
		}
		if status, body := alice.Interrupt(run.GetID(), 1); status != http.StatusAccepted {
			t.Fatalf("interrupt: %d %s", status, body)
		}
		var res engine.RunResult
		if err := run.Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		if text, _ := res.Output["text"].(string); text != "used a channel" {
			t.Errorf("the run's output is %q, want the reply of the turn after the interrupt", text)
		}
		if fake.TaskState(fmt.Sprintf("task-%d", opens)) != string(kagent.StateCanceled) || len(fake.Opens()) != opens+2 {
			t.Fatalf("kagent canceled %v and opened %d tasks, want the first of two canceled", fake.Cancels(), len(fake.Opens())-opens)
		}
		next := fake.Opens()[opens+1]
		text := fmt.Sprint(next["parts"])
		if next["contextId"] != fmt.Sprintf("ctx-%d", opens) || !strings.Contains(text, "Use a channel.") || !strings.Contains(text, "long") {
			t.Errorf("the next turn got %v, want the message and the task on the first turn's session", next)
		}
		if status, body := alice.Interrupt(run.GetID(), 1); status != http.StatusConflict {
			t.Errorf("an interrupt after the run: %d %s, want 409", status, body)
		}
		if n := metric(t, workerMetrics, "kw_agent_interrupts_total", map[string]string{"namespace": "ns", "agent": "agent", "outcome": "interrupted"}); n != 1 {
			t.Errorf("kw_agent_interrupts_total = %v, want 1", n)
		}
	})

	t.Run("a failed attempt opens a new task", func(t *testing.T) {
		var res engine.RunResult
		if err := start(t, "retry", 2).Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		if text, _ := res.Output["text"].(string); text != "second try" {
			t.Errorf("the run's output is %q, want the second task's reply", text)
		}
		var messages []any
		for _, open := range fake.Opens() {
			if parts, _ := open["parts"].([]map[string]any); len(parts) > 0 && parts[0]["text"] == "retry" {
				messages = append(messages, open["messageId"])
			}
		}
		if len(messages) != 2 || messages[0] == messages[1] {
			t.Errorf("kagent was opened with message IDs %v for the retried step, want two different ones", messages)
		}
		counted(t, "kw_steps_total", map[string]string{"namespace": "ns", "workflow": "retry", "step": "a", "kind": "agent", "status": "succeeded"})
		counted(t, "kw_runs_total", map[string]string{"namespace": "ns", "workflow": "retry", "status": "completed"})
	})

	t.Run("a revisited stage continues its session, and onMissing decides when it is gone", func(t *testing.T) {
		for _, tt := range []struct {
			name, onMissing string
			// gone deletes the first visit's session while the held stage runs.
			gone bool
			// continued says the second visit sent on the first visit's session.
			continued bool
			wantErr   string
		}{
			{name: "kept", continued: true},
			{name: "fresh", onMissing: "fresh", gone: true},
			{name: "lost", onMissing: "fail", gone: true, wantErr: engine.ErrConversationLost},
		} {
			var wf v1alpha1.Workflow
			if err := yaml.Unmarshal([]byte(`
metadata: {name: `+tt.name+`, namespace: ns}
spec:
  output: {continued: "${{ steps.coder.output.continued }}"}
  start: coder
  stages:
    coder:
      agent:
        agentRef: {name: agent}
        message: coder `+tt.name+` ${{ steps.coder.visits }}
        continueFrom: coder
        onMissing: "`+tt.onMissing+`"
      next:
        - when: steps.coder.visits < 2
          to: hold
        - to: end
    hold:
      agent: {agentRef: {name: agent}, message: hold `+tt.name+`}
      next: [{to: coder}]
`), &wf); err != nil {
				t.Fatal(err)
			}
			def, err := compiler.Compile(&wf, 0)
			if err != nil {
				t.Fatal(err)
			}
			run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/ns/" + tt.name, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: *def})
			if err != nil {
				t.Fatal(err)
			}
			opened := func(text string) (int, map[string]any) {
				for i, o := range fake.Opens() {
					if parts, _ := o["parts"].([]map[string]any); len(parts) > 0 && parts[0]["text"] == text {
						return i, o
					}
				}
				return -1, nil
			}
			waitFor(t, 30*time.Second, "the held stage to start", func() bool { i, _ := opened("hold " + tt.name); return i >= 0 })
			first, _ := opened("coder " + tt.name + " 1")
			session := fmt.Sprintf("ctx-%d", first)
			if tt.gone {
				fake.DeleteSession(session)
			}
			released.Store(tt.name, true)
			var res engine.RunResult
			err = run.Get(ctx, &res)
			if engine.ErrorType(err) != tt.wantErr {
				t.Fatalf("%s: err = %v, want type %q", tt.name, err, tt.wantErr)
			}
			if err != nil {
				continue
			}
			_, second := opened("coder " + tt.name + " 2")
			if sent := second["contextId"] == session; sent != tt.continued || res.Output["continued"] != tt.continued {
				t.Errorf("%s: the second visit sent on %v with output %v, want continued %v in %s", tt.name, second["contextId"], res.Output, tt.continued, session)
			}
		}
	})

	t.Run("a failed run logs one ERROR line that names its step", func(t *testing.T) {
		run := start(t, "fail", 1)
		if err := run.Get(ctx, nil); err == nil || ctx.Err() != nil {
			t.Fatalf("run.Get = %v, want the run to fail", err)
		}
		var lines []map[string]any
		waitFor(t, 30*time.Second, "the worker to log run failed", func() bool {
			data, err := os.ReadFile(worker.log)
			if err != nil {
				t.Fatal(err)
			}
			lines = nil
			for raw := range bytes.SplitSeq(data, []byte("\n")) {
				var line map[string]any
				if json.Unmarshal(raw, &line) == nil && line["msg"] == "run failed" && line["workflow"] == "fail" {
					lines = append(lines, line)
				}
			}
			return len(lines) > 0
		})
		if len(lines) != 1 {
			t.Fatalf("the worker logged run failed %d times: %v", len(lines), lines)
		}
		line := lines[0]
		if line["level"] != "ERROR" || line["WorkflowID"] != run.GetID() {
			t.Errorf("the line is %v, want level ERROR and WorkflowID %s", line, run.GetID())
		}
		if msg, _ := line["error"].(string); !strings.Contains(msg, "step a failed") || !strings.Contains(msg, "TASK_STATE_FAILED") {
			t.Errorf("error = %q, want it to name step a and the task's state", msg)
		}
		counted(t, "kw_steps_total", map[string]string{"namespace": "ns", "workflow": "fail", "step": "a", "kind": "agent", "status": "failed"})
		counted(t, "kw_runs_total", map[string]string{"namespace": "ns", "workflow": "fail", "status": "failed"})
	})
}
