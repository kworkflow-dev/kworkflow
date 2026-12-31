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

	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// TestAskingAtAPlanApprovalKeepsTheApproval runs the engine and the inbox in-process on real Temporal, with the fake
// agent. In the first run, alice asks a question at the approval of a plan. The approval opens again under the same task
// ID, with the same text, and her click counts for it. In the second run, her message changes the plan. The run
// keeps both versions, which GET /v1/runs/{namespace}/{id}/documents reads, the approval of the old version is over,
// and the coder works from the version that she approved under the new task ID.
func TestAskingAtAPlanApprovalKeepsTheApproval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	tc := dial(t)
	if err := engine.RegisterSearchAttributes(ctx, tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	fake := withFake(t, tc, nil)
	fake.PlanText = func(text string) []fakea2a.Stage {
		reply := `{"plan": "Step one."}`
		switch {
		case strings.Contains(text, "safe on a Friday"):
			reply = `{"answer": "Yes, it only adds a policy."}`
		case strings.Contains(text, "change it"):
			reply = `{"answer": "Done.", "plan": "Step two."}`
		case strings.HasPrefix(text, "Code"):
			reply = "done"
		}
		return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: reply}}
	}
	mux := http.NewServeMux()
	(&inbox.Inbox{Temporal: tc, Logger: slog.New(slog.DiscardHandler), Tokens: inbox.Tokens{"alice": {User: "alice"}}, SigningKey: inboxkey.Key}).Routes(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	alice := inboxClient{t, srv.URL, "alice"}

	suffix := fmt.Sprint(time.Now().UnixNano())
	start := func(name string) (id string) {
		t.Helper()
		p := ir.Policy{Users: []string{"alice"}}
		plan := ir.Step{Name: "plan", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour,
			Agent:    &ir.AgentStep{Agent: "agent", Message: "Plan it.", Policy: &p},
			Document: &ir.Document{Name: "Plan", Text: "${{ steps.plan.output.data.?plan.orValue('') }}", Read: true}}
		ok := ir.Step{Name: "ok", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour, Approval: &ir.ApprovalStep{Policy: p, Title: "Go ahead?"}}
		code := ir.Step{Name: "code", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour,
			Agent: &ir.AgentStep{Agent: "agent", Message: "Code ${{ steps.plan.document.text }}", Policy: &p}}
		id = "run/ns/" + name
		_, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{
			Definition: ir.Definition{Version: ir.GraphVersion, Namespace: "ns", Name: name, Digest: "sha256:" + name, Start: "plan", MessagesTo: []string{"plan", "code"},
				Stages: []ir.Stage{
					{Step: plan, MaxVisits: 3, Next: []ir.Transition{{To: "ok"}}},
					{Step: ok, MaxVisits: 3, Next: []ir.Transition{{When: "steps.ok.output.approved", To: "code"}, {To: ir.End}}},
					{Step: code, MaxVisits: 1, Next: []ir.Transition{{To: ir.End}}},
				}},
			Initiator: "alice", InitiatorSystem: engine.SystemInbox,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	// open is the approval's task once it has a createdAt after since.
	open := func(name string, since time.Time) inbox.TaskItem {
		t.Helper()
		var found inbox.TaskItem
		waitFor(t, time.Minute, "the approval of "+name, func() bool {
			for _, task := range alice.Tasks() {
				if task.Workflow == name && task.CreatedAt.After(since) {
					found = task
					return true
				}
			}
			return false
		})
		return found
	}
	finish := func(id string) {
		t.Helper()
		if err := tc.GetWorkflow(ctx, id, "").Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	coder := func() (text string) {
		for _, o := range fake.Opens() {
			if m := o["parts"].([]map[string]any)[0]["text"].(string); strings.HasPrefix(m, "Code") {
				text = strings.SplitN(m, "\n", 2)[0]
			}
		}
		return text
	}

	t.Run("a question", func(t *testing.T) {
		name := "ask-" + suffix
		id := start(name)
		first := open(name, time.Time{})
		if first.Body != "Step one." || first.Document == nil || first.Document.Version != 1 {
			t.Fatalf("the approval is %+v, want the first version of the plan", first)
		}
		if status, body := alice.Message(id, "is it safe on a Friday?"); status >= 300 {
			t.Fatalf("send the message: %d %s", status, body)
		}
		again := open(name, first.CreatedAt)
		if again.ID != first.ID || again.Body != first.Body || again.Document.Version != 1 {
			t.Errorf("after the answer the approval is %+v, want the same ID, text and version as %+v", again, first)
		}
		if run, _ := alice.Run(id); len(run.Documents) != 1 || run.Documents[0].Version != 1 {
			t.Errorf("the run's documents are %+v, want version 1 only", run.Documents)
		}
		if status, body := alice.Respond(first.ID, map[string]any{"approved": true}); status != http.StatusOK {
			t.Fatalf("approve: %d %s", status, body)
		}
		finish(id)
		if got := coder(); got != "Code Step one." {
			t.Errorf("the coder got %q, want the plan that alice approved", got)
		}
	})

	t.Run("a change", func(t *testing.T) {
		name := "change-" + suffix
		id := start(name)
		first := open(name, time.Time{})
		if status, body := alice.Message(id, "change it"); status >= 300 {
			t.Fatalf("send the message: %d %s", status, body)
		}
		changed := open(name, first.CreatedAt)
		if changed.ID == first.ID || changed.Body != "Step two." || changed.Document.Version != 2 {
			t.Fatalf("the approval is %+v, want a new ID for version 2 of the plan", changed)
		}
		if status, body := alice.Respond(first.ID, map[string]any{"approved": true}); status != http.StatusConflict {
			t.Errorf("a click on the old approval got %d %s, want 409", status, body)
		}
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/runs/ns/"+name+"/documents", nil)
		req.Header.Set("Authorization", "Bearer alice")
		status, body := do(t, req)
		var docs struct{ Documents []engine.RunDocument }
		if err := json.Unmarshal([]byte(body), &docs); err != nil || status != http.StatusOK || len(docs.Documents) != 1 || len(docs.Documents[0].Versions) != 2 ||
			docs.Documents[0].Versions[0].Text != "Step one." || docs.Documents[0].Versions[1].Text != "Step two." {
			t.Fatalf("the documents are %d %s, want both versions of the plan", status, body)
		}
		if status, body := alice.Respond(changed.ID, map[string]any{"approved": true}); status != http.StatusOK {
			t.Fatalf("approve: %d %s", status, body)
		}
		finish(id)
		if got := coder(); got != "Code Step two." {
			t.Errorf("the coder got %q, want the plan that alice approved", got)
		}
	})
}
