//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// TestReviewLoopThroughTheBinaries runs examples/review-loop's stages, without its CI wait,
// through the worker and server binaries against the fake gateway. Review findings and a
// rejection in the inbox each send the run back to implement, which continues one kagent
// session, and implement's visit cap routes to stuck. It runs in a Temporal namespace of
// its own.
func TestReviewLoopThroughTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	ns, tc := temporalNamespace(t, ctx, "kw-e2e-review-loop-")

	// Each opening's first line is "<stage> <workflow> <visit>". implement replies with
	// commit c<visit>. review finds something on its first visit in rework, and on every
	// visit in stuck.
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	fake.PlanText = func(text string) []fakea2a.Stage {
		var stage, workflow string
		var visit int
		if _, err := fmt.Sscanf(text, "%s %s %d", &stage, &workflow, &visit); err != nil {
			return []fakea2a.Stage{{State: string(kagent.StateFailed)}}
		}
		reply := fmt.Sprintf(`{"sha": "c%d"}`, visit)
		if stage == "review" {
			reply = `{"findings": []}`
			if workflow == "stuck" || visit == 1 {
				reply = `{"findings": ["add a test"]}`
			}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: reply}}
	}

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	logs := t.ArtifactDir()
	temporal := "TEMPORAL_NAMESPACE=" + ns
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "review-loop-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", fake.URL}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "review-loop-server.log"), env: []string{temporal, "KUBECONFIG=" + noCluster(t)},
		args: []string{"--inbox-tokens", tokensFile}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}
	alice := inboxClient{t, "http://" + server.addr("http"), aliceToken}

	start := func(t *testing.T, name string) client.WorkflowRun {
		t.Helper()
		var wf v1alpha1.Workflow
		if err := yaml.Unmarshal([]byte(`
metadata: {name: `+name+`, namespace: ns}
spec:
  humanPolicies:
    maintainers: {users: [alice]}
  start: implement
  stages:
    implement:
      agent:
        agentRef: {name: coder}
        message: implement `+name+` ${{ steps.implement.visits }}
        data:
          feedback: >-
            ${{ steps.implement.visits == 1 ? '' :
            has(steps.review.output.data.findings) && size(steps.review.output.data.findings) > 0 ? steps.review.output.text :
            steps.approve.output.reason }}
        continueFrom: implement
      maxVisits: 5
      next:
        - when: steps.implement.visits >= 5
          to: stuck
        - to: review
    review:
      agent:
        agentRef: {name: reviewer}
        message: review `+name+` ${{ steps.review.visits }}
      next:
        - when: has(steps.review.output.data.findings) && size(steps.review.output.data.findings) > 0
          to: implement
        - to: approve
    approve:
      approval:
        policy: maintainers
        title: Merge `+name+` visit ${{ steps.approve.visits }}?
        onReject: continue
      next:
        - when: steps.approve.output.approved
          to: end
        - to: implement
    stuck:
      approval:
        policy: maintainers
        title: Take over `+name+`?
      next:
        - to: end
`), &wf); err != nil {
			t.Fatal(err)
		}
		def, err := compiler.Compile(&wf, 0)
		if err != nil {
			t.Fatal(err)
		}
		run, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/ns/" + name, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: *def})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	// A decided task stays listed until its workflow closes, so the task is found by title.
	decide := func(t *testing.T, title string, decision map[string]any) {
		t.Helper()
		var id string
		waitFor(t, time.Minute, "the task "+title, func() bool {
			for _, task := range alice.Tasks() {
				if task.Kind == engine.KindApproval && task.Title == title {
					id = task.ID
					return true
				}
			}
			return false
		})
		if status, body := alice.Respond(id, decision); status != http.StatusOK {
			t.Fatalf("respond to %s: %d %s", title, status, body)
		}
	}
	// opens is each task the fake opened for a workflow's stage, in order.
	opens := func(stage, workflow string) []map[string]any {
		var out []map[string]any
		for _, o := range fake.Opens() {
			if parts, _ := o["parts"].([]map[string]any); len(parts) > 0 && strings.HasPrefix(parts[0]["text"].(string), stage+" "+workflow+" ") {
				out = append(out, o)
			}
		}
		return out
	}
	finish := func(t *testing.T, run client.WorkflowRun) *engine.RunResult {
		t.Helper()
		var res engine.RunResult
		if err := run.Get(ctx, &res); err != nil {
			t.Fatal(err)
		}
		return &res
	}

	t.Run("findings and a rejection each send the run back to implement, which continues its session", func(t *testing.T) {
		const reason = "add a changelog entry"
		run := start(t, "rework")
		decide(t, "Merge rework visit 1?", map[string]any{"approved": false, "reason": reason})
		decide(t, "Merge rework visit 2?", map[string]any{"approved": true})
		res := finish(t, run)

		if got, want := visits(res), map[string]int{"implement": 3, "review": 3, "approve": 2}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		want := []string{"review", "implement", "review", "approve", "implement", "review", "approve", "end"}
		if got := transitions(t, ctx, tc, run.GetID()); !slices.Equal(got, want) {
			t.Errorf("history records transitions %v, want %v", got, want)
		}
		implement := opens("implement", "rework")
		if len(implement) != 3 {
			t.Fatalf("implement opened %d tasks, want 3", len(implement))
		}
		if session := implement[0]["contextId"]; session != "" {
			t.Errorf("implement's first visit sent on session %v, want a new one", session)
		}
		// The fake names each new session after the index of the task that opened it.
		first := fmt.Sprintf("ctx-%d", slices.IndexFunc(fake.Opens(), func(o map[string]any) bool { return o["messageId"] == implement[0]["messageId"] }))
		for i, o := range implement[1:] {
			if o["contextId"] != first {
				t.Errorf("implement's visit %d sent on session %v, want the first visit's %s", i+2, o["contextId"], first)
			}
		}
		if out := res.Steps["implement"].Output; out["continued"] != true || out["contextId"] != first {
			t.Errorf("implement's output = %v, want continued in %s", out, first)
		}
		if text := implement[1]["parts"].([]map[string]any)[0]["text"].(string); !strings.Contains(text, "add a test") {
			t.Errorf("implement's second visit sent %q, want the review's findings", text)
		}
		if text := implement[2]["parts"].([]map[string]any)[0]["text"].(string); !strings.Contains(text, reason) {
			t.Errorf("implement's third visit sent %q, want the rejection's reason %q", text, reason)
		}
		recordHistory(t, ctx, tc, run.GetID(), "workflow_run_review_loop_v1")
	})

	t.Run("implement's fifth visit goes to stuck", func(t *testing.T) {
		run := start(t, "stuck")
		decide(t, "Take over stuck?", map[string]any{"approved": true})
		res := finish(t, run)
		if got, want := visits(res), map[string]int{"implement": 5, "review": 4, "stuck": 1}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		if got := transitions(t, ctx, tc, run.GetID()); len(got) < 2 || !slices.Equal(got[len(got)-2:], []string{"stuck", "end"}) {
			t.Errorf("history records transitions %v, want them to end with stuck, end", got)
		}
	})
}

// visits is each stage's visit count in a run's result. A stage that never ran isn't in it.
func visits(res *engine.RunResult) map[string]int {
	out := map[string]int{}
	for name, sr := range res.Steps {
		if sr.Visits > 0 {
			out[name] = sr.Visits
		}
	}
	return out
}

// transitions is the stage each transition of a run chose, read from the results of the
// local activities its history records.
func transitions(t *testing.T, ctx context.Context, tc client.Client, id string) []string {
	t.Helper()
	var out []string
	iter := tc.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		result, ok := event.GetMarkerRecordedEventAttributes().GetDetails()["result"]
		if !ok {
			continue
		}
		var next struct{ To string }
		if converter.GetDefaultDataConverter().FromPayloads(result, &next) == nil && next.To != "" {
			out = append(out, next.To)
		}
	}
	return out
}
