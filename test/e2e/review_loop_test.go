//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/gateway"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
)

// TestReviewLoopThroughTheBinaries applies examples/review-loop as it is to a Kubernetes
// API server and drives it through the server and worker binaries, against the fake
// gateway. Signed GitHub deliveries start each run and report its CI workflow. A failed or
// timed-out CI run, review changes and a rejection in the inbox each send the run back to
// implement, which continues one kagent session. Implement's visit cap, an unreadable review
// and any other CI conclusion each route to stuck. A message sent to the run in the inbox
// reaches implement's next visit, and one sent at the merge approval goes to the reviewer,
// whose answer the next approval shows. One sent while the coder works gives it another turn, and
// the run goes on with that turn's commit. A question of the coder goes to a maintainer before the
// first review, and to the reviewer after it. A maintainer cancels a run through the inbox, which then
// says how many messages no agent step read. A bridge signed in with its ServiceAccount token answers
// a gate for a maintainer. It runs in a Temporal namespace of its own.
func TestReviewLoopThroughTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, "kw-e2e-review-loop-")

	src, err := os.ReadFile("../../examples/review-loop/workflow.yaml")
	if err != nil {
		t.Fatal(err)
	}
	objects := []ctrlclient.Object{
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: sharedWith(metav1.ObjectMeta{Namespace: testNS, Name: "github-hook"}, "github"), StringData: map[string]string{"current": webhookKey}},
		&corev1.ServiceAccount{Namespace: testNS, Name: "slack-bridge"},
		&v1alpha1.Person{Namespace: testNS, Name: "alice", Spec: v1alpha1.PersonSpec{User: "alice"}},
		&rbacv1.ClusterRole{Name: "slack-bridge-impersonator", Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"people"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"alice"},
		}}},
		&rbacv1.ClusterRoleBinding{Name: "slack-bridge-impersonator",
			RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "slack-bridge-impersonator"},
			Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: "slack-bridge", Namespace: testNS}}},
	}
	for doc := range bytes.SplitSeq(src, []byte("\n---\n")) {
		var obj ctrlclient.Object
		switch {
		case bytes.Contains(doc, []byte("\nkind: EventSource\n")):
			obj = &v1alpha1.EventSource{}
		case bytes.Contains(doc, []byte("\nkind: Workflow\n")):
			obj = &v1alpha1.Workflow{}
		default:
			obj = &v1alpha1.WorkflowTrigger{}
		}
		if err := yaml.UnmarshalStrict(doc, obj); err != nil {
			t.Fatal(err)
		}
		if obj.GetNamespace() != testNS {
			t.Fatalf("%s is in namespace %q, want %q", obj.GetName(), obj.GetNamespace(), testNS)
		}
		objects = append(objects, obj)
	}
	// The example says what a run is about in its title, so another Workflow has the agent say it.
	about := &v1alpha1.Workflow{Namespace: testNS, Name: "about"}
	if err := yaml.UnmarshalStrict([]byte(`
humanPolicies: {maintainers: {users: [alice]}}
allowedStarters: {policies: [maintainers]}
conversation:
  about: "${{ steps.read.output.data.summary }}\n\n[View the issue](https://github.com/o/r/issues/${{ input.issue }})"
steps:
  - name: read
    agent: {agentRef: {name: coder}, message: "Read issue ${{ input.issue }}."}
  - name: approve
    approval: {policy: maintainers, title: "Fix it?"}
`), &about.Spec); err != nil {
		t.Fatal(err)
	}
	objects = append(objects, about)
	apply(t, ctx, kube, objects...)

	// coder replies with sha(issue, visit). reviewer's verdict depends on the issue: on
	// issues 1 and 4 it asks for changes on visit 2's commit only, on issue 2 always, and on
	// issue 3 it never gives a verdict.
	var mu sync.Mutex
	implemented := map[int]int{}
	var interrupted, asked atomic.Bool
	fake := fakea2a.New(nil)
	t.Cleanup(fake.Close)
	fake.PlanText = func(text string) []fakea2a.Stage {
		var issue int
		reply := ""
		if strings.HasPrefix(text, "Fix issue 9 ") {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: interrupted.Load}, {State: string(kagent.StateCompleted), Text: fmt.Sprintf(`{"sha": %q}`, sha(9, 1))}}
		}
		if strings.HasPrefix(text, "Fix issue 10 ") {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: asked.Load}, {State: string(kagent.StateCompleted), Text: fmt.Sprintf(`{"sha": %q}`, sha(10, 1))}}
		}
		if strings.Contains(text, "People sent you the messages") && strings.Contains(text, "what are you doing?") {
			reply = `{"answer": "I fixed it."}`
		} else if strings.HasPrefix(text, "People sent you the messages") {
			reply = fmt.Sprintf(`{"sha": %q, "answer": "I use the helper now."}`, sha(9, 2))
		} else if _, err := fmt.Sscanf(text, "Fix issue %d", &issue); err == nil {
			mu.Lock()
			implemented[issue]++
			visit := implemented[issue]
			reply = fmt.Sprintf(`{"sha": %q}`, sha(issue, visit))
			mu.Unlock()
			if issue == 21 {
				return []fakea2a.Stage{{State: string(kagent.StateInputRequired), Request: fakea2a.AskUser(fmt.Sprint("ask-", visit), "Which test?", "a new one", "the old one")},
					{State: string(kagent.StateCompleted), Text: reply}}
			}
		} else if strings.HasPrefix(text, "Review commit ") {
			reply = `{"verdict": "approve", "findings": []}`
			switch {
			case strings.Contains(text, sha(1, 2)), strings.Contains(text, sha(4, 2)), strings.Contains(text, sha(21, 1)), strings.Contains(text, "for issue 2."):
				reply = `{"verdict": "changes", "findings": ["add a test"]}`
			case strings.Contains(text, "is it safe?"):
				reply = "The review is posted on issue 7 (comment 41). Here is the reply:\n\n" + `{"verdict": "approve", "findings": [], "answer": "It *only* adds a test.\n\n1. a.go"}`
			case strings.Contains(text, "for issue 3."):
				reply = `{"findings": []}`
			}
		} else if strings.HasPrefix(text, "Read issue 12.") {
			reply = `{"summary": "The login page is blank."}`
		} else if strings.HasPrefix(text, "A later step of this") {
			reply = `{"answer": "a new one"}`
		} else if strings.Contains(text, `"text":"what are you doing?"`) && strings.Contains(text, `"now":{"step":"Write the fix","state":"under way`) {
			reply = "The coder writes the fix."
		} else {
			return []fakea2a.Stage{{State: string(kagent.StateFailed)}}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: reply}}
	}

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	temporal := "TEMPORAL_NAMESPACE=" + ns
	worker, server := startPair(t, bin, "review-loop",
		procSpec{[]string{temporal}, []string{"--kagent-url", fake.URL}},
		procSpec{[]string{temporal, "KUBECONFIG=" + kubeconfig}, []string{"--inbox-tokens", tokensFile, "--inbox-token-audience", "kworkflow-inbox"}})
	worker.addr("metrics")
	serverURL := "http://" + server.addr("http")
	alice := inboxClient{t, serverURL, aliceToken}
	// bridge answers for alice, as a Slack bridge does for the person who clicked.
	bridgeToken := serviceAccountToken(t, ctx, kube, testNS, "slack-bridge", "kworkflow-inbox")
	bridge := func(id string, decision map[string]any) (int, string) {
		t.Helper()
		withID := maps.Clone(decision)
		withID["id"] = id
		data, _ := json.Marshal(withID)
		req, _ := http.NewRequest(http.MethodPost, serverURL+"/v1/tasks/respond", bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer "+bridgeToken)
		req.Header.Set("Impersonate-User", "alice")
		status, body := do(t, req)
		var d engine.Decision
		if status == http.StatusOK && (json.Unmarshal([]byte(body), &d) != nil || d.Responder != "alice" || d.Via != "system:serviceaccount:"+testNS+":slack-bridge") {
			t.Errorf("a bridge's decision = %s, want alice's via the bridge", body)
		}
		return status, body
	}

	deliver := func(t *testing.T, event, body string) gateway.Result {
		t.Helper()
		req := signedWebhook(t, serverURL+"/hooks/"+testNS+"/github", fmt.Sprint(event, "-", time.Now().UnixNano()), body)
		req.Header.Set("X-GitHub-Event", event)
		status, resp := do(t, req)
		var res gateway.Result
		if err := json.Unmarshal([]byte(resp), &res); err != nil || status != http.StatusAccepted {
			t.Fatalf("a %s delivery: %d %s, want 202", event, status, resp)
		}
		return res
	}
	// labelled starts a run for the issue, through the example's trigger.
	labelled := func(t *testing.T, issue int) client.WorkflowRun {
		t.Helper()
		targets := deliver(t, "issues", fmt.Sprintf(`{"action":"labeled","label":{"name":"kworkflow"},`+
			`"issue":{"number":%d,"title":"Issue %d"},"repository":{"full_name":"o/r"},"sender":{"login":"bob"}}`, issue, issue)).Targets
		if len(targets) != 1 {
			t.Fatalf("labelling issue %d started %v, want one run", issue, targets)
		}
		waitFor(t, 30*time.Second, targets[0]+" to start", func() bool {
			_, err := tc.DescribeWorkflow(ctx, targets[0], "")
			return err == nil
		})
		return tc.GetWorkflow(ctx, targets[0], "")
	}
	// ci reports a GitHub Actions workflow run on a commit. GitHub sends the actions
	// requested and in_progress with a null conclusion before completed.
	ci := func(t *testing.T, name, commit, action string, conclusion any) {
		t.Helper()
		body, _ := json.Marshal(map[string]any{
			"action":   action,
			"workflow": map[string]any{"name": name},
			"workflow_run": map[string]any{"name": name, "head_sha": commit, "conclusion": conclusion,
				"html_url": runURL(commit), "pull_requests": []any{map[string]any{"number": 41}}},
			"repository": map[string]any{"full_name": "o/r"},
		})
		deliver(t, "workflow_run", string(body))
	}
	decideAs := func(t *testing.T, respond func(string, map[string]any) (int, string), title string, decision map[string]any) {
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
		if status, body := respond(id, decision); status != http.StatusOK {
			t.Fatalf("respond to %s: %d %s", title, status, body)
		}
	}
	decide := func(t *testing.T, title string, decision map[string]any) {
		t.Helper()
		decideAs(t, alice.Respond, title, decision)
	}
	// opens is each task the fake opened whose text starts with prefix, in order.
	opens := func(prefix string) []map[string]any {
		var out []map[string]any
		for _, o := range fake.Opens() {
			if parts, _ := o["parts"].([]map[string]any); len(parts) > 0 && strings.HasPrefix(parts[0]["text"].(string), prefix) {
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

	t.Run("a failed CI run, review changes and a rejection each send the run back to implement, which continues its session", func(t *testing.T) {
		const reason = "add a changelog entry"
		run := labelled(t, 1)
		// The inbox shows the run waiting for CI after implement's first visit.
		waitFor(t, 30*time.Second, "the run to wait in ci", func() bool {
			v, status := alice.Run(run.GetID())
			return status == http.StatusOK && v.Status == "Running" && slices.Equal(checklist(v),
				[]string{"implement succeeded 1", "ci running 1", "review pending 0", "approve pending 0", "stuck pending 0 unlisted"})
		})
		// Another workflow passes first, so only the named CI workflow's failure sends the run back.
		ci(t, "Lint", sha(1, 1), "completed", "success")
		ci(t, "YOUR-CI-WORKFLOW", sha(1, 1), "completed", "failure")
		ci(t, "YOUR-CI-WORKFLOW", sha(1, 2), "completed", "skipped")
		ci(t, "YOUR-CI-WORKFLOW", sha(1, 3), "completed", "success")
		ci(t, "YOUR-CI-WORKFLOW", sha(1, 4), "completed", "success")
		decide(t, "Merge the fix for issue 1 at "+sha(1, 3)+"?", map[string]any{"approved": false, "reason": reason})
		decideAs(t, bridge, "Merge the fix for issue 1 at "+sha(1, 4)+"?", map[string]any{"approved": true})
		res := finish(t, run)

		if got, want := visits(res), map[string]int{"implement": 4, "ci": 4, "review": 3, "approve": 2}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		want := []string{"ci", "implement", "ci", "review", "implement", "ci", "review", "approve", "implement", "ci", "review", "approve", "end"}
		if got := transitions(t, ctx, tc, run.GetID()); !slices.Equal(got, want) {
			t.Errorf("history records transitions %v, want %v", got, want)
		}
		if got, want := res.Output, map[string]any{"sha": sha(1, 4), "approved": true}; !maps.Equal(got, want) {
			t.Errorf("output = %v, want %v", got, want)
		}
		implement := opens("Fix issue 1 ")
		if len(implement) != 4 {
			t.Fatalf("implement opened %d tasks, want 4", len(implement))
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
		for i, feedback := range []string{"CI run " + runURL(sha(1, 1)) + " concluded failure on " + sha(1, 1) + ".", "add a test", reason} {
			if text := implement[i+1]["parts"].([]map[string]any)[0]["text"].(string); !strings.Contains(text, feedback) {
				t.Errorf("implement's visit %d sent %q, want the feedback %q", i+2, text, feedback)
			}
		}
		v, status := alice.Run(run.GetID())
		if want := []string{"implement succeeded 4", "ci succeeded 4", "review succeeded 3", "approve succeeded 2", "stuck pending 0 unlisted"}; status != http.StatusOK || v.Status != "Completed" || !slices.Equal(checklist(v), want) {
			t.Errorf("the inbox shows the finished run as %d %+v, want its steps %v", status, v, want)
		}
		if back := v.Steps[0].Back; back == nil || *back != (engine.Return{From: "approve", Visit: "approve/1", Status: engine.StatusRejected}) {
			t.Errorf("implement ran again after %+v, want the rejected approve without its reason", back)
		}
		reports := []string{v.Steps[0].Report, v.Steps[1].Report, v.Steps[2].Report}
		if want := []string{"Commit " + sha(1, 4)[:7], "CI passed.", "Nothing to change."}; !slices.Equal(reports, want) {
			t.Errorf("the stages report %q, want %q", reports, want)
		}
		if want := (ir.Result{Text: "Issue #1: the fix is approved. Merge its pull request to finish.", Quote: "review", Links: []ir.Link{
			{Text: "View the pull request", URL: "https://github.com/o/r/pull/41"}, {Text: "View the branch", URL: "https://github.com/o/r/tree/kw/issue-1"}}}); !reflect.DeepEqual(v.Result, &want) {
			t.Errorf("the run leaves %+v, want %+v", v.Result, want)
		}
		recordHistory(t, ctx, tc, run.GetID(), "workflow_run_review_loop_v1")
	})

	t.Run("implement's sixth visit does no work and goes to stuck", func(t *testing.T) {
		run := labelled(t, 2)
		for visit := 1; visit <= 5; visit++ {
			ci(t, "YOUR-CI-WORKFLOW", sha(2, visit), "completed", "success")
		}
		decide(t, "Issue 2 isn't ready after 5 rounds. Take it over?", map[string]any{"approved": true})
		res := finish(t, run)
		if got, want := visits(res), map[string]int{"implement": 6, "ci": 5, "review": 5, "stuck": 1}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		if n := len(opens("Fix issue 2 ")); n != 5 {
			t.Errorf("implement opened %d tasks, want 5", n)
		}
		if got, want := res.Output, map[string]any{"sha": sha(2, 5), "approved": false}; !maps.Equal(got, want) {
			t.Errorf("output = %v, want %v", got, want)
		}
	})

	t.Run("a reviewer without a verdict is asked again, and then the run goes to stuck", func(t *testing.T) {
		run := labelled(t, 3)
		ci(t, "YOUR-CI-WORKFLOW", sha(3, 1), "completed", "success")
		// The inbox shows the run in stuck, waiting on the maintainers' task.
		waitFor(t, time.Minute, "the run to wait on stuck's task", func() bool {
			v, status := alice.Run(run.GetID())
			return status == http.StatusOK && current(v) == "stuck" && len(v.Tasks) == 1 &&
				v.Tasks[0].Title == "Issue 3 has a review reply that couldn't be read. Take it over?"
		})
		decide(t, "Issue 3 has a review reply that couldn't be read. Take it over?", map[string]any{"approved": true})
		res := finish(t, run)
		if got, want := visits(res), map[string]int{"implement": 1, "ci": 1, "review": 2, "stuck": 1}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		if got, want := res.Output, map[string]any{"sha": sha(3, 1), "approved": false}; !maps.Equal(got, want) {
			t.Errorf("output = %v, want %v", got, want)
		}
	})

	t.Run("each CI conclusion goes to review, back to implement or to stuck, and only a completed run ends the wait", func(t *testing.T) {
		run := labelled(t, 4)
		ci(t, "YOUR-CI-WORKFLOW", sha(4, 1), "requested", nil)
		ci(t, "YOUR-CI-WORKFLOW", sha(4, 1), "in_progress", nil)
		ci(t, "YOUR-CI-WORKFLOW", sha(4, 1), "completed", "timed_out")
		ci(t, "YOUR-CI-WORKFLOW", sha(4, 2), "completed", "neutral")
		ci(t, "YOUR-CI-WORKFLOW", sha(4, 3), "completed", "failure")
		ci(t, "YOUR-CI-WORKFLOW", sha(4, 4), "completed", "failure")
		ci(t, "YOUR-CI-WORKFLOW", sha(4, 5), "completed", "cancelled")
		// The run reaches stuck on implement's fifth visit, below the cap, so the title names the conclusion.
		decide(t, "Issue 4 has a CI run that concluded cancelled. Take it over?", map[string]any{"approved": true})
		res := finish(t, run)

		want := []string{"ci", "implement", "ci", "review", "implement", "ci", "implement", "ci", "implement", "ci", "stuck", "end"}
		if got := transitions(t, ctx, tc, run.GetID()); !slices.Equal(got, want) {
			t.Errorf("history records transitions %v, want %v", got, want)
		}
		if got, want := res.Output, map[string]any{"sha": sha(4, 5), "approved": false}; !maps.Equal(got, want) {
			t.Errorf("output = %v, want %v", got, want)
		}
		feedback := "CI run " + runURL(sha(4, 1)) + " concluded timed_out on " + sha(4, 1) + "."
		if implement := opens("Fix issue 4 "); len(implement) < 2 || !strings.Contains(implement[1]["parts"].([]map[string]any)[0]["text"].(string), feedback) {
			t.Errorf("implement's second visit didn't send the feedback %q", feedback)
		}
	})

	t.Run("a message sent while the run waits in ci goes to the coder at once, and ci waits for its new commit", func(t *testing.T) {
		const message = "use the existing helper in pkg/foo"
		run := labelled(t, 5)
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), "", "test over") })
		waitFor(t, 30*time.Second, "the run to wait in ci", func() bool {
			v, status := alice.Run(run.GetID())
			return status == http.StatusOK && current(v) == "ci"
		})
		if status, body := alice.Message(run.GetID(), message); status != http.StatusAccepted {
			t.Fatalf("send a message: %d %s, want 202", status, body)
		}
		waitFor(t, time.Minute, "implement's second visit", func() bool { return len(opens("Fix issue 5 ")) == 2 })
		implement := opens("Fix issue 5 ")
		text := func(i int) string { return implement[i]["parts"].([]map[string]any)[0]["text"].(string) }
		if strings.Contains(text(0), message) {
			t.Errorf("implement's first visit, before the message, sent %q", text(0))
		}
		if !strings.Contains(text(1), `"from": "alice"`) || !strings.Contains(text(1), `"text": "`+message+`"`) {
			t.Errorf("implement's second visit sent %q, want alice's message in its data", text(1))
		}
		ci(t, "YOUR-CI-WORKFLOW", sha(5, 2), "completed", "success")
		decide(t, "Merge the fix for issue 5 at "+sha(5, 2)+"?", map[string]any{"approved": true})
		if got, want := visits(finish(t, run)), map[string]int{"implement": 2, "ci": 2, "review": 1, "approve": 1}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
	})

	t.Run("a message sent while the coder works gives it another turn, and ci waits for that turn's commit", func(t *testing.T) {
		run := labelled(t, 9)
		waitFor(t, 30*time.Second, "the coder to work", func() bool {
			v, status := alice.Run(run.GetID())
			return status == http.StatusOK && v.Current() != nil && v.Current().Agents == 1 && v.Current().TakesMessages
		})
		if status, body := alice.Message(run.GetID(), "use the helper instead"); status != http.StatusAccepted {
			t.Fatalf("send a message: %d %s, want 202", status, body)
		}
		interrupted.Store(true)
		ci(t, "YOUR-CI-WORKFLOW", sha(9, 2), "completed", "success")
		decide(t, "Merge the fix for issue 9 at "+sha(9, 2)+"?", map[string]any{"approved": true})
		if got, want := visits(finish(t, run)), map[string]int{"implement": 1, "ci": 1, "review": 1, "approve": 1}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		if v, _ := alice.Run(run.GetID()); len(v.MessageReports) != 1 || v.MessageReports[0].Report != "I use the helper now." {
			t.Errorf("the run reports %+v to alice, want the coder's answer", v.MessageReports)
		}
		turns := opens("People sent you the messages")
		if len(turns) != 1 || turns[0]["contextId"] == "" || !strings.Contains(turns[0]["parts"].([]map[string]any)[0]["text"].(string), `"text": "use the helper instead"`) {
			t.Errorf("the coder got %v, want one more turn in its session with the message", turns)
		}
	})

	t.Run("the coder's question goes to a maintainer before the first review, and to the reviewer after it", func(t *testing.T) {
		run := labelled(t, 21)
		var question string
		waitFor(t, 30*time.Second, "alice's question", func() bool {
			for _, task := range alice.Tasks() {
				if task.Kind == engine.KindQuestion {
					question = task.ID
				}
			}
			return question != ""
		})
		if status, body := alice.Respond(question, map[string]any{"answers": [][]string{{"the old one"}}}); status != http.StatusOK {
			t.Fatalf("answer the coder: %d %s", status, body)
		}
		ci(t, "YOUR-CI-WORKFLOW", sha(21, 1), "completed", "success")
		ci(t, "YOUR-CI-WORKFLOW", sha(21, 2), "completed", "success")
		decide(t, "Merge the fix for issue 21 at "+sha(21, 2)+"?", map[string]any{"approved": true})
		if got, want := visits(finish(t, run)), map[string]int{"implement": 2, "ci": 2, "review": 2, "approve": 1}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		var got []string
		for _, a := range fake.Answers() {
			got = append(got, fmt.Sprint(a.Payload["answers"]))
		}
		if len(got) != 2 || !strings.Contains(got[0], "the old one") || !strings.Contains(got[1], `The step "Review the fix" answered this, not a person: a new one`) {
			t.Errorf("the coder got %q, want alice's answer and then the reviewer's", got)
		}
		asked, reviews := opens("A later step of this"), opens("Review commit "+sha(21, 2))
		if len(asked) != 1 || len(reviews) != 1 || asked[0]["contextId"] == "" || asked[0]["contextId"] != reviews[0]["contextId"] {
			t.Errorf("the reviewer got %v, want one question in its session", asked)
		}
		v, _ := alice.Run(run.GetID())
		if a := v.AgentAnswers; len(a) != 1 || a[0].Step != "implement" || a[0].By != "review" || a[0].Count != 1 || a[0].Visit != "implement/2" {
			t.Errorf("the inbox says %+v answered questions, want review once", a)
		}
	})

	t.Run("a maintainer cancels a run that waits in ci", func(t *testing.T) {
		run := labelled(t, 8)
		waitFor(t, 30*time.Second, "the run to wait in ci", func() bool {
			v, status := alice.Run(run.GetID())
			return status == http.StatusOK && current(v) == "ci"
		})
		if status, body := alice.Cancel(run.GetID()); status != http.StatusAccepted {
			t.Fatalf("cancel the run: %d %s, want 202", status, body)
		}
		var v inbox.RunDetail
		waitFor(t, 30*time.Second, "the run to stop", func() bool {
			v, _ = alice.Run(run.GetID())
			return v.Close != nil
		})
		if v.Status != "Canceled" {
			t.Errorf("the run ended %s, want Canceled", v.Status)
		}
		if want := (ir.Result{Text: "Issue #8: the work so far is on its branch. Take it from there, or label the issue again for a new try.", Quote: "review",
			Links: []ir.Link{{Text: "View the branch", URL: "https://github.com/o/r/tree/kw/issue-8"}}}); !reflect.DeepEqual(v.Result, &want) {
			t.Errorf("the canceled run leaves %+v, want %+v", v.Result, want)
		}
		if status, body := alice.Cancel(run.GetID()); status != http.StatusAccepted {
			t.Errorf("cancel the closed run again: %d %s, want the 202 of the first time", status, body)
		}
	})

	t.Run("a message at the merge approval goes to the reviewer, and the approval opens again with its answer", func(t *testing.T) {
		run := labelled(t, 7)
		ci(t, "YOUR-CI-WORKFLOW", sha(7, 1), "completed", "success")
		title := "Merge the fix for issue 7 at " + sha(7, 1) + "?"
		var asked, again string
		waitFor(t, time.Minute, "the merge approval", func() bool {
			v, status := alice.Run(run.GetID())
			if status != http.StatusOK || len(v.Tasks) != 1 || v.Tasks[0].Title != title || v.Tasks[0].DiscussWith != "review" {
				return false
			}
			asked = v.Tasks[0].ID
			return true
		})
		if status, body := alice.Message(run.GetID(), "is it safe?"); status != http.StatusAccepted {
			t.Fatalf("send a message: %d %s, want 202", status, body)
		}
		waitFor(t, time.Minute, "the approval with the answer", func() bool {
			v, status := alice.Run(run.GetID())
			if status != http.StatusOK || len(v.Tasks) != 1 || v.Tasks[0].Title != title || v.Tasks[0].Body != "It *only* adds a test.\n\n1. a.go" {
				return false
			}
			again = v.Tasks[0].ID
			return len(v.Decisions) == 1 && v.Decisions[0].Task == asked && v.Decisions[0].Outcome == engine.OutcomeReplied
		})
		if status, body := alice.Respond(asked, map[string]any{"approved": true}); status != http.StatusConflict {
			t.Errorf("approve the closed task: %d %s, want 409", status, body)
		}
		if status, body := alice.Respond(again, map[string]any{"approved": true}); status != http.StatusOK {
			t.Fatalf("approve: %d %s", status, body)
		}
		res := finish(t, run)
		if got, want := visits(res), map[string]int{"implement": 1, "ci": 1, "review": 2, "approve": 2}; !maps.Equal(got, want) {
			t.Errorf("visits = %v, want %v", got, want)
		}
		review := opens("Review commit " + sha(7, 1))
		if len(review) != 2 || review[0]["contextId"] != "" || review[1]["contextId"] == "" {
			t.Errorf("the reviewer got %v, want two turns of one session", review)
		}
	})

	t.Run("the run's agent answers a question while the coder works, and the reviewer one at the merge approval", func(t *testing.T) {
		run := labelled(t, 10)
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run.GetID(), "", "test over") })
		waitFor(t, time.Minute, "the coder to work", func() bool {
			v, status := alice.Run(run.GetID())
			return status == http.StatusOK && v.Current() != nil && v.Current().Agents == 1 && v.Current().TakesMessages
		})
		if sent := alice.Ask(run.GetID(), "what are you doing?"); sent.Discussed || sent.Turn != 1 {
			t.Fatalf("the question got %+v, want a first turn", sent)
		}
		waitFor(t, time.Minute, "the agent's answer", func() bool {
			turns := alice.Answers(run.GetID(), 0)
			return len(turns) == 1 && turns[0].Reply == "The coder writes the fix."
		})
		asked.Store(true)
		ci(t, "YOUR-CI-WORKFLOW", sha(10, 1), "completed", "success")
		var first string
		waitFor(t, time.Minute, "the merge approval", func() bool {
			v, status := alice.Run(run.GetID())
			if status != http.StatusOK || len(v.Tasks) != 1 {
				return false
			}
			first = v.Tasks[0].ID
			return true
		})
		if sent := alice.Ask(run.GetID(), "is it safe?"); !sent.Discussed || sent.Turn != 0 {
			t.Fatalf("the question got %+v, want it to close the approval, and no turn of the run's agent", sent)
		}
		waitFor(t, time.Minute, "the approval to close and open again", func() bool {
			v, _ := alice.Run(run.GetID())
			return len(v.Tasks) == 1 && v.Tasks[0].ID != first && len(v.Decisions) == 1 && v.Decisions[0].Outcome == engine.OutcomeReplied
		})
		if turns := alice.Answers(run.GetID(), 1); len(turns) != 0 {
			t.Errorf("the run's agent answered too: %+v", turns)
		}
	})

	t.Run("a maintainer, and a bridge for one, start the workflow by API with the trigger in place", func(t *testing.T) {
		input := map[string]any{"issue": 6, "repo": "o/r", "title": "Issue 6"}
		status, id := alice.Start(testNS, "review-loop", input, "")
		if status != http.StatusCreated {
			t.Fatalf("start the workflow: %d %s, want 201", status, id)
		}
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
		var open inbox.RunDetail
		waitFor(t, 30*time.Second, "the run to wait in ci", func() bool {
			var status int
			open, status = alice.Run(id)
			return status == http.StatusOK && current(open) == "ci"
		})
		if got, want := open.Descriptions["ci"], "Wait for the CI run"; got != want || len(open.Descriptions) != 5 {
			t.Errorf("the run describes its stages as %v, want all five, and ci as %q", open.Descriptions, want)
		}
		if n := len(opens("Fix issue 6 in o/r.")); n != 1 {
			t.Errorf("implement opened %d tasks for the run's input, want 1", n)
		}
		viaBridge := inboxClient{t, serverURL, bridgeToken}
		if status, again := viaBridge.Start(testNS, "review-loop", input, "alice"); status != http.StatusOK || again != id {
			t.Errorf("start the issue's work again: %d %s, want 200 and the open run %s", status, again, id)
		}
		byLabel := labelled(t, 11).GetID()
		if status, again := alice.Start(testNS, "review-loop", map[string]any{"issue": 11, "repo": "o/r"}, ""); status != http.StatusOK || again != byLabel {
			t.Errorf("start the work of a labelled issue: %d %s, want 200 and the trigger's run %s", status, again, byLabel)
		}
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), byLabel, "", "test over") })
		input["issue"] = 10
		status, id = viaBridge.Start(testNS, "review-loop", input, "alice")
		if status != http.StatusCreated {
			t.Fatalf("a bridge starts the workflow for alice: %d %s, want 201", status, id)
		}
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
		var in engine.RunInput
		iter := tc.GetWorkflowHistory(ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		event, err := iter.Next()
		if err == nil {
			err = engine.DataConverter().FromPayloads(event.GetWorkflowExecutionStartedEventAttributes().GetInput(), &in)
		}
		if err != nil || in.Initiator != "alice" || in.InitiatorSystem != engine.SystemInbox || in.Via != "system:serviceaccount:"+testNS+":slack-bridge" {
			t.Errorf("the bridge's run started with initiator %q in %q via %q (%v), want alice in the inbox via the bridge", in.Initiator, in.InitiatorSystem, in.Via, err)
		}
		if status, body := viaBridge.Start(testNS, "review-loop", input, ""); status != http.StatusForbidden {
			t.Errorf("a bridge starts the workflow as itself: %d %s, want 403", status, body)
		}
	})

	t.Run("a run says what it is about once the step that knows it succeeded", func(t *testing.T) {
		status, id := alice.Start(testNS, "about", map[string]any{"issue": 12}, "")
		if status != http.StatusCreated {
			t.Fatalf("start the workflow: %d %s, want 201", status, id)
		}
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
		waitFor(t, 30*time.Second, "the run to wait in approve", func() bool {
			v, status := alice.Run(id)
			if status != http.StatusOK || current(v) != "approve" {
				return false
			}
			if want := "The login page is blank.\n\n[View the issue](https://github.com/o/r/issues/12)"; v.About != want {
				t.Errorf("the run is about %q, want %q", v.About, want)
			}
			return true
		})
	})

	t.Run("a maintainer asks for a run in Slack, with the phrase the workflow declares", func(t *testing.T) {
		viaBridge := inboxClient{t, serverURL, bridgeToken}
		asked := viaBridge.Requests(testNS, "alice")
		if len(asked) != 1 || asked[0].Workflow != "review-loop" || asked[0].Text != "fix issue <issue:number> in <repo>" {
			t.Fatalf("alice may ask for %+v, want review-loop's phrase", asked)
		}
		const thread = "C1:1700000000.000001:1700000000.000001"
		input := map[string]any{"issue": 8, "repo": "o/r"}
		status, id := viaBridge.StartAsked(testNS, asked[0], input, "alice", thread)
		if status != http.StatusCreated {
			t.Fatalf("start what alice asked for: %d %s, want 201", status, id)
		}
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), id, "", "test over") })
		if status, again := viaBridge.StartAsked(testNS, asked[0], input, "alice", thread); status != http.StatusOK || again != id {
			t.Errorf("Slack delivers the message again: %d %s, want 200 and %s", status, again, id)
		}
		waitFor(t, 30*time.Second, "the run to wait in ci, without a title in its input", func() bool {
			run, status := alice.Run(id)
			return status == http.StatusOK && current(run) == "ci" && run.Title == "issue #8"
		})
		waitFor(t, 30*time.Second, "the runs list to say where alice asked", func() bool {
			return slices.ContainsFunc(alice.Runs(), func(r inbox.RunItem) bool { return r.ID == id && r.Thread == thread })
		})
		asked[0].Version = "another/1"
		if status, body := viaBridge.StartAsked(testNS, asked[0], input, "alice", "C1:2.2:2.2"); status != http.StatusConflict {
			t.Errorf("start another version of the workflow: %d %s, want 409", status, body)
		}
	})

	t.Run("the EventSource keeps pr-review's commit key and adds workflowRun", func(t *testing.T) {
		var applied v1alpha1.EventSource
		if err := kube.Get(ctx, ctrlclient.ObjectKey{Namespace: testNS, Name: "github"}, &applied); err != nil {
			t.Fatal(err)
		}
		src, err := os.ReadFile("../../examples/pr-review/ci.yaml")
		if err != nil {
			t.Fatal(err)
		}
		var prReview v1alpha1.EventSource
		if err := yaml.Unmarshal(bytes.SplitN(src, []byte("\n---\n"), 2)[0], &prReview); err != nil {
			t.Fatal(err)
		}
		keys := applied.Spec.Correlation.Keys
		if got := slices.Sorted(maps.Keys(keys)); !slices.Equal(got, []string{"commit", "workflowRun"}) {
			t.Errorf("keys = %v, want [commit workflowRun]", got)
		}
		if want := prReview.Spec.Correlation.Keys["commit"]; keys["commit"] != want {
			t.Errorf("commit = %q, want pr-review's %q", keys["commit"], want)
		}
	})
}

// current is the step that a run is on, or "".
func current(run inbox.RunDetail) string {
	if step := run.Current(); step != nil {
		return step.Name
	}
	return ""
}

// checklist is each of a run's steps with its status and how often it ran, in order.
func checklist(run inbox.RunDetail) []string {
	var out []string
	for _, s := range run.Steps {
		row := fmt.Sprintf("%s %s %d", s.Name, s.Status, s.Times)
		if s.Unlisted {
			row += " unlisted"
		}
		out = append(out, row)
	}
	return out
}

// runURL is the html_url of the fake workflow run on a commit.
func runURL(commit string) string { return "https://github.com/o/r/actions/runs/" + commit }

// sha is the 40-character commit the fake coder reports for an issue on a visit.
func sha(issue, visit int) string { return fmt.Sprintf("%020d%020d", issue, visit) }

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
