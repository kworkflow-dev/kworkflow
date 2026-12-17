//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/inbox"
)

// TestExcludeInitiatorMatchesTheInitiatorsAccountInTheirSystem sends a GitHub delivery from
// octobob, whom the inbox knows as bob through his github account, and a CloudEvent whose
// sender chose its initiator, to the server binary on envtest. Bob may not approve the
// GitHub run and alice may. The CloudEvent's run fails at the approval, because the inbox
// can't tell who sent it.
func TestExcludeInitiatorMatchesTheInitiatorsAccountInTheirSystem(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, ctx, "kw-e2e-initiator-")

	const name, sharedToken = "review", "e2e-shared-token"
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: testNS, Name: name} }
	trigger := func(source string) *v1alpha1.WorkflowTrigger {
		return &v1alpha1.WorkflowTrigger{ObjectMeta: meta(source), Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: source}}},
		}}
	}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: sharedWith(meta(name), "github ci"), StringData: map[string]string{"github": webhookKey, "shared": sharedToken}},
		&v1alpha1.EventSource{ObjectMeta: meta("github"), Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: v1alpha1.ProfileGitHub, SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"github"}},
		}}},
		&v1alpha1.EventSource{ObjectMeta: meta("ci"), Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{
			SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"shared"}},
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta(name), Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{
				"reviewers": {Users: []string{"alice", "bob"}, SeparationOfDuties: v1alpha1.SeparationExcludeInitiator, Deadline: metav1.Duration{Duration: time.Hour}},
			},
			Steps:  []v1alpha1.Step{{Name: "approve", Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: "Ship it?"}}},
			Output: map[string]string{"approvedBy": "${{ steps.approve.output.responder }}"},
		}},
		trigger("github"),
		trigger("ci"),
	)

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokens, _ := json.Marshal(map[string]any{
		aliceToken: map[string]any{"user": "alice", "accounts": map[string]string{"github": "alice-gh"}},
		bobToken:   map[string]any{"user": "bob", "accounts": map[string]string{"github": "octobob"}},
	})
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, tokens, 0o600); err != nil {
		t.Fatal(err)
	}
	logs := t.ArtifactDir()
	temporal := "TEMPORAL_NAMESPACE=" + ns
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "initiator-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", "http://127.0.0.1:1"}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "initiator-server.log"), env: []string{temporal, "KUBECONFIG=" + kubeconfig},
		args: []string{"--inbox-tokens", tokensFile}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}
	serverURL := "http://" + server.addr("http")
	started := func(status int, resp string) string {
		t.Helper()
		var res struct {
			Targets []string `json:"targets"`
		}
		if status != http.StatusAccepted || json.Unmarshal([]byte(resp), &res) != nil || len(res.Targets) != 1 {
			t.Fatalf("event: %d %s, want one run started", status, resp)
		}
		return res.Targets[0]
	}

	fromGitHub := started(webhook(t, serverURL, "github", "d-1", `{"action":"opened","number":1,"pull_request":{},"sender":{"login":"octobob"}}`))
	alice := inboxClient{t, serverURL, aliceToken}
	bob := inboxClient{t, serverURL, bobToken}
	task := alice.WaitFor(engine.KindApproval, name)
	if slices.ContainsFunc(bob.Tasks(), func(x inbox.TaskItem) bool { return x.ID == task.ID }) {
		t.Error("bob is octobob on github, so he must not see the run he caused")
	}
	if status, resp := bob.Respond(task.ID, map[string]any{"approved": true}); status != http.StatusForbidden || !strings.Contains(resp, "initiator") {
		t.Errorf("bob approving his own run: %d %s, want 403", status, resp)
	}
	if status, resp := alice.Respond(task.ID, map[string]any{"approved": true}); status != http.StatusOK {
		t.Fatalf("alice approving: %d %s", status, resp)
	}
	var result engine.RunResult
	if err := tc.GetWorkflow(ctx, fromGitHub, "").Get(ctx, &result); err != nil || result.Output["approvedBy"] != "alice" {
		t.Fatalf("github run: %+v, %v; want approved by alice", result.Output, err)
	}
	if in := runInput(t, ctx, tc, fromGitHub); in.Initiator != "octobob" || in.InitiatorSystem != engine.SystemGitHub || in.InitiatorUnmapped {
		t.Errorf("github run's initiator %q in %q, unmapped %v", in.Initiator, in.InitiatorSystem, in.InitiatorUnmapped)
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, serverURL+"/v1/events/"+testNS+"/ci",
		strings.NewReader(`{"specversion":"1.0","id":"e1","source":"ci","type":"build.done","initiator":"bob"}`))
	req.Header.Set("Authorization", "Bearer "+sharedToken)
	fromSender := started(do(t, req))
	waitFor(t, time.Minute, "the CloudEvent's run to start", func() bool {
		_, err := tc.DescribeWorkflow(ctx, fromSender, "")
		return err == nil
	})
	err := tc.GetWorkflow(ctx, fromSender, "").Get(ctx, nil)
	if engine.ErrorType(err) != engine.ErrInitiatorUnmapped || !strings.Contains(err.Error(), "step approve") {
		t.Errorf("the run whose sender chose its initiator ended with %v, want %s at step approve", err, engine.ErrInitiatorUnmapped)
	}
	if slices.ContainsFunc(alice.Tasks(), func(x inbox.TaskItem) bool { return strings.HasPrefix(x.ID, fromSender) }) {
		t.Error("the failed step must not leave a task open")
	}
}
