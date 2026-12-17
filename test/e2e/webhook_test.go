//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/gateway"
	"github.com/jayaras/kagent-workflows/internal/kagent"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

// TestGitHubWebhookStartsARunThroughTheBinaries sends GitHub deliveries to the server binary,
// which reads the EventSource, its Secret and the trigger from a Kubernetes API server, and
// the run goes to the worker binary. A forged delivery is refused, a redelivery starts
// nothing, a closed pull request matches nothing, and the opened one runs to completion with
// the sender as its initiator. It runs in a Temporal namespace of its own.
func TestGitHubWebhookStartsARunThroughTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, ctx, "kw-e2e-webhook-")
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "reviewed"}}
	})
	t.Cleanup(fake.Close)

	const name = "github"
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: sharedWith(meta, name), StringData: map[string]string{"current": webhookKey}},
		&v1alpha1.EventSource{ObjectMeta: meta, Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: "github", SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"current"}},
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			Steps: []v1alpha1.Step{{Name: "review", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: "Review pull request ${{ input.pr }}."}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Filter:      "event.type == 'pull_request.opened'",
			Input:       map[string]string{"pr": "${{ event.data.number }}"},
		}},
	)

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := noInbox(t)
	logs := t.ArtifactDir()
	temporal := "TEMPORAL_NAMESPACE=" + ns
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "webhook-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", fake.URL}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "webhook-server.log"), env: []string{temporal, "KUBECONFIG=" + kubeconfig},
		args: []string{"--inbox-tokens", tokensFile}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}
	workerMetrics, serverMetrics, serverURL := worker.addr("metrics"), server.addr("metrics"), "http://"+server.addr("http")

	opened := `{"action":"opened","number":7,"pull_request":{},"sender":{"login":"bob"}}`
	hook := serverURL + "/hooks/" + testNS + "/" + name
	forged := signedWebhook(t, hook, "forged", opened)
	forged.Header.Set("X-Hub-Signature-256", "sha256="+strings.Repeat("0", 64))
	if status, body := do(t, forged); status != http.StatusUnauthorized {
		t.Errorf("a forged delivery: %d %s, want 401", status, body)
	}
	if res := delivered(t, hook, "closed", `{"action":"closed","number":7,"pull_request":{},"sender":{"login":"bob"}}`, http.StatusOK); res.Outcome != gateway.OutcomeNoMatch {
		t.Errorf("a closed pull request: %+v, want noMatch", res)
	}
	res := delivered(t, hook, "opened", opened, http.StatusAccepted)
	if len(res.Targets) != 1 {
		t.Fatalf("the opened pull request started %v, want one run", res.Targets)
	}
	if again := delivered(t, hook, "opened", opened, http.StatusOK); again.Outcome != gateway.OutcomeDuplicate {
		t.Errorf("a redelivery: %+v, want duplicate", again)
	}
	if replayed := delivered(t, hook, "replayed", opened, http.StatusOK); replayed.Outcome != gateway.OutcomeDuplicate {
		t.Errorf("the signed body under a new delivery ID: %+v, want duplicate", replayed)
	}
	relabeled := signedWebhook(t, hook, "relabeled", opened)
	relabeled.Header.Set("X-GitHub-Event", "issues")
	if status, body := do(t, relabeled); status != http.StatusBadRequest {
		t.Errorf("the signed body as an issues event: %d %s, want 400", status, body)
	}

	run := res.Targets[0]
	waitFor(t, 30*time.Second, run+" to start", func() bool {
		_, err := tc.DescribeWorkflow(ctx, run, "")
		return err == nil
	})
	var result engine.RunResult
	if err := tc.GetWorkflow(ctx, run, "").Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if text, _ := result.Steps["review"].Output["text"].(string); text != "reviewed" {
		t.Errorf("the run's review step is %+v", result.Steps["review"])
	}
	if in := runInput(t, ctx, tc, run); in.Initiator != "bob" || in.Event["type"] != "pull_request.opened" {
		t.Errorf("the run started with initiator %q and event type %v, want bob and pull_request.opened", in.Initiator, in.Event["type"])
	}
	if opens := fake.Opens(); len(opens) != 1 || !strings.Contains(fmt.Sprint(opens[0]["parts"]), "Review pull request 7.") {
		t.Errorf("kagent was opened with %+v, want one review of pull request 7", opens)
	}

	// The processes are this test's own, so each series counts only these deliveries and this run.
	for outcome, want := range map[gateway.Outcome]float64{gateway.OutcomeRejected: 2, gateway.OutcomeNoMatch: 1, gateway.OutcomeAccepted: 1, gateway.OutcomeDuplicate: 2} {
		if n := metric(t, serverMetrics, "kw_events_total", map[string]string{"namespace": testNS, "source": name, "outcome": string(outcome)}); n != want {
			t.Errorf("kw_events_total{outcome=%q} = %v, want %v", outcome, n, want)
		}
	}
	for series, labels := range map[string]map[string]string{
		"kw_runs_total":         {"namespace": testNS, "workflow": name, "status": "completed"},
		"kw_steps_total":        {"namespace": testNS, "workflow": name, "step": "review", "kind": "agent", "status": "succeeded"},
		"kw_kagent_calls_total": {"method": "SendOpening", "reason": "ok"},
	} {
		if n := metric(t, workerMetrics, series, labels); n != 1 {
			t.Errorf("%s%v = %v, want 1", series, labels, n)
		}
	}
}

// delivered sends a signed pull_request delivery and returns the gateway's answer, which
// must have the status want.
func delivered(t *testing.T, hook, delivery, body string, want int) gateway.Result {
	t.Helper()
	status, resp := do(t, signedWebhook(t, hook, delivery, body))
	var res gateway.Result
	if status != want || json.Unmarshal([]byte(resp), &res) != nil {
		t.Fatalf("delivery %s: %d %s, want %d", delivery, status, resp, want)
	}
	return res
}
