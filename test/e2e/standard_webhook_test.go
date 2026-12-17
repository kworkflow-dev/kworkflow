//go:build e2e

package e2e

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/gateway"
	"github.com/jayaras/kagent-workflows/internal/kagent"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

// TestGenericHMACWebhookSignsTheEventsIdentity sends Standard Webhooks deliveries, signed
// by the reference library with a whsec_ secret, to the server binary at a genericHMAC
// source. A signed delivery starts a run with the body's type and initiator, and a replay
// of it is a duplicate. The same signature with another delivery ID, another initiator in
// the body or a stale timestamp is refused. It runs in a Temporal namespace of its own.
func TestGenericHMACWebhookSignsTheEventsIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, ctx, "kw-e2e-generic-")
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "checked"}}
	})
	t.Cleanup(fake.Close)

	const name = "generic"
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte(webhookKey))
	meta := metav1.ObjectMeta{Namespace: testNS, Name: name}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: sharedWith(meta, name), StringData: map[string]string{"current": secret}},
		&v1alpha1.EventSource{ObjectMeta: meta, Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: "genericHMAC", SecretRef: &v1alpha1.SecretRef{Name: name, Keys: []string{"current"}},
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta, Spec: v1alpha1.WorkflowSpec{
			Steps: []v1alpha1.Step{{Name: "check", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "checker"}, Message: "Check the deploy of ${{ input.service }}."}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Filter:      "event.type == 'deploy.finished'",
			Input:       map[string]string{"service": "${{ event.data.service }}"},
		}},
	)

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := noInbox(t)
	logs := t.ArtifactDir()
	temporal := "TEMPORAL_NAMESPACE=" + ns
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "generic-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", fake.URL}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "generic-server.log"), env: []string{temporal, "KUBECONFIG=" + kubeconfig},
		args: []string{"--inbox-tokens", tokensFile}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}
	hook := "http://" + server.addr("http") + "/hooks/" + testNS + "/" + name

	sender, err := standardwebhooks.NewWebhook(secret)
	if err != nil {
		t.Fatal(err)
	}
	const body = `{"type":"deploy.finished","initiator":"alice","service":"checkout"}`
	signed := func(id string, at time.Time) http.Header {
		sig, err := sender.Sign(id, at, []byte(body))
		if err != nil {
			t.Fatal(err)
		}
		h := http.Header{}
		h.Set("webhook-id", id)
		h.Set("webhook-timestamp", strconv.FormatInt(at.Unix(), 10))
		h.Set("webhook-signature", sig)
		return h
	}
	post := func(what string, h http.Header, body string, want int) gateway.Result {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header = h
		status, resp := do(t, req)
		var res gateway.Result
		if status != want || (want != http.StatusUnauthorized && json.Unmarshal([]byte(resp), &res) != nil) {
			t.Fatalf("%s: %d %s, want %d", what, status, resp, want)
		}
		return res
	}

	delivery := signed("msg_1", time.Now())
	res := post("a signed delivery", delivery, body, http.StatusAccepted)
	if len(res.Targets) != 1 {
		t.Fatalf("the delivery started %v, want one run", res.Targets)
	}
	if again := post("a replay", delivery, body, http.StatusOK); again.Outcome != gateway.OutcomeDuplicate {
		t.Errorf("a replay: %+v, want duplicate", again)
	}
	newID := delivery.Clone()
	newID.Set("webhook-id", "msg_2")
	post("the signature under another delivery ID", newID, body, http.StatusUnauthorized)
	post("the signature over another initiator", delivery, strings.Replace(body, "alice", "mallory", 1), http.StatusUnauthorized)
	post("a stale delivery", signed("msg_3", time.Now().Add(-10*time.Minute)), body, http.StatusUnauthorized)

	run := res.Targets[0]
	waitFor(t, 30*time.Second, run+" to start", func() bool {
		_, err := tc.DescribeWorkflow(ctx, run, "")
		return err == nil
	})
	var result engine.RunResult
	if err := tc.GetWorkflow(ctx, run, "").Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if text, _ := result.Steps["check"].Output["text"].(string); text != "checked" {
		t.Errorf("the run's check step is %+v", result.Steps["check"])
	}
	if in := runInput(t, ctx, tc, run); in.Initiator != "alice" || in.Event["type"] != "deploy.finished" || in.Input["service"] != "checkout" {
		t.Errorf("the run started with initiator %q, event type %v and service %v", in.Initiator, in.Event["type"], in.Input["service"])
	}
}
