//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/gateway"
	"github.com/jayaras/kagent-workflows/internal/kagent"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

// TestAlertmanagerNotificationStartsARunThroughTheBinaries posts Alertmanager notifications
// to the server binary, which reads the sources and the trigger from a Kubernetes API server
// and checks each Kubernetes token with a TokenReview and a SubjectAccessReview there. A
// ServiceAccount allowed to send starts a run that the worker binary finishes, a repeat of
// the group is a duplicate, an identity without access gets 403, and a source with a shared
// token accepts it. It runs in a Temporal namespace of its own.
func TestAlertmanagerNotificationStartsARunThroughTheBinaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, ctx, "kw-e2e-alertmanager-")
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "triaged"}}
	})
	t.Cleanup(fake.Close)

	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: testNS, Name: name} }
	rbac := "rbac.authorization.k8s.io"
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.ServiceAccount{ObjectMeta: meta("alertmanager")},
		&corev1.ServiceAccount{ObjectMeta: meta("stranger")},
		&rbacv1.Role{ObjectMeta: meta("send-alerts"), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"kworkflow.dev"}, Resources: []string{"eventsources/events"}, ResourceNames: []string{"alertmanager"}, Verbs: []string{"create"},
		}}},
		&rbacv1.RoleBinding{ObjectMeta: meta("alertmanager-sends-alerts"), RoleRef: rbacv1.RoleRef{APIGroup: rbac, Kind: "Role", Name: "send-alerts"},
			Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: "alertmanager", Namespace: testNS}}},
		&v1alpha1.EventSource{ObjectMeta: meta("alertmanager"), Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{Profile: "alertmanager"}}},
		&corev1.Secret{ObjectMeta: sharedWith(meta("alertmanager-shared"), "alertmanager-shared"), StringData: map[string]string{"current": webhookKey}},
		&v1alpha1.EventSource{ObjectMeta: meta("alertmanager-shared"), Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: "alertmanager", SecretRef: &v1alpha1.SecretRef{Name: "alertmanager-shared", Keys: []string{"current"}},
		}}},
		&v1alpha1.Workflow{ObjectMeta: meta("triage"), Spec: v1alpha1.WorkflowSpec{
			Steps: []v1alpha1.Step{{Name: "triage", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "incident-manager"}, Message: "Triage alert group ${{ input.group }}."}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta("triage"), Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: "triage"},
			Sources: []v1alpha1.TriggerSource{
				{EventSourceRef: &v1alpha1.LocalRef{Name: "alertmanager"}},
				{EventSourceRef: &v1alpha1.LocalRef{Name: "alertmanager-shared"}},
			},
			Filter: "event.type == 'alertmanager.firing'",
			Input:  map[string]string{"group": "${{ event.subject }}"},
		}},
	)
	allowed := serviceAccountToken(t, ctx, kube, testNS, "alertmanager", eventAudience)
	stranger := serviceAccountToken(t, ctx, kube, testNS, "stranger", eventAudience)

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := noInbox(t)
	logs := t.ArtifactDir()
	temporal := "TEMPORAL_NAMESPACE=" + ns
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "alertmanager-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", fake.URL}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "alertmanager-server.log"), env: []string{temporal, "KUBECONFIG=" + kubeconfig},
		args: []string{"--inbox-tokens", tokensFile, "--event-token-audience", eventAudience}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}
	serverURL := "http://" + server.addr("http")

	const group = `{}/{severity="critical"}:{alertname="KubePodCrashLooping"}`
	body := func(fingerprint string) string {
		return `{"version":"4","status":"firing","receiver":"kagent-workflows","groupKey":` + quoted(group) + `,` +
			`"truncatedAlerts":0,"groupLabels":{"alertname":"KubePodCrashLooping"},` +
			`"commonLabels":{"alertname":"KubePodCrashLooping","severity":"critical","namespace":"shop"},` +
			`"commonAnnotations":{"summary":"A pod in shop is crash looping"},"externalURL":"http://alertmanager.monitoring:9093",` +
			`"alerts":[{"status":"firing","labels":{"alertname":"KubePodCrashLooping","severity":"critical","namespace":"shop","pod":"checkout-7d9f4b8c6-x2k9q"},` +
			`"annotations":{"summary":"Pod shop/checkout-7d9f4b8c6-x2k9q is crash looping"},"startsAt":"2026-11-28T10:00:00Z",` +
			`"endsAt":"0001-01-01T00:00:00Z","generatorURL":"http://prometheus.monitoring:9090/graph","fingerprint":"` + fingerprint + `"}]}`
	}
	notify := func(source, token, body string, want int) gateway.Result {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, serverURL+"/hooks/"+testNS+"/"+source, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		status, resp := do(t, req)
		var res gateway.Result
		if status != want || json.Unmarshal([]byte(resp), &res) != nil {
			t.Fatalf("a notification to %s: %d %s, want %d", source, status, resp, want)
		}
		return res
	}

	notify("alertmanager", stranger, body("3f1b2c4d5e6f7a8b"), http.StatusForbidden)
	res := notify("alertmanager", allowed, body("3f1b2c4d5e6f7a8b"), http.StatusAccepted)
	if len(res.Targets) != 1 {
		t.Fatalf("the notification started %v, want one run", res.Targets)
	}
	if again := notify("alertmanager", allowed, body("3f1b2c4d5e6f7a8b"), http.StatusOK); again.Outcome != gateway.OutcomeDuplicate {
		t.Errorf("a repeat of the group: %+v, want duplicate", again)
	}
	if shared := notify("alertmanager-shared", webhookKey, body("9a8b7c6d5e4f3a2b"), http.StatusAccepted); len(shared.Targets) != 1 {
		t.Errorf("a shared token at the shared source started %v, want one run", shared.Targets)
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
	if text, _ := result.Steps["triage"].Output["text"].(string); text != "triaged" {
		t.Errorf("the run's triage step is %+v", result.Steps["triage"])
	}
	in := runInput(t, ctx, tc, run)
	if in.Initiator != "" || in.Event["type"] != "alertmanager.firing" || in.Event["source"] != testNS+"/alertmanager" || in.Input["group"] != group {
		t.Errorf("the run started with initiator %q, event type %v, source %v and group %v", in.Initiator, in.Event["type"], in.Event["source"], in.Input["group"])
	}
}

func quoted(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
