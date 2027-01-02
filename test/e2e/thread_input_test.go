//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
)

// TestAThreadInputReachesTheRun applies a Workflow whose phrase has threadInput to an API server. The API server
// refuses a key that an expression can't read, and the server lists the field with the phrase, so that a bridge
// knows to read the thread, and the text of its button. The API server also refuses a button of over 75 characters, and one with a line break. A run that a bridge starts for alice with the thread under that key reads it in its
// output, and Temporal keeps it as the run's input.
func TestAThreadInputReachesTheRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	ns, tc := temporalNamespace(t, "kw-e2e-thread-input-")

	spec := func(key string) v1alpha1.WorkflowSpec {
		var s v1alpha1.WorkflowSpec
		if err := yaml.UnmarshalStrict([]byte(`
humanPolicies: {maintainers: {users: [alice]}}
allowedStarters:
  policies: [maintainers]
  requests:
    - {text: build this, threadInput: `+key+`, button: Build this}
steps:
  - {name: approve, approval: {policy: maintainers, title: "Build it?"}}
output:
  said: "${{ input.talk.messages.map(m, m.author + ': ' + m.text).join(' / ') }}"
  omitted: "${{ string(input.talk.omitted) }}"
`), &s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.ServiceAccount{Namespace: testNS, Name: "slack-bridge"},
		&v1alpha1.Person{Namespace: testNS, Name: "alice", Spec: v1alpha1.PersonSpec{User: "alice"}},
		&rbacv1.ClusterRole{Name: "slack-bridge-impersonator", Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"people"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"alice"},
		}}},
		&rbacv1.ClusterRoleBinding{Name: "slack-bridge-impersonator",
			RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "slack-bridge-impersonator"},
			Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: "slack-bridge", Namespace: testNS}}},
		&v1alpha1.Workflow{Namespace: testNS, Name: "build", Spec: spec("talk")},
	)
	if err := kube.Create(ctx, &v1alpha1.Workflow{Namespace: testNS, Name: "odd", Spec: spec("a-b")}); err == nil || !strings.Contains(err.Error(), "threadInput") {
		t.Errorf("a key that an expression can't read: %v, want the API server to refuse threadInput", err)
	}

	for name, button := range map[string]string{"long": strings.Repeat("b", 76), "blank": " ", "broken": "Build\nthis"} {
		bad := spec("talk")
		bad.AllowedStarters.Requests[0].Button = button
		if err := kube.Create(ctx, &v1alpha1.Workflow{Namespace: testNS, Name: name, Spec: bad}); err == nil || !strings.Contains(err.Error(), "button") {
			t.Errorf("a %s button: %v, want the API server to refuse button", name, err)
		}
	}

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	temporal := "TEMPORAL_NAMESPACE=" + ns
	_, server := startPair(t, bin, "thread-input",
		procSpec{[]string{temporal}, []string{"--kagent-url", "http://127.0.0.1:1"}},
		procSpec{[]string{temporal, "KUBECONFIG=" + kubeconfig}, []string{"--inbox-tokens", tokensFile, "--inbox-token-audience", "kworkflow-inbox"}})
	serverURL := "http://" + server.addr("http")
	bridge := inboxClient{t, serverURL, serviceAccountToken(t, ctx, kube, testNS, "slack-bridge", "kworkflow-inbox")}
	alice := inboxClient{t, serverURL, aliceToken}

	asked := bridge.Requests(testNS, "alice")
	if len(asked) != 1 || asked[0].Text != "build this" || asked[0].ThreadInput != "talk" || asked[0].Button != "Build this" {
		t.Fatalf("alice may ask for %+v, want the phrase with threadInput talk and its button", asked)
	}
	talk := map[string]any{"omitted": 2, "messages": []any{
		map[string]any{"author": "bob", "kind": "person", "text": "the button is too small", "at": "2027-01-01T10:00:00Z"},
		map[string]any{"author": "alice", "kind": "person", "text": "build this", "at": "2027-01-01T10:01:00Z"},
	}}
	const thread = "C1:1700000000.000001:1700000000.000001"
	status, id := bridge.StartAsked(testNS, asked[0], map[string]any{"talk": talk}, "alice", thread)
	if status != http.StatusCreated {
		t.Fatalf("start what alice asked for: %d %s, want 201", status, id)
	}
	task := alice.WaitFor(engine.KindApproval, "build")
	if status, resp := alice.Respond(task.ID, map[string]any{"approved": true}); status != http.StatusOK {
		t.Fatalf("alice approving: %d %s", status, resp)
	}
	var result engine.RunResult
	if err := tc.GetWorkflow(ctx, id, "").Get(ctx, &result); err != nil {
		t.Fatal(err)
	}
	if want := "bob: the button is too small / alice: build this"; result.Output["said"] != want || result.Output["omitted"] != "2" {
		t.Errorf("the run's output is %v, want it to read the thread: %q and 2 left out", result.Output, want)
	}
	if in := runInput(t, ctx, tc, id); in.Initiator != "alice" || in.Input["talk"] == nil {
		t.Errorf("the run's input has initiator %q and talk %v, want alice, and the thread kept in Temporal's history", in.Initiator, in.Input["talk"])
	}
}
