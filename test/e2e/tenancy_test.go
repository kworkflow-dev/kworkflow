//go:build e2e

package e2e

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	enumspb "go.temporal.io/api/enums/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
	"github.com/jayaras/kagent-workflows/internal/kagent"
	"github.com/jayaras/kagent-workflows/test/fakea2a"
)

const (
	invoker       = "kw-invoker"
	eventAudience = "kagent-workflows"
)

// tenant is one namespace and the people and machine that belong to it.
type tenant struct {
	ns, person, group string
	sender            string // a token for the namespace's sender ServiceAccount
	idToken           string // an OIDC ID token for the person
	inbox             string // the URL of the server the person signs in to
}

// TestTwoTenantsAreIsolated runs two namespaces side by side through the real server and
// worker binaries and checks each boundary a tenant must not cross: a machine sends only to
// its own namespace's source and is the run's initiator, each namespace's agents are called
// as that namespace's invoker, and a person sees and answers only their own namespace's
// tasks and runs.
func TestTwoTenantsAreIsolated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	kube, kubeconfig := disposableCluster(t)
	tc := dial(t)

	// kagent: every task completes at once. Each call's namespace and token are kept.
	gateway := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "reviewed"}}
	})
	t.Cleanup(gateway.Close)
	type call struct{ ns, token string }
	var mu sync.Mutex
	var calls []call
	serve := gateway.Config.Handler
	gateway.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/agents/"), "/")
		mu.Lock()
		calls = append(calls, call{ns: parts[0], token: strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")})
		mu.Unlock()
		serve.ServeHTTP(w, r)
	})

	issuer, sign := oidcIssuer(t)
	suffix := fmt.Sprint(time.Now().UnixNano() % 100000)
	a := &tenant{ns: "kw-tenant-a-" + suffix, person: "alice@example.com", group: "team-a"}
	b := &tenant{ns: "kw-tenant-b-" + suffix, person: "bob@example.com", group: "team-b"}
	for _, tn := range []*tenant{a, b} {
		setUpTenant(t, ctx, kube, tn)
		tn.sender = serviceAccountToken(t, ctx, kube, tn.ns, "sender", eventAudience)
		tn.idToken = sign(tn.person, tn.group, true)
	}

	bin := buildBinary(t, t.TempDir())
	logs := t.ArtifactDir()
	env := []string{"KUBECONFIG=" + kubeconfig}
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(logs, "tenancy-worker.log"), env: env, args: []string{
		"--kagent-url", gateway.URL, "--invoker-service-account", invoker,
	}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(logs, "tenancy-server.log"), env: env, args: []string{
		"--event-namespaces", a.ns + "," + b.ns, "--tenancy",
		"--oidc-issuer", issuer, "--oidc-client-id", "inbox",
		"--event-token-audience", eventAudience,
	}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}
	serverURL := "http://" + server.addr("http")
	a.inbox, b.inbox = serverURL, serverURL

	// A machine sends only to its own namespace's source.
	send := func(to *tenant, token, id string) int {
		body := fmt.Sprintf(`{"specversion":"1.0","id":%q,"source":"ci","type":"build.done","initiator":"claimed"}`, id)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, serverURL+"/v1/events/"+to.ns+"/events", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		code, _ := do(t, req)
		return code
	}
	if code := send(b, a.sender, "cross-"+suffix); code != http.StatusForbidden {
		t.Fatalf("team A's sender at team B's source: status %d, want 403", code)
	}
	for _, tn := range []*tenant{a, b} {
		if code := send(tn, tn.sender, "build-"+suffix); code != http.StatusAccepted {
			t.Fatalf("%s's sender at its own source: status %d, want 202", tn.ns, code)
		}
	}

	// Each run's initiator is its sender, not the body's claim, and each waits for its team.
	runs := map[*tenant]string{}
	for _, tn := range []*tenant{a, b} {
		runs[tn] = engine.EventRunID(tn.ns, "review", "events", "ci\x00build-"+suffix)
		run := runs[tn]
		t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), run, "", "test cleanup") })
		waitFor(t, time.Minute, run+" to wait for its team", func() bool { return len(listed(t, ctx, tn, "tasks")) == 1 })
		if in, want := runInput(t, ctx, tc, run), "system:serviceaccount:"+tn.ns+":sender"; in.Initiator != want {
			t.Errorf("%s initiator = %q, want %q", run, in.Initiator, want)
		}
	}

	// A person sees only their own namespace's tasks and runs.
	for tn, other := range map[*tenant]*tenant{a: b, b: a} {
		for _, task := range listed(t, ctx, tn, "tasks") {
			if !strings.HasPrefix(task, runs[tn]) {
				t.Errorf("%s sees task %s", tn.person, task)
			}
		}
		visible := listed(t, ctx, tn, "runs")
		if len(visible) != 1 || visible[0] != runs[tn] {
			t.Errorf("%s sees runs %v, want only %s", tn.person, visible, runs[tn])
		}
		// And cannot answer the other namespace's task.
		theirs := listed(t, ctx, other, "tasks")[0]
		if code := respond(t, ctx, tn, theirs); code != http.StatusForbidden {
			t.Errorf("%s answering %s: status %d, want 403", tn.person, theirs, code)
		}
	}

	// Each namespace's agent was called as that namespace's invoker.
	mu.Lock()
	seen := slices.Clone(calls)
	mu.Unlock()
	if len(seen) == 0 {
		t.Fatal("no calls reached kagent")
	}
	for _, c := range seen {
		review := &authenticationv1.TokenReview{Spec: authenticationv1.TokenReviewSpec{Token: c.token, Audiences: []string{"kagent-invocation"}}}
		if err := kube.Create(ctx, review); err != nil {
			t.Fatal(err)
		}
		if want := "system:serviceaccount:" + c.ns + ":" + invoker; review.Status.User.Username != want {
			t.Errorf("a call to an agent in %s came from %q, want %q", c.ns, review.Status.User.Username, want)
		}
	}

	// An email the issuer hasn't verified doesn't sign anyone in as its owner.
	impostor := *a
	impostor.idToken = sign(a.person, a.group, false)
	if code := respond(t, ctx, &impostor, listed(t, ctx, a, "tasks")[0]); code != http.StatusUnauthorized {
		t.Errorf("an unverified %s answering their task: status %d, want 401", a.person, code)
	}

	// Each person approves their own task, and both runs finish.
	for _, tn := range []*tenant{a, b} {
		mine := listed(t, ctx, tn, "tasks")[0]
		if code := respond(t, ctx, tn, mine); code != http.StatusOK {
			t.Fatalf("%s approving %s: status %d", tn.person, mine, code)
		}
		run := runs[tn]
		waitFor(t, time.Minute, run+" to complete", func() bool {
			desc, err := tc.DescribeWorkflow(ctx, run, "")
			return err == nil && desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
		})
	}
}

// setUpTenant creates the namespace, its invoker and sender ServiceAccounts, the RBAC that
// lets the sender send to the namespace's source and the team read its Workflows, and a
// workflow whose agent step is followed by an approval for the team.
func setUpTenant(t *testing.T, ctx context.Context, kube ctrlclient.Client, tn *tenant) {
	t.Helper()
	ns := &corev1.Namespace{Name: tn.ns}
	if err := kube.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kube.Delete(context.Background(), ns) })
	meta := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: tn.ns, Name: name} }
	rbac := "rbac.authorization.k8s.io"
	apply(t, ctx, kube,
		&corev1.ServiceAccount{ObjectMeta: meta(invoker)},
		&corev1.ServiceAccount{ObjectMeta: meta("sender")},
		&rbacv1.Role{ObjectMeta: meta("send-events"), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"kworkflow.dev"}, Resources: []string{"eventsources/events"}, ResourceNames: []string{"events"}, Verbs: []string{"create"},
		}}},
		&rbacv1.RoleBinding{ObjectMeta: meta("sender-sends"), RoleRef: rbacv1.RoleRef{APIGroup: rbac, Kind: "Role", Name: "send-events"},
			Subjects: []rbacv1.Subject{{Kind: "ServiceAccount", Name: "sender", Namespace: tn.ns}}},
		&rbacv1.Role{ObjectMeta: meta("read-workflows"), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"kworkflow.dev"}, Resources: []string{"workflows"}, Verbs: []string{"get", "list"},
		}}},
		&rbacv1.RoleBinding{ObjectMeta: meta("team-reads"), RoleRef: rbacv1.RoleRef{APIGroup: rbac, Kind: "Role", Name: "read-workflows"},
			Subjects: []rbacv1.Subject{{Kind: "Group", APIGroup: rbac, Name: "oidc:" + tn.group}}},
		&v1alpha1.EventSource{ObjectMeta: meta("events"), Spec: v1alpha1.EventSourceSpec{Direct: &v1alpha1.DirectSource{}}},
		&v1alpha1.Workflow{ObjectMeta: meta("review"), Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"team": {Groups: []string{"oidc:" + tn.group}}},
			Steps: []v1alpha1.Step{
				{Name: "review", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "reviewer"}, Message: "Review the build."}},
				{Name: "ship", Approval: &v1alpha1.ApprovalStep{Policy: "team", Title: "Ship it?"}},
			},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: meta("review"), Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: "review"},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "events"}}},
			Filter:      "event.type == 'build.done'",
		}},
	)
}

func serviceAccountToken(t *testing.T, ctx context.Context, kube ctrlclient.Client, ns, name, audience string) string {
	t.Helper()
	seconds := int64(3600)
	req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{audience}, ExpirationSeconds: &seconds}}
	sa := &corev1.ServiceAccount{Namespace: ns, Name: name}
	if err := kube.SubResource("token").Create(ctx, sa, req); err != nil {
		t.Fatal(err)
	}
	return req.Status.Token
}

// oidcIssuer serves an OIDC discovery document and signing keys, and signs ID tokens for
// the inbox's client ID with an email, whether the issuer verified it, and one group.
func oidcIssuer(t *testing.T) (string, func(email, group string, verified bool) string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: jose.JSONWebKey{Key: key, KeyID: "k1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer": srv.URL, "jwks_uri": srv.URL + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"},
			"authorization_endpoint": srv.URL + "/auth", "token_endpoint": srv.URL + "/token",
		})
	})
	mux.HandleFunc("/keys", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: key.Public(), KeyID: "k1", Algorithm: "RS256", Use: "sig"}}})
	})
	sign := func(email, group string, verified bool) string {
		token, err := jwt.Signed(signer).Claims(map[string]any{
			"iss": srv.URL, "aud": "inbox", "sub": email, "email": email, "email_verified": verified, "groups": []string{group},
			"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
		}).Serialize()
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	return srv.URL, sign
}

// listed returns the IDs of the inbox's tasks or runs, signed in as the tenant's person.
func listed(t *testing.T, ctx context.Context, tn *tenant, what string) []string {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, tn.inbox+"/v1/"+what, nil)
	req.Header.Set("Authorization", "Bearer "+tn.idToken)
	code, body := do(t, req)
	if code != http.StatusOK {
		t.Fatalf("%s listing %s: status %d: %s", tn.person, what, code, body)
	}
	var raw map[string]json.RawMessage
	var items []struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(body), &raw); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw[what], &items); err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, item := range items {
		out = append(out, item.ID)
	}
	return out
}

// respond approves a task as the tenant's person and returns the status.
func respond(t *testing.T, ctx context.Context, tn *tenant, task string) int {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, tn.inbox+"/v1/tasks/respond", strings.NewReader(fmt.Sprintf(`{"id":%q,"approved":true}`, task)))
	req.Header.Set("Authorization", "Bearer "+tn.idToken)
	code, _ := do(t, req)
	return code
}
