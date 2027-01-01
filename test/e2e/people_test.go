//go:build e2e

package e2e

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/slackbridge"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// TestASuspendedPersonIsRefusedThroughTheBinary starts the server binary against an API server
// that holds a suspended Person for bob. His static token gets 403. An admin lifts the
// suspension, and the same token gets past the check with no restart. Dana, whose record says that an identity
// provider made her inactive, is refused the same way. GET /v1/admitted says
// the same, with the header that tells his 403 from that of carol, who has no record and may
// not act for alice.
func TestASuspendedPersonIsRefusedThroughTheBinary(t *testing.T) {
	kube, kubeconfig := testCluster(t)
	// The task list reads search attributes, which a fresh Temporal server lacks.
	if err := engine.RegisterSearchAttributes(t.Context(), dial(t).OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	bob := &v1alpha1.Person{Namespace: testNS, Name: "bob", Spec: v1alpha1.PersonSpec{User: "bob", Suspended: true}}
	dana := &v1alpha1.Person{Namespace: testNS, Name: "dana", Spec: v1alpha1.PersonSpec{User: "dana",
		SCIM: &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: "1", Inactive: v1alpha1.InactiveDisabled}}}
	apply(t, t.Context(), kube, &corev1.Namespace{Name: testNS}, bob, dana)

	dir := t.TempDir()
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"e2e-bob": {"user": "bob"}, "e2e-dana": {"user": "dana"}, "e2e-carol": {"user": "carol"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	server := &process{t: t, bin: buildBinary(t, dir), name: "server", log: filepath.Join(t.ArtifactDir(), "people-server.log"),
		env: []string{"KUBECONFIG=" + kubeconfig}, args: []string{"--inbox-tokens", tokensFile, "--event-namespaces", testNS}}
	server.start()
	t.Cleanup(server.crash)
	url := "http://" + server.addr("http") + "/v1/tasks"
	tasks := func() int {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer e2e-bob")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	waitFor(t, 30*time.Second, "bob to be refused", func() bool { return tasks() == http.StatusForbidden })
	admitted := func(token, impersonate string) (int, string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+server.addr("http")+"/v1/admitted", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if impersonate != "" {
			req.Header.Set("Impersonate-User", impersonate)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return resp.StatusCode, resp.Header.Get(httpx.ReasonHeader)
	}
	for _, c := range []struct {
		name, token, impersonate string
		status                   int
		reason                   string
	}{
		{"bob, who is suspended", "e2e-bob", "", http.StatusForbidden, inbox.PersonRefused},
		{"dana, who the identity provider made inactive", "e2e-dana", "", http.StatusForbidden, inbox.PersonRefused},
		{"carol, who has no record", "e2e-carol", "", http.StatusOK, ""},
		{"carol for alice, for whom she may not act", "e2e-carol", "alice", http.StatusForbidden, ""},
	} {
		if status, reason := admitted(c.token, c.impersonate); status != c.status || reason != c.reason {
			t.Fatalf("%s: got %d with the reason %q, want %d with %q", c.name, status, reason, c.status, c.reason)
		}
	}

	suspended := bob.DeepCopy()
	bob.Spec.Suspended = false
	if err := kube.Patch(t.Context(), bob, ctrlclient.MergeFrom(suspended)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "bob to be let in", func() bool { return tasks() == http.StatusOK })
	if status, reason := admitted("e2e-bob", ""); status != http.StatusOK || reason != "" {
		t.Fatalf("bob, whom the server takes again: got %d with the reason %q", status, reason)
	}
}

// TestTheBinaryTakesAPersonFromTheRecordOfTheirSlackAccount starts the server binary against an
// API server that holds alice's record, with a Slack account and a GitHub ID. A bridge with the
// grant for Slack accounts sends her account beside a name, and the server takes her for
// alice with the record's groups and her GitHub ID under githubID, whatever the name. An account
// that no record lists is nobody's, also beside carol's name, whom the bridge may act for. A
// caller with the grant for people acts as alice through her record and not as carol, who has none.
// A caller with the grant for readers alone reads as watcher and can't start a run or answer a
// task as watcher. A second record that lists alice's account makes
// the account nobody's. A caller without the grant gets 403 for any account.
func TestTheBinaryTakesAPersonFromTheRecordOfTheirSlackAccount(t *testing.T) {
	kube, kubeconfig := testCluster(t)
	if err := engine.RegisterSearchAttributes(t.Context(), dial(t).OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	account := v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T0123/U0456"}
	alice := &v1alpha1.Person{Namespace: testNS, Name: "alice", Spec: v1alpha1.PersonSpec{User: "alice", Groups: []v1alpha1.PrincipalName{"dev"},
		Accounts: []v1alpha1.Account{account, {System: v1alpha1.AccountGitHub, ID: "583231"}}}}
	names := func(resource string, names ...string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{resource}, Verbs: []string{"impersonate"}, ResourceNames: names}
	}
	bind := func(user string, rules ...rbacv1.PolicyRule) []ctrlclient.Object {
		return []ctrlclient.Object{
			&rbacv1.ClusterRole{Name: user, Rules: rules},
			&rbacv1.ClusterRoleBinding{Name: user, RoleRef: rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: user},
				Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: user}}},
		}
	}
	objects := append([]ctrlclient.Object{&corev1.Namespace{Name: testNS}, alice},
		append(bind("e2e-bridge", names("chataccounts", "slack"), names("people", "carol", "alice")), append(bind("e2e-by-name", names("people", "carol", "alice")), bind("e2e-reader", names("readers", "watcher"))...)...)...)
	apply(t, t.Context(), kube, objects...)

	dir := t.TempDir()
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"e2e-bridge": {"user": "e2e-bridge"}, "e2e-by-name": {"user": "e2e-by-name"}, "e2e-reader": {"user": "e2e-reader"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	server := &process{t: t, bin: buildBinary(t, dir), name: "server", log: filepath.Join(t.ArtifactDir(), "people-account-server.log"),
		env: []string{"KUBECONFIG=" + kubeconfig}, args: []string{"--inbox-tokens", tokensFile, "--event-namespaces", testNS}}
	server.start()
	t.Cleanup(server.crash)
	call := func(method, path, token, account, name string) (int, string, inbox.Admitted) {
		req, err := http.NewRequestWithContext(t.Context(), method, "http://"+server.addr("http")+path, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Impersonate-User", name)
		if account != "" {
			req.Header.Set(inbox.AccountHeader, account)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0, "", inbox.Admitted{}
		}
		defer resp.Body.Close()
		var who inbox.Admitted
		_ = json.NewDecoder(resp.Body).Decode(&who)
		return resp.StatusCode, resp.Header.Get(httpx.ReasonHeader), who
	}
	admitted := func(token, account, name string) (int, string, inbox.Admitted) {
		return call(http.MethodGet, "/v1/admitted", token, account, name)
	}
	waitFor(t, 30*time.Second, "the server to take alice from her record", func() bool {
		status, _, who := admitted("e2e-bridge", "slack:T0123/U0456", "alice")
		return status == http.StatusOK && who.User == "alice"
	})
	want := inbox.Admitted{Source: inbox.SourceRecord, User: "alice", Groups: []string{"dev"},
		Accounts: map[string]string{"slack": "T0123/U0456", engine.GitHubIDAccount: "583231"}}
	for _, name := range []string{"alice", "carol", ""} {
		if status, _, who := admitted("e2e-bridge", "slack:T0123/U0456", name); status != http.StatusOK || !reflect.DeepEqual(who, want) {
			t.Fatalf("alice by her account beside the name %q: got %d and %+v, want %+v", name, status, who, want)
		}
	}
	if status, reason, _ := admitted("e2e-bridge", "slack:T0123/U0999", "carol"); status != http.StatusForbidden || reason != inbox.NoRecord {
		t.Fatalf("an account that no record lists: got %d with the reason %q", status, reason)
	}
	delete(want.Accounts, "slack")
	if status, _, who := admitted("e2e-by-name", "", "alice"); status != http.StatusOK || !reflect.DeepEqual(who, want) {
		t.Fatalf("alice by her name: got %d and %+v, want %+v", status, who, want)
	}
	if status, reason, _ := admitted("e2e-by-name", "", "carol"); status != http.StatusForbidden || reason != inbox.NoRecord {
		t.Fatalf("a name that no record has: got %d with the reason %q", status, reason)
	}
	if status, _, who := admitted("e2e-reader", "", "watcher"); status != http.StatusOK || who.User != "watcher" || who.Source != inbox.SourceReader {
		t.Fatalf("a channel's reader: got %d and %+v", status, who)
	}
	for _, path := range []string{"/v1/runs/" + testNS + "/w", "/v1/tasks/respond"} {
		if status, _, _ := call(http.MethodPost, path, "e2e-reader", "", "watcher"); status != http.StatusForbidden {
			t.Fatalf("POST %s as a channel's reader: got %d", path, status)
		}
	}
	for _, account := range []string{"slack:T0123/U0456", "slack:T0123/U0999"} {
		if status, reason, _ := admitted("e2e-by-name", account, "alice"); status != http.StatusForbidden || reason != "" {
			t.Fatalf("%s from a caller without the grant: got %d with the reason %q", account, status, reason)
		}
	}

	apply(t, t.Context(), kube, &v1alpha1.Person{Namespace: testNS, Name: "mallory", Spec: v1alpha1.PersonSpec{User: "mallory", Accounts: []v1alpha1.Account{account}}})
	waitFor(t, 30*time.Second, "an account that two records list to be nobody's", func() bool {
		status, reason, _ := admitted("e2e-bridge", "slack:T0123/U0456", "alice")
		return status == http.StatusForbidden && reason == inbox.PersonRefused
	})
}

// TestAPushedPersonSignsInAndIsRefusedOnceRemovedThroughTheBinary starts the server binary with SCIM against an
// API server that holds jan's record, which has only a Slack account and was handed over to the push. Pocket
// ID's requests make pia's record, and add jan's sign-in to his, with no second record for either. Each then
// signs in with an ID token whose subject is the pushed ID. The SCIM token opens nothing but /scim/v2/, and an
// inbox token doesn't open that. A DELETE refuses pia, and a push with her active brings her back.
func TestAPushedPersonSignsInAndIsRefusedOnceRemovedThroughTheBinary(t *testing.T) {
	kube, kubeconfig := testCluster(t)
	if err := engine.RegisterSearchAttributes(t.Context(), dial(t).OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	jan := &v1alpha1.Person{Namespace: testNS, Name: "jan", Spec: v1alpha1.PersonSpec{User: "jan", Groups: []v1alpha1.PrincipalName{"dev"},
		Accounts: []v1alpha1.Account{{System: v1alpha1.AccountSlack, ID: "T0123/U0456"}}, SCIM: &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: "j1"}}}
	apply(t, t.Context(), kube, &corev1.Namespace{Name: testNS}, jan)

	issuer, sign := testutil.OIDCIssuer(t)
	dir := t.TempDir()
	inboxTokens, scimTokens := filepath.Join(dir, "tokens.json"), filepath.Join(dir, "scim-tokens")
	const scimToken = "e2e-scim-token-0123456789abcdef0123456789"
	for file, content := range map[string]string{inboxTokens: `{"e2e-admin": {"user": "admin"}}`, scimTokens: scimToken + "\n"} {
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	server := &process{t: t, bin: buildBinary(t, dir), name: "server", log: filepath.Join(t.ArtifactDir(), "people-scim-server.log"),
		env: []string{"KUBECONFIG=" + kubeconfig}, args: []string{"--inbox-tokens", inboxTokens, "--event-namespaces", testNS, "--oidc-issuer", issuer,
			"--oidc-client-id", "inbox", "--oidc-username-claim", "sub", "--scim-tokens", scimTokens, "--scim-source", "pocket-id"}}
	server.start()
	t.Cleanup(server.crash)
	base := "http://" + server.addr("http")
	call := func(method, path, token, body string) (int, string, map[string]any) {
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/scim+json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, resp.Header.Get(httpx.ReasonHeader), out
	}
	push := func(method, path, id, active string) map[string]any {
		body := `{"externalId":"` + id + `","schemas":["urn:ietf:params:scim:schemas:core:2.0:User"],"userName":"` + id + `","active":` + active + `,"emails":[{"value":"` + id + `@example.com","type":"work","primary":true}]}`
		status, _, out := call(method, path, scimToken, body)
		if status/100 != 2 {
			t.Fatalf("%s %s: status %d: %v", method, path, status, out)
		}
		return out
	}
	waitFor(t, 30*time.Second, "the server to answer a push", func() bool {
		status, _, _ := call("GET", "/scim/v2/Users", scimToken, "")
		return status == http.StatusOK
	})
	push("POST", "/scim/v2/Users", "j1", "true")
	pia := push("POST", "/scim/v2/Users", "p1", "true")["id"].(string)

	var people v1alpha1.PersonList
	if err := kube.List(t.Context(), &people, ctrlclient.InNamespace(testNS)); err != nil || len(people.Items) != 2 {
		t.Fatalf("the push made %d records, want 2 (jan's, and pia's): %v", len(people.Items), err)
	}
	signedIn := func(subject string) (int, string, string) {
		token := sign(map[string]any{"sub": subject})
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/v1/admitted", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var who inbox.Admitted
		_ = json.NewDecoder(resp.Body).Decode(&who)
		return resp.StatusCode, resp.Header.Get(httpx.ReasonHeader), who.User
	}
	waitFor(t, 30*time.Second, "pia to sign in with no operator", func() bool {
		status, _, user := signedIn("p1")
		return status == http.StatusOK && user == issuer+"#p1"
	})
	waitFor(t, 30*time.Second, "jan to sign in as his own record", func() bool {
		status, _, user := signedIn("j1")
		return status == http.StatusOK && user == "jan"
	})

	if status, _, _ := call("GET", "/v1/tasks", scimToken, ""); status != http.StatusUnauthorized && status != http.StatusForbidden {
		t.Fatalf("the SCIM token at the inbox: status %d, want a refusal", status)
	}
	if status, _, _ := call("GET", "/scim/v2/Users", "e2e-admin", ""); status != http.StatusUnauthorized {
		t.Fatalf("an inbox token at /scim/v2/: status %d, want 401", status)
	}

	push("DELETE", "/scim/v2/Users/"+pia, "p1", "true")
	waitFor(t, 30*time.Second, "pia to be refused once removed", func() bool {
		status, reason, _ := signedIn("p1")
		return status == http.StatusForbidden && reason == inbox.PersonRefused
	})
	push("PUT", "/scim/v2/Users/"+pia, "p1", "true")
	waitFor(t, 30*time.Second, "pia to be let in again", func() bool {
		status, _, _ := signedIn("p1")
		return status == http.StatusOK
	})
}

// TestAPushedPersonWritesTwiceAndApprovesThroughTheBinary starts the server binary with SCIM and connect-by-email
// against an API server. Pocket ID's push makes pia's record, with an address and no Slack account. A bridge that
// may act for Slack accounts asks for her account: the server knows nobody. The bridge connects it by the address
// that Slack confirmed, and a wrong address, a second account and a second connect with another address add
// nothing. Her second message is hers: the server takes her for her record, and her approval of a run's task, which
// the run's policy gives to her name alone, finishes the run.
func TestAPushedPersonWritesTwiceAndApprovesThroughTheBinary(t *testing.T) {
	kube, kubeconfig := testCluster(t)
	tc := dial(t)
	if err := engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	const bridge = "system:serviceaccount:" + testNS + ":slack-bridge"
	grant := []ctrlclient.Object{
		&corev1.Namespace{Name: testNS},
		&corev1.ServiceAccount{Namespace: testNS, Name: "slack-bridge"},
		&rbacv1.ClusterRole{Name: "e2e-slack", Rules: []rbacv1.PolicyRule{{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"chataccounts"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"slack"}}}},
		&rbacv1.ClusterRoleBinding{Name: "e2e-slack", RoleRef: rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "e2e-slack"},
			Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: bridge}}},
	}
	apply(t, t.Context(), kube, grant...)
	bridgeToken := serviceAccountToken(t, t.Context(), kube, testNS, "slack-bridge", "kworkflow-inbox")

	issuer, _ := testutil.OIDCIssuer(t)
	dir := t.TempDir()
	inboxTokens, scimTokens := filepath.Join(dir, "tokens.json"), filepath.Join(dir, "scim-tokens")
	const scimToken = "e2e-scim-token-0123456789abcdef0123456789"
	for file, content := range map[string]string{inboxTokens: `{"e2e-admin": {"user": "admin"}}`, scimTokens: scimToken + "\n"} {
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	server := &process{t: t, bin: buildBinary(t, dir), name: "server", log: filepath.Join(t.ArtifactDir(), "people-connect-server.log"),
		env: []string{"KUBECONFIG=" + kubeconfig}, args: []string{"--inbox-tokens", inboxTokens, "--event-namespaces", testNS, "--oidc-issuer", issuer,
			"--oidc-client-id", "inbox", "--oidc-username-claim", "sub", "--scim-tokens", scimTokens, "--scim-source", "pocket-id", "--connect-by-email",
			"--inbox-token-audience", "kworkflow-inbox"}}
	server.start()
	t.Cleanup(server.crash)
	base := "http://" + server.addr("http")
	call := func(method, path, token, account, body string) (int, string, map[string]any) {
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		if account != "" {
			req.Header.Set(inbox.AccountHeader, account)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, resp.Header.Get(httpx.ReasonHeader), out
	}
	waitFor(t, 30*time.Second, "the server to answer a push", func() bool {
		status, _, _ := call("GET", "/scim/v2/Users", scimToken, "", "")
		return status == http.StatusOK
	})
	if status, _, out := call("POST", "/scim/v2/Users", scimToken, "", `{"externalId":"p1","userName":"pia","displayName":"Pia *Doe*","active":true,"emails":[{"value":"Pia@example.com","type":"work","primary":true}]}`); status != http.StatusCreated {
		t.Fatalf("push pia: %d %v", status, out)
	}
	pia := issuer + "#p1"

	// The run waits for pia's approval, and nobody else's.
	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Temporal: tc}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	runID := "connect-e2e-" + queue
	if _, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: runID, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{
		Definition: ir.Definition{Version: ir.Version, Namespace: testNS, Name: "connect", Digest: "sha256:connect", Steps: []ir.Step{{
			Name: "ship", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
			Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{pia}}, Title: "Ship it?"}}}},
		Initiator: "octobob", InitiatorSystem: engine.SystemGitHub,
	}); err != nil {
		t.Fatal(err)
	}

	account := "slack:T1/UPIA"
	waitFor(t, 30*time.Second, "the server to tell pia's account from nobody's", func() bool {
		status, reason, _ := call("GET", "/v1/admitted", bridgeToken, account, "")
		return status == http.StatusForbidden && reason == inbox.NoRecord
	})
	connect := func(account, address string) (int, string, map[string]any) {
		return call("POST", "/v1/connect", bridgeToken, account, `{"address":"`+address+`"}`)
	}
	if status, reason, _ := connect(account, "somebody@example.com"); status != http.StatusForbidden || reason != inbox.NoRecord {
		t.Fatalf("an address that no pushed person has: %d with the reason %q", status, reason)
	}
	if status, _, _ := call("POST", "/v1/connect", bridgeToken, account, `{}`); status != http.StatusBadRequest {
		t.Fatalf("a connect without an address: %d", status)
	}
	if status, _, out := connect(account, "pia@EXAMPLE.com"); status != http.StatusOK || out["name"] != "Pia *Doe*" {
		t.Fatalf("pia's address in other letters: %d %v", status, out)
	}
	if status, _, out := connect(account, "pia@example.com"); status != http.StatusOK || out["name"] != "Pia *Doe*" {
		t.Fatalf("the same account again: %d %v", status, out)
	}
	if status, reason, _ := connect("slack:T1/UOTHER", "pia@example.com"); status != http.StatusForbidden || reason != inbox.NoRecord {
		t.Fatalf("a second Slack account for her record: %d with the reason %q", status, reason)
	}

	// Her second message is hers, and so is her approval.
	waitFor(t, 30*time.Second, "the server to take pia's account for her record", func() bool {
		status, _, out := call("GET", "/v1/admitted", bridgeToken, account, "")
		return status == http.StatusOK && out["user"] == pia
	})
	if status, reason, _ := call("GET", "/v1/admitted", bridgeToken, "slack:T1/UOTHER", ""); status != http.StatusForbidden || reason != inbox.NoRecord {
		t.Fatalf("the other account: %d with the reason %q", status, reason)
	}
	var task string
	waitFor(t, 30*time.Second, "pia to see the task", func() bool {
		status, _, out := call("GET", "/v1/tasks", bridgeToken, account, "")
		items, _ := out["tasks"].([]any)
		if status == http.StatusOK && len(items) == 1 {
			task, _ = items[0].(map[string]any)["id"].(string)
		}
		return task != ""
	})
	if status, _, out := call("POST", "/v1/tasks/respond", bridgeToken, account, `{"id":"`+task+`","approved":true}`); status != http.StatusOK {
		t.Fatalf("pia approving %s: %d %v", task, status, out)
	}
	waitFor(t, time.Minute, "the run to complete", func() bool {
		d, err := tc.DescribeWorkflow(t.Context(), runID, "")
		return err == nil && d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	})
	var people v1alpha1.PersonList
	if err := kube.List(t.Context(), &people, ctrlclient.InNamespace(testNS)); err != nil || len(people.Items) != 1 {
		t.Fatalf("records: %d, want 1: %v", len(people.Items), err)
	}
	if got := people.Items[0].Spec.Accounts; len(got) != 2 || got[1] != (v1alpha1.Account{System: v1alpha1.AccountSlack, ID: "T1/UPIA"}) {
		t.Fatalf("pia's accounts: %+v", got)
	}
}

// TestAGroupOfPushedPeopleAnswersATaskThroughTheBinary starts the server binary with SCIM against an API server
// that holds jan and ida, pushed people who sign in. Pocket ID's POST makes the group Site Team with jan in it.
// A run waits for the group pocket-id:Site Team alone. Jan sees the task and ida doesn't. Once a PUT drops him,
// his list is empty and his approval is refused. Once a PUT lists him again, he approves and the run
// completes. A DELETE removes the group.
func TestAGroupOfPushedPeopleAnswersATaskThroughTheBinary(t *testing.T) {
	kube, kubeconfig := testCluster(t)
	tc := dial(t)
	if err := engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	issuer, sign := testutil.OIDCIssuer(t)
	jan := &v1alpha1.Person{Namespace: testNS, Name: "jan", Spec: v1alpha1.PersonSpec{User: "jan", Groups: []v1alpha1.PrincipalName{"dev"},
		Accounts: []v1alpha1.Account{{System: v1alpha1.AccountOIDC, ID: issuer + "#j1"}}, SCIM: &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: "j1"}}}
	ida := &v1alpha1.Person{Namespace: testNS, Name: "ida", Spec: v1alpha1.PersonSpec{User: "ida",
		Accounts: []v1alpha1.Account{{System: v1alpha1.AccountOIDC, ID: issuer + "#i1"}}, SCIM: &v1alpha1.PersonSCIM{Source: "pocket-id", ExternalID: "i1"}}}
	apply(t, t.Context(), kube, &corev1.Namespace{Name: testNS}, jan, ida)

	dir := t.TempDir()
	inboxTokens, scimTokens := filepath.Join(dir, "tokens.json"), filepath.Join(dir, "scim-tokens")
	const scimToken = "e2e-scim-token-0123456789abcdef0123456789"
	for file, content := range map[string]string{inboxTokens: `{"e2e-admin": {"user": "admin"}}`, scimTokens: scimToken + "\n"} {
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	server := &process{t: t, bin: buildBinary(t, dir), name: "server", log: filepath.Join(t.ArtifactDir(), "people-groups-server.log"),
		env: []string{"KUBECONFIG=" + kubeconfig}, args: []string{"--inbox-tokens", inboxTokens, "--event-namespaces", testNS, "--oidc-issuer", issuer,
			"--oidc-client-id", "inbox", "--oidc-username-claim", "sub", "--scim-tokens", scimTokens, "--scim-source", "pocket-id"}}
	server.start()
	t.Cleanup(server.crash)
	base := "http://" + server.addr("http")
	group := func(method, path string, members ...types.UID) string {
		var list []string
		for _, m := range members {
			list = append(list, `{"value":"`+string(m)+`"}`)
		}
		body := `{"externalId":"s1","schemas":["urn:ietf:params:scim:schemas:core:2.0:Group"],"displayName":"Site Team","members":[` + strings.Join(list, ",") + `]}`
		req, err := http.NewRequestWithContext(t.Context(), method, base+"/scim/v2/Groups"+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+scimToken)
		req.Header.Set("Content-Type", "application/scim+json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out struct{ ID string }
		_ = json.NewDecoder(resp.Body).Decode(&out)
		if resp.StatusCode/100 != 2 {
			t.Fatalf("%s /Groups%s: status %d", method, path, resp.StatusCode)
		}
		return out.ID
	}
	call := func(method, path, subject, body string) (int, map[string]any) {
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+sign(map[string]any{"sub": subject}))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	tasks := func(subject string) []any {
		status, out := call("GET", "/v1/tasks", subject, "")
		items, _ := out["tasks"].([]any)
		if status != http.StatusOK {
			return nil
		}
		return items
	}

	waitFor(t, 30*time.Second, "the server to answer a push", func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+"/scim/v2/Groups", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+scimToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	id := group("POST", "", jan.UID)

	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Temporal: tc}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	runID := "groups-e2e-" + queue
	if _, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: runID, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{
		Definition: ir.Definition{Version: ir.Version, Namespace: testNS, Name: "groups", Digest: "sha256:groups", Steps: []ir.Step{{
			Name: "ship", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
			Approval: &ir.ApprovalStep{Policy: ir.Policy{Groups: []string{"pocket-id:Site Team"}}, Title: "Ship it?"}}}},
		Initiator: "octobob", InitiatorSystem: engine.SystemGitHub,
	}); err != nil {
		t.Fatal(err)
	}
	var task string
	waitFor(t, 30*time.Second, "jan to see the task of his group", func() bool {
		if items := tasks("j1"); len(items) == 1 {
			task, _ = items[0].(map[string]any)["id"].(string)
		}
		return task != ""
	})
	if items := tasks("i1"); len(items) != 0 {
		t.Fatalf("ida, who is in no group, sees %d tasks", len(items))
	}

	group("PUT", "/"+id)
	waitFor(t, 30*time.Second, "jan to lose the task once the group drops him", func() bool { return len(tasks("j1")) == 0 })
	if status, _ := call("POST", "/v1/tasks/respond", "j1", `{"id":"`+task+`","approved":true}`); status == http.StatusOK {
		t.Fatal("jan approved a task of a group that dropped him")
	}

	group("PUT", "/"+id, jan.UID)
	waitFor(t, 30*time.Second, "jan to approve again", func() bool {
		status, _ := call("POST", "/v1/tasks/respond", "j1", `{"id":"`+task+`","approved":true}`)
		return status == http.StatusOK
	})
	waitFor(t, time.Minute, "the run to complete", func() bool {
		d, err := tc.DescribeWorkflow(t.Context(), runID, "")
		return err == nil && d.Status == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	})
	group("DELETE", "/"+id)
	var groups v1alpha1.GroupList
	waitFor(t, 30*time.Second, "the group to be gone", func() bool {
		return kube.List(t.Context(), &groups, ctrlclient.InNamespace(testNS)) == nil && len(groups.Items) == 0
	})
}

// TestAHandMadeGroupAnswersATaskThroughTheBinary starts the server with SCIM off. Jan's record lists no group, a
// hand-made Group lists him, and a task that names the Group is his to answer. Once the Group no longer lists him, the
// server stops showing him the other task and refuses his answer.
func TestAHandMadeGroupAnswersATaskThroughTheBinary(t *testing.T) {
	kube, kubeconfig := testCluster(t)
	tc := dial(t)
	if err := engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	issuer, sign := testutil.OIDCIssuer(t)
	jan := &v1alpha1.Person{Namespace: testNS, Name: "jan", Spec: v1alpha1.PersonSpec{User: "jan",
		Accounts: []v1alpha1.Account{{System: v1alpha1.AccountOIDC, ID: issuer + "#j1"}}}}
	team := &v1alpha1.Group{Namespace: testNS, Name: "release-approvers", Spec: v1alpha1.GroupSpec{Users: []v1alpha1.PrincipalName{"jan"}}}
	apply(t, t.Context(), kube, &corev1.Namespace{Name: testNS}, jan, team)

	dir := t.TempDir()
	inboxTokens := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(inboxTokens, []byte(`{"e2e-admin": {"user": "admin"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	server := &process{t: t, bin: buildBinary(t, dir), name: "server", log: filepath.Join(t.ArtifactDir(), "people-hand-groups-server.log"),
		env: []string{"KUBECONFIG=" + kubeconfig}, args: []string{"--inbox-tokens", inboxTokens, "--event-namespaces", testNS, "--oidc-issuer", issuer,
			"--oidc-client-id", "inbox", "--oidc-username-claim", "sub"}}
	server.start()
	t.Cleanup(server.crash)
	base := "http://" + server.addr("http")
	call := func(method, path, body string) (int, map[string]any) {
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+sign(map[string]any{"sub": "j1"}))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	tasks := func() map[string]bool {
		status, out := call("GET", "/v1/tasks", "")
		ids := map[string]bool{}
		items, _ := out["tasks"].([]any)
		for _, item := range items {
			if id, ok := item.(map[string]any)["id"].(string); ok && status == http.StatusOK {
				ids[id] = true
			}
		}
		return ids
	}

	queue := testutil.Queue(t)
	w := testutil.Worker(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Temporal: tc}, inboxkey.Keys)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	for _, run := range []string{"first", "second"} {
		if _, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: "hand-groups-" + run + "-" + queue, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{
			Definition: ir.Definition{Version: ir.Version, Namespace: testNS, Name: "groups-" + run, Digest: "sha256:groups-" + run, Steps: []ir.Step{{
				Name: "ship", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
				Approval: &ir.ApprovalStep{Policy: ir.Policy{Groups: []string{"release-approvers"}}, Title: "Ship it?"}}}},
			Initiator: "octobob", InitiatorSystem: engine.SystemGitHub,
		}); err != nil {
			t.Fatal(err)
		}
	}
	var seen map[string]bool
	waitFor(t, 30*time.Second, "jan to see both tasks of the Group", func() bool { seen = tasks(); return len(seen) == 2 })
	var first, second string
	for id := range seen {
		if first == "" {
			first = id
		} else {
			second = id
		}
	}
	if status, _ := call("POST", "/v1/tasks/respond", `{"id":"`+first+`","approved":true}`); status != http.StatusOK {
		t.Fatalf("jan's answer for the Group got %d", status)
	}

	team.Spec.Users = []v1alpha1.PrincipalName{"nobody"}
	if err := kube.Update(t.Context(), team); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "jan to lose the task once the Group drops him", func() bool { return len(tasks()) == 0 })
	if status, _ := call("POST", "/v1/tasks/respond", `{"id":"`+second+`","approved":true}`); status == http.StatusOK {
		t.Fatal("jan approved a task of a Group that dropped him")
	}
}

// linkServer is the server binary with links on and no SCIM, against an API server that holds a record that an
// operator made for pia's sign-in name. The bridge's token may act for Slack accounts. call posts to a route of the
// server as the holder of token, for the account if one is given, and gives the status and the JSON answer.
type linkServer struct {
	kube        ctrlclient.Client
	pia         *v1alpha1.Person
	bridgeToken string
	base        string
	sign        func(claims map[string]any) string
	call        func(path, token, account, body string) (int, map[string]any)
}

// startLinkServer starts that server and waits for it.
func startLinkServer(t *testing.T) (l linkServer) {
	kube, kubeconfig := testCluster(t)
	l.kube = kube
	if err := engine.RegisterSearchAttributes(t.Context(), dial(t).OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	var issuer string
	issuer, l.sign = testutil.OIDCIssuer(t)
	const bridge = "system:serviceaccount:" + testNS + ":slack-bridge"
	l.pia = &v1alpha1.Person{Namespace: testNS, Name: people.NameFor(issuer + "#p1"), Spec: v1alpha1.PersonSpec{User: v1alpha1.PrincipalName(issuer + "#p1")}}
	apply(t, t.Context(), kube, &corev1.Namespace{Name: testNS}, l.pia,
		&corev1.ServiceAccount{Namespace: testNS, Name: "slack-bridge"},
		&rbacv1.ClusterRole{Name: "e2e-slack", Rules: []rbacv1.PolicyRule{{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"chataccounts"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"slack"}}}},
		&rbacv1.ClusterRoleBinding{Name: "e2e-slack", RoleRef: rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "e2e-slack"},
			Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: bridge}}})
	l.bridgeToken = serviceAccountToken(t, t.Context(), kube, testNS, "slack-bridge", "kworkflow-inbox")

	server := &process{t: t, bin: buildBinary(t, t.TempDir()), name: "server", log: filepath.Join(t.ArtifactDir(), "people-link-server.log"),
		env: []string{"KUBECONFIG=" + kubeconfig}, args: []string{"--event-namespaces", testNS, "--oidc-issuer", issuer, "--oidc-client-id", "inbox",
			"--oidc-username-claim", "sub", "--connect-link-url", "https://inbox.example.com", "--inbox-token-audience", "kworkflow-inbox"}}
	server.start()
	t.Cleanup(server.crash)
	l.base = "http://" + server.addr("http")
	l.call = func(path, token, account, body string) (int, map[string]any) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, l.base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		if account != "" {
			req.Header.Set(inbox.AccountHeader, account)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	return l
}

// TestAPersonConnectsASlackAccountWithALinkThroughTheBinary has a bridge ask the server for a link for a Slack account
// that no record lists. Pia opens it with her ID token: the page's first call says the accounts match and changes
// nothing, the second connects, and the record lists the Slack account.
func TestAPersonConnectsASlackAccountWithALinkThroughTheBinary(t *testing.T) {
	l := startLinkServer(t)
	kube, pia, sign, call, bridgeToken := l.kube, l.pia, l.sign, l.call, l.bridgeToken
	var link string
	waitFor(t, 30*time.Second, "the bridge to get a link", func() bool {
		status, out := call("/v1/connect", bridgeToken, "slack:T1/UPIA", `{"address":"pia@example.com","handle":"@pia","workspace":"Acme"}`)
		url, _ := out["url"].(string)
		_, link, _ = strings.Cut(url, "/?link=")
		return status == http.StatusOK && link != ""
	})
	token := sign(map[string]any{"sub": "p1", "email": "pia@example.com", "email_verified": true})
	for _, connect := range []bool{false, true} {
		status, out := call("/v1/connect/link", token, "", `{"link":"`+link+`","connect":`+strconv.FormatBool(connect)+`}`)
		want := map[bool]string{false: "ready", true: "connected"}[connect]
		if status != http.StatusOK || out["state"] != want || out["match"] != true {
			t.Fatalf("connect %v: %d %v, want state %s and a match", connect, status, out, want)
		}
		var got v1alpha1.Person
		if err := kube.Get(t.Context(), ctrlclient.ObjectKeyFromObject(pia), &got); err != nil {
			t.Fatal(err)
		}
		if listed := len(got.Spec.Accounts) == 1; listed != connect {
			t.Fatalf("after connect %v the record lists %v", connect, got.Spec.Accounts)
		}
	}
}

// TestAStrangerConnectsFromSlackWithTheButtonThroughTheBinary has a bridge, with a fake Slack, take a person whom no
// record lists, the server binary with links on, and the API server. Pia uses /kw and reads a private note with a
// button. The button's link opens with her ID token and connects her, and her next command is served: the bridge
// doesn't wait for the rest of its earlier answer.
func TestAStrangerConnectsFromSlackWithTheButtonThroughTheBinary(t *testing.T) {
	l := startLinkServer(t)
	fs := fakeslack.New(t, []string{"users:read", "users:read.email"})
	t.Cleanup(fs.Close)
	fs.SetUser("UPIA", map[string]any{"team_id": "T1", "name": "pia", "is_email_confirmed": true, "profile": map[string]any{"email": "pia@example.com"}})
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(l.bridgeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	api := slack.New("xoxb-e2e", slack.OptionAPIURL(fs.URL+"/api/"), slack.OptionHTTPClient(slackbridge.SlackClient(time.Minute)))
	ib := &slackbridge.Inbox{URL: l.base, TokenFile: tokenFile, HTTP: slackbridge.HTTPClient(time.Minute)}
	bridge := slackbridge.New(api, ib, slackbridge.Config{Connect: true}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	use := func(verb string) (said string, button slack.BlockElement) {
		before := len(fs.CommandReplies())
		bridge.HandleCommand(t.Context(), slack.SlashCommand{TeamID: "T1", UserID: "UPIA", Text: verb, Command: "/kw", ChannelID: "C1", ResponseURL: fs.URL + "/response"})
		replies := fs.CommandReplies()
		if len(replies) != before+1 {
			t.Fatalf("/kw %s got %d replies, want 1", verb, len(replies)-before)
		}
		for _, b := range fs.ReplyBlocks[before].BlockSet {
			if actions, ok := b.(*slack.ActionBlock); ok {
				button = actions.Elements.ElementSet[0]
			}
		}
		return replies[before], button
	}

	said, button := use("whoami")
	shown, ok := button.(*slack.ButtonBlockElement)
	if !ok || shown.Text.Text != "Connect my account" {
		t.Fatalf("Pia read %q with the button %v, want the button Connect my account", said, button)
	}
	opens, err := url.Parse(shown.URL)
	if err != nil || !strings.HasPrefix(shown.URL, "https://inbox.example.com/?link=kw1.") {
		t.Fatalf("the button opens %q: %v", shown.URL, err)
	}
	token := l.sign(map[string]any{"sub": "p1", "email": "pia@example.com", "email_verified": true})
	status, out := l.call("/v1/connect/link", token, "", `{"link":"`+opens.Query().Get("link")+`","connect":true}`)
	if status != http.StatusOK || out["state"] != "connected" {
		t.Fatalf("the link answered %d %v, want connected", status, out)
	}
	said, button = use("whoami")
	if button != nil || !strings.Contains(said, "Slack T1/UPIA") {
		t.Fatalf("after she connected, Pia read %q with the button %v, want her account", said, button)
	}
}
