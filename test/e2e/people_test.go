//go:build e2e

package e2e

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
)

// TestASuspendedPersonIsRefusedThroughTheBinary starts the server binary against an API server
// that holds a suspended Person for bob. His static token gets 403. An admin lifts the
// suspension, and the same token gets past the check with no restart. GET /v1/admitted says
// the same, with the header that tells his 403 from that of carol, who has no record and may
// not act for alice.
func TestASuspendedPersonIsRefusedThroughTheBinary(t *testing.T) {
	kube, kubeconfig := testCluster(t)
	// The task list reads search attributes, which a fresh Temporal server lacks.
	if err := engine.RegisterSearchAttributes(t.Context(), dial(t).OperatorService(), temporalNS); err != nil {
		t.Fatal(err)
	}
	bob := &v1alpha1.Person{Namespace: testNS, Name: "bob", Spec: v1alpha1.PersonSpec{User: "bob", Suspended: true}}
	apply(t, t.Context(), kube, &corev1.Namespace{Name: testNS}, bob)

	dir := t.TempDir()
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"e2e-bob": {"user": "bob"}, "e2e-carol": {"user": "carol"}}`), 0o600); err != nil {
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
