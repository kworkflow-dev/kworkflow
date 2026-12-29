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
)

// TestASuspendedPersonIsRefusedThroughTheBinary starts the server binary against an API server
// that holds a suspended Person for bob. His static token gets 403. An admin lifts the
// suspension, and the same token gets past the check with no restart.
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
	if err := os.WriteFile(tokensFile, []byte(`{"e2e-bob": {"user": "bob"}}`), 0o600); err != nil {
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

	suspended := bob.DeepCopy()
	bob.Spec.Suspended = false
	if err := kube.Patch(t.Context(), bob, ctrlclient.MergeFrom(suspended)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "bob to be let in", func() bool { return tasks() == http.StatusOK })
}
