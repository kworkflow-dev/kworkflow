package main

import (
	"bytes"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// serverOn starts the server as a subprocess against the API server of env, with static
// tokens for alice and bob and the Person records in the namespace people.
func serverOn(t *testing.T, env *envtest.Environment) (cmd *exec.Cmd, url string, output *bytes.Buffer) {
	t.Helper()
	dir := t.TempDir()
	tokens, kubeconfig := filepath.Join(dir, "tokens.json"), filepath.Join(dir, "kubeconfig")
	for file, content := range map[string][]byte{
		tokens:     []byte(`{"alice-token": {"user": "alice"}, "bob-token": {"user": "bob"}}`),
		kubeconfig: env.KubeConfig,
	} {
		if err := os.WriteFile(file, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	signingKey, _ := inboxkey.Files(t)
	listen := freeAddr(t)
	output = &bytes.Buffer{}
	cmd = exec.Command(os.Args[0])
	cmd.Stdout, cmd.Stderr = output, output
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig, "TEMPORAL_ADDRESS=127.0.0.1:1", "OIDC_ISSUER=", "EVENT_NAMESPACES=",
		"KW_TEST_MAIN_ARGS=server --listen "+listen+" --metrics-addr "+freeAddr(t)+" --inbox-tokens "+tokens+" --response-signing-key "+signingKey+" --people-namespace people")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd, "http://" + listen, output
}

// The server that main builds asks the Person records: bob's is suspended, so his static
// token is refused, and alice, who has no record, gets past the check. Temporal is away, so
// what she gets is 503 from the list and not a refusal.
func TestTheServerRefusesASuspendedPerson(t *testing.T) {
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	kube, err := ctrlclient.New(env.Config, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range []ctrlclient.Object{
		&corev1.Namespace{Name: "people"},
		&v1alpha1.Person{Namespace: "people", Name: "bob", Spec: v1alpha1.PersonSpec{User: "bob", Suspended: true}},
	} {
		if err := kube.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	cmd, url, output := serverOn(t, env)
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	})
	tasks := func(token string) int {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url+"/v1/tasks", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			return 0
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	deadline := time.Now().Add(testutil.Scale(30 * time.Second))
	for code := tasks("bob-token"); code != http.StatusForbidden; code = tasks("bob-token") {
		if time.Now().After(deadline) {
			t.Fatalf("bob got %d, want 403\n%s", code, output)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if code := tasks("alice-token"); code != http.StatusServiceUnavailable {
		t.Errorf("alice got %d, want 503 from the task list\n%s", code, output)
	}
}

// An upgrade that didn't apply the CRDs: the API server has the older kinds and no Person.
func TestTheServerStopsWithoutThePersonCRD(t *testing.T) {
	older, err := filepath.Glob(filepath.Join("..", "..", "deploy", "crds", "kworkflow.dev_[^p]*.yaml"))
	if err != nil || len(older) != 3 {
		t.Fatalf("the CRDs other than people: %v, %v", older, err)
	}
	cmd, _, output := serverOn(t, testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: older, ErrorIfCRDPathMissing: true}))
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case err := <-exited:
		if err == nil || !bytes.Contains(output.Bytes(), []byte("apply the new CRDs")) {
			t.Errorf("exit: %v, want a failure that says to apply the new CRDs\n%s", err, output)
		}
	case <-time.After(testutil.Scale(60 * time.Second)):
		_ = cmd.Process.Kill()
		t.Fatalf("the server kept running\n%s", output)
	}
}
