//go:build e2e

package e2e

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/tools/clientcmd"
)

// TestDisposableClusterRefusesARealCluster checks the guard every cluster test passes through: only a
// kubeconfig whose current context kind or vcluster named is accepted, and an unset KUBECONFIG is
// refused rather than falling back to the cluster the test runs in.
func TestDisposableClusterRefusesARealCluster(t *testing.T) {
	for context, accepted := range map[string]bool{
		"kind-kw-e2e":                   true,
		"vcluster_my-vcluster_dev_host": true,
		"production":                    false,
		"default":                       false,
		"prod-kind-mirror":              false,
		"admin@vcluster_lookalike":      false,
	} {
		t.Run(context, func(t *testing.T) {
			t.Setenv("KUBECONFIG", writeKubeconfig(t, t.TempDir(), context, "https://127.0.0.1:6443"))
			path, err := disposableKubeconfig(t.TempDir())
			if !accepted {
				if err == nil {
					t.Fatal("accepted a cluster that isn't disposable")
				}
				return
			}
			if err != nil {
				t.Fatalf("refused a disposable cluster: %v", err)
			}
			if cfg, err := clientcmd.BuildConfigFromFlags("", path); err != nil || cfg.Host != "https://127.0.0.1:6443" {
				t.Fatalf("the checked kubeconfig doesn't name the cluster: %v", err)
			}
		})
	}
	t.Run("unset", func(t *testing.T) {
		t.Setenv("KUBECONFIG", "")
		if _, err := disposableKubeconfig(t.TempDir()); err == nil {
			t.Fatal("accepted an unset KUBECONFIG")
		}
	})
}

// TestFixtureStartsNothingWithoutADisposableCluster runs newFixture in a child test process
// with KUBECONFIG unset and a ~/.kube/config that names a listener. The fixture must fail
// before any binary starts, so neither that listener nor the one in TEMPORAL_ADDRESS sees a
// connection.
func TestFixtureStartsNothingWithoutADisposableCluster(t *testing.T) {
	if os.Getenv("KW_E2E_FIXTURE_CHILD") != "" {
		newFixture(t, t.Context())
		return
	}
	var kubeRequests, temporalConns atomic.Int64
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		kubeRequests.Add(1)
		http.Error(w, "not a cluster", http.StatusServiceUnavailable)
	}))
	t.Cleanup(kube.Close)
	temporal, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = temporal.Close() })
	go func() {
		for {
			conn, err := temporal.Accept()
			if err != nil {
				return
			}
			temporalConns.Add(1)
			_ = conn.Close()
		}
	}()

	home := t.TempDir()
	if err := os.Mkdir(filepath.Join(home, ".kube"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeKubeconfig(t, filepath.Join(home, ".kube"), "production", kube.URL)
	// HOME moves, so the Go caches are named, for a build in the child if the guard regresses.
	caches, err := exec.Command("go", "env", "GOCACHE", "GOMODCACHE").Output()
	if err != nil {
		t.Fatal(err)
	}
	cache := strings.Fields(string(caches))
	child := exec.Command(os.Args[0], "-test.run=^TestFixtureStartsNothingWithoutADisposableCluster$", "-test.v", "-test.timeout=3m")
	child.Env = append(os.Environ(), "KW_E2E_FIXTURE_CHILD=1", "KUBECONFIG=", "HOME="+home,
		"TEMPORAL_ADDRESS="+temporal.Addr().String(), "GOCACHE="+cache[0], "GOMODCACHE="+cache[1])
	out, err := child.CombinedOutput()
	if err == nil {
		t.Fatalf("newFixture passed with no disposable cluster:\n%s", out)
	}
	if n, m := kubeRequests.Load(), temporalConns.Load(); n != 0 || m != 0 {
		t.Fatalf("~/.kube/config's cluster got %d requests and Temporal %d connections, so a binary ran:\n%s", n, m, out)
	}
	if !strings.Contains(string(out), "KUBECONFIG must name the kubeconfig of a disposable") {
		t.Fatalf("newFixture failed, but not at the cluster check:\n%s", out)
	}
}

// TestABinaryNeverInheritsKUBECONFIG starts the server with no KUBECONFIG of its own while the
// test's KUBECONFIG names a kind cluster. The server must not reach that cluster.
func TestABinaryNeverInheritsKUBECONFIG(t *testing.T) {
	var requests atomic.Int64
	honeypot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, "not a cluster", http.StatusServiceUnavailable)
	}))
	t.Cleanup(honeypot.Close)
	t.Setenv("KUBECONFIG", writeKubeconfig(t, t.TempDir(), "kind-honeypot", honeypot.URL))

	dir := t.TempDir()
	tokensFile := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokensFile, []byte(`{"`+aliceToken+`": {"user": "alice"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	server := &process{t: t, bin: buildBinary(t, dir), name: "server", log: filepath.Join(t.ArtifactDir(), "inherit-server.log"),
		args: []string{"--inbox-tokens", tokensFile, "--event-namespaces", testNS}}
	server.start()
	t.Cleanup(server.crash)
	server.waitFor(30*time.Second, "the server to reach for a cluster", func() bool {
		log, err := os.ReadFile(server.log)
		return err == nil && strings.Contains(string(log), `"msg":"watch people"`)
	})
	if n := requests.Load(); n != 0 {
		t.Fatalf("the cluster in the test's KUBECONFIG got %d requests from the server", n)
	}
}

// writeKubeconfig writes dir/config with one context, named context, for the cluster at
// server, and returns its path.
func writeKubeconfig(t *testing.T, dir, context, server string) string {
	t.Helper()
	path := filepath.Join(dir, "config")
	kubeconfig := `apiVersion: v1
kind: Config
clusters: [{name: c, cluster: {server: "` + server + `"}}]
users: [{name: u, user: {token: t}}]
contexts: [{name: "` + context + `", context: {cluster: c, user: u}}]
current-context: "` + context + `"
`
	if err := os.WriteFile(path, []byte(kubeconfig), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
