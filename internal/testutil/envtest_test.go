package testutil

import (
	"net"
	"net/url"
	"os"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func heldPort(t *testing.T) *url.URL {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return &url.URL{Scheme: "http", Host: l.Addr().String()}
}

func TestStartEnvtestMovesOffATakenPort(t *testing.T) {
	taken := heldPort(t)
	tries := 0
	env, err := startEnvtest(func(try int) envtest.Environment {
		tries++
		o := envtest.Environment{}
		if try == 0 {
			o.ControlPlane.Etcd = &envtest.Etcd{URL: taken}
		}
		return o
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	if tries != 2 {
		t.Errorf("started %d times, want 2: the taken port, then fresh ones", tries)
	}
	if env.Config == nil {
		t.Error("Config is nil")
	}
}

func TestStartEnvtestReturnsOtherErrorsAtOnce(t *testing.T) {
	heldPort(t) // skips without assets
	tries := 0
	_, err := startEnvtest(func(int) envtest.Environment {
		tries++
		return envtest.Environment{CRDDirectoryPaths: []string{"/nonexistent-crds"}, ErrorIfCRDPathMissing: true}
	})
	if err == nil || !strings.Contains(err.Error(), "nonexistent-crds") {
		t.Fatalf("err = %v, want one naming the CRD path", err)
	}
	if tries != 1 {
		t.Errorf("started %d times, want 1", tries)
	}
}

func TestStartEnvtestIgnoresUseExistingCluster(t *testing.T) {
	heldPort(t) // skips without assets
	t.Setenv("USE_EXISTING_CLUSTER", "true")
	t.Setenv("KUBECONFIG", "/nonexistent")
	env, err := StartEnvtest(envtest.Environment{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	if env.Config == nil || strings.Contains(env.Config.Host, "nonexistent") {
		t.Errorf("Config = %v, want the API server envtest started", env.Config)
	}
}
