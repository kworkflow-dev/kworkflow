package testutil

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// envtestTries is how many fresh Environments StartEnvtest starts before it gives up.
const envtestTries = 3

// Envtest skips the test without KUBEBUILDER_ASSETS and stops the control plane when the test ends.
func Envtest(t testing.TB, opts envtest.Environment) *envtest.Environment {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env, err := StartEnvtest(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stop envtest: %v", err)
		}
	})
	return env
}

// StartEnvtest starts again from opts, on new ports unless opts sets them, when the control plane
// doesn't come up, because envtest's own tries keep the port that a process took in between
// (TestStartEnvtestMovesOffATakenPort). Other errors return at once
// (TestStartEnvtestReturnsOtherErrorsAtOnce). The caller stops the result.
func StartEnvtest(opts envtest.Environment) (*envtest.Environment, error) {
	return startEnvtest(func(int) envtest.Environment { return opts })
}

func startEnvtest(opts func(try int) envtest.Environment) (*envtest.Environment, error) {
	var err error
	for try := range envtestTries {
		o := opts(try)
		// USE_EXISTING_CLUSTER=true would point envtest at the default kubeconfig's cluster,
		// which can be a live one (TestStartEnvtestIgnoresUseExistingCluster).
		o.UseExistingCluster = new(false)
		env := &o
		if _, err = env.Start(); err == nil {
			return env, nil
		}
		_ = env.Stop()
		if !strings.Contains(err.Error(), "failed to start the controlplane") {
			break
		}
		slog.Warn("envtest did not start", "try", try+1, "of", envtestTries, "error", err)
	}
	return nil, fmt.Errorf("start envtest: %w", err)
}
