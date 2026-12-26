package testutil

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// envtestTries is how many fresh Environments StartEnvtest starts before it gives up.
const envtestTries = 3

// Envtest starts a kube-apiserver and etcd from opts and stops them when the test ends.
// It skips the test when KUBEBUILDER_ASSETS is unset. See StartEnvtest for the retry.
func Envtest(t testing.TB, opts envtest.Environment) *envtest.Environment {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env, err := StartEnvtest(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	return env
}

// StartEnvtest starts opts. When the control plane doesn't come up, it starts again from a
// fresh copy of opts, so etcd and the API server get new ports. envtest's own retry keeps
// the port it first picked, so a process that took it in between fails every try
// (TestStartEnvtestMovesOffATakenPort). Any other failure, such as a missing CRD path,
// returns at once (TestStartEnvtestReturnsOtherErrorsAtOnce). The caller stops the result.
func StartEnvtest(opts envtest.Environment) (*envtest.Environment, error) {
	return startEnvtest(func(int) envtest.Environment { return opts })
}

func startEnvtest(opts func(try int) envtest.Environment) (*envtest.Environment, error) {
	var err error
	for try := range envtestTries {
		o := opts(try)
		env := &o
		if _, err = env.Start(); err == nil {
			return env, nil
		}
		_ = env.Stop()
		if !strings.Contains(err.Error(), "failed to start the controlplane") {
			break
		}
	}
	return nil, fmt.Errorf("start envtest: %w", err)
}
