package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// The worker reads a called run's Workflow from the API server and refuses this one, which
// lists no caller.
func TestWorkerReadsACalledWorkflow(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	// The package's other tests run workers without a Kubernetes client on the same queue.
	namespace := testNamespace + "-call"
	tc := testutil.Temporal(t, client.Options{Namespace: namespace})
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	child := &v1alpha1.Workflow{Namespace: "default", Name: "child", Spec: v1alpha1.WorkflowSpec{
		Steps: []v1alpha1.Step{{Name: "ask", Agent: &v1alpha1.AgentStep{AgentRef: v1alpha1.LocalRef{Name: "coder"}, Message: "go"}}},
	}}
	if err := kube.Create(t.Context(), child); err != nil {
		t.Fatal(err)
	}
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, env.KubeConfig, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", kubeconfig)

	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	_, keys := inboxkey.Files(t)
	go func() {
		stopped <- run(ctx, slog.New(slog.DiscardHandler), "worker",
			[]string{"--temporal-namespace", namespace, "--namespace", "default", "--metrics-addr", "127.0.0.1:0", "--response-keys-dir", keys})
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("worker: %v", err)
		}
	})

	id := "called-" + uuid.NewString()
	t.Cleanup(func() { terminateTree(tc, id) })
	called, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{
		Definition: ir.Definition{Namespace: "default", Name: "child"},
		Call:       &engine.Call{Ancestors: []string{"parent"}, Timeout: 10 * time.Minute},
	})
	if err != nil {
		t.Fatal(err)
	}
	err = called.Get(t.Context(), nil)
	if engine.ErrorType(err) != engine.ErrCallRefused || !strings.Contains(err.Error(), `doesn't list "parent"`) {
		t.Errorf("the run ended with %v, want CallRefused, because child lists no caller", err)
	}
	for events := tc.GetWorkflowHistory(t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT); events.HasNext(); {
		e, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil && a.StartToCloseTimeout.AsDuration() > time.Minute {
			t.Errorf("one read may take %s, so a stuck one leaves no time for another", a.StartToCloseTimeout.AsDuration())
		}
	}
}
