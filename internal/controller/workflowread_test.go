package controller

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	temporalclient "go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// workflowGetFaults fails GETs of the Workflow ns/wf at the HTTP layer: the next n of
// them, or every one until a deadline.
type workflowGetFaults struct {
	left    atomic.Int32
	until   atomic.Int64
	failed  atomic.Int32
	respond func(*http.Request) (*http.Response, error)
}

func (f *workflowGetFaults) config(cfg *rest.Config) *rest.Config {
	cfg = rest.CopyConfig(cfg)
	cfg.WrapTransport = func(next http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			if req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/namespaces/ns/workflows/wf") &&
				(f.left.Add(-1) >= 0 || time.Now().UnixNano() < f.until.Load()) {
				f.failed.Add(1)
				return f.respond(req)
			}
			return next.RoundTrip(req)
		})
	}
	return cfg
}

func etcdTimeout(req *http.Request) (*http.Response, error) {
	body := `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"etcdserver: request timed out","reason":"InternalError","code":500}`
	return &http.Response{StatusCode: http.StatusInternalServerError, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
}

func readTimeout(*http.Request) (*http.Response, error) {
	return nil, &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
}

// startAPIServer starts a kube-apiserver holding the Workflow ns/wf and a trigger that
// runs it every ten minutes.
func startAPIServer(t *testing.T) (*rest.Config, ctrlclient.Client) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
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
	for _, o := range []ctrlclient.Object{&corev1.Namespace{Name: "ns"}, workflow("p"), scheduledTrigger("*/10 * * * *")} {
		if err := kube.Create(t.Context(), o); err != nil {
			t.Fatal(err)
		}
	}
	return cfg, kube
}

// A Workflow read that fails for any reason but NotFound says nothing about the Workflow,
// so the reconcile returns the error for a retry and leaves the live schedule alone.
func TestAFailedLiveWorkflowReadIsRetriedNotPaused(t *testing.T) {
	cfg, kube := startAPIServer(t)
	faults := &workflowGetFaults{}
	live, err := ctrlclient.New(faults.config(cfg), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}
	r := &WorkflowTriggerReconciler{Client: kube, APIReader: live, Schedules: s}
	req := ctrl.Request{Namespace: "ns", Name: "t"}
	for range 3 {
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	for name, respond := range map[string]func(*http.Request) (*http.Response, error){"500": etcdTimeout, "timeout": readTimeout} {
		faults.respond = respond
		faults.left.Store(1)
		if _, err := r.Reconcile(t.Context(), req); err == nil {
			t.Errorf("%s: the reconcile hid the failed read, so nothing retries it", name)
		}
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("%s: the retry: %v", name, err)
		}
	}
	if n := s.count("pause"); n != 0 || s.stored[tenMinutesID].Paused {
		t.Errorf("a failed read paused the live schedule %d times (calls %v)", n, s.calls)
	}
}

// Under a running manager, a Workflow edit whose reads fail for a second lands once they
// succeed, and the schedule never pauses on the way.
func TestAWorkflowEditLandsAfterTheReadsRecover(t *testing.T) {
	cfg, kube := startAPIServer(t)
	faults := &workflowGetFaults{respond: etcdTimeout}
	mgr, err := ctrl.NewManager(faults.config(cfg), ctrl.Options{Scheme: v1alpha1.Scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Controller: ctrlconfig.Controller{SkipNameValidation: new(true)}})
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}
	if err := (&WorkflowTriggerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Schedules: s}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	digest := func() string {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.count("pause") != 0 {
			t.Fatalf("a failed read paused the live schedule (calls %v)", s.calls)
		}
		o, ok := s.stored[tenMinutesID]
		if !ok {
			return ""
		}
		return o.Action.(*temporalclient.ScheduleWorkflowAction).Args[0].(engine.RunInput).Definition.Digest
	}
	waitFor(t, "the schedule", func() bool { return digest() != "" })
	before := digest()

	faults.until.Store(time.Now().Add(time.Second).UnixNano())
	var wf v1alpha1.Workflow
	if err := kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "ns", Name: "wf"}, &wf); err != nil {
		t.Fatal(err)
	}
	wf.Spec.Steps[0].Approval.Title = "T2"
	if err := kube.Update(t.Context(), &wf); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the edit to reach the schedule", func() bool { return digest() != before })
	if faults.failed.Load() == 0 {
		t.Error("no Workflow GET failed, so the test checked nothing")
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(testutil.Scale(30 * time.Second))
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
