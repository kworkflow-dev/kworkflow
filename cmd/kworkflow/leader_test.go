package main

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// Two controllers started with controllerOptions take turns: the second reconciles nothing
// while the first leads, and takes over once the first stops and releases the Lease,
// without overlapping a reconcile the first still has in flight.
func TestOneControllerReconcilesAtATime(t *testing.T) {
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

	var active atomic.Int32
	var stopping atomic.Bool
	reconciles := map[string]*atomic.Int32{"a": {}, "b": {}}
	other := map[string]string{"a": "b", "b": "a"}
	stop := map[string]func() error{}
	for name := range reconciles {
		mgr, err := ctrl.NewManager(cfg, controllerOptions("kworkflow-controller", "default"))
		if err != nil {
			t.Fatal(err)
		}
		err = ctrl.NewControllerManagedBy(mgr).Named("leader-" + name).For(&corev1.Namespace{}).
			WithOptions(controller.Options{SkipNameValidation: new(true)}).
			Complete(reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
				if active.Add(1) > 1 {
					t.Errorf("%s reconciles beside the other controller", name)
				}
				defer active.Add(-1)
				if !stopping.Load() && reconciles[other[name]].Load() > 0 {
					t.Errorf("%s and %s both reconcile while neither stops", name, other[name])
				}
				reconciles[name].Add(1)
				time.Sleep(200 * time.Millisecond)
				return reconcile.Result{}, nil
			}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- mgr.Start(ctx) }()
		stop[name] = sync.OnceValue(func() error {
			cancel()
			return <-done
		})
		t.Cleanup(func() { _ = stop[name]() })
	}

	var first string
	waitUntil(t, "a controller to reconcile", func() bool {
		for name, n := range reconciles {
			if n.Load() > 0 {
				first = name
			}
		}
		return first != ""
	})
	if err := kube.Create(t.Context(), &corev1.Namespace{Name: "late"}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, first+" to reconcile the new namespace", func() bool { return active.Load() == 1 })
	stopping.Store(true)
	leader := holder(t, kube)
	if err := stop[first](); err != nil {
		t.Fatalf("stop %s: %v", first, err)
	}
	if h := holder(t, kube); h == leader {
		t.Errorf("%s stopped still holding the Lease, so %s waits for it to expire", first, other[first])
	}
	waitUntil(t, other[first]+" to take over", func() bool { return reconciles[other[first]].Load() > 0 })
}

// Two releases' controllers in one namespace each name their own Lease, so each leads.
func TestControllersWithTheirOwnLeasesBothLead(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	for _, id := range []string{"a-controller", "b-controller"} {
		mgr, err := ctrl.NewManager(cfg, controllerOptions(id, "default"))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- mgr.Start(ctx) }()
		t.Cleanup(func() {
			cancel()
			<-done
		})
		select {
		case <-mgr.Elected():
		case <-time.After(testutil.Scale(30 * time.Second)):
			t.Fatalf("the controller with Lease %s never led", id)
		}
	}
}

func holder(t *testing.T, kube ctrlclient.Client) string {
	t.Helper()
	var lease coordinationv1.Lease
	if err := kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "default", Name: "kworkflow-controller"}, &lease); err != nil {
		t.Fatal(err)
	}
	return ptr.Deref(lease.Spec.HolderIdentity, "")
}

func waitUntil(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(testutil.Scale(30 * time.Second))
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
