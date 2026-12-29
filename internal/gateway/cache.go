package gateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
)

// discoveryTimeout bounds each discovery request, as client-go's discovery client does by
// default, so the background load returns after its context ends
// (TestTheLoadStopsWhileDiscoveryHangs).
var discoveryTimeout = 32 * time.Second

// WatchTriggers starts an informer cache of the namespaces, or of every namespace when
// there are none, and starts listing EventSources, WorkflowTriggers and Workflows in the
// background. It returns before they are listed, so the server starts without the API server
// (TestWatchTriggersReturnsWithoutTheAPIServer). ready fails until all three are listed in
// every namespace, with the last error from the API server (TestReadyNamesTheRefusal), and
// reads only what the background loop recorded (TestReadyAnswersWhileDiscoveryHangs).
func WatchTriggers(ctx context.Context, g *errgroup.Group, cfg *rest.Config, namespaces []string) (_ ctrlcache.Cache, ready func(context.Context) error, err error) {
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, nil, err
	}
	discoveryCfg := rest.CopyConfig(cfg)
	discoveryCfg.Timeout = discoveryTimeout
	discoveryClient, err := rest.HTTPClientFor(discoveryCfg)
	if err != nil {
		return nil, nil, err
	}
	mapper, err := apiutil.NewDynamicRESTMapper(discoveryCfg, discoveryClient)
	if err != nil {
		return nil, nil, err
	}
	s := &syncState{}
	opts := ctrlcache.Options{
		Scheme:     v1alpha1.Scheme,
		HTTPClient: httpClient,
		Mapper:     mapper,
		DefaultWatchErrorHandler: func(ctx context.Context, r *toolscache.Reflector, err error) {
			s.failed(err)
			metrics.WatchErrors("triggers")(ctx, r, err)
		},
	}
	if len(namespaces) > 0 {
		opts.DefaultNamespaces = map[string]ctrlcache.Config{}
		for _, ns := range namespaces {
			opts.DefaultNamespaces[ns] = ctrlcache.Config{}
		}
	}
	c, err := ctrlcache.New(cfg, opts)
	if err != nil {
		return nil, nil, err
	}
	g.Go(func() error { return c.Start(ctx) })
	// With no informer yet, this waits only for Start, so a read right after it doesn't
	// fail with ErrCacheNotStarted (TestTriggersFollowTheInformer).
	if !c.WaitForCacheSync(ctx) {
		return nil, nil, ctx.Err()
	}
	// Not in g, because discovery ignores ctx and ends only at discoveryTimeout.
	go func() {
		for {
			listed, err := informersListed(ctx, c, mapper)
			if err != nil {
				s.failed(err)
			} else if listed {
				s.listed()
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
	return watched{c, namespaces}, s.ready, nil
}

// watched answers that an object in a namespace outside namespaces isn't found. The cache's own
// error has no type, so a caller who made up a namespace looked like an outage.
type watched struct {
	ctrlcache.Cache
	namespaces []string
}

func (w watched) Get(ctx context.Context, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
	if len(w.namespaces) > 0 && !slices.Contains(w.namespaces, key.Namespace) {
		return apierrors.NewNotFound(schema.GroupResource{Group: v1alpha1.GroupVersion.Group}, key.String())
	}
	return w.Cache.Get(ctx, key, obj, opts...)
}

// syncState is what WatchTriggers' background loop and the informers' watch error handler
// last saw.
type syncState struct {
	mu      sync.Mutex
	done    bool
	lastErr error
}

func (s *syncState) failed(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastErr = err
}

func (s *syncState) listed() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = true
}

func (s *syncState) ready(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.done:
		return nil
	case s.lastErr != nil:
		return fmt.Errorf("EventSources, WorkflowTriggers and Workflows not listed yet, last error: %w", s.lastErr)
	default:
		return errors.New("EventSources, WorkflowTriggers and Workflows not listed yet")
	}
}

// informersListed starts the informers that haven't started and reports whether all have
// listed every namespace. It discovers each kind before GetInformer does, because
// GetInformer discovers it while holding the lock that c takes to stop, so a hung discovery
// would keep c from stopping (TestReadyAnswersWhileDiscoveryHangs).
func informersListed(ctx context.Context, c ctrlcache.Cache, mapper meta.RESTMapper) (bool, error) {
	for _, kind := range []struct {
		name string
		obj  ctrlclient.Object
	}{{"EventSources", &v1alpha1.EventSource{}}, {"WorkflowTriggers", &v1alpha1.WorkflowTrigger{}}, {"Workflows", &v1alpha1.Workflow{}}} {
		gvk, err := apiutil.GVKForObject(kind.obj, v1alpha1.Scheme)
		if err != nil {
			return false, err
		}
		if _, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version); err != nil {
			return false, fmt.Errorf("discover %s: %w", kind.name, err)
		}
		informer, err := c.GetInformer(ctx, kind.obj, ctrlcache.BlockUntilSynced(false))
		if err != nil {
			return false, fmt.Errorf("watch %s: %w", kind.name, err)
		}
		if !informer.HasSynced() {
			return false, nil
		}
	}
	return true, nil
}

// triggers lists the WorkflowTriggers in ns. It lists them from Kube when the cache holds
// a pinned trigger that listens on source, because the cache may not have seen an approval
// given or withdrawn since.
func (g *Gateway) triggers(ctx context.Context, ns, source string) ([]v1alpha1.WorkflowTrigger, error) {
	var list v1alpha1.WorkflowTriggerList
	if g.Cache == nil {
		err := g.Kube.List(ctx, &list, ctrlclient.InNamespace(ns))
		return list.Items, err
	}
	if err := g.Cache.List(ctx, &list, ctrlclient.InNamespace(ns)); err != nil {
		return nil, err
	}
	for i := range list.Items {
		if t := &list.Items[i]; pinned(t) && listens(t, source) {
			var fresh v1alpha1.WorkflowTriggerList
			err := g.Kube.List(ctx, &fresh, ctrlclient.InNamespace(ns))
			return fresh.Items, err
		}
	}
	return list.Items, nil
}

// definition compiles the Workflow t names. It reads the Workflow from Kube when the cache
// doesn't hold it, or holds a version other than the one t is pinned to.
func (g *Gateway) definition(ctx context.Context, t *v1alpha1.WorkflowTrigger) (*ir.Definition, error) {
	if g.Cache != nil {
		var wf v1alpha1.Workflow
		err := g.Cache.Get(ctx, ctrlclient.ObjectKey{Namespace: t.Namespace, Name: t.Spec.WorkflowRef.Name}, &wf)
		if pin, ok := t.Annotations[v1alpha1.ApprovedWorkflowAnnotation]; err == nil && (!ok || pin == compiler.WorkflowVersion(&wf)) {
			return compiler.CompileApproved(t, &wf, g.SessionIdleBudget)
		}
	}
	return compiler.CompileRef(ctx, g.Kube, t, g.SessionIdleBudget)
}

// pinned reports that t runs only the Workflow versions an approval names, as the
// triggers the direct-mode authoring server writes do.
func pinned(t *v1alpha1.WorkflowTrigger) bool {
	_, ok := t.Annotations[v1alpha1.ApprovedWorkflowAnnotation]
	return ok
}
