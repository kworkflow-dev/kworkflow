package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/compiler"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// serverRBAC renders the chart's server Role for namespace and applies it with its binding.
func serverRBAC(t *testing.T, admin ctrlclient.Client, namespace string) {
	t.Helper()
	out, err := exec.Command("helm", "template", "kworkflow", filepath.Join("..", "..", "charts", "kworkflow"),
		"--namespace", "kworkflow", "-s", "templates/server.yaml",
		"--set", "server.namespaces={"+namespace+"},responseSigning.publicKeys={k}").Output()
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		t.Fatal(string(exit.Stderr))
	}
	require.NoError(t, err)
	applied := 0
	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var u unstructured.Unstructured
		require.NoError(t, yaml.Unmarshal([]byte(doc), &u.Object))
		if u.GetKind() == "Role" || u.GetKind() == "RoleBinding" {
			require.NoError(t, admin.Create(t.Context(), &u), u.GetKind())
			applied++
		}
	}
	require.Equal(t, 2, applied, "the chart's server Role and RoleBinding")
}

// gated is a marked Workflow at a generation, whose spec differs at each generation.
func gated(generation int64) *v1alpha1.Workflow {
	w := workflow("gated")
	w.UID, w.Generation = "wf-uid", generation
	w.Spec.Steps[0].Approval.Title = fmt.Sprintf("Ship version %d?", generation)
	w.Annotations = map[string]string{v1alpha1.ApprovalGatedAnnotation: "true"}
	return w
}

// pin is a trigger an approval governs, pinned to version, or to none when it is empty.
func pin(version string, suspend bool) *v1alpha1.WorkflowTrigger {
	t := trigger("watch", "api", "gated", func(s *v1alpha1.WorkflowTriggerSpec) { s.Suspend = suspend })
	t.UID = "trigger-uid"
	t.Annotations = map[string]string{v1alpha1.ApprovedWorkflowAnnotation: version}
	return t
}

// unmarked is gated(generation) without the approval-gated annotation, as a Workflow
// applied before approvals were tracked is, under uid.
func unmarked(uid string, generation int64) *v1alpha1.Workflow {
	w := gated(generation)
	w.UID, w.Annotations = types.UID(uid), nil
	return w
}

// The cache can lag the API server, so a trigger an approval governs is read from the API
// server before it starts a run, and its Workflow is too when the cached one doesn't match
// the pin. Cache holds what the informer saw last, and Kube what is there now.
func TestApprovalStateIsReadFromTheAPIServer(t *testing.T) {
	moved := pin("wf-uid/1", false)
	moved.Spec.Sources[0].EventSourceRef.Name = "other"
	plain := trigger("watch", "api", "gated")
	tests := []struct {
		name  string
		cache []ctrlclient.Object
		kube  []ctrlclient.Object
		// runs is the generation of the Workflow the event runs, or 0 for no run.
		runs int64
	}{
		{"an approval the cache hasn't seen", []ctrlclient.Object{pin("", true), gated(1)}, []ctrlclient.Object{pin("wf-uid/1", false), gated(1)}, 1},
		{"a Workflow version the cache hasn't seen", []ctrlclient.Object{pin("wf-uid/1", false), gated(1)}, []ctrlclient.Object{pin("wf-uid/2", false), gated(2)}, 2},
		{"a suspend the cache hasn't seen", []ctrlclient.Object{pin("wf-uid/1", false), gated(1)}, []ctrlclient.Object{pin("", true), gated(2)}, 0},
		{"a delete the cache hasn't seen", []ctrlclient.Object{pin("wf-uid/1", false), gated(1)}, []ctrlclient.Object{gated(1)}, 0},
		{"a trigger waiting for approval", []ctrlclient.Object{pin("", true), gated(1)}, []ctrlclient.Object{pin("", true), gated(1)}, 0},
		{"a version nobody approved", []ctrlclient.Object{pin("wf-uid/1", false), gated(2)}, []ctrlclient.Object{pin("wf-uid/1", false), gated(2)}, 0},
		{"an unmarked version the pin doesn't name", []ctrlclient.Object{pin("", true), unmarked("wf-uid", 1)}, []ctrlclient.Object{pin("wf-uid/2", false), gated(2)}, 2},
		{"a deleted Workflow the cache still holds", []ctrlclient.Object{pin("", true), unmarked("old-uid", 1)}, []ctrlclient.Object{pin("wf-uid/2", false), gated(2)}, 2},
		{"an approved Workflow deleted since the cache saw it", []ctrlclient.Object{pin("wf-uid/1", false), gated(1)}, []ctrlclient.Object{pin("wf-uid/1", false)}, 1},
		{"a source the trigger no longer listens on", []ctrlclient.Object{pin("wf-uid/1", false), gated(1)}, []ctrlclient.Object{moved, gated(1)}, 0},
		{"an unpinned trigger's Workflow the cache doesn't hold", []ctrlclient.Object{plain}, []ctrlclient.Object{plain, unmarked("wf-uid", 1)}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			g := &Gateway{Kube: newKube(t, tt.kube...), Cache: newKube(t, tt.cache...), Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
			res, err := g.dispatch(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: "api"}, Event{ID: "e1", Type: "x"})
			require.NoError(t, err)
			if tt.runs == 0 {
				require.Equal(t, OutcomeNoMatch, res.Outcome)
				return
			}
			require.Equal(t, OutcomeAccepted, res.Outcome)
			want, err := compiler.Compile(gated(tt.runs), 0)
			require.NoError(t, err)
			require.Equal(t, want.Digest, starter.starts[0].input.Target(0).Run.Definition.Digest)
		})
	}
}

// When the API server can't say whether a pinned trigger is approved, the event fails, so
// the sender can retry it, and starts no run. A pinned trigger on another source doesn't
// make the event read the API server.
func TestAFailedPinnedReadFailsTheEvent(t *testing.T) {
	elsewhere := pin("wf-uid/1", false)
	elsewhere.Spec.Sources[0].EventSourceRef.Name = "other"
	tests := []struct {
		name  string
		cache []ctrlclient.Object
		err   string
	}{
		{"a pinned trigger on the source", []ctrlclient.Object{pin("wf-uid/1", false), gated(1)}, "the API server is down"},
		{"a pinned trigger on another source", []ctrlclient.Object{elsewhere, gated(1), trigger("live", "api", "review")}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kube := fake.NewClientBuilder().WithScheme(v1alpha1.Scheme).WithObjects(tt.cache...).
				WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, c ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
					if _, ok := list.(*v1alpha1.WorkflowTriggerList); ok {
						return errors.New("the API server is down")
					}
					return c.List(ctx, list, opts...)
				}}).Build()
			starter := &fakeStarter{}
			g := &Gateway{Kube: kube, Cache: newKube(t, tt.cache...), Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
			_, err := g.dispatch(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: "api"}, Event{ID: "e1", Type: "x"})
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
				require.Empty(t, starter.starts)
				return
			}
			require.NoError(t, err)
			require.Len(t, starter.starts, 1)
			require.Equal(t, "live", starter.starts[0].input.Targets[0].Trigger)
		})
	}
}

// A pinned trigger that is suspended takes no share of the event's expression time, so
// authored triggers waiting for approval don't shrink the share of a live one. Twenty of
// them would cut its filter's share to 190 ms, less than the 500 ms stall.
func TestSuspendedPinnedTriggersTakeNoShare(t *testing.T) {
	expr.Stall = 500 * time.Millisecond
	t.Cleanup(func() { expr.Stall = 0 })
	objects := []ctrlclient.Object{trigger("live", "api", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.type == 'x'" })}
	objects = append(objects, gated(1))
	for i := range 20 {
		waiting := pin("", true)
		waiting.Name = fmt.Sprintf("waiting-%d", i)
		objects = append(objects, waiting)
	}
	starter := &fakeStarter{}
	g := &Gateway{Kube: newKube(t, objects...), Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
	res, err := g.dispatch(t.Context(), &v1alpha1.EventSource{Namespace: ns, Name: "api"}, Event{ID: "e1", Type: "x"})
	require.NoError(t, err)
	require.Equal(t, OutcomeAccepted, res.Outcome)
	require.Equal(t, "live", starter.starts[0].input.Targets[0].Trigger)
}

// An unpinned trigger is read from the informer, so a change to it takes effect once the
// informer sees it. The gateway runs as the server's ServiceAccount under the chart's Role.
func TestTriggersFollowTheInformer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	admin, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{Name: ns}))
	serverRBAC(t, admin, ns)
	serverCfg := rest.CopyConfig(cfg)
	serverCfg.Impersonate = rest.ImpersonationConfig{UserName: serverAccount}
	kube, err := ctrlclient.New(serverCfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)

	informerCtx, stop := context.WithCancel(ctx)
	informers, informerCtx := errgroup.WithContext(informerCtx)
	t.Cleanup(func() { stop(); _ = informers.Wait() })
	cache, _, err := WatchTriggers(informerCtx, informers, serverCfg, []string{ns})
	require.NoError(t, err)
	everywhere, _, err := WatchTriggers(informerCtx, informers, cfg, nil)
	require.NoError(t, err)
	var none v1alpha1.WorkflowTriggerList
	require.NoError(t, everywhere.List(ctx, &none, ctrlclient.InNamespace(ns)), "a read right after WatchTriggers returns")
	g := &Gateway{Kube: kube, Cache: cache, Temporal: &fakeStarter{}, Logger: slog.New(slog.DiscardHandler)}
	eventually := func(want Outcome, why string) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			res, err := g.dispatch(ctx, &v1alpha1.EventSource{Namespace: ns, Name: "api"}, Event{ID: "e1", Type: "x"})
			require.NoError(c, err)
			assert.Equal(c, want, res.Outcome)
		}, 10*time.Second, 20*time.Millisecond, why)
	}

	require.NoError(t, admin.Create(ctx, workflow("review")))
	trig := trigger("on-api", "api", "review")
	require.NoError(t, admin.Create(ctx, trig))
	eventually(OutcomeAccepted, "a new trigger matches once the informer sees it")

	trig.Spec.Suspend = true
	require.NoError(t, admin.Update(ctx, trig))
	eventually(OutcomeNoMatch, "a suspended trigger stops matching once the informer sees it")

	trig.Spec.Suspend = false
	require.NoError(t, admin.Update(ctx, trig))
	eventually(OutcomeAccepted, "a resumed trigger matches again")
	require.NoError(t, admin.Delete(ctx, trig))
	eventually(OutcomeNoMatch, "a deleted trigger stops matching once the informer sees it")

	mux := http.NewServeMux()
	g.Routes(mux)
	refused := countedAs(t, "", OutcomeRejected, "unknown_source")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/hooks/a-namespace-nobody-watches/github", strings.NewReader("{}")))
	require.Equal(t, http.StatusNotFound, w.Code, "a stranger can name any namespace, so it's no outage")
	require.EqualValues(t, 1, refused())
}

// serverAccount is the ServiceAccount serverRBAC binds.
const serverAccount = "system:serviceaccount:kworkflow:kworkflow-server"

// The server starts when the API server is unreachable, and isn't ready until it has
// listed the WorkflowTriggers and Workflows.
func TestWatchTriggersReturnsWithoutTheAPIServer(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	informers, ctx := errgroup.WithContext(ctx)
	t.Cleanup(func() { cancel(); _ = informers.Wait() })
	start := time.Now()
	_, ready, err := WatchTriggers(ctx, informers, &rest.Config{Host: "http://127.0.0.1:1"}, []string{ns})
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	require.Error(t, ready(ctx))
}

// /readyz answers at once while the API server takes its time to answer discovery, a probe
// leaves no goroutine behind, and the cache stops without waiting for discovery.
func TestReadyAnswersWhileDiscoveryHangs(t *testing.T) {
	hang := make(chan struct{})
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-hang:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(apiServer.Close)
	ctx, cancel := context.WithCancel(t.Context())
	informers, ctx := errgroup.WithContext(ctx)
	t.Cleanup(func() { cancel(); _ = informers.Wait() })
	t.Cleanup(func() { close(hang) })
	// Every namespace, because only the cluster-wide cache discovers while it holds the lock it
	// needs to stop.
	_, ready, err := WatchTriggers(ctx, informers, &rest.Config{Host: apiServer.URL}, nil)
	require.NoError(t, err)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	informers.Go(func() error { return metrics.Serve(ctx, slog.New(slog.DiscardHandler), addr, ready) })

	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	probe := func(path string) (int, string, error) {
		resp, err := client.Get("http://" + addr + path)
		if err != nil {
			return 0, "", err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body), err
	}
	require.Eventually(t, func() bool { _, _, err := probe("/healthz"); return err == nil }, 5*time.Second, 20*time.Millisecond, "the metrics server listens")
	before := runtime.NumGoroutine()
	for range 20 {
		start := time.Now()
		code, body, err := probe("/readyz")
		require.NoError(t, err)
		require.Equal(t, http.StatusServiceUnavailable, code)
		require.Contains(t, body, "not listed yet")
		require.Less(t, time.Since(start), 200*time.Millisecond)
	}
	// Closed connections end their goroutines shortly after the probe returns, so wait for the count to settle.
	require.Eventually(t, func() bool { return runtime.NumGoroutine()-before < 10 }, testutil.Scale(5*time.Second), 20*time.Millisecond, "probes left goroutines behind")

	cancel()
	stopped := make(chan struct{})
	go func() { _ = informers.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the cache didn't stop while discovery hung")
	}
}

// The background load stops soon after its context ends, even when the API server accepts
// discovery requests and never answers them.
func TestTheLoadStopsWhileDiscoveryHangs(t *testing.T) {
	defer func(d time.Duration) { discoveryTimeout = d }(discoveryTimeout)
	discoveryTimeout = 500 * time.Millisecond
	var inFlight, total atomic.Int32
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inFlight.Add(1)
		total.Add(1)
		defer inFlight.Add(-1)
		<-r.Context().Done()
	}))
	t.Cleanup(func() { apiServer.CloseClientConnections(); apiServer.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	informers, ctx := errgroup.WithContext(ctx)
	_, _, err := WatchTriggers(ctx, informers, &rest.Config{Host: apiServer.URL}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return inFlight.Load() > 0 }, 5*time.Second, 10*time.Millisecond, "discovery started")

	cancel()
	require.NoError(t, informers.Wait())
	require.Eventually(t, func() bool { return inFlight.Load() == 0 }, 5*time.Second, 10*time.Millisecond, "discovery outlived the context")
	asked := total.Load()
	time.Sleep(2 * time.Second)
	require.Equal(t, asked, total.Load(), "the load asked the API server again after its context ended")
}

// /readyz names the API server's refusal, and stays not ready until the server may list
// every namespace it watches.
func TestReadyNamesTheRefusal(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	admin, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	ctx := t.Context()
	for _, n := range []string{"team-a", "team-b"} {
		require.NoError(t, admin.Create(ctx, &corev1.Namespace{Name: n}))
	}
	serverRBAC(t, admin, "team-a")
	serverCfg := rest.CopyConfig(cfg)
	serverCfg.Impersonate = rest.ImpersonationConfig{UserName: serverAccount}

	informerCtx, stop := context.WithCancel(ctx)
	informers, informerCtx := errgroup.WithContext(informerCtx)
	t.Cleanup(func() { stop(); _ = informers.Wait() })
	_, ready, err := WatchTriggers(informerCtx, informers, serverCfg, []string{"team-a", "team-b"})
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		err := ready(ctx)
		require.Error(c, err)
		assert.Contains(c, err.Error(), "forbidden")
		assert.Contains(c, err.Error(), `in the namespace "team-b"`)
	}, 10*time.Second, 20*time.Millisecond)

	serverRBAC(t, admin, "team-b")
	require.Eventually(t, func() bool { return ready(ctx) == nil }, 90*time.Second, 100*time.Millisecond,
		"ready once the server may list team-b")
}

// The server lists the triggers and becomes ready once the API server answers, even when it
// didn't at start. Once it is ready, the gateway serves an event without asking the API
// server, so the first event after a start doesn't wait for a list.
func TestReadyOnceTheTriggersAreListed(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	admin, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{Name: ns}))
	require.NoError(t, admin.Create(ctx, workflow("review")))
	const triggers = 200
	for i := range triggers {
		require.NoError(t, admin.Create(ctx, trigger(fmt.Sprintf("on-api-%d", i), "api", "review")))
	}

	var offline, listed atomic.Bool
	var refused atomic.Int32
	cut := rest.CopyConfig(cfg)
	cut.Wrap(func(rt http.RoundTripper) http.RoundTripper {
		return roundTripper(func(r *http.Request) (*http.Response, error) {
			if offline.Load() {
				refused.Add(1)
				return nil, errors.New("API server offline")
			}
			if strings.HasSuffix(r.URL.Path, "/workflowtriggers") {
				listed.Store(true)
			}
			return rt.RoundTrip(r)
		})
	})
	kube, err := ctrlclient.New(cut, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	offline.Store(true)
	informerCtx, stop := context.WithCancel(ctx)
	informers, informerCtx := errgroup.WithContext(informerCtx)
	t.Cleanup(func() { stop(); _ = informers.Wait() })
	cache, ready, err := WatchTriggers(informerCtx, informers, cut, []string{ns})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return refused.Load() > 0 }, 5*time.Second, 20*time.Millisecond, "WatchTriggers tries to list at start")
	require.Error(t, ready(ctx), "ready before the API server answers")
	offline.Store(false)
	require.Eventually(t, listed.Load, 5*time.Second, 20*time.Millisecond, "WatchTriggers retries without a readiness probe")
	require.Eventually(t, func() bool { return ready(ctx) == nil }, 10*time.Second, 20*time.Millisecond,
		"ready once the API server answers")

	offline.Store(true)
	starter := &fakeStarter{}
	g := &Gateway{Kube: kube, Cache: cache, Temporal: starter, Logger: slog.New(slog.DiscardHandler)}
	before := refused.Load()
	res, err := g.dispatch(ctx, &v1alpha1.EventSource{Namespace: ns, Name: "api"}, Event{ID: "e1", Type: "x"})
	require.NoError(t, err)
	require.Equal(t, OutcomeAccepted, res.Outcome)
	require.Len(t, starter.starts[0].input.Targets, triggers)
	require.Equal(t, before, refused.Load(), "the gateway asked the API server")
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
