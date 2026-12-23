package authoring_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// apiServer is a kube-apiserver with the chart's authoring RBAC and admission policy.
type apiServer struct {
	env   *envtest.Environment
	cfg   *rest.Config
	admin client.Client
	kinds []schema.GroupVersionKind
	// fresh is what the server held before its first test, Leases aside.
	fresh map[object]metav1.ObjectMeta
}

type object struct {
	kind schema.GroupVersionKind
	key  client.ObjectKey
}

// idle holds the servers no test is using, by chart values.
var (
	idleMu sync.Mutex
	idle   = map[string][]*apiServer{}
)

func TestMain(m *testing.M) {
	code := m.Run()
	for _, s := range slices.Concat(slices.Collect(maps.Values(idle))...) {
		if err := s.stop(); err != nil {
			fmt.Fprintln(os.Stderr, "stop the API server:", err)
			code = 1
		}
	}
	os.Exit(code)
}

// cluster returns an admin client and a client acting as the authoring ServiceAccount, on a
// kube-apiserver with the chart's authoring RBAC and admission policy for values. Tests with
// the same values take turns on one server, and each finds it without the objects of the
// test before (TestAServerKeepsNothingOfTheTestBefore).
func cluster(t *testing.T, values ...string) (admin, kube client.Client) {
	t.Helper()
	admin, kube, _ = clusterWithWorker(t, values...)
	return admin, kube
}

// workers maps each authoring client that clusterWithWorker returns to its worker client, so
// settle runs as the worker's ServiceAccount, as in the chart.
var workers sync.Map

// clusterWithWorker is cluster, and also returns a client acting as the worker's
// ServiceAccount, which settles approvals.
func clusterWithWorker(t *testing.T, values ...string) (admin, kube, worker client.Client) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	srv := takeServer(t, values)
	calls := &testCalls{}
	t.Cleanup(func() {
		if !calls.end() {
			require.NoError(t, srv.stop())
			return
		}
		giveBack(values, srv)
	})
	cfg := rest.CopyConfig(srv.cfg)
	cfg.Wrap(calls.wrap)
	admin, kube, worker = impersonate(t, cfg, ""), impersonate(t, cfg, authoringSA), impersonate(t, cfg, workerSA)
	workers.Store(kube, worker)
	t.Cleanup(func() { workers.Delete(kube) })
	return admin, kube, worker
}

func impersonate(t *testing.T, cfg *rest.Config, user string) client.Client {
	t.Helper()
	cfg = rest.CopyConfig(cfg)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user}
	c, err := client.New(cfg, client.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	return c
}

// takeServer resets an idle server for values, or starts one if there is none. It stops a
// server whose reset fails.
func takeServer(t *testing.T, values []string) *apiServer {
	t.Helper()
	set := strings.Join(values, ",")
	for {
		idleMu.Lock()
		n := len(idle[set])
		if n == 0 {
			idleMu.Unlock()
			return startServer(t, values)
		}
		srv := idle[set][n-1]
		idle[set] = idle[set][:n-1]
		idleMu.Unlock()
		err := srv.reset(t.Context())
		if err == nil {
			return srv
		}
		t.Logf("replacing the API server: %v", err)
		require.NoError(t, srv.stop())
	}
}

func giveBack(values []string, srv *apiServer) {
	idleMu.Lock()
	defer idleMu.Unlock()
	set := strings.Join(values, ",")
	idle[set] = append(idle[set], srv)
}

func startServer(t *testing.T, values []string) *apiServer {
	t.Helper()
	srv := &apiServer{env: &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds"), filepath.Join("..", "..", "test", "crds")}, ErrorIfCRDPathMissing: true}}
	ready := false
	defer func() {
		if !ready {
			assert.NoError(t, srv.stop())
		}
	}()
	var err error
	srv.cfg, err = srv.env.Start()
	require.NoError(t, errors.Join(err, killWithTests()))
	srv.admin = impersonate(t, srv.cfg, "")
	require.NoError(t, srv.admin.Create(t.Context(), &corev1.Namespace{Name: testNS}))
	chart(t, t.Context(), srv.admin, values...)

	if !slices.Contains(values, "authoring.policy.enabled=false") {
		// A policy becomes active a moment after it is created.
		kube := impersonate(t, srv.cfg, authoringSA)
		unowned, trig := authored(t, "waits-for-the-policy", nil)
		unowned.Labels = nil
		require.NoError(t, srv.admin.Create(t.Context(), unowned))
		trig.Spec.WorkflowRef.Name = "another"
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.ErrorContains(c, kube.Create(t.Context(), trig.DeepCopy(), client.DryRunAll), "an authored WorkflowTrigger may run only the Workflow of the same name")
			assert.ErrorContains(c, kube.Delete(t.Context(), unowned, client.DryRunAll), "no agent authored")
		}, 10*time.Second, 200*time.Millisecond, "the chart's admission policies never took effect")
		require.NoError(t, srv.admin.Delete(t.Context(), unowned))
	}

	disc, err := discovery.NewDiscoveryClientForConfig(srv.cfg)
	require.NoError(t, err)
	lists, err := disc.ServerPreferredResources()
	require.NoError(t, err)
	for _, l := range discovery.FilteredBy(discovery.SupportsAllVerbs{Verbs: []string{"list", "delete"}}, lists) {
		gv, err := schema.ParseGroupVersion(l.GroupVersion)
		require.NoError(t, err)
		for _, r := range l.APIResources {
			// The API server renews a Lease of its own.
			if r.Kind != "Lease" {
				srv.kinds = append(srv.kinds, gv.WithKind(r.Kind))
			}
		}
	}
	srv.fresh, err = srv.objects(t.Context())
	require.NoError(t, err)
	ready = true
	return srv
}

func (s *apiServer) stop() error { return errors.Join(s.env.Stop(), killWithTests()) }

// objects returns the metadata of every object on the server. It lists the kinds at once,
// because the first list of each custom resource takes a second.
func (s *apiServer) objects(ctx context.Context) (map[object]metav1.ObjectMeta, error) {
	var mu sync.Mutex
	all := map[object]metav1.ObjectMeta{}
	g, ctx := errgroup.WithContext(ctx)
	for _, kind := range s.kinds {
		g.Go(func() error {
			list := &metav1.PartialObjectMetadataList{}
			list.SetGroupVersionKind(kind)
			if err := s.admin.List(ctx, list); err != nil {
				return fmt.Errorf("list %s: %w", kind.Kind, err)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, o := range list.Items {
				all[object{kind, client.ObjectKeyFromObject(&o)}] = o.ObjectMeta
			}
			return nil
		})
	}
	return all, g.Wait()
}

// reset deletes every object that wasn't on the fresh server. It fails when an object that
// was there is gone or changed, or when a test added RBAC, an admission policy or a CRD
// (TestAServerWhoseRulesATestChangedIsNotReused).
func (s *apiServer) reset(ctx context.Context) error {
	now, err := s.objects(ctx)
	if err != nil {
		return err
	}
	for o, was := range s.fresh {
		if now[o].ResourceVersion != was.ResourceVersion {
			return fmt.Errorf("a test changed %s %s", o.kind.Kind, o.key)
		}
		delete(now, o)
	}
	for o, m := range now {
		switch o.kind.Group {
		case rbacv1.GroupName, "admissionregistration.k8s.io", "apiextensions.k8s.io", "apiregistration.k8s.io":
			// The API server reads these from a cache, so it still follows one just deleted.
			return fmt.Errorf("a test added %s %s", o.kind.Kind, o.key)
		}
		meta := &metav1.PartialObjectMetadata{Namespace: o.key.Namespace, Name: o.key.Name}
		meta.SetGroupVersionKind(o.kind)
		if len(m.Finalizers) > 0 {
			err = s.admin.Patch(ctx, meta, client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`)))
		}
		if m.DeletionTimestamp == nil {
			err = errors.Join(err, s.admin.Delete(ctx, meta))
		}
		if o.kind.Kind == "Namespace" {
			// envtest runs no namespace controller to finish the delete.
			err = errors.Join(err, s.admin.SubResource("finalize").Update(ctx, &corev1.Namespace{Name: o.key.Name}))
		}
		if err != nil {
			return fmt.Errorf("delete %s %s: %w", o.kind.Kind, o.key, err)
		}
	}
	return nil
}

// testCalls carries one test's requests to its server.
type testCalls struct {
	mu    sync.RWMutex
	ended bool
	// lost says that a write got no answer, so the server may still carry it out.
	lost atomic.Bool
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func (c *testCalls) wrap(next http.RoundTripper) http.RoundTripper {
	return roundTripper(func(req *http.Request) (*http.Response, error) {
		c.mu.RLock()
		defer c.mu.RUnlock()
		if c.ended {
			return nil, errors.New("the test that this client belongs to has ended")
		}
		resp, err := next.RoundTrip(req)
		if err != nil && req.Method != http.MethodGet {
			c.lost.Store(true)
		}
		return resp, err
	})
}

// end waits for the requests in flight and refuses later ones. It reports whether every
// write got an answer.
func (c *testCalls) end() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ended = true
	return !c.lost.Load()
}

// killer kills the API servers and etcds that a test process leaves behind when it dies in a
// panic or a timeout (TestAPanicLeavesNoServerRunning).
var killer = sync.OnceValues(func() (io.Writer, error) {
	cmd := exec.Command("sh", "-c", `trap '' INT HUP; while read -r line; do pids=$line; done; [ -z "$pids" ] || kill -9 $pids`)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	return in, cmd.Start()
})

// killWithTests tells killer which servers run now.
func killWithTests() error {
	in, err := killer()
	if err != nil {
		return err
	}
	pids, err := exec.Command("pgrep", "-P", strconv.Itoa(os.Getpid()), "^(etcd|kube-apiserver)$").Output()
	// pgrep exits 1 when nothing matches.
	if exit, ok := errors.AsType[*exec.ExitError](err); err != nil && (!ok || exit.ExitCode() != 1) {
		return err
	}
	_, err = fmt.Fprintln(in, strings.Join(strings.Fields(string(pids)), " "))
	return err
}

func TestAServerKeepsNothingOfTheTestBefore(t *testing.T) {
	var before client.Client
	t.Run("a test that leaves objects behind", func(t *testing.T) {
		admin, _ := cluster(t)
		before = admin
		wf, trig := authored(t, "left-behind", nil)
		trig.Finalizers = []string{"example.com/held"}
		for _, obj := range []client.Object{
			wf, trig,
			remoteMCPServer(t, "left-behind", "spec: {description: x, url: https://mcp.example.com/mcp}"),
			&corev1.Namespace{Name: "left-behind"},
			&corev1.Secret{Namespace: "left-behind", Name: "left-behind"},
		} {
			require.NoError(t, admin.Create(t.Context(), obj))
		}
		require.NoError(t, admin.Delete(t.Context(), trig))
	})
	require.ErrorContains(t, before.Create(t.Context(), &corev1.Namespace{Name: "late"}), "has ended")

	srv := takeServer(t, nil)
	t.Cleanup(func() { giveBack(nil, srv) })
	now, err := srv.objects(t.Context())
	require.NoError(t, err)
	require.Equal(t, srv.fresh, now)
}

func TestAServerWhoseRulesATestChangedIsNotReused(t *testing.T) {
	srv := takeServer(t, nil)
	t.Cleanup(func() { giveBack(nil, srv) })
	binding := &rbacv1.ClusterRoleBinding{Name: "left-behind", RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "view"}}
	require.NoError(t, srv.admin.Create(t.Context(), binding))
	require.ErrorContains(t, srv.reset(t.Context()), "a test added ClusterRoleBinding /left-behind")
	require.NoError(t, srv.admin.Delete(t.Context(), binding))
	require.NoError(t, srv.reset(t.Context()))

	ns := &corev1.Namespace{Name: testNS, Labels: map[string]string{"team": "platform"}}
	require.NoError(t, srv.admin.Patch(t.Context(), ns, client.Merge))
	require.ErrorContains(t, srv.reset(t.Context()), "a test changed Namespace /"+testNS)
}

func TestAWriteWithNoAnswerRetiresTheServer(t *testing.T) {
	for method, reuse := range map[string]bool{http.MethodGet: true, http.MethodPost: false} {
		calls := &testCalls{}
		req, err := http.NewRequestWithContext(t.Context(), method, "http://localhost", nil)
		require.NoError(t, err)
		_, err = calls.wrap(roundTripper(func(*http.Request) (*http.Response, error) { return nil, context.Canceled })).RoundTrip(req)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, reuse, calls.end(), method)
	}
}

// The test runs itself again as a process that panics while it holds a server. A sleep under
// the name etcd stands in for the server.
func TestAPanicLeavesNoServerRunning(t *testing.T) {
	if etcd := os.Getenv("KW_TEST_PANIC_WITH"); etcd != "" {
		cmd := exec.Command(etcd, "300")
		require.NoError(t, cmd.Start())
		require.NoError(t, killWithTests())
		fmt.Println("pid", cmd.Process.Pid)
		go panic("a test's goroutine panicked")
		select {}
	}
	sleep, err := exec.LookPath("sleep")
	require.NoError(t, err)
	etcd := filepath.Join(t.TempDir(), "etcd")
	require.NoError(t, os.Symlink(sleep, etcd))
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "KW_TEST_PANIC_WITH="+etcd)
	out, err := cmd.Output()
	require.Error(t, err)
	var pid int
	_, err = fmt.Sscanf(string(out), "pid %d", &pid)
	require.NoError(t, err, string(out))
	require.Eventually(t, func() bool { return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }, testutil.Scale(10*time.Second), 20*time.Millisecond)
}
