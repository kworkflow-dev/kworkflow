package controller

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	temporalclient "go.temporal.io/sdk/client"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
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

// apiServer is the kube-apiserver that the tests share, because each start takes seconds.
// TestMain stops it.
var (
	apiServerOnce sync.Once
	apiServer     *envtest.Environment
	apiServerErr  error
)

// startAPIServer gives a kube-apiserver holding the Workflow ns/wf and a trigger that
// runs it every ten minutes, and nothing else the earlier tests made.
func startAPIServer(t *testing.T) (*rest.Config, ctrlclient.Client) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	apiServerOnce.Do(func() {
		apiServer, apiServerErr = testutil.StartEnvtest(envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	})
	if apiServerErr != nil {
		t.Fatal(apiServerErr)
	}
	cfg := apiServer.Config
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	for _, list := range []ctrlclient.ObjectList{&v1alpha1.WorkflowTriggerList{}, &v1alpha1.WorkflowList{}, &v1alpha1.EventSourceList{}} {
		if err := kube.List(t.Context(), list); err != nil {
			t.Fatal(err)
		}
		items, err := meta.ExtractList(list)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range items {
			o := item.(ctrlclient.Object)
			// No controller runs now to remove a finalizer.
			base := o.DeepCopyObject().(ctrlclient.Object)
			o.SetFinalizers(nil)
			if err := ctrlclient.IgnoreNotFound(kube.Patch(t.Context(), o, ctrlclient.MergeFrom(base))); err != nil {
				t.Fatal(err)
			}
			if err := ctrlclient.IgnoreNotFound(kube.Delete(t.Context(), o)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, o := range []ctrlclient.Object{&rbacv1.ClusterRoleBinding{Name: "controller"}, &rbacv1.ClusterRole{Name: "controller"}} {
		if err := ctrlclient.IgnoreNotFound(kube.Delete(t.Context(), o)); err != nil {
			t.Fatal(err)
		}
	}
	// A namespace can't be deleted without its controller, so the first test's stays.
	if err := ctrlclient.IgnoreAlreadyExists(kube.Create(t.Context(), &corev1.Namespace{Name: "ns"})); err != nil {
		t.Fatal(err)
	}
	for _, o := range []ctrlclient.Object{workflow("p"), scheduledTrigger("*/10 * * * *")} {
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
		var trig v1alpha1.WorkflowTrigger
		if err := kube.Get(t.Context(), req.NamespacedName, &trig); err != nil {
			t.Fatal(err)
		}
		if c := meta.FindStatusCondition(trig.Status.Conditions, "Compiled"); c == nil || c.Status != metav1.ConditionUnknown || c.Reason != "WorkflowReadFailed" {
			t.Errorf("%s: Compiled = %+v, want Unknown with reason WorkflowReadFailed", name, c)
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
	if err := (&WorkflowTriggerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Schedules: s, People: noRecords()}).SetupWithManager(mgr); err != nil {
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

// A suspended trigger pauses its schedule even while every Workflow read fails, and the
// reconcile still returns the error so the read is retried.
func TestASuspendedTriggerPausesWhileTheWorkflowReadFails(t *testing.T) {
	cfg, kube := startAPIServer(t)
	faults := &workflowGetFaults{respond: etcdTimeout}
	live, err := ctrlclient.New(faults.config(cfg), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}
	r := &WorkflowTriggerReconciler{Client: kube, APIReader: live, Schedules: s}
	req := ctrl.Request{Namespace: "ns", Name: "t"}
	for range 2 {
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	var trig v1alpha1.WorkflowTrigger
	if err := kube.Get(t.Context(), req.NamespacedName, &trig); err != nil {
		t.Fatal(err)
	}
	trig.Spec.Suspend = true
	if err := kube.Update(t.Context(), &trig); err != nil {
		t.Fatal(err)
	}
	faults.left.Store(2)
	for i := range 2 {
		if _, err := r.Reconcile(t.Context(), req); err == nil {
			t.Errorf("failed read %d: the reconcile hid it, so nothing retries it", i+1)
		}
		if err := kube.Get(t.Context(), req.NamespacedName, &trig); err != nil {
			t.Fatal(err)
		}
		if c := meta.FindStatusCondition(trig.Status.Conditions, "Compiled"); c == nil || c.Status == metav1.ConditionTrue || c.ObservedGeneration != trig.Generation {
			t.Errorf("failed read %d: Compiled = %+v, want not True for generation %d", i+1, c, trig.Generation)
		}
		if !s.stored[tenMinutesID].Paused {
			t.Errorf("failed read %d: suspend: true never reached the schedule (calls %v)", i+1, s.calls)
		}
		if c := meta.FindStatusCondition(trig.Status.Conditions, "Scheduled"); c == nil || c.Status == metav1.ConditionTrue || c.ObservedGeneration != trig.Generation {
			t.Errorf("failed read %d: Scheduled = %+v, want not True for generation %d", i+1, c, trig.Generation)
		}
	}
}

// A 404 that doesn't come from the Workflow, as from a resource the API server doesn't serve
// yet or from a proxy, says nothing about the Workflow, so it is retried like any other
// failed read. The Workflow's own NotFound still pauses the schedule.
func TestANotFoundThatNamesNoWorkflowIsRetriedNotPaused(t *testing.T) {
	cfg, kube := startAPIServer(t)
	notFound := func(contentType, body string) func(*http.Request) (*http.Response, error) {
		return func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
		}
	}
	faults := &workflowGetFaults{}
	live, err := ctrlclient.New(faults.config(cfg), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}
	r := &WorkflowTriggerReconciler{Client: kube, APIReader: live, Schedules: s}
	req := ctrl.Request{Namespace: "ns", Name: "t"}
	for range 2 {
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	for name, respond := range map[string]func(*http.Request) (*http.Response, error){
		"empty details": notFound("application/json", `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","details":{},"code":404}`),
		// What the API server sends for a version or group it doesn't serve.
		"plain text": notFound("text/plain; charset=utf-8", "404 page not found\n"),
	} {
		faults.respond = respond
		faults.left.Store(1)
		if _, err := r.Reconcile(t.Context(), req); err == nil {
			t.Errorf("%s: the reconcile hid the failed read, so nothing retries it", name)
		}
		if n := s.count("pause"); n != 0 || s.stored[tenMinutesID].Paused {
			t.Fatalf("%s: a 404 that names no Workflow paused the live schedule %d times (calls %v)", name, n, s.calls)
		}
	}

	if err := kube.Delete(t.Context(), workflow("p")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if !s.stored[tenMinutesID].Paused {
		t.Errorf("the deleted Workflow's NotFound didn't pause the schedule (calls %v)", s.calls)
	}
}

// With get on Workflows denied, as when an operator trims the chart's ClusterRole, the
// trigger's status says the controller can't read its Workflow, suspend: true still pauses
// the schedule, and a Workflow edit lands once get is granted again.
func TestADeniedWorkflowReadIsReportedAndSuspendStillPauses(t *testing.T) {
	cfg, kube := startAPIServer(t)
	ctx := t.Context()
	role := &rbacv1.ClusterRole{
		Name: "controller",
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"workflows"}, Verbs: []string{"get", "list", "watch"}},
			{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"workflowtriggers", "eventsources"}, Verbs: []string{"get", "list", "watch"}},
			{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"workflowtriggers"}, Verbs: []string{"update", "patch"}},
			{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"workflows/status", "workflowtriggers/status"}, Verbs: []string{"get", "update", "patch"}},
			{APIGroups: []string{"", "events.k8s.io"}, Resources: []string{"events"}, Verbs: []string{"create", "patch"}},
		},
	}
	binding := &rbacv1.ClusterRoleBinding{
		Name:     "controller",
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "controller"},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: "controller"}},
	}
	for _, o := range []ctrlclient.Object{role, binding} {
		if err := kube.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	user := rest.CopyConfig(cfg)
	user.Impersonate = rest.ImpersonationConfig{UserName: "controller"}
	mgr, err := ctrl.NewManager(user, ctrl.Options{Scheme: v1alpha1.Scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Controller: ctrlconfig.Controller{SkipNameValidation: new(true)}})
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}
	if err := (&WorkflowTriggerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Schedules: s, People: noRecords()}).SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	mctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mgr.Start(mctx) }()
	t.Cleanup(func() { cancel(); <-done })

	stored := func() (digest string, paused bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		o, ok := s.stored[tenMinutesID]
		if !ok {
			return "", false
		}
		return o.Action.(*temporalclient.ScheduleWorkflowAction).Args[0].(engine.RunInput).Definition.Digest, o.Paused
	}
	compiled := func() (*metav1.Condition, int64) {
		var trig v1alpha1.WorkflowTrigger
		if err := kube.Get(ctx, ctrlclient.ObjectKey{Namespace: "ns", Name: "t"}, &trig); err != nil {
			t.Fatal(err)
		}
		return meta.FindStatusCondition(trig.Status.Conditions, "Compiled"), trig.Generation
	}
	waitFor(t, "the schedule", func() bool { d, _ := stored(); return d != "" })
	before, _ := stored()

	setGet := func(verbs ...string) {
		role.Rules[0].Verbs = verbs
		if err := kube.Update(ctx, role); err != nil {
			t.Fatal(err)
		}
	}
	setGet("list", "watch")
	asUser, err := ctrlclient.New(user, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the denied get", func() bool {
		return apierrors.IsForbidden(asUser.Get(ctx, ctrlclient.ObjectKey{Namespace: "ns", Name: "wf"}, &v1alpha1.Workflow{}))
	})

	var wf v1alpha1.Workflow
	if err := kube.Get(ctx, ctrlclient.ObjectKey{Namespace: "ns", Name: "wf"}, &wf); err != nil {
		t.Fatal(err)
	}
	wf.Spec.Steps[0].Approval.Title = "T2"
	if err := kube.Update(ctx, &wf); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "Compiled to report the denied read", func() bool {
		c, gen := compiled()
		return c != nil && c.Status == metav1.ConditionUnknown && c.Reason == "WorkflowReadRefused" && c.ObservedGeneration == gen && strings.Contains(c.Message, "forbidden")
	})
	if d, paused := stored(); d != before || paused {
		t.Errorf("the denied read changed the live schedule: digest %s (was %s), paused %v", d, before, paused)
	}

	var trig v1alpha1.WorkflowTrigger
	if err := kube.Get(ctx, ctrlclient.ObjectKey{Namespace: "ns", Name: "t"}, &trig); err != nil {
		t.Fatal(err)
	}
	trig.Spec.Suspend = true
	if err := kube.Update(ctx, &trig); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "suspend: true to pause the schedule", func() bool { _, paused := stored(); return paused })

	setGet("get", "list", "watch")
	waitFor(t, "the Workflow edit to land once get is granted", func() bool {
		d, paused := stored()
		c, gen := compiled()
		return d != before && paused && c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == gen
	})
}

// Failed Workflow reads whose errors differ each time write the trigger's status once per
// generation. The trigger's watch takes every write as an event, which skips the retry
// backoff, so a write per failure would reconcile in a tight loop.
func TestAWorkflowReadStormWritesStatusOnce(t *testing.T) {
	cfg, kube := startAPIServer(t)
	var n atomic.Int32
	faults := &workflowGetFaults{respond: func(req *http.Request) (*http.Response, error) {
		if n.Add(1)%2 == 0 {
			return readTimeout(req)
		}
		return etcdTimeout(req)
	}}
	live, err := ctrlclient.New(faults.config(cfg), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}
	r := &WorkflowTriggerReconciler{Client: kube, APIReader: live, Schedules: s}
	req := ctrl.Request{Namespace: "ns", Name: "t"}
	for range 2 {
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	faults.until.Store(time.Now().Add(time.Hour).UnixNano())
	var trig v1alpha1.WorkflowTrigger
	for _, suspend := range []bool{false, true} {
		if err := kube.Get(t.Context(), req.NamespacedName, &trig); err != nil {
			t.Fatal(err)
		}
		trig.Spec.Suspend = suspend
		if err := kube.Update(t.Context(), &trig); err != nil {
			t.Fatal(err)
		}
		var versions []string
		for range 4 {
			if _, err := r.Reconcile(t.Context(), req); err == nil {
				t.Fatal("the reconcile hid the failed read")
			}
			if err := kube.Get(t.Context(), req.NamespacedName, &trig); err != nil {
				t.Fatal(err)
			}
			versions = append(versions, trig.ResourceVersion)
		}
		if versions[1] != versions[3] {
			t.Errorf("suspend %v: each failed read wrote status: resourceVersions %v", suspend, versions)
		}
	}
}

func forbidden(req *http.Request) (*http.Response, error) {
	body := `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"workflows.kworkflow.dev \"wf\" is forbidden: User \"controller\" cannot get resource \"workflows\" in API group \"kworkflow.dev\" in the namespace \"ns\"","reason":"Forbidden","details":{"name":"wf","group":"kworkflow.dev","kind":"workflows"},"code":403}`
	return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: req}, nil
}

// A read the API server refuses, which lasts until someone acts, replaces the message of a
// failed read before it, so the status says what to fix.
func TestARefusedReadReplacesTheMessageOfAFailedOne(t *testing.T) {
	cfg, kube := startAPIServer(t)
	var n atomic.Int32
	faults := &workflowGetFaults{respond: func(req *http.Request) (*http.Response, error) {
		if n.Add(1) == 1 {
			return etcdTimeout(req)
		}
		return forbidden(req)
	}}
	live, err := ctrlclient.New(faults.config(cfg), ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	r := &WorkflowTriggerReconciler{Client: kube, APIReader: live, Schedules: &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}}
	req := ctrl.Request{Namespace: "ns", Name: "t"}
	for range 2 {
		if _, err := r.Reconcile(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	faults.until.Store(time.Now().Add(time.Hour).UnixNano())
	var trig v1alpha1.WorkflowTrigger
	for i := range 3 {
		if _, err := r.Reconcile(t.Context(), req); err == nil {
			t.Fatal("the reconcile hid the failed read")
		}
		if err := kube.Get(t.Context(), req.NamespacedName, &trig); err != nil {
			t.Fatal(err)
		}
		c := meta.FindStatusCondition(trig.Status.Conditions, "Compiled")
		if i == 0 && (c == nil || c.Reason != "WorkflowReadFailed" || !strings.Contains(c.Message, "etcdserver")) {
			t.Errorf("after the 500: Compiled = %+v, want reason WorkflowReadFailed and the 500's message", c)
		}
		if i > 0 && (c == nil || c.Reason != "WorkflowReadRefused" || !strings.Contains(c.Message, "forbidden")) {
			t.Errorf("after %d Forbidden reads: Compiled = %+v, want reason WorkflowReadRefused and the Forbidden message", i, c)
		}
	}
}

// The retry reports a failed read whose status write was lost to a conflict or a server error.
func TestAFailedReadIsReportedAfterItsStatusWriteIsLost(t *testing.T) {
	for name, lost := range map[string]error{
		"conflict":     apierrors.NewConflict(schema.GroupResource{Group: "kworkflow.dev", Resource: "workflowtriggers"}, "t", errors.New("the object has been modified")),
		"server error": apierrors.NewInternalError(errors.New("etcdserver: request timed out")),
	} {
		t.Run(name, func(t *testing.T) {
			h := newTriggerHarness(t, workflow("p"), scheduledTrigger("*/10 * * * *"))
			wantCondition(t, h.reconcile(t), "Compiled", metav1.ConditionTrue, "compiled")
			writes := 0
			r := h.reading(interceptor.NewClient(h.kube, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c ctrlclient.Client, sub string, obj ctrlclient.Object, opts ...ctrlclient.SubResourceUpdateOption) error {
				if writes++; writes == 1 {
					return lost
				}
				return c.SubResource(sub).Update(ctx, obj, opts...)
			}}))
			r.APIReader = interceptor.NewClient(h.kube, interceptor.Funcs{Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
				return apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
			}})
			for range 2 {
				if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: h.key}); err == nil {
					t.Fatal("the reconcile hid the failed read, so nothing retries it")
				}
			}
			wantCondition(t, h.get(t), "Compiled", metav1.ConditionUnknown, "can't read workflow")
		})
	}
}

// When a controller that can't read the Workflow overlaps one that can, as in the first
// upgrade to a release that elects a leader, each status write wakes the other at once.
// The one that can't read turns Compiled back to Unknown at most once a minute, so the two
// don't loop.
func TestAControllerThatCantReadTheWorkflowDoesntFightOneThatCan(t *testing.T) {
	cfg, _ := startAPIServer(t)
	start := func(c *rest.Config, s *fakeSchedules) {
		mgr, err := ctrl.NewManager(c, ctrl.Options{Scheme: v1alpha1.Scheme, Metrics: metricsserver.Options{BindAddress: "0"}, Controller: ctrlconfig.Controller{SkipNameValidation: new(true)}})
		if err != nil {
			t.Fatal(err)
		}
		if err := (&WorkflowTriggerReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Schedules: s, People: noRecords()}).SetupWithManager(mgr); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- mgr.Start(ctx) }()
		t.Cleanup(func() { cancel(); <-done })
	}
	reads := &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}}
	start(cfg, reads)
	waitFor(t, "the schedule", func() bool { reads.mu.Lock(); defer reads.mu.Unlock(); _, ok := reads.stored[tenMinutesID]; return ok })

	faults := &workflowGetFaults{respond: forbidden}
	faults.until.Store(time.Now().Add(time.Hour).UnixNano())
	start(faults.config(cfg), &fakeSchedules{stored: map[string]temporalclient.ScheduleOptions{}, fired: map[string]time.Time{}})
	waitFor(t, "a failed read", func() bool { return faults.failed.Load() > 0 })
	time.Sleep(3 * time.Second)

	reads.mu.Lock()
	updates := reads.count("update")
	reads.mu.Unlock()
	t.Logf("in 3s: %d reconciles by the controller that reads, %d failed reads by the other", updates, faults.failed.Load())
	// Without the hold, the two loop hundreds of times a second.
	if updates > 10 || faults.failed.Load() > 50 {
		t.Errorf("in 3s the controllers looped: %d reconciles by the one that reads, %d failed reads by the other", updates, faults.failed.Load())
	}
}

func TestTheAPIServerTakesALongCompileError(t *testing.T) {
	_, kube := startAPIServer(t)
	long := "a + b + c + d + e + f + g + h + '" + strings.Repeat("é", 7_000) + "'"
	var wf v1alpha1.Workflow
	if err := kube.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "ns", Name: "wf"}, &wf); err != nil {
		t.Fatal(err)
	}
	wf.Spec.Steps[0].If = long
	if err := kube.Update(t.Context(), &wf); err != nil {
		t.Fatal(err)
	}
	trig := trigger(long)
	trig.Name, trig.Generation = "long", 0
	if err := kube.Create(t.Context(), trig); err != nil {
		t.Fatal(err)
	}
	if _, err := (&WorkflowReconciler{Client: kube}).Reconcile(t.Context(), ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(&wf)}); err != nil {
		t.Errorf("Workflow: %.300v", err)
	}
	if _, err := (&WorkflowTriggerReconciler{Client: kube, APIReader: kube}).Reconcile(t.Context(), ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(trig)}); err != nil {
		t.Errorf("WorkflowTrigger: %.300v", err)
	}
	for _, o := range []struct {
		object     ctrlclient.Object
		conditions *[]metav1.Condition
	}{{&wf, &wf.Status.Conditions}, {trig, &trig.Status.Conditions}} {
		if err := kube.Get(t.Context(), ctrlclient.ObjectKeyFromObject(o.object), o.object); err != nil {
			t.Fatal(err)
		}
		cond := meta.FindStatusCondition(*o.conditions, "Compiled")
		if cond == nil || cond.Status != metav1.ConditionFalse || !strings.Contains(cond.Message, "undeclared reference to 'a'") || strings.ContainsRune(cond.Message, '\uFFFD') {
			t.Errorf("%s: got %.300v, want Compiled False with the start of the error", o.object.GetName(), cond)
		}
	}
}
