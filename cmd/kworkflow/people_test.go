package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/people"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// serverOn starts the server as a subprocess against the API server of kubeconfig, with static
// tokens for alice and bob and the Person records in the namespace people. flags follow the
// server's others.
func serverOn(t *testing.T, kubeconfigOf []byte, flags ...string) (cmd *exec.Cmd, url string, output *lockedBuffer) {
	t.Helper()
	tokens := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(tokens, []byte(`{"alice-token": {"user": "alice"}, "bob-token": {"user": "bob"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	signingKey, _ := inboxkey.Files(t)
	listen := freeAddr(t)
	cmd, output = processOn(t, kubeconfigOf, append([]string{"server", "--listen", listen, "--inbox-tokens", tokens, "--response-signing-key", signingKey}, flags...)...)
	return cmd, "http://" + listen, output
}

// processOn starts kworkflow with args as a subprocess against the API server of kubeconfig,
// with the Person records in the namespace people and no Temporal.
func processOn(t *testing.T, kubeconfigOf []byte, args ...string) (*exec.Cmd, *lockedBuffer) {
	t.Helper()
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, kubeconfigOf, 0o600); err != nil {
		t.Fatal(err)
	}
	output := &lockedBuffer{}
	cmd := exec.Command(os.Args[0])
	cmd.Stdout, cmd.Stderr = output, output
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig, "TEMPORAL_ADDRESS=127.0.0.1:1", "OIDC_ISSUER=", "EVENT_NAMESPACES=",
		"METRICS_ADDR="+freeAddr(t), "PEOPLE_NAMESPACE=people", "KW_TEST_MAIN_ARGS="+strings.Join(args, " "))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd, output
}

// The server that main builds asks the Person records: bob's is suspended, so his static
// token is refused, and alice, who has no record, gets past the check. Temporal is away, so
// what she gets is 503 from the list and not a refusal.
func TestTheServerRefusesASuspendedPerson(t *testing.T) {
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	kube, err := ctrlclient.New(env.Config, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range []ctrlclient.Object{
		&corev1.Namespace{Name: "people"},
		&v1alpha1.Person{Namespace: "people", Name: "bob", Spec: v1alpha1.PersonSpec{User: "bob", Suspended: true}},
	} {
		if err := kube.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	cmd, url, output := serverOn(t, env.KubeConfig)
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	})
	tasks := func(token string) int {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url+"/v1/tasks", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
		if err != nil {
			return 0
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	deadline := time.Now().Add(testutil.Scale(30 * time.Second))
	for code := tasks("bob-token"); code != http.StatusForbidden; code = tasks("bob-token") {
		if time.Now().After(deadline) {
			t.Fatalf("bob got %d, want 403\n%s", code, output)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if code := tasks("alice-token"); code != http.StatusServiceUnavailable {
		t.Errorf("alice got %d, want 503 from the task list\n%s", code, output)
	}
}

// The server may list what its triggers need and not the people, as when the chart's Role is
// missing. /readyz says that the Person records aren't listed, until the Role is there. When the
// Role goes again, the server says that nothing confirms its copy, and stays ready, because
// events don't need the people.
func TestTheServerIsReadyOnceThePeopleAreListed(t *testing.T) {
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	kube, err := ctrlclient.New(env.Config, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	server, err := env.AddUser(envtest.User{Name: "server"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := server.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	reads := []string{"get", "list", "watch"}
	subjects := []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: "server"}}
	for _, obj := range []ctrlclient.Object{
		&corev1.Namespace{Name: "people"},
		&rbacv1.ClusterRole{Name: "server", Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"workflows", "workflowtriggers", "eventsources"}, Verbs: reads}}},
		&rbacv1.ClusterRoleBinding{Name: "server", Subjects: subjects, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "server"}},
		&rbacv1.Role{Namespace: "people", Name: "server-people", Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{v1alpha1.GroupVersion.Group}, Resources: []string{"people"}, Verbs: reads}}},
	} {
		if err := kube.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	metricsAddr := freeAddr(t)
	cmd, _, output := serverOn(t, kubeconfig, "--metrics-addr", metricsAddr)
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	})
	untilReadyz(t, metricsAddr, output, "503 for the people alone", func(code int, body string) bool {
		return code == http.StatusServiceUnavailable && strings.Contains(body, people.ErrNotListed.Error())
	})
	binding := &rbacv1.RoleBinding{Namespace: "people", Name: "server-people", Subjects: subjects,
		RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "server-people"}}
	if err := kube.Create(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	ok := func(code int, _ string) bool { return code == http.StatusOK }
	untilReadyz(t, metricsAddr, output, "200", ok)
	require.NoError(t, kube.Delete(t.Context(), binding))
	require.Eventually(t, func() bool { return strings.Contains(output.String(), "the copy of the people isn't confirmed") },
		testutil.Scale(60*time.Second), 50*time.Millisecond)
	untilReadyz(t, metricsAddr, output, "200", ok)
}

// untilReadyz waits until is holds for the answer of /readyz at metricsAddr.
func untilReadyz(t *testing.T, metricsAddr string, output *lockedBuffer, what string, is func(code int, body string) bool) {
	t.Helper()
	readyz := func() (int, string) {
		resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + metricsAddr + "/readyz")
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	deadline := time.Now().Add(testutil.Scale(60 * time.Second))
	for code, body := readyz(); !is(code, body); code, body = readyz() {
		if time.Now().After(deadline) {
			t.Fatalf("/readyz answered %d %q, want %s\n%s", code, body, what, output)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The controller starts with the chart's ClusterRole and without its Role on people. It
// compiles the trigger all the same, warns of nothing that it can't know, and isn't ready. With
// the Role, it marks the trigger until a record holds a GitHub ID, and again once that person is
// suspended.
func TestTheControllerCountsRecords(t *testing.T) {
	env := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "deploy", "crds")}, ErrorIfCRDPathMissing: true})
	kube, err := ctrlclient.New(env.Config, ctrlclient.Options{Scheme: v1alpha1.Scheme})
	require.NoError(t, err)
	user, err := env.AddUser(envtest.User{Name: "controller"}, nil)
	require.NoError(t, err)
	kubeconfig, err := user.KubeConfig()
	require.NoError(t, err)
	create := func(objects ...ctrlclient.Object) {
		t.Helper()
		for _, obj := range objects {
			require.NoError(t, kube.Create(t.Context(), obj))
		}
	}
	subjects := []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: "controller"}}
	rule := func(group string, resources, verbs []string) rbacv1.PolicyRule {
		return rbacv1.PolicyRule{APIGroups: []string{group}, Resources: resources, Verbs: verbs}
	}
	trig := &v1alpha1.WorkflowTrigger{Namespace: "team", Name: "on-pr", Spec: v1alpha1.WorkflowTriggerSpec{
		WorkflowRef: v1alpha1.LocalRef{Name: "review"},
		Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: "gh"}}},
	}}
	create(
		&corev1.Namespace{Name: "people"}, &corev1.Namespace{Name: "team"},
		&rbacv1.ClusterRole{Name: "controller", Rules: []rbacv1.PolicyRule{
			rule(v1alpha1.GroupVersion.Group, []string{"workflows", "workflowtriggers", "eventsources"}, []string{"get", "list", "watch", "update"}),
			rule(v1alpha1.GroupVersion.Group, []string{"workflows/status", "workflowtriggers/status"}, []string{"get", "update", "patch"}),
			rule("coordination.k8s.io", []string{"leases"}, []string{"get", "create", "update"}),
		}},
		&rbacv1.ClusterRoleBinding{Name: "controller", Subjects: subjects, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "controller"}},
		&rbacv1.Role{Namespace: "people", Name: "controller", Rules: []rbacv1.PolicyRule{rule(v1alpha1.GroupVersion.Group, []string{"people"}, []string{"list", "watch"})}},
		&v1alpha1.EventSource{Namespace: "team", Name: "gh", Spec: v1alpha1.EventSourceSpec{
			Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: &v1alpha1.SecretRef{Name: "gh", Keys: []string{"k"}}}}},
		&v1alpha1.Workflow{Namespace: "team", Name: "review", Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"reviewers": {Users: []string{"alice"}, SeparationOfDuties: v1alpha1.SeparationExcludeInitiator}},
			Steps:         []v1alpha1.Step{{Name: "approve", Approval: &v1alpha1.ApprovalStep{Policy: "reviewers", Title: "Merge?"}}},
		}},
		trig,
	)
	metricsAddr := freeAddr(t)
	cmd, output := processOn(t, kubeconfig, "controller", "--leader-election-namespace", "people", "--metrics-addr", metricsAddr)
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		_ = cmd.Wait()
	})
	status := func(kind string) metav1.ConditionStatus {
		var got v1alpha1.WorkflowTrigger
		require.NoError(t, kube.Get(t.Context(), ctrlclient.ObjectKeyFromObject(trig), &got))
		if c := meta.FindStatusCondition(got.Status.Conditions, kind); c != nil {
			return c.Status
		}
		return ""
	}
	const unenforced = "SeparationOfDutiesUnenforced"
	eventually := func(kind string, want metav1.ConditionStatus) {
		t.Helper()
		if !assert.Eventually(t, func() bool { return status(kind) == want }, testutil.Scale(60*time.Second), 50*time.Millisecond) {
			t.Fatalf("%s = %q, want %q\n%s", kind, status(kind), want, output)
		}
	}
	eventually("Compiled", metav1.ConditionTrue)
	require.Empty(t, status(unenforced), "the controller doesn't know the records")
	untilReadyz(t, metricsAddr, output, "503 for the people", func(code int, body string) bool {
		return code == http.StatusServiceUnavailable && strings.Contains(body, people.ErrNotListed.Error())
	})

	create(&rbacv1.RoleBinding{Namespace: "people", Name: "controller", Subjects: subjects, RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "controller"}})
	eventually(unenforced, metav1.ConditionTrue)
	untilReadyz(t, metricsAddr, output, "200", func(code int, _ string) bool { return code == http.StatusOK })

	alice := &v1alpha1.Person{Namespace: "people", Name: "alice", Spec: v1alpha1.PersonSpec{User: "alice", Accounts: []v1alpha1.Account{{System: v1alpha1.AccountGitHub, ID: "42"}}}}
	create(alice)
	eventually(unenforced, "")
	alice.Spec.Suspended = true
	require.NoError(t, kube.Update(t.Context(), alice))
	eventually(unenforced, metav1.ConditionTrue)
}

// An upgrade that didn't apply the CRDs: the API server has the older kinds and no Person.
func TestTheServerAndTheControllerStopWithoutThePersonCRD(t *testing.T) {
	older, err := filepath.Glob(filepath.Join("..", "..", "deploy", "crds", "kworkflow.dev_[^p]*.yaml"))
	if err != nil || len(older) != 3 {
		t.Fatalf("the CRDs other than people: %v, %v", older, err)
	}
	kubeconfig := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: older, ErrorIfCRDPathMissing: true}).KubeConfig
	stops := func(cmd *exec.Cmd, output *lockedBuffer) {
		t.Helper()
		exited := make(chan error, 1)
		go func() { exited <- cmd.Wait() }()
		select {
		case err := <-exited:
			if err == nil || !strings.Contains(output.String(), "apply the new CRDs") {
				t.Errorf("exit: %v, want a failure that says to apply the new CRDs\n%s", err, output)
			}
		case <-time.After(testutil.Scale(60 * time.Second)):
			_ = cmd.Process.Kill()
			t.Fatalf("the process kept running\n%s", output)
		}
	}
	server, _, output := serverOn(t, kubeconfig)
	stops(server, output)
	stops(processOn(t, kubeconfig, "controller", "--leader-election-namespace", "default"))
}

// The event consumers start once the Person records are listed, and not before. While they wait
// past their patience, one line at WARN says what for. When the server stops first, they never
// start.
func TestConsumersWaitForThePeople(t *testing.T) {
	var asked atomic.Int32
	var listed, ran atomic.Bool
	ready := func(context.Context) error {
		asked.Add(1)
		if !listed.Load() {
			return people.ErrNotListed
		}
		return nil
	}
	run := func(context.Context) error { ran.Store(true); return nil }
	done := make(chan error, 1)
	var log lockedBuffer
	logger := slog.New(slog.NewTextHandler(&log, nil))
	go func() { done <- once(t.Context(), logger, time.Millisecond, ready, run) }()
	require.Eventually(t, func() bool { return strings.Contains(log.String(), "wait for the Person records") }, testutil.Scale(10*time.Second), 10*time.Millisecond)
	require.False(t, ran.Load(), "the records aren't listed")
	require.Equal(t, 1, strings.Count(log.String(), "level=WARN"), "it says so once")
	require.Contains(t, log.String(), people.ErrNotListed.Error())
	listed.Store(true)
	require.NoError(t, <-done)
	require.True(t, ran.Load())

	ran.Store(false)
	listed.Store(false)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, once(ctx, logger, time.Hour, ready, run))
	require.False(t, ran.Load())
}
