//go:build e2e

package e2e

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	enumspb "go.temporal.io/api/enums/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
)

// sharedWith is meta for a Secret that the named EventSources may use.
func sharedWith(meta metav1.ObjectMeta, sources string) metav1.ObjectMeta {
	meta.Annotations = map[string]string{v1alpha1.SharedWithAnnotation: sources}
	return meta
}

// TestASecretIsSentOnlyToASourceItIsSharedWith runs the server binary against a Kubernetes
// API server and a NATS server that requires a login. The source's Secret doesn't list it at
// first, so the server never logs in and the source reports Ready False with the fix. Once
// the Secret lists the source, the server logs in, reports Ready True, and a message starts
// a run.
func TestASecretIsSentOnlyToASourceItIsSharedWith(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	kube, kubeconfig := testCluster(t)
	temporalNS, tc := temporalNamespace(t, ctx, "kw-e2e-credentials-")
	srv := natstest.RunServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true,
		Users: []*server.User{{Username: "kw", Password: "hunter2"}},
	})
	t.Cleanup(srv.Shutdown)
	conn, err := nats.Connect(srv.ClientURL(), nats.UserInfo("kw", "hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "E2E", Subjects: []string{"e2e.>"}}); err != nil {
		t.Fatal(err)
	}

	const name = "orders"
	om := metav1.ObjectMeta{Namespace: testNS, Name: name}
	apply(t, ctx, kube,
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: om, StringData: map[string]string{"username": "kw", "password": "hunter2"}},
		&v1alpha1.EventSource{ObjectMeta: om, Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
			URL: srv.ClientURL(), Stream: "E2E", Consumer: "kw", CredentialsRef: &v1alpha1.LocalRef{Name: name},
		}}},
		&v1alpha1.Workflow{ObjectMeta: om, Spec: v1alpha1.WorkflowSpec{
			HumanPolicies: map[string]v1alpha1.HumanPolicy{"p": {Users: []string{"alice"}}},
			Steps:         []v1alpha1.Step{{Name: "ok", Approval: &v1alpha1.ApprovalStep{Policy: "p", Title: "Order ${{ input.order }}?"}}},
		}},
		&v1alpha1.WorkflowTrigger{ObjectMeta: om, Spec: v1alpha1.WorkflowTriggerSpec{
			WorkflowRef: v1alpha1.LocalRef{Name: name},
			Sources:     []v1alpha1.TriggerSource{{EventSourceRef: &v1alpha1.LocalRef{Name: name}}},
			Filter:      "event.type == 'e2e.order.created'",
			Input:       map[string]string{"order": "${{ event.data.id }}"},
		}},
	)

	dir := t.TempDir()
	bin := buildBinary(t, dir)
	tokensFile := noInbox(t)
	temporal := "TEMPORAL_NAMESPACE=" + temporalNS
	// The worker runs the dispatch that starts the run. The run waits on an approval, so it
	// never calls kagent.
	worker := &process{t: t, bin: bin, name: "worker", log: filepath.Join(t.ArtifactDir(), "credentials-worker.log"), env: []string{temporal},
		args: []string{"--kagent-url", "http://127.0.0.1:1"}}
	server := &process{t: t, bin: bin, name: "server", log: filepath.Join(t.ArtifactDir(), "credentials-server.log"),
		env:  []string{temporal, "KUBECONFIG=" + kubeconfig},
		args: []string{"--inbox-tokens", tokensFile, "--event-namespaces", testNS}}
	for _, p := range []*process{worker, server} {
		p.start()
		t.Cleanup(p.crash)
	}

	ready := func() *metav1.Condition {
		var src v1alpha1.EventSource
		if err := kube.Get(ctx, ctrlclient.ObjectKeyFromObject(&v1alpha1.EventSource{ObjectMeta: om}), &src); err != nil {
			t.Fatal(err)
		}
		return meta.FindStatusCondition(src.Status.Conditions, "Ready")
	}
	server.waitFor(time.Minute, "the source to report its Secret is not shared", func() bool {
		c := ready()
		return c != nil && c.Reason == "SecretNotShared"
	})
	want := "secret orders is not shared with this EventSource: add orders to its kworkflow.dev/event-sources annotation"
	if c := ready(); c.Status != metav1.ConditionFalse || c.Message != want {
		t.Errorf("Ready is %s with %q, want False with %q", c.Status, c.Message, want)
	}
	if n := srv.NumClients(); n != 1 {
		t.Errorf("%d clients on NATS, want only the test's own", n)
	}

	var secret corev1.Secret
	if err := kube.Get(ctx, ctrlclient.ObjectKey{Namespace: testNS, Name: name}, &secret); err != nil {
		t.Fatal(err)
	}
	secret.Annotations = map[string]string{v1alpha1.SharedWithAnnotation: name}
	if err := kube.Update(ctx, &secret); err != nil {
		t.Fatal(err)
	}
	server.waitFor(time.Minute, "the source to report Ready", func() bool {
		c := ready()
		return c != nil && c.Status == metav1.ConditionTrue
	})
	if _, err := js.Publish(ctx, "e2e.order.created", []byte(`{"id":"o-1"}`)); err != nil {
		t.Fatal(err)
	}
	runID := engine.EventRunID(testNS, name, name, "E2E-1")
	t.Cleanup(func() { _ = tc.TerminateWorkflow(context.Background(), runID, "", "test cleanup") })
	server.waitFor(time.Minute, "the run to start", func() bool {
		desc, err := tc.DescribeWorkflow(ctx, runID, "")
		return err == nil && desc.Status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	})
}

// TestOnlyASecretReaderMayWriteASourceThatUsesIt applies the chart's credentials policy to a
// Kubernetes API server. Someone who may write EventSources but not get a Secret can neither
// create a source that logs in with it or checks senders against it, nor change a source to
// use it. Someone who may get that Secret can.
func TestOnlyASecretReaderMayWriteASourceThatUsesIt(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, kubeconfig := testCluster(t)
	out, err := exec.Command("helm", "template", "kw", "../../charts/kagent-workflows", "-s", "templates/credentials-policy.yaml", "--set", "responseSigning.publicKeys={k}").Output()
	if err != nil {
		t.Fatalf("helm template: %v", err)
	}
	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var u unstructured.Unstructured
		if err := yaml.Unmarshal([]byte(doc), &u.Object); err != nil {
			t.Fatal(err)
		}
		if err := admin.Create(ctx, &u); err != nil {
			t.Fatal(err)
		}
	}
	const rbac = "rbac.authorization.k8s.io"
	om := func(name string) metav1.ObjectMeta { return metav1.ObjectMeta{Namespace: testNS, Name: name} }
	apply(t, ctx, admin,
		&corev1.Namespace{Name: testNS},
		&corev1.Secret{ObjectMeta: om("login"), StringData: map[string]string{"username": "kw", "password": "hunter2"}},
		&rbacv1.Role{ObjectMeta: om("write-sources"), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"kworkflow.dev"}, Resources: []string{"eventsources"}, Verbs: []string{"get", "create", "update"},
		}}},
		&rbacv1.RoleBinding{ObjectMeta: om("write-sources"), RoleRef: rbacv1.RoleRef{APIGroup: rbac, Kind: "Role", Name: "write-sources"},
			Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: rbac, Name: "dev"}, {Kind: "User", APIGroup: rbac, Name: "owner"}}},
		&rbacv1.Role{ObjectMeta: om("read-login"), Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"login"}, Verbs: []string{"get"},
		}}},
		&rbacv1.RoleBinding{ObjectMeta: om("read-login"), RoleRef: rbacv1.RoleRef{APIGroup: rbac, Kind: "Role", Name: "read-login"},
			Subjects: []rbacv1.Subject{{Kind: "User", APIGroup: rbac, Name: "owner"}}},
	)
	as := func(user string) ctrlclient.Client {
		cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Impersonate = rest.ImpersonationConfig{UserName: user}
		c, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: v1alpha1.Scheme})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	dev, owner := as("dev"), as("owner")
	source := func(name string, credentials *v1alpha1.LocalRef) *v1alpha1.EventSource {
		return &v1alpha1.EventSource{ObjectMeta: om(name), Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
			URL: "nats://nats.example.com:4222", Stream: "EVENTS", Consumer: name, CredentialsRef: credentials,
		}}}
	}
	const refusal = "only someone who may get Secret login may write an EventSource that uses it"
	// A policy takes effect a moment after it is created. A dry run leaves nothing behind for
	// the next try to collide with.
	waitFor(t, 20*time.Second, "the policy to refuse dev", func() bool {
		err := dev.Create(ctx, source("theirs", &v1alpha1.LocalRef{Name: "login"}), ctrlclient.DryRunAll)
		return err != nil && strings.Contains(err.Error(), refusal)
	})

	bare := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kworkflow.dev/v1alpha1", "kind": "EventSource",
		"metadata": map[string]any{"namespace": testNS, "name": "bare"},
	}}
	if err := dev.Create(ctx, bare, ctrlclient.DryRunAll); err != nil {
		t.Errorf("dev creates a source without a spec: %v", err)
	}

	open := source("open", nil)
	if err := dev.Create(ctx, open); err != nil {
		t.Fatalf("dev creates a source without credentials: %v", err)
	}
	open.Spec.NATS.CredentialsRef = &v1alpha1.LocalRef{Name: "login"}
	if err := dev.Update(ctx, open); err == nil || !strings.Contains(err.Error(), refusal) {
		t.Errorf("dev changes a source to log in with login: %v, want %q", err, refusal)
	}
	keys := &v1alpha1.SecretRef{Name: "login", Keys: []string{"password"}}
	for name, spec := range map[string]v1alpha1.EventSourceSpec{
		"webhook": {Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileGitHub, SecretRef: keys}},
		"direct":  {Direct: &v1alpha1.DirectSource{SecretRef: keys}},
	} {
		src := &v1alpha1.EventSource{ObjectMeta: om(name), Spec: spec}
		if err := dev.Create(ctx, src.DeepCopy(), ctrlclient.DryRunAll); err == nil || !strings.Contains(err.Error(), refusal) {
			t.Errorf("dev creates a %s source that checks senders against login: %v, want %q", name, err, refusal)
		}
		if err := owner.Create(ctx, src, ctrlclient.DryRunAll); err != nil {
			t.Errorf("owner creates a %s source that checks senders against login: %v", name, err)
		}
	}

	shared := source("shared", &v1alpha1.LocalRef{Name: "login"})
	if err := owner.Create(ctx, shared); err != nil {
		t.Fatalf("owner creates a source that logs in with login: %v", err)
	}
	shared.Spec.NATS.URL = "nats://attacker.example.com:4222"
	if err := dev.Update(ctx, shared); err == nil || !strings.Contains(err.Error(), refusal) {
		t.Errorf("dev points owner's source at another server: %v, want %q", err, refusal)
	}
}
