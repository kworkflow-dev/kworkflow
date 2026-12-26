package main

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestTheBridgeServesOnlyTheWorker checks callers' tokens as the bridge's ServiceAccount, with the access that
// the chart gives it, and what the server lets the bridge say.
func TestTheBridgeServesOnlyTheWorker(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	env := &envtest.Environment{}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	admin, err := ctrlclient.New(cfg, ctrlclient.Options{})
	require.NoError(t, err)
	for _, ns := range []string{"kworkflow", "team-a"} {
		require.NoError(t, admin.Create(t.Context(), &corev1.Namespace{Name: ns}))
	}
	out, err := exec.Command("helm", "template", "kw", filepath.Join("..", "..", "charts", "kworkflow"), "--namespace", "kworkflow", "-s", "templates/slack.yaml",
		"--set", "slack.enabled=true,slack.serveWorker=true,slack.tokensSecret=slack,slack.agents.C1.namespace=team-a,slack.agents.C1.name=coder,slack.people.slack:T1/U1.user=alice",
		"--set", "server.inboxTokenReview.enabled=true,responseSigning.publicKeys={k}").Output()
	require.NoError(t, err)
	caller := ""
	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var u unstructured.Unstructured
		require.NoError(t, yaml.Unmarshal([]byte(doc), &u.Object))
		if u.GetNamespace() == "" && !strings.HasPrefix(u.GetKind(), "ClusterRole") {
			u.SetNamespace("kworkflow")
		}
		require.NoError(t, admin.Create(t.Context(), &u), u.GetKind())
		if u.GetKind() == "Deployment" {
			_, after, _ := strings.Cut(doc, "CHAT_CALLER\n")
			caller = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(strings.SplitN(after, "\n", 2)[0]), "value:"))
		}
	}
	token := func(ns, name string, audiences ...string) string {
		_ = admin.Create(t.Context(), &corev1.ServiceAccount{Namespace: ns, Name: name})
		req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: audiences}}
		require.NoError(t, admin.SubResource("token").Create(t.Context(), &corev1.ServiceAccount{Namespace: ns, Name: name}, req))
		return req.Status.Token
	}

	asBridge := rest.AnonymousClientConfig(cfg)
	asBridge.BearerToken = token("kworkflow", "kw-slack")
	h, err := chatHandler(t.Context(), asBridge, slog.New(slog.DiscardHandler), caller, chattest.New(time.Now))
	require.NoError(t, err)
	srv := httptest.NewServer(h)
	defer srv.Close()
	call := func(token string) chat.Result {
		file := filepath.Join(t.TempDir(), "token")
		require.NoError(t, os.WriteFile(file, []byte(token), 0o600))
		return chat.NewClient(srv.URL, file, testutil.Scale(10*time.Second)).Tell(t.Context(), chat.TellCall{Place: chat.Place{Channel: "C1"}, Person: "U1"})
	}
	worker := token("kworkflow", "kw-worker", "kworkflow-chat")
	require.Eventually(t, func() bool { return call(worker).Outcome == chat.Done }, testutil.Scale(10*time.Second), 10*time.Millisecond)
	for name, other := range map[string]string{
		"no token":                      "",
		"the bridge":                    token("kworkflow", "kw-slack", "kworkflow-chat"),
		"a worker in another namespace": token("team-a", "kw-worker", "kworkflow-chat"),
		"the worker's token for kagent": token("kworkflow", "kw-worker", "kagent"),
		"the worker's Kubernetes token": token("kworkflow", "kw-worker"),
	} {
		require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Caller}, call(other), name)
	}

	grants, slack := &inbox.Impersonators{Kube: admin}, inbox.Identity{User: "system:serviceaccount:kworkflow:kw-slack"}
	for _, c := range []struct {
		may  func(context.Context, inbox.Identity, string) (bool, error)
		name string
		want bool
	}{{grants.MayReport, "slack/C1", true}, {grants.MayReport, "slack/C2", false}, {grants.MayReport, "slack/direct", false}, {grants.MayActFor, "alice", true}, {grants.MayActFor, "bob", false}} {
		ok, err := c.may(t.Context(), slack, c.name)
		require.NoError(t, err)
		require.Equal(t, c.want, ok, c.name)
	}

	kube, err := ctrlclient.New(asBridge, ctrlclient.Options{})
	require.NoError(t, err)
	require.ErrorContains(t, kube.List(t.Context(), &corev1.SecretList{}, ctrlclient.InNamespace("kworkflow")), "forbidden")
	require.ErrorContains(t, kube.Create(t.Context(), &authorizationv1.SubjectAccessReview{Spec: authorizationv1.SubjectAccessReviewSpec{User: "alice", NonResourceAttributes: &authorizationv1.NonResourceAttributes{Path: "/", Verb: "get"}}}), "forbidden")
	asAlice := rest.CopyConfig(asBridge)
	asAlice.Impersonate.UserName = "alice"
	kube, err = ctrlclient.New(asAlice, ctrlclient.Options{Mapper: admin.RESTMapper()})
	require.NoError(t, err)
	require.ErrorContains(t, kube.Create(t.Context(), &authenticationv1.SelfSubjectReview{}), "cannot impersonate", "acting for a person holds for the inbox alone")
}
