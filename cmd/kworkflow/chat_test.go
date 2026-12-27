package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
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
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// TestABridgeThatServesNobody has no Kubernetes config, and needs one only for --chat-caller. Its context is
// over, so it doesn't call Slack.
func TestABridgeThatServesNobody(t *testing.T) {
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "none"))
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	file := func(name, content string) string {
		path := filepath.Join(t.TempDir(), name)
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = taken.Close() }()
	args := []string{"--inbox-url", "http://127.0.0.1:1", "--inbox-token", file("inbox", "a"), "--slack-bot-token", file("bot", "xoxb-a"), "--slack-app-token", file("app", "xapp-a"),
		"--slack-config", file("config", `{"agents":{"C1":{"namespace":"team-a","name":"coder"}}}`), "--metrics-addr", "127.0.0.1:0", "--listen", taken.Addr().String()}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = run(ctx, slog.New(slog.DiscardHandler), "slack", args)
	if err != nil {
		require.ErrorIs(t, err, context.Canceled)
	}
	require.ErrorContains(t, run(ctx, slog.New(slog.DiscardHandler), "slack", append(args, "--chat-caller", "system:serviceaccount:kw:worker")), "no Kubernetes config")
}

// TestTheBridgeServesOnlyTheWorker checks callers' tokens as the bridge's ServiceAccount, with the access that
// the chart gives it, and what the server lets the bridge say.
func TestTheBridgeServesOnlyTheWorker(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	cfg := testutil.Envtest(t, envtest.Environment{}).Config
	admin, err := ctrlclient.New(cfg, ctrlclient.Options{})
	require.NoError(t, err)
	for _, ns := range []string{"kworkflow", "team-a"} {
		require.NoError(t, admin.Create(t.Context(), &corev1.Namespace{Name: ns}))
	}
	caller := installPart(t, admin, "slack", "CHAT_CALLER",
		"slack.enabled=true,slack.serveWorker=true,slack.tokensSecret=slack,slack.agents.C1.namespace=team-a,slack.agents.C1.name=coder,slack.people.slack:T1/U1.user=alice",
		"server.inboxTokenReview.enabled=true,responseSigning.publicKeys={k}")
	token := func(ns, name string, audiences ...string) string { return mintToken(t, admin, ns, name, audiences...) }

	asBridge := rest.AnonymousClientConfig(cfg)
	asBridge.BearerToken = token("kworkflow", "kw-slack")
	var reviews atomic.Int64
	counted := rest.CopyConfig(asBridge)
	counted.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return roundTrip(func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/tokenreviews") {
				reviews.Add(1)
			}
			return next.RoundTrip(r)
		})
	})
	h, err := chatHandler(t.Context(), counted, slog.New(slog.DiscardHandler), caller, chattest.New(time.Now))
	require.NoError(t, err)
	srv := httptest.NewServer(h)
	defer srv.Close()
	call := func(token string) chat.Result {
		file := filepath.Join(t.TempDir(), "token")
		require.NoError(t, os.WriteFile(file, []byte(token), 0o600))
		return chat.NewClient(srv.URL, file, testutil.Scale(10*time.Second), slog.New(slog.DiscardHandler)).Tell(t.Context(), chat.TellCall{Place: chat.Place{Channel: "C1"}, Person: "U1"})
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
	junk := 0
	require.Eventually(t, func() bool {
		junk++
		before := reviews.Load()
		require.Equal(t, chat.Caller, call(fmt.Sprintf("%s%04d", worker[:len(worker)-4], junk)).Reason)
		return reviews.Load() == before
	}, testutil.Scale(5*time.Second), 10*time.Millisecond, "a token that the cluster didn't sign costs no review")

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

// installPart creates what one template of the chart renders for the release kw in the namespace kworkflow,
// and returns the value of the Deployment's variable callerEnv.
func installPart(t *testing.T, admin ctrlclient.Client, part, callerEnv string, sets ...string) string {
	args := []string{"template", "kw", filepath.Join("..", "..", "charts", "kworkflow"), "--namespace", "kworkflow", "-s", "templates/" + part + ".yaml"}
	for _, set := range sets {
		args = append(args, "--set", set)
	}
	out, err := exec.Command("helm", args...).Output()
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
			_, after, _ := strings.Cut(doc, callerEnv+"\n")
			caller = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(strings.SplitN(after, "\n", 2)[0]), "value:"))
		}
	}
	return caller
}

// mintToken returns a token of a ServiceAccount, which it creates when it doesn't exist.
func mintToken(t *testing.T, admin ctrlclient.Client, ns, name string, audiences ...string) string {
	_ = admin.Create(t.Context(), &corev1.ServiceAccount{Namespace: ns, Name: name})
	req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: audiences}}
	require.NoError(t, admin.SubResource("token").Create(t.Context(), &corev1.ServiceAccount{Namespace: ns, Name: name}, req))
	return req.Status.Token
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestAWorkerRunsChatThreadsOnlyWithABridge has a run ask for its thread on a worker that knows a bridge, and
// not on one that knows none.
func TestAWorkerRunsChatThreadsOnlyWithABridge(t *testing.T) {
	calls := make(chan string, 10)
	bridge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case calls <- r.Header.Get("Authorization"):
		default:
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer bridge.Close()
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("the-workers"), 0o600))
	_, keys := inboxkey.Files(t)
	tc := testutil.Temporal(t, client.Options{Namespace: testNamespace})
	for name, bridges := range map[string]string{"a bridge": "fake=" + bridge.URL, "no bridge": ""} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() {
				stopped <- run(ctx, slog.New(slog.DiscardHandler), "worker", []string{"--temporal-namespace", testNamespace, "--metrics-addr", "127.0.0.1:0",
					"--response-keys-dir", keys, "--chat-bridges", bridges, "--chat-token-file", token})
			}()
			defer func() { cancel(); require.NoError(t, <-stopped) }()
			id := "run/team-a/t/" + uuid.NewString()
			def := ir.Definition{Version: ir.Version, Namespace: "team-a", Name: "t", Steps: []ir.Step{{Name: "ok", Kind: ir.KindApproval, MaxAttempts: 1, Timeout: time.Hour,
				Approval: &ir.ApprovalStep{Policy: ir.Policy{Users: []string{"alice"}}, Title: "Ship?"}}}}
			_, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: engine.TaskQueue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
			require.NoError(t, err)
			defer func() {
				terminateTree(tc, id)
				_ = tc.TerminateWorkflow(context.Background(), engine.OpenerID(id), "", "the test is over")
			}()
			if bridges != "" {
				select {
				case got := <-calls:
					require.Equal(t, "Bearer the-workers", got)
				case <-time.After(testutil.Scale(30 * time.Second)):
					t.Fatal("the worker didn't call the bridge")
				}
				return
			}
			require.Eventually(t, func() bool {
				d, err := tc.DescribeWorkflow(t.Context(), id, "")
				return err == nil && len(d.RawResponse.GetPendingChildren()) == 1
			}, testutil.Scale(30*time.Second), 20*time.Millisecond, "the run's task")
			_, err = tc.DescribeWorkflow(t.Context(), engine.OpenerID(id), "")
			require.ErrorContains(t, err, "not found")
		})
	}
}
