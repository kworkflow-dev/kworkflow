package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/internal/tools"
)

func TestTheToolsProcessNeedsItsList(t *testing.T) {
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "none"))
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	list := filepath.Join(t.TempDir(), "servers.json")
	var log bytes.Buffer
	start := func(args ...string) error {
		return run(t.Context(), slog.New(slog.NewJSONHandler(&log, nil)), "tools", append(args, "--metrics-addr", "127.0.0.1:0", "--listen", "127.0.0.1:0"))
	}
	require.ErrorContains(t, start(), "required")
	require.ErrorContains(t, start("--caller", "a"), "required")
	require.ErrorContains(t, start("--caller", "a", "--tool-servers", list), "--tool-servers")
	require.NoError(t, os.WriteFile(list, []byte(`[{"namespace":"ci","server":"merge","url":"http://a","tools":["act"]}]`), 0o600))
	require.ErrorContains(t, start("--caller", "a", "--tool-servers", list), "no Kubernetes config")
	require.NoError(t, os.WriteFile(list, []byte(`[{"namespace":"ci","server":"merge"}]`), 0o600))
	require.ErrorContains(t, start("--caller", "a", "--tool-servers", list), "no Kubernetes config")
	require.Contains(t, log.String(), "it needs a namespace, a server and tools")
}

// TestTheToolsProcessServesOnlyTheWorker runs the process as its ServiceAccount, with the access that the
// chart gives it, in front of a real MCP server.
func TestTheToolsProcessServesOnlyTheWorker(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("needs helm on PATH to render the chart")
	}
	cfg := testutil.Envtest(t, envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "test", "crds")}, ErrorIfCRDPathMissing: true}).Config
	admin, err := ctrlclient.New(cfg, ctrlclient.Options{})
	require.NoError(t, err)
	for _, ns := range []string{"kworkflow", "ci"} {
		require.NoError(t, admin.Create(t.Context(), &corev1.Namespace{Name: ns}))
	}
	credentials := make(chan string, 100)
	fake := mcp.NewServer(&mcp.Implementation{Name: "fake", Version: "0"}, nil)
	fake.AddTool(&mcp.Tool{Name: "act", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(_ context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		credentials <- r.Extra.Header.Get("Authorization")
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "did it"}}}, nil
	})
	upstream := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return fake }, nil))
	defer upstream.Close()

	for _, name := range []string{"merge", "unlisted"} {
		require.NoError(t, admin.Create(t.Context(), &corev1.Secret{Namespace: "ci", Name: name, StringData: map[string]string{"token": "Bearer of-" + name}}))
		server := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "api.kagent.dev/v1alpha3", "kind": "RemoteMCPServer",
			"metadata": map[string]any{"namespace": "ci", "name": name},
			"spec": map[string]any{"description": "Merges.", "url": upstream.URL,
				"headersFrom": []any{map[string]any{"name": "Authorization", "valueFrom": map[string]any{"type": "Secret", "name": name, "key": "token"}}}}}}
		require.NoError(t, admin.Create(t.Context(), server))
	}
	caller := installPart(t, admin, "tools", "CALLER",
		"responseSigning.publicKeys={k},tools.enabled=true,tools.egress[0].to[0].ipBlock.cidr=10.0.0.1/32",
		"tools.servers[0].namespace=ci,tools.servers[0].server=merge,tools.servers[0].url="+upstream.URL+",tools.servers[0].tools={act},tools.servers[0].secrets={merge},tools.servers[0].headers={Authorization}")
	var list corev1.ConfigMap
	require.NoError(t, admin.Get(t.Context(), ctrlclient.ObjectKey{Namespace: "kworkflow", Name: "kw-tools"}, &list))
	servers := filepath.Join(t.TempDir(), "servers.json")
	require.NoError(t, os.WriteFile(servers, []byte(list.Data["servers.json"]), 0o600))

	asTools := rest.AnonymousClientConfig(cfg)
	asTools.BearerToken = mintToken(t, admin, "kworkflow", "kw-tools")
	h, err := toolsHandler(t.Context(), asTools, slog.New(slog.DiscardHandler), caller, servers)
	require.NoError(t, err)
	srv := httptest.NewServer(h)
	defer srv.Close()
	call := func(token string) (int, tools.Answer) {
		body, err := json.Marshal(tools.Request{Namespace: "ci", Server: "merge", Tool: "act", Deadline: time.Now().Add(testutil.Scale(20 * time.Second))})
		require.NoError(t, err)
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+tools.Path, bytes.NewReader(body))
		require.NoError(t, err)
		r.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		var a tools.Answer
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&a))
		return resp.StatusCode, a
	}
	worker := mintToken(t, admin, "kworkflow", "kw-worker", tools.Audience)
	require.Eventually(t, func() bool { status, _ := call(worker); return status == http.StatusOK }, testutil.Scale(10*time.Second), 10*time.Millisecond)
	_, a := call(worker)
	require.Equal(t, tools.Answer{Outcome: tools.Answered, Text: "did it"}, a)
	require.Equal(t, "Bearer of-merge", <-credentials)

	made := len(credentials)
	for name, c := range map[string]struct {
		token  string
		status int
	}{
		"no token":                      {"", http.StatusUnauthorized},
		"the process itself":            {mintToken(t, admin, "kworkflow", "kw-tools", tools.Audience), http.StatusForbidden},
		"a worker in another namespace": {mintToken(t, admin, "ci", "kw-worker", tools.Audience), http.StatusForbidden},
		"the worker's token for Slack":  {mintToken(t, admin, "kworkflow", "kw-worker", chatAudience), http.StatusUnauthorized},
		"the worker's Kubernetes token": {mintToken(t, admin, "kworkflow", "kw-worker"), http.StatusUnauthorized},
	} {
		status, a := call(c.token)
		require.Equal(t, c.status, status, name)
		require.Equal(t, tools.NotSent, a.Outcome, name)
	}
	require.Len(t, credentials, made)

	kube, err := ctrlclient.New(asTools, ctrlclient.Options{})
	require.NoError(t, err)
	unlisted := ctrlclient.ObjectKey{Namespace: "ci", Name: "unlisted"}
	require.ErrorContains(t, kube.Get(t.Context(), unlisted, &corev1.Secret{}), "forbidden")
	require.ErrorContains(t, kube.List(t.Context(), &corev1.SecretList{}, ctrlclient.InNamespace("ci")), "forbidden")
	server := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "api.kagent.dev/v1alpha3", "kind": "RemoteMCPServer"}}
	require.ErrorContains(t, kube.Get(t.Context(), unlisted, server), "forbidden")
}
