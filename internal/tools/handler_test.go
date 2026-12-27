package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const (
	worker     = "system:serviceaccount:kw:worker"
	credential = "Bearer the-credential"
)

// cluster holds one RemoteMCPServer, ci/merge, and the Secrets in ci.
type cluster struct {
	client.Reader
	spec    map[string]any
	secrets map[string]string
}

func (c *cluster) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	missing := apierrors.NewNotFound(schema.GroupResource{}, key.Name)
	if key.Namespace != "ci" {
		return missing
	}
	switch obj := obj.(type) {
	case *unstructured.Unstructured:
		if key.Name != "merge" || c.spec == nil {
			return missing
		}
		obj.Object["spec"] = maps.Clone(c.spec)
	case *corev1.Secret:
		value, ok := c.secrets[key.Name]
		if !ok {
			return missing
		}
		obj.Data = map[string][]byte{"token": []byte(value)}
	}
	return nil
}

// identities says who each token belongs to.
type identities map[string]string

func (i identities) Review(_ context.Context, token string) (authenticationv1.UserInfo, error) {
	switch user, ok := i[token]; {
	case token == "outage":
		return authenticationv1.UserInfo{}, errors.New("no API server")
	case !ok:
		return authenticationv1.UserInfo{}, httpx.Error(http.StatusUnauthorized, "bad token")
	default:
		return authenticationv1.UserInfo{Username: user}, nil
	}
}

// caller is a Handler that has one server open, ci/merge with the tools act and slow.
type caller struct {
	*Handler
	*cluster
	url string
	log *bytes.Buffer
}

func newCaller(t *testing.T, server string) *caller {
	t.Helper()
	c := &caller{log: &bytes.Buffer{}, cluster: &cluster{secrets: map[string]string{"app": credential, "other": "Bearer another-servers"}}}
	c.spec = map[string]any{"description": "Merges.", "url": server, "protocol": "STREAMABLE_HTTP", "timeout": "30s", "terminateOnClose": true,
		"headersFrom": []any{map[string]any{"name": "Authorization", "valueFrom": map[string]any{"type": "Secret", "name": "app", "key": "token"}}}}
	c.Handler = &Handler{Kube: c.cluster, Tokens: identities{"good": worker, "stranger": "system:serviceaccount:kw:other", "nameless": ""}, Worker: worker,
		Openings: filepath.Join(t.TempDir(), "servers.json"), Logger: slog.New(slog.NewJSONHandler(c.log, nil))}
	c.list(t, Opening{Namespace: "ci", Server: "merge", URL: server, Tools: []string{"act"}, Secrets: []string{"app"}})
	srv := httptest.NewServer(c.Routes())
	t.Cleanup(srv.Close)
	c.url = srv.URL
	return c
}

func (c *caller) list(t *testing.T, openings ...Opening) {
	t.Helper()
	data, err := json.Marshal(openings)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(c.Openings, data, 0o600))
}

func request() Request {
	return Request{Namespace: "ci", Server: "merge", Tool: "act", Arguments: json.RawMessage(`{"secret":"the-argument"}`),
		Deadline: time.Now().Add(testutil.Scale(20 * time.Second)), ID: "call-1", Run: "run/ci/merge/1", Step: "merge"}
}

func (c *caller) send(t *testing.T, token string, req any) (int, Answer) {
	t.Helper()
	body, err := json.Marshal(req)
	require.NoError(t, err)
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, c.url+Path, bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.NotEmpty(t, resp.Header.Get(Header), "every answer of ours says so")
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var a Answer
	require.NoError(t, json.Unmarshal(data, &a), string(data))
	return resp.StatusCode, a
}

func (c *caller) call(t *testing.T, req Request) Answer {
	t.Helper()
	status, a := c.send(t, "good", req)
	require.Equal(t, http.StatusOK, status)
	return a
}

func TestOnlyTheWorkerMayCall(t *testing.T) {
	mcp := newServer(t, streamJSON)
	c := newCaller(t, mcp.URL)
	for token, want := range map[string]int{"": 401, "wrong": 401, "stranger": 403, "nameless": 403, "outage": 503} {
		status, a := c.send(t, token, request())
		require.Equal(t, want, status, token)
		require.Equal(t, NotSent, a.Outcome, token)
	}
	c.Worker = ""
	status, _ := c.send(t, "nameless", request())
	require.Equal(t, http.StatusForbidden, status, "a process that knows no worker")
	require.Zero(t, mcp.requests.Load())
	c.Worker = worker
	require.Equal(t, Answered, c.call(t, request()).Outcome)
}

func TestOnlyListedToolsAreCalled(t *testing.T) {
	mcp := newServer(t, streamJSON)
	c := newCaller(t, mcp.URL)
	for name, change := range map[string]func(*Request){
		"another tool":      func(r *Request) { r.Tool = "slow" },
		"another server":    func(r *Request) { r.Server = "other" },
		"another namespace": func(r *Request) { r.Namespace = "kw" },
		"no tool":           func(r *Request) { r.Tool = "" },
	} {
		req := request()
		change(&req)
		a := c.call(t, req)
		require.Equal(t, NotSent, a.Outcome, name)
		require.Equal(t, NotOpen, a.Type, name)
	}
	require.Zero(t, mcp.requests.Load())
}

func TestAnEditedListHoldsForTheNextCall(t *testing.T) {
	c := newCaller(t, newServer(t, streamJSON).URL)
	require.Equal(t, Answered, c.call(t, request()).Outcome)
	c.list(t)
	require.Equal(t, NotOpen, c.call(t, request()).Type)
	require.NoError(t, os.WriteFile(c.Openings, []byte("{"), 0o600))
	require.Equal(t, Unreachable, c.call(t, request()).Type)
}

func TestAChangedURLIsRefused(t *testing.T) {
	listed, elsewhere := newServer(t, streamJSON), newServer(t, streamJSON)
	c := newCaller(t, listed.URL)
	c.spec["url"] = elsewhere.URL
	require.Equal(t, NotOpen, c.call(t, request()).Type)
	require.Zero(t, listed.requests.Load()+elsewhere.requests.Load())
}

// A caller's token is one that a step doesn't have. The other fields could take the credential elsewhere.
func TestAServerThatWantsATokenIsRefused(t *testing.T) {
	mcp := newServer(t, streamJSON)
	secret := func(name, kind, secret string) map[string]any {
		return map[string]any{"headersFrom": []any{map[string]any{"name": name, "valueFrom": map[string]any{"type": kind, "name": secret, "key": "token"}}}}
	}
	for name, fields := range map[string]map[string]any{
		"tokenPassthrough":               {"tokenPassthrough": true},
		"actorJwt":                       {"actorJwt": map[string]any{}},
		"an unknown field":               {"tokenExchange": map[string]any{}},
		"an unchecked certificate":       {"tls": map[string]any{"disableVerify": true}},
		"a Secret of another server":     secret("Authorization", "Secret", "other"),
		"a ConfigMap":                    secret("Authorization", "ConfigMap", "app"),
		"a Host header":                  secret("Host", "Secret", "app"),
		"an X-Forwarded-Host header":     secret("x-forwarded-HOST", "Secret", "app"),
		"a plain value that sets a host": {"headersFrom": []any{map[string]any{"name": "Forwarded", "value": "host=elsewhere"}}},
	} {
		c := newCaller(t, mcp.URL)
		maps.Copy(c.spec, fields)
		a := c.call(t, request())
		require.Equal(t, NotSent, a.Outcome, name)
		require.Equal(t, NotOpen, a.Type, name)
	}
	c := newCaller(t, mcp.URL)
	c.spec = nil
	require.Equal(t, NotOpen, c.call(t, request()).Type, "a server that doesn't exist")
	c = newCaller(t, mcp.URL)
	c.secrets = nil
	require.Equal(t, Unreachable, c.call(t, request()).Type, "a Secret that doesn't exist")
	require.Zero(t, mcp.requests.Load())
	c = newCaller(t, mcp.URL)
	maps.Copy(c.spec, map[string]any{"tokenPassthrough": false, "sseReadTimeout": "5m", "allowedNamespaces": map[string]any{"from": "All"}, "tls": map[string]any{"disableVerify": false}})
	require.Equal(t, Answered, c.call(t, request()).Outcome, "the fields that change nothing here")
}

func TestARequestThatNoServerSees(t *testing.T) {
	mcp := newServer(t, streamJSON)
	c := newCaller(t, mcp.URL)
	for name, args := range map[string]string{
		"a list":    `[1]`,
		"text":      `"a"`,
		"too large": `{"a":"` + strings.Repeat("a", maxArguments) + `"}`,
		"huge":      `{"a":"` + strings.Repeat("a", 2*maxArguments) + `"}`,
	} {
		req := request()
		req.Arguments = json.RawMessage(args)
		a := c.call(t, req)
		require.Equal(t, NotSent, a.Outcome, name)
		require.Equal(t, Refused, a.Type, name)
	}
	_, a := c.send(t, "good", "not a request")
	require.Equal(t, Refused, a.Type)
	require.Zero(t, mcp.requests.Load())
	req := request()
	req.Arguments = nil
	require.Equal(t, Answered, c.call(t, req).Outcome)
	require.Equal(t, "{}", mcp.arguments.Load(), "a call without arguments")
}

func TestACallAfterItsDeadlineIsNotSent(t *testing.T) {
	mcp := newServer(t, streamJSON)
	c := newCaller(t, mcp.URL)
	for name, deadline := range map[string]time.Time{"past": time.Now().Add(-time.Second), "none": {}} {
		req := request()
		req.Deadline = deadline
		a := c.call(t, req)
		require.Equal(t, NotSent, a.Outcome, name)
		require.Equal(t, Unreachable, a.Type, name)
		require.Contains(t, a.Reason, "deadline", name)
	}
	require.Zero(t, mcp.requests.Load())

	mcp.beforeCall = func() { time.Sleep(testutil.Scale(time.Second)) }
	req := request()
	req.Deadline = time.Now().Add(testutil.Scale(500 * time.Millisecond))
	require.Equal(t, NotSent, c.call(t, req).Outcome, "the deadline passes while the session opens")
	require.Zero(t, mcp.posts.Load())
}

func TestOnlySoManyCallsAreOut(t *testing.T) {
	mcp := newServer(t, streamJSON)
	mcp.hold = make(chan struct{})
	c := newCaller(t, mcp.URL)
	done := make(chan Answer, maxCalls)
	for range maxCalls {
		go func() { done <- c.call(t, request()) }()
	}
	require.Eventually(t, func() bool { return mcp.posts.Load() == maxCalls }, testutil.Scale(20*time.Second), 10*time.Millisecond)
	a := c.call(t, request())
	require.Equal(t, NotSent, a.Outcome)
	require.Equal(t, Unreachable, a.Type)
	close(mcp.hold)
	for range maxCalls {
		require.Equal(t, Answered, (<-done).Outcome)
	}
	require.Equal(t, Answered, c.call(t, request()).Outcome)
}

// TestNoArgumentIsLogged looks for everything secret in the log, the spans, the metrics and the reasons.
func TestNoArgumentIsLogged(t *testing.T) {
	spans, before := tracetest.NewInMemoryExporter(), otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	defer otel.SetTracerProvider(before)
	secret := []string{"the-argument", "the-credential", "the-answer", "another-servers", "good"}
	clean := func(t *testing.T, c *caller, a Answer) {
		t.Helper()
		var exposed bytes.Buffer
		for _, s := range spans.GetSpans() {
			data, err := json.Marshal([]any{s.Name, s.Attributes, s.Status, s.Events})
			require.NoError(t, err)
			exposed.Write(data)
		}
		families, err := metrics.Registry.Gather()
		require.NoError(t, err)
		for _, f := range families {
			if strings.HasPrefix(f.GetName(), "kw_tool_") {
				exposed.WriteString(f.String())
			}
		}
		for _, s := range secret {
			require.NotContains(t, c.log.String()+exposed.String()+a.Reason, s)
		}
		require.Equal(t, 1, strings.Count(c.log.String(), `"audit":true`), c.log.String())
		require.Contains(t, c.log.String(), `"run":"run/ci/merge/1","step":"merge","call":"call-1"`)
	}
	cases := map[string]struct {
		fault   func(*server)
		change  func(*caller)
		outcome Outcome
	}{
		"answered": {func(*server) {}, nil, Answered},
		"the server says so": {func(s *server) {
			s.onCall = reply(200, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32603,"message":"the-answer"}}`)
		}, nil, Unsure},
		"a refusal": {func(s *server) {
			s.onCall = reply(200, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32602,"message":"the-answer"}}`)
		}, nil, NotSent},
		"a status":      {func(s *server) { s.onCall = reply(403, "the-answer") }, nil, NotSent},
		"not JSON":      {func(s *server) { s.onCall = reply(200, "the-answer") }, nil, Unsure},
		"no session":    {func(s *server) { s.onOther = reply(500, "the-answer") }, nil, NotSent},
		"no connection": {func(s *server) { s.Close() }, nil, NotSent},
		"a bad header":  {func(*server) {}, func(c *caller) { c.secrets["app"] = credential + "\n" }, NotSent},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			spans.Reset()
			mcp := newServer(t, streamJSON)
			mcp.answer = "the-answer"
			tc.fault(mcp)
			c := newCaller(t, mcp.URL)
			if tc.change != nil {
				tc.change(c)
			}
			a := c.call(t, request())
			require.Equal(t, tc.outcome, a.Outcome)
			clean(t, c, a)
			for _, s := range spans.GetSpans() {
				if s.Name == "tool call" {
					require.Equal(t, tc.outcome != Answered, s.Status.Code.String() == "Error")
				}
			}
		})
	}
}

func TestNamesThatAreNotListedAreNoLabels(t *testing.T) {
	c := newCaller(t, newServer(t, streamJSON).URL)
	count := func(labels map[string]string) float64 { return metricstest.Value(t, "kw_tool_calls_total", labels) }
	ours := map[string]string{"namespace": "ci", "server": "merge", "tool": "act", "outcome": "ok"}
	ok, refused := count(ours), count(map[string]string{"outcome": "not_sent", "tool": ""})
	require.Equal(t, Answered, c.call(t, request()).Outcome)
	req := request()
	req.Tool = "made-up"
	require.Equal(t, NotOpen, c.call(t, req).Type)
	require.InDelta(t, ok+1, count(ours), 0)
	require.InDelta(t, refused+1, count(map[string]string{"outcome": "not_sent", "tool": ""}), 0)
	require.Zero(t, count(map[string]string{"tool": "made-up"}))
	require.NotZero(t, metricstest.Value(t, "kw_tool_call_seconds", ours))
}

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "servers.json")
	good := `{"namespace":"ci","server":"merge","url":"https://mcp.example/a","tools":["act"]}`
	for content, problem := range map[string]string{
		"[" + good + "]":              "",
		"[" + good + "," + good + "]": "twice",
		`[{"namespace":"ci","server":"merge","url":"https://mcp.example/a"}]`:                          "tools",
		`[{"namespace":"ci","server":"merge","url":"https://a:b@mcp.example/a","tools":["act"]}]`:      "url",
		`[{"namespace":"ci","server":"merge","url":"mcp.example/a","tools":["act"]}]`:                  "url",
		`[{"namespace":"ci","server":"merge","url":"https://mcp.example/a","tools":["act"],"tool":1}]`: "unknown field",
	} {
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		_, err := Load(path)
		if problem == "" {
			require.NoError(t, err)
			continue
		}
		require.ErrorContains(t, err, problem)
	}
	_, err := Load(filepath.Join(t.TempDir(), "none"))
	require.Error(t, err)
}
