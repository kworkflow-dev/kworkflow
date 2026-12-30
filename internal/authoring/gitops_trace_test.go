package authoring_test

import (
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/fakegithub"
)

type traceHeaders struct{ token string }

func (b traceHeaders) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	r.Header.Set("Traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	r.Header.Set("Baggage", "marker=CALLERMARKER")
	return http.DefaultTransport.RoundTrip(r)
}

// A call to GitHub is a client span under the tool's span, and carries neither the caller's
// baggage nor a traceparent.
func TestGitOpsCallsToGitHubGetSpansButNoTraceHeaders(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	prevTP, prevProp := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	t.Cleanup(func() { otel.SetTracerProvider(prevTP); otel.SetTextMapPropagator(prevProp) })

	repo := fakegithub.New("example", "gitops", "main", "token-1")
	var mu sync.Mutex
	var calls int
	var leaked []http.Header
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		if r.Header.Get("Traceparent") != "" || r.Header.Get("Baggage") != "" {
			leaked = append(leaked, r.Header.Clone())
		}
		mu.Unlock()
		repo.ServeHTTP(w, r)
	}))
	t.Cleanup(gh.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token-1\n"), 0o600))
	srv, err := authoring.NewGitOps(authoring.GitHub{API: gh.URL, TokenFile: tokenFile, Owner: "example", Repo: "gitops", Branch: "main", Dir: "clusters/production/workflows"}, noRuns{}, testNS, toolHosts, 0, slog.Default())
	require.NoError(t, err)
	web := httptest.NewServer(otelhttp.NewHandler(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify), "authoring"))
	t.Cleanup(web.Close)
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint: web.URL, HTTPClient: &http.Client{Transport: traceHeaders{"assistant-token"}},
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cs.Close() })

	_, msg := call(t, cs, "proposeWorkflow", map[string]any{"yaml": watch})
	require.NotContains(t, msg, "error")

	mu.Lock()
	defer mu.Unlock()
	require.NotZero(t, calls)
	require.Empty(t, leaked)
	var tool oteltrace.SpanID
	for _, s := range rec.Ended() {
		if s.Name() == "tools/call proposeWorkflow" {
			tool = s.SpanContext().SpanID()
		}
	}
	require.True(t, tool.IsValid(), "tool span")
	var clients int
	for _, s := range rec.Ended() {
		if s.SpanKind() == oteltrace.SpanKindClient && s.Parent().SpanID() == tool {
			clients++
		}
	}
	require.NotZero(t, clients, "GitHub client spans under the tool span")
}

// A lookup that finds nothing, such as the file a first proposal is about to create, is not
// an error for the tool, so its client span isn't one either.
func TestGitOpsLookupsOfMissingFilesAreNotErrorSpans(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	repo := fakegithub.New("example", "gitops", "main", "token-1")
	var missing int
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw := &statusRecorder{ResponseWriter: w}
		repo.ServeHTTP(rw, r)
		if rw.status == http.StatusNotFound && strings.Contains(r.URL.Path, "/contents/") {
			missing++
		}
	}))
	t.Cleanup(gh.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("token-1\n"), 0o600))
	srv, err := authoring.NewGitOps(authoring.GitHub{API: gh.URL, TokenFile: tokenFile, Owner: "example", Repo: "gitops", Branch: "main", Dir: "clusters/production/workflows"}, noRuns{}, testNS, toolHosts, 0, slog.Default())
	require.NoError(t, err)
	web := httptest.NewServer(srv.Handler(authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	cs := connect(t, web.URL, "assistant-token")

	_, msg := call(t, cs, "proposeWorkflow", map[string]any{"yaml": watch})
	require.NotContains(t, msg, "error")
	list(t, cs)

	require.NotZero(t, missing, "the proposal and the list look up files that don't exist")
	var clients, lookups int
	for _, s := range rec.Ended() {
		if s.SpanKind() == oteltrace.SpanKindClient {
			clients++
			require.NotEqual(t, codes.Error, s.Status().Code, "client span %q", s.Name())
			attrs := map[attribute.Key]attribute.Value{}
			for _, kv := range s.Attributes() {
				attrs[kv.Key] = kv.Value
			}
			if _, ok := attrs["url.path"]; !ok {
				continue
			}
			lookups++
			require.Equal(t, gh.Listener.Addr().(*net.TCPAddr).IP.String(), attrs["server.address"].AsString(), "client span %q", s.Name())
			require.True(t, strings.Contains(attrs["url.path"].AsString(), "/repos/example/gitops/contents/") || strings.Contains(attrs["url.path"].AsString(), "/repos/example/gitops/git/trees/"), "client span %q", s.Name())
			require.NotContains(t, attrs, attribute.Key("url.full"))
		}
	}
	require.NotZero(t, clients)
	require.NotZero(t, lookups, "lookup spans")
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
