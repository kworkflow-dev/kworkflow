package main

import (
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/authoring"
	"github.com/kworkflow-dev/kworkflow/internal/fakegithub"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

type bearer string

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}

// TestAToolCallIsASpanUnderItsRequest calls a GitOps tool and checks the span tree: the
// request's server span, the tool's span under it, and the GitHub calls under the tool.
func TestAToolCallIsASpanUnderItsRequest(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })

	gh := httptest.NewServer(fakegithub.New("example", "gitops", "main", "token"))
	t.Cleanup(gh.Close)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv, err := authoring.NewGitOps(authoring.GitHub{API: gh.URL, TokenFile: tokenFile, Owner: "example", Repo: "gitops", Branch: "main", Dir: "workflows"}, nil, "team-a", nil, 0, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	web := httptest.NewServer(authoringHandler(srv, authoring.Tokens{"assistant-token": "assistant"}.Verify))
	t.Cleanup(web.Close)
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint: web.URL + "/mcp", HTTPClient: &http.Client{Transport: bearer("assistant-token")},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	if res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "listMine", Arguments: map[string]any{}}); err != nil || res.IsError {
		t.Fatalf("listMine: %v %v", err, res)
	}

	ended := rec.Ended()
	i := slices.IndexFunc(ended, func(s sdktrace.ReadOnlySpan) bool { return s.Name() == "tools/call listMine" })
	if i < 0 {
		t.Fatalf("no tool span in %v", names(ended))
	}
	tool := ended[i]
	got := map[string]string{}
	for _, a := range tool.Attributes() {
		got[string(a.Key)] = a.Value.String()
	}
	if want := map[string]string{"gen_ai.tool.name": "listMine", "kworkflow.agent.namespace": "team-a", "kworkflow.agent.name": "assistant"}; !maps.Equal(got, want) {
		t.Errorf("tool span attributes = %v, want %v", got, want)
	}
	isRequest := func(s sdktrace.ReadOnlySpan) bool {
		return s.Name() == "POST /mcp" && s.SpanContext().SpanID() == tool.Parent().SpanID()
	}
	// The request's span ends after the handler returns, which can be after the client has the result.
	if !assert.Eventually(t, func() bool { return slices.ContainsFunc(rec.Ended(), isRequest) }, testutil.Scale(10*time.Second), 10*time.Millisecond) {
		t.Errorf("the tool span's parent is not the request's POST /mcp span: %v", names(rec.Ended()))
	}
	if !slices.ContainsFunc(ended, func(s sdktrace.ReadOnlySpan) bool {
		return s.Name() == "GET" && s.Parent().SpanID() == tool.SpanContext().SpanID()
	}) {
		t.Errorf("no GitHub call under the tool span: %v", names(ended))
	}
}

func names(spans []sdktrace.ReadOnlySpan) []string {
	var out []string
	for _, s := range spans {
		out = append(out, s.Name())
	}
	return out
}
