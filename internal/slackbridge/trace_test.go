package slackbridge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestAClickIsOneTrace wires tracing as the binary does, with spans kept in memory, and
// follows one click from the bridge's span through its inbox call into the inbox's server
// span.
func TestAClickIsOneTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(tp); otel.SetTextMapPropagator(prop) })

	s, b, fs, _ := newStub(t)
	target, err := url.Parse(b.inbox.URL)
	require.NoError(t, err)
	srv := httptest.NewServer(otelhttp.NewHandler(httputil.NewSingleHostReverseProxy(target), "server"))
	t.Cleanup(srv.Close)
	b.inbox.URL, b.inbox.HTTP = srv.URL, &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)}
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "One?")

	// The inbox's handler ends its span after the bridge has the answer.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		spans := rec.Ended()
		byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}
		for _, span := range spans {
			byID[span.SpanContext().SpanID()] = span
		}
		var chains [][]string
		for _, span := range spans {
			if span.SpanKind() != trace.SpanKindServer {
				continue
			}
			var chain []string
			for at, ok := span, true; ok; at, ok = byID[at.Parent().SpanID()] {
				chain = append([]string{at.Name() + "/" + at.SpanKind().String()}, chain...)
			}
			chains = append(chains, chain)
		}
		has := func(chain ...string) bool {
			return slices.ContainsFunc(chains, func(c []string) bool { return slices.Equal(c, chain) })
		}
		assert.True(c, has("slack interaction/internal", "POST/client", "POST/server"), "the click's trace: %q", chains)
		assert.True(c, has("slack poll/internal", "GET/client", "GET/server"), "the poll's trace: %q", chains)
	}, testutil.Scale(5*time.Second), 10*time.Millisecond)
}

// TestCommandSpansHideTheResponseURL wires tracing and the clients as the binary does, and
// answers /kw. No span holds the response URL, which is a credential.
func TestCommandSpansHideTheResponseURL(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })

	_, b, fs, _ := newStub(t)
	b.slack = slack.New("xoxb-test", slack.OptionAPIURL(fs.server.URL+"/api/"), slack.OptionHTTPClient(HTTPClient(time.Minute)))
	b.inbox.HTTP = HTTPClient(time.Minute)
	var cmd slack.SlashCommand
	cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command = "T1", "UALICE", "runs", "/kw"
	cmd.ResponseURL = fs.server.URL + "/response?secret=hook-secret"
	b.HandleCommand(t.Context(), cmd)
	require.Len(t, fs.commandReplies(), 1)

	spans := rec.Ended()
	require.NotEmpty(t, spans)
	for _, span := range spans {
		attrs := fmt.Sprint(span.Attributes())
		require.NotContains(t, attrs, "hook-secret", "span %s", span.Name())
	}
}

// TestARestartShowsInTheTrace restarts the bridge while a run waits on a task. The new
// bridge's first poll has a scan span that found the thread, and a span that reused it.
func TestARestartShowsInTheTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })

	s, old, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	old.pollOnce(t.Context())
	thread := bridgeThreads(fs)[0].ts
	restart(old).pollOnce(t.Context())

	spans := map[string]sdktrace.ReadOnlySpan{}
	var poll trace.SpanID
	for _, span := range rec.Ended() {
		spans[span.Name()] = span
		if span.Name() == "slack poll" {
			poll = span.SpanContext().SpanID()
		}
	}
	for name, want := range map[string][]attribute.KeyValue{
		"slack scan": {attribute.String("slack.channel", "C1"), attribute.Int("slack.threads_found", 1)},
		"slack reuse thread": {attribute.String("kworkflow.run", stubRun), attribute.String("slack.channel", "C1"),
			attribute.String("slack.thread", thread), attribute.Int("slack.posts", 3)},
	} {
		span, ok := spans[name]
		require.True(t, ok, "no %s span", name)
		require.Equal(t, poll, span.Parent().SpanID(), "%s is under the last poll", name)
		require.Subset(t, span.Attributes(), want, name)
	}
}
