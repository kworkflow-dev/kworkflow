package gateway

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/api/serviceerror"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kworkflow-dev/kworkflow/api/v1alpha1"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/expr"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
)

// logBuffer holds the JSON lines a logger wrote.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// line is the last line with msg, or nil.
func (l *logBuffer) line(t *testing.T, msg string) (found map[string]any) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for text := range strings.SplitSeq(strings.TrimSpace(l.b.String()), "\n") {
		var line map[string]any
		require.NoError(t, json.Unmarshal([]byte(text), &line))
		if line["msg"] == msg {
			found = line
		}
	}
	return found
}

// countedAs is counted for one reason too.
func countedAs(t *testing.T, source string, outcome Outcome, reason string) func() float64 {
	t.Helper()
	labels := map[string]string{"source": source, "outcome": string(outcome), "reason": reason}
	before := metricstest.Value(t, "kw_events_total", labels)
	return func() float64 { return metricstest.Value(t, "kw_events_total", labels) - before }
}

func wantReason(t *testing.T, span sdktrace.ReadOnlySpan, reason string) {
	t.Helper()
	for _, a := range span.Attributes() {
		if a.Key == "kworkflow.event.reason" {
			require.Equal(t, reason, a.Value.AsString())
			return
		}
	}
	t.Errorf("no reason on the span, want %s", reason)
}

// refusedCaller answers every Kubernetes token with err, or with errBadToken.
type refusedCaller struct{ err error }

func (c refusedCaller) authorize(context.Context, string, *v1alpha1.EventSource) (string, error) {
	return "", cmp.Or(c.err, error(errBadToken))
}

func TestAnEventThatIsNotAcceptedSaysWhy(t *testing.T) {
	webhookTo := func(path, key, body string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("X-GitHub-Delivery", "d-1")
		r.Header.Set("X-GitHub-Event", "pull_request")
		r.Header.Set("X-Hub-Signature-256", sign(key, body))
		return r
	}
	github := "/hooks/" + ns + "/github"
	late := webhookTo(github, "new-key", "")
	late.Body = io.NopCloser(iotest.ErrReader(os.ErrDeadlineExceeded))
	ctx, hangUp := context.WithCancel(t.Context())
	hangUp()
	account := func() *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/v1/events/"+ns+"/api", strings.NewReader(ce))
		r.Header.Set("Authorization", "Bearer an.account.token")
		return r
	}
	for _, tt := range []struct {
		name            string
		request         *http.Request
		starter         *fakeStarter
		source          string
		outcome         Outcome
		reason          string
		msg, level, err string
		callers         refusedCaller
	}{
		{"a bad signature", webhookTo(github, "wrong", prBody), &fakeStarter{}, "github", OutcomeRejected, "unauthenticated", "event refused", "INFO", "bad signature", refusedCaller{}},
		{"a body that isn't JSON", webhookTo(github, "new-key", "{"), &fakeStarter{}, "github", OutcomeRejected, "invalid", "event refused", "INFO", "", refusedCaller{}},
		{"a source that doesn't exist", webhookTo("/hooks/"+ns+"/gone"+strings.Repeat("x", 500), "wrong", prBody), &fakeStarter{}, "", OutcomeRejected, "unknown_source", "event refused", "INFO", "unknown event source", refusedCaller{}},
		{"Temporal is down", webhookTo(github, "new-key", prBody), &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, "github", OutcomeUnavailable, "outage", "event refused", "ERROR", "frontend down", refusedCaller{}},
		{"Temporal refuses the start", webhookTo(github, "new-key", prBody), &fakeStarter{err: errors.New("start refused")}, "github", OutcomeUnavailable, "error", "event refused", "ERROR", "start refused", refusedCaller{}},
		{"a panic", webhookTo(github, "new-key", prBody), &fakeStarter{refuse: func(engine.DispatchInput) error { panic("a nil map") }}, "github", OutcomeUnavailable, "error", "panic", "ERROR", "a nil map", refusedCaller{}},
		{"a sender who hangs up", webhookTo(github, "new-key", prBody).WithContext(ctx), &fakeStarter{err: context.Canceled}, "github", OutcomeRejected, "canceled", "event refused", "INFO", "hung up", refusedCaller{}},
		{"a body over the limit", webhookTo(github, "new-key", strings.Repeat("x", 5000)), &fakeStarter{}, "github", OutcomeRejected, "too_large", "event refused", "INFO", "body too large", refusedCaller{}},
		{"a body that comes too late", late, &fakeStarter{}, "github", OutcomeRejected, "timeout", "event refused", "INFO", "too long", refusedCaller{}},
		{"no signing key loaded", account(), &fakeStarter{}, "api", OutcomeUnavailable, "error", "event refused", "WARN", "aren't loaded yet", refusedCaller{errNoKeys}},
		{"an unknown signing key", account(), &fakeStarter{}, "api", OutcomeRejected, "unknown_key", "event refused", "INFO", "isn't loaded", refusedCaller{errUnknownKey}},
		{"too many new tokens", account(), &fakeStarter{}, "api", OutcomeRejected, "limited", "event refused", "INFO", "too many new tokens", refusedCaller{errReviewsSpent}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var logs logBuffer
			mux := http.NewServeMux()
			(&Gateway{Kube: newKube(t, trigger("on-pr", "github", "review")), Temporal: tt.starter, Callers: tt.callers, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}).Routes(mux)
			rec := tracetest.NewSpanRecorder()
			added := countedAs(t, tt.source, tt.outcome, tt.reason)
			w := httptest.NewRecorder()
			otelhttp.NewHandler(mux, "server", otelhttp.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))).ServeHTTP(w, tt.request)

			require.EqualValues(t, 1, added())
			line := logs.line(t, tt.msg)
			require.NotNil(t, line)
			require.Equal(t, tt.level, line["level"])
			require.Contains(t, line["error"], tt.err)
			if tt.msg == "event refused" {
				require.Equal(t, [2]any{tt.source, tt.reason}, [2]any{line["source"], line["reason"]})
				require.LessOrEqual(t, len(line["path"].(string)), 200)
			}
			span := rec.Ended()[0]
			wantReason(t, span, tt.reason)
			require.Equal(t, w.Code >= 500, span.Status().Code == codes.Error)
			if tt.level == "ERROR" {
				require.Len(t, span.Events(), 1, "the cause, once")
			}
		})
	}
}

// Anyone can post to a path that names no source, or to a source whose Secret is missing.
func TestAStrangersFloodLeavesTheOtherRefusalsTheirLines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs logBuffer
		mux := http.NewServeMux()
		(&Gateway{Kube: newKube(t, &v1alpha1.EventSource{Namespace: ns, Name: "broken", Spec: v1alpha1.EventSourceSpec{Webhook: &v1alpha1.WebhookSource{
			Profile: v1alpha1.ProfileGitHub, SecretRef: &v1alpha1.SecretRef{Name: "missing", Keys: []string{"key"}},
		}}}), Temporal: &fakeStarter{}, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}).Routes(mux)
		for range 200 {
			for _, source := range []string{"nowhere", "broken"} {
				mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/"+source, strings.NewReader("{}")))
			}
		}
		webhook(mux, "d-1", "wrong", prBody)
		require.Equal(t, [4]int{21, 10, 10, 1}, [4]int{strings.Count(logs.b.String(), "\n"), strings.Count(logs.b.String(), `"unknown_source"`),
			strings.Count(logs.b.String(), `"source":"broken"`), strings.Count(logs.b.String(), `"source":"github"`)})
	})
}

func TestAnUnmatchedEventNamesTheTriggers(t *testing.T) {
	var logs logBuffer
	var suspended []ctrlclient.Object
	for i := range 25 {
		suspended = append(suspended, trigger(fmt.Sprintf("off-%02d", i), "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Suspend = true }))
	}
	mux := http.NewServeMux()
	(&Gateway{Kube: newKube(t, append(suspended,
		trigger("no", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "false" }),
		trigger("breaks", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.data.nope == 1" }),
		trigger("lost", "github", "no-such-workflow"),
		trigger("elsewhere", "api", "review"),
	)...), Temporal: &fakeStarter{}, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}).Routes(mux)
	require.Equal(t, OutcomeNoMatch, outcome(t, webhook(mux, "d-1", "new-key", prBody)).Outcome)
	line := logs.line(t, "event matched no trigger")
	require.Equal(t, [2]any{[]any{"no"}, []any{"breaks", "lost"}}, [2]any{line["filtered"], line["failed"]})
	require.Len(t, line["suspended"], 20, "the line stays short")
	require.Equal(t, ns, logs.line(t, "trigger filter failed")["namespace"])
}

func TestAnUnmatchedEventNamesTheTriggerThatRanOutOfTime(t *testing.T) {
	expr.Stall = 2 * expr.EvalTimeout
	t.Cleanup(func() { expr.Stall = 0 })
	var logs logBuffer
	mux := http.NewServeMux()
	(&Gateway{Kube: newKube(t, trigger("slow", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "true" })),
		Temporal: &fakeStarter{}, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}).Routes(mux)
	require.Equal(t, OutcomeNoMatch, outcome(t, webhook(mux, "d-1", "new-key", prBody)).Outcome)
	require.Equal(t, []any{"slow"}, logs.line(t, "event matched no trigger")["failed"])
}

// tracedMessages records the spans of the messages a consumer receives in the test.
func tracedMessages(t *testing.T) *tracetest.SpanRecorder {
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return rec
}

// noMetadata is a message that isn't from JetStream.
type noMetadata struct{ settledMsg }

func (*noMetadata) Metadata() (*jetstream.MsgMetadata, error) {
	return nil, errors.New("not a JetStream message")
}
func (*noMetadata) Subject() string { return "events.x" }

func TestADroppedMessageSaysWhy(t *testing.T) {
	rec := tracedMessages(t)
	var logs logBuffer
	invalid := countedAs(t, busName(t), OutcomeDropped, "invalid")
	c := &natsConsumer{ctx: t.Context(), gateway: &Gateway{}, logger: slog.New(slog.NewJSONHandler(&logs, nil)),
		src: &v1alpha1.EventSource{Namespace: ns, Name: busName(t), Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{}}}}
	c.receive(&noMetadata{})
	require.EqualValues(t, 1, invalid())
	require.Equal(t, "ERROR", logs.line(t, "message without JetStream metadata")["level"])
	wantReason(t, rec.Ended()[0], "invalid")
	wantEventAttributes(t, rec.Ended()[0], busName(t), OutcomeDropped)
}

// A panic is a bug here and not the message's fault, so it costs no message, even without dead letters
// and past maxDeliver.
func TestAPanicOnAMessageRedeliversIt(t *testing.T) {
	rec := tracedMessages(t)
	panicked, accepted := countedAs(t, busName(t), OutcomeUnavailable, "error"), counted(t, busName(t), "accepted")
	var tried atomic.Bool
	b := newBus(t, &fakeStarter{refuse: func(engine.DispatchInput) error {
		if !tried.Swap(true) {
			panic("a nil map")
		}
		return nil
	}}, func(s *v1alpha1.NATSSource) { s.MaxDeliver, s.DeadLetterSubject = 1, "" }, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	recorded(t, accepted, 1)
	require.EqualValues(t, 1, panicked())
	require.Eventually(t, func() bool {
		for _, span := range rec.Ended() {
			if span.Name() == "nats message" {
				wantReason(t, span, "error")
				return len(span.Events()) == 1
			}
		}
		return false
	}, wait, tick, "the message's span with the cause")
}

func TestAConsumerReportsALostBroker(t *testing.T) {
	srv := natstest.RunServer(&server.Options{Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	t.Cleanup(srv.Shutdown)
	conn, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{Name: "EVENTS", Subjects: []string{"events.>"}})
	require.NoError(t, err)
	src := &v1alpha1.EventSource{Namespace: ns, Name: "bus", Generation: 1, Spec: v1alpha1.EventSourceSpec{NATS: &v1alpha1.NATSSource{
		URL: srv.ClientURL(), Stream: "EVENTS", Consumer: "kw",
	}}}
	kube := newKube(t, src)
	var logs logBuffer
	s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, Status: kube.Status(), Namespaces: []string{ns}}
	current := map[ctrlclient.ObjectKey]running{}
	t.Cleanup(func() {
		for _, c := range current {
			c.stop()
		}
	})
	labels := map[string]string{"namespace": ns, "source": "bus"}
	up := func() float64 { return metricstest.Value(t, "kw_consumer_up", labels) }

	s.reconcile(t.Context(), current)
	require.EqualValues(t, 1, up())
	require.Equal(t, metav1.ConditionTrue, readyOf(t, kube).Status)

	srv.Shutdown()
	key := ctrlclient.ObjectKeyFromObject(src)
	require.Eventually(t, func() bool { return current[key].check(t.Context()) != nil }, wait, tick)
	stopping, stop := context.WithCancel(t.Context())
	stop()
	s.reconcile(stopping, current)
	require.EqualValues(t, 1, up(), "a server that stops says nothing about the broker")
	s.reconcile(t.Context(), current)
	require.Zero(t, up())
	require.Equal(t, metav1.ConditionTrue, readyOf(t, kube).Status, "another server may consume the source")
	line := logs.line(t, "source not consumed")
	require.Equal(t, [4]any{"ERROR", ns, "bus", "BrokerUnreachable"}, [4]any{line["level"], line["namespace"], line["source"], line["reason"]})

	require.NoError(t, kube.Delete(t.Context(), src))
	s.reconcile(t.Context(), current)
	require.Zero(t, series(t, "kw_consumer_up", "bus"), "a deleted source keeps no series")
}

// series counts the series of a metric for a source in ns.
func series(t *testing.T, name, source string) (n int) {
	t.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["namespace"] == ns && labels["source"] == source {
				n++
			}
		}
	}
	return n
}

// The first lost or delayed event of a source raises the counter from 0, not from nothing.
func TestASourcesFailureCountsStartAtZero(t *testing.T) {
	kube := newKube(t, &v1alpha1.EventSource{Namespace: ns, Name: "quiet", Spec: v1alpha1.EventSourceSpec{Kafka: &v1alpha1.KafkaSource{Brokers: []string{"127.0.0.1:1"}, Topic: "t", Group: "g"}}})
	before := series(t, "kw_events_total", "quiet")
	s := &Consumers{Gateway: &Gateway{Kube: kube, Logger: slog.New(slog.DiscardHandler)}, Status: kube.Status(), Namespaces: []string{ns}}
	s.reconcile(t.Context(), map[ctrlclient.ObjectKey]running{})
	require.Zero(t, before)
	require.Equal(t, 8, series(t, "kw_events_total", "quiet"))
	require.Zero(t, metricstest.Value(t, "kw_events_total", map[string]string{"source": "quiet"}))
}
