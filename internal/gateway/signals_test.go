package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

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
	for _, text := range strings.Split(strings.TrimSpace(l.b.String()), "\n") {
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

func TestAnEventThatIsNotAcceptedSaysWhy(t *testing.T) {
	webhookTo := func(path, key, body string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("X-GitHub-Delivery", "d-1")
		r.Header.Set("X-GitHub-Event", "pull_request")
		r.Header.Set("X-Hub-Signature-256", sign(key, body))
		return r
	}
	github := "/hooks/" + ns + "/github"
	for _, tt := range []struct {
		name            string
		request         *http.Request
		starter         *fakeStarter
		source          string
		outcome         Outcome
		reason          string
		msg, level, err string
	}{
		{"a bad signature", webhookTo(github, "wrong", prBody), &fakeStarter{}, "github", OutcomeRejected, "unauthenticated", "event refused", "INFO", "401"},
		{"a body that isn't JSON", webhookTo(github, "new-key", "{"), &fakeStarter{}, "github", OutcomeRejected, "invalid", "event refused", "INFO", "400"},
		{"a source that doesn't exist", webhookTo("/hooks/"+ns+"/gone"+strings.Repeat("x", 500), "wrong", prBody), &fakeStarter{}, "", OutcomeRejected, "unknown_source", "event refused", "INFO", "404"},
		{"Temporal is down", webhookTo(github, "new-key", prBody), &fakeStarter{err: serviceerror.NewUnavailable("frontend down")}, "github", OutcomeUnavailable, "outage", "request failed", "ERROR", "frontend down"},
		{"Temporal refuses the start", webhookTo(github, "new-key", prBody), &fakeStarter{err: errors.New("start refused")}, "github", OutcomeUnavailable, "error", "request failed", "ERROR", "start refused"},
		{"a panic", webhookTo(github, "new-key", prBody), &fakeStarter{refuse: func(engine.DispatchInput) error { panic("a nil map") }}, "github", OutcomeUnavailable, "error", "panic", "ERROR", "a nil map"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var logs logBuffer
			mux := http.NewServeMux()
			(&Gateway{Kube: newKube(t, trigger("on-pr", "github", "review")), Temporal: tt.starter, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}).Routes(mux)
			rec := tracetest.NewSpanRecorder()
			added := countedAs(t, tt.source, tt.outcome, tt.reason)
			w := httptest.NewRecorder()
			otelhttp.NewHandler(mux, "server", otelhttp.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))).ServeHTTP(w, tt.request)

			require.EqualValues(t, 1, added())
			line := logs.line(t, tt.msg)
			require.NotNil(t, line)
			require.Equal(t, tt.level, line["level"])
			if tt.outcome == OutcomeRejected {
				require.Equal(t, [2]any{tt.source, tt.reason}, [2]any{line["source"], line["reason"]})
				require.LessOrEqual(t, len(line["path"].(string)), 200)
			} else {
				require.Contains(t, line["error"], tt.err)
			}
			span := rec.Ended()[0]
			wantReason(t, span, tt.reason)
			if tt.outcome == OutcomeUnavailable {
				require.Equal(t, codes.Error, span.Status().Code)
				require.Len(t, span.Events(), 1, "the cause, once")
			} else {
				require.Equal(t, codes.Unset, span.Status().Code)
			}
		})
	}
}

func TestAnUnmatchedEventNamesTheTriggers(t *testing.T) {
	var logs logBuffer
	mux := http.NewServeMux()
	(&Gateway{Kube: newKube(t,
		trigger("no", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "false" }),
		trigger("breaks", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Filter = "event.data.nope == 1" }),
		trigger("off", "github", "review", func(s *v1alpha1.WorkflowTriggerSpec) { s.Suspend = true }),
		trigger("elsewhere", "api", "review"),
	), Temporal: &fakeStarter{}, Logger: slog.New(slog.NewJSONHandler(&logs, nil))}).Routes(mux)
	require.Equal(t, OutcomeNoMatch, outcome(t, webhook(mux, "d-1", "new-key", prBody)).Outcome)
	line := logs.line(t, "event matched no trigger")
	require.Equal(t, [3]any{[]any{"no"}, []any{"breaks"}, []any{"off"}}, [3]any{line["filtered"], line["failed"], line["suspended"]})
	require.Equal(t, ns, logs.line(t, "trigger filter failed")["namespace"])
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

func TestAPanicOnAMessageIsAnError(t *testing.T) {
	rec := tracedMessages(t)
	lettered := countedAs(t, busName(t), OutcomeDeadLettered, "error")
	b := newBus(t, &fakeStarter{refuse: func(engine.DispatchInput) error { panic("a nil map") }},
		func(s *v1alpha1.NATSSource) { s.MaxDeliver = 1 }, trigger("on-bus", busName(t), "review"))
	b.publish("events.created", `{}`)
	b.settled(1)
	recorded(t, lettered, 1)
	dead := b.deadLetters()
	require.Len(t, dead, 1)
	require.Contains(t, dead[0].Header.Get("Kw-Error"), "a nil map")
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
	s.reconcile(t.Context(), current)
	require.Zero(t, up())
	ready := readyOf(t, kube)
	require.Equal(t, [2]any{metav1.ConditionFalse, "BrokerUnreachable"}, [2]any{ready.Status, ready.Reason})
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
