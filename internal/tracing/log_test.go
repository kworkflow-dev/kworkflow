package tracing_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.temporal.io/sdk/log"

	"github.com/kworkflow-dev/kworkflow/internal/tracing"
)

func TestALineLeadsToItsTrace(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(tracing.LogHandler(slog.NewJSONHandler(&out, nil))).With("a", 1)
	ctx, span := sdktrace.NewTracerProvider().Tracer("test").Start(t.Context(), "span")
	logger.ErrorContext(ctx, "in a span")
	want := `"TraceID":"` + span.SpanContext().TraceID().String() + `","SpanID":"` + span.SpanContext().SpanID().String() + `"`
	if !strings.Contains(out.String(), want) {
		t.Errorf("no %s in %s", want, out.String())
	}
	out.Reset()
	logger.ErrorContext(t.Context(), "outside of one")
	if strings.Contains(out.String(), "TraceID") {
		t.Errorf("a trace in %s", out.String())
	}
}

// Temporal's interceptor puts the IDs on its logger as attributes.
func TestTemporalsLinesNameTheirTraceOnce(t *testing.T) {
	var out bytes.Buffer
	_, span := sdktrace.NewTracerProvider().Tracer("test").Start(t.Context(), "span")
	logger := log.With(log.NewStructuredLogger(slog.New(tracing.LogHandler(slog.NewJSONHandler(&out, nil)))), "TraceID", span.SpanContext().TraceID())
	logger.Error("in an activity")
	if strings.Count(out.String(), `"TraceID":"`+span.SpanContext().TraceID().String()+`"`) != 1 {
		t.Errorf("want one TraceID in %s", out.String())
	}
}
