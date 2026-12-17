package tracing_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/jayaras/kagent-workflows/internal/tracing"
)

// This runs first: the global provider can't be put back once another test installs one.
func TestStartInstallsNothingWithoutAnEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	shutdown, err := tracing.Start(t.Context(), "kagent-workflows-test")
	if err != nil {
		t.Fatal(err)
	}
	if err := shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, span := otel.Tracer("test").Start(t.Context(), "span"); span.IsRecording() {
		t.Error("a span records with no endpoint set")
	}
}

func TestStartExportsWhenAnEndpointIsSet(t *testing.T) {
	for _, tt := range []struct{ serviceEnv, want string }{
		{"", "kagent-workflows-test"},
		{"from-env", "from-env"},
	} {
		t.Run(tt.want, func(t *testing.T) {
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1")
			t.Setenv("OTEL_SERVICE_NAME", tt.serviceEnv)
			shutdown, err := tracing.Start(t.Context(), "kagent-workflows-test")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = shutdown(context.Background()) })
			_, span := otel.Tracer("test").Start(t.Context(), "span")
			if !span.IsRecording() {
				t.Fatal("span is not recording")
			}
			name, _ := span.(sdktrace.ReadOnlySpan).Resource().Set().Value(semconv.ServiceNameKey)
			if name.AsString() != tt.want {
				t.Errorf("service.name = %q, want %q", name.AsString(), tt.want)
			}
		})
	}
}
