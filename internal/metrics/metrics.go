// Package metrics is the one registry and endpoint every process exposes. The registry
// is controller-runtime's, so reconcile and workqueue series need no wiring, and the
// OpenTelemetry provider exports into it, so our instruments and the Temporal SDK's land
// on the same /metrics.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"sync"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/jayaras/kagent-workflows/internal/httpx"
)

// Registry is what /metrics serves.
var Registry = ctrlmetrics.Registry

// Provider is the OpenTelemetry MeterProvider whose metrics land in the registry.
var Provider = sync.OnceValue(func() *sdkmetric.MeterProvider {
	exporter, err := otelprom.New(otelprom.WithRegisterer(Registry), otelprom.WithoutScopeInfo(), otelprom.WithoutTargetInfo())
	if err != nil {
		panic(err)
	}
	// OpenTelemetry's default buckets are sized for milliseconds. Every histogram here is
	// in seconds, Temporal's timers included, so they get buckets from 5ms to a minute.
	seconds := sdkmetric.NewView(
		sdkmetric.Instrument{Kind: sdkmetric.InstrumentKindHistogram, Unit: "s"},
		sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
			Boundaries: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}},
	)
	return sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter), sdkmetric.WithView(seconds))
})

// Serve exposes the registry and the health checks until ctx ends. /readyz reports 503
// while ready returns an error; a nil ready means ready once serving.
func Serve(ctx context.Context, logger *slog.Logger, addr string, ready func(context.Context) error) error {
	return httpx.Serve(ctx, logger.With("listener", "metrics"), addr, handler(ready))
}

func handler(ready func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			if err := ready(r.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
