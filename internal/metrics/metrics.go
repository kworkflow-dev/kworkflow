// Package metrics is the one registry and endpoint every process exposes. The registry
// is controller-runtime's, so reconcile and workqueue series need no wiring, and the
// OpenTelemetry provider exports into it, so our instruments and the Temporal SDK's land
// on the same /metrics.
package metrics

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/kworkflow-dev/kworkflow/internal/httpx"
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
	// in seconds, Temporal's timers included, so they get buckets from 5ms to a minute. A step can
	// wait days for a person, so its buckets go from a second to a week.
	steps := sdkmetric.NewView(sdkmetric.Instrument{Name: "kw_step_seconds"}, sdkmetric.Stream{
		Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
			Boundaries: []float64{1, 10, 30, 60, 300, 900, 1800, 3600, 4 * 3600, 24 * 3600, 7 * 24 * 3600},
		},
	})
	seconds := sdkmetric.NewView(
		sdkmetric.Instrument{Kind: sdkmetric.InstrumentKindHistogram, Unit: "s"},
		sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
			Boundaries: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}},
	)
	// One view, because an instrument that two match gets a stream from each.
	view := func(i sdkmetric.Instrument) (sdkmetric.Stream, bool) {
		if s, ok := steps(i); ok {
			return s, ok
		}
		return seconds(i)
	}
	return sdkmetric.NewMeterProvider(sdkmetric.WithReader(exporter), sdkmetric.WithView(view))
})

var watchErrors, _ = Provider().Meter("kworkflow").Int64Counter("kw_kube_watch_errors_total",
	metric.WithDescription("Lists and watches of Kubernetes objects that failed, by watch."))

// WatchErrors is a cache's handler for a list or watch that failed. It counts the failure under
// watch, and then logs it as client-go does. A watch that ends on its own or breaks off isn't one
// (TestWatchErrorsCountsOnlyFailures). client-go tries a refused connection again without the handler.
func WatchErrors(watch string) toolscache.WatchErrorHandlerWithContext {
	return func(ctx context.Context, r *toolscache.Reflector, err error) {
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !apierrors.IsResourceExpired(err) && !apierrors.IsGone(err) {
			watchErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("watch", watch)))
		}
		toolscache.DefaultWatchErrorHandler(ctx, r, err)
	}
}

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
