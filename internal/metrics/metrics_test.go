package metrics

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/metric"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	toolscache "k8s.io/client-go/tools/cache"
)

func get(h http.Handler, path string) (int, string) {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code, rec.Body.String()
}

func TestHandlerExposesMetricsAndReadiness(t *testing.T) {
	temporalDown := true
	h := handler(func(context.Context) error {
		if temporalDown {
			return errors.New("temporal unreachable")
		}
		return nil
	})
	counter, err := Provider().Meter("test").Int64Counter("kw_test_total")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(t.Context(), 1)

	if code, _ := get(h, "/healthz"); code != http.StatusOK {
		t.Errorf("healthz: status = %d", code)
	}
	if code, body := get(h, "/metrics"); code != http.StatusOK || !strings.Contains(body, "kw_test_total 1") {
		t.Errorf("metrics: status = %d, body = %s", code, body)
	}
	if code, body := get(h, "/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, "temporal unreachable") {
		t.Errorf("readyz while not ready: status = %d, body = %s", code, body)
	}
	temporalDown = false
	if code, _ := get(h, "/readyz"); code != http.StatusOK {
		t.Errorf("readyz when ready: status = %d", code)
	}
}

func TestServeStopsWithTheContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Serve(ctx, slog.New(slog.DiscardHandler), "127.0.0.1:0", nil); err != nil {
		t.Errorf("Serve returned %v on shutdown", err)
	}
}

func TestServeReportsATakenPort(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := Serve(t.Context(), slog.New(slog.DiscardHandler), l.Addr().String(), nil); err == nil {
		t.Fatal("expected a listen error")
	}
}

// A histogram in seconds gets buckets from 5ms to a minute, so the dashboards' quantiles of
// sub-second latencies and minute-long waits both land inside a bucket.
func TestSecondsHistogramsHaveSecondsBuckets(t *testing.T) {
	h, err := Provider().Meter("test").Float64Histogram("kw_test_wait", metric.WithUnit("s"))
	if err != nil {
		t.Fatal(err)
	}
	h.Record(t.Context(), 0.02)
	_, body := get(handler(nil), "/metrics")
	for _, le := range []string{`le="0.005"`, `le="0.025"`, `le="60"`} {
		if !strings.Contains(body, `kw_test_wait_seconds_bucket{`+le+`} `) {
			t.Errorf("no %s bucket in\n%s", le, body)
		}
	}
}

func TestWatchErrorsCountsOnlyFailures(t *testing.T) {
	handle, reflector := WatchErrors("test"), toolscache.NewReflector(nil, nil, nil, 0)
	count := func() string {
		_, body := get(handler(nil), "/metrics")
		for line := range strings.SplitSeq(body, "\n") {
			if strings.HasPrefix(line, `kw_kube_watch_errors_total{watch="test"}`) {
				return line
			}
		}
		return ""
	}
	gone := apierrors.NewResourceExpired("too old resource version")
	for _, err := range []error{io.EOF, io.ErrUnexpectedEOF, gone} {
		handle(t.Context(), reflector, err)
	}
	if got := count(); got != "" {
		t.Errorf("a watch that ended on its own counted: %s", got)
	}
	handle(t.Context(), reflector, apierrors.NewForbidden(schema.GroupResource{Resource: "people"}, "", errors.New("no Role")))
	if got := count(); !strings.HasSuffix(got, " 1") {
		t.Errorf("a refused list counted %q, want 1", got)
	}
}
