// Package httpx holds the conventions the gateway and inbox share: JSON bodies, errors
// that carry their own status, and bearer-token matching.
package httpx

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/net/netutil"
	"golang.org/x/time/rate"
	authenticationv1 "k8s.io/api/authentication/v1"
)

// MaxHeaderBytes bounds a request's headers, so one request can't make a token parser
// allocate much. It fits a 16 KiB ID token with 32 Impersonate-Group names of 1 KiB each
// and room to spare. net/http answers a request over it, plus its own 4 KiB of slack, with
// 431 (TestServe).
const MaxHeaderBytes = 64 << 10

const (
	// readTimeout is how long a sender has for a whole request, and again for the body from when
	// the handler first reads it. It cuts off no response, however long, because net/http lifts it
	// once the body is read (TestALongResponseOutlivesTheReadTimeout).
	readTimeout = 10 * time.Second
	// idleTimeout is how long a connection may wait for its next request.
	idleTimeout = 2 * time.Minute
)

// Traced records a span for each request to a server, without the query, which can name a person or hold a
// signed link (TestNoQueryReachesATrace).
func Traced(h http.Handler, server string, opts ...otelhttp.Option) http.Handler {
	return otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("url.query", "REDACTED"))
		}
		h.ServeHTTP(w, r)
	}), server, opts...)
}

// Serve listens on addr until ctx ends, and returns once open requests finish
// (TestServeFinishesOpenRequests) or 10 seconds pass, and then logs how many it cut off
// (TestServeLogsTheRequestsItCutsOff). A failure to listen is returned; a shutdown
// is not. Once listening it logs the address, which names the port when addr asks for any free
// one with port 0.
func Serve(ctx context.Context, logger *slog.Logger, addr string, h http.Handler) error {
	return ServeAtMost(ctx, logger, addr, 0, h)
}

// ServeAtMost is Serve with at most conns connections open at a time, for a listener that anyone can reach. One more
// waits until another closes, which bounds the memory that connections cost (TestServeAtMost). 0 is no bound.
func ServeAtMost(ctx context.Context, logger *slog.Logger, addr string, conns int, h http.Handler) error {
	if addr == "" {
		addr = ":http" // as http.Server.ListenAndServe does
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if conns > 0 {
		l = netutil.LimitListener(l, conns)
	}
	logger.InfoContext(ctx, "listening", "address", l.Addr().String())
	return serve(ctx, logger, l, h)
}

func serve(ctx context.Context, logger *slog.Logger, l net.Listener, h http.Handler) error {
	var open atomic.Int64
	timed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		open.Add(1)
		defer open.Add(-1)
		// Without a body, net/http already waits for the sender to hang up, and a read deadline
		// would cancel the request (TestALongResponseOutlivesTheReadTimeout).
		if r.Body != http.NoBody {
			r.Body = &timedBody{ReadCloser: r.Body, w: w}
		}
		h.ServeHTTP(w, r)
	})
	srv := &http.Server{Handler: timed, ReadTimeout: readTimeout, IdleTimeout: idleTimeout, MaxHeaderBytes: MaxHeaderBytes,
		ErrorLog: slog.NewLogLogger(logger.Handler(), slog.LevelWarn)}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			logger.WarnContext(shutdown, "shutdown cut off requests", "requests", open.Load(), "error", err)
		}
	}()
	if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-finished
	return nil
}

// timedBody restarts readTimeout at its first read, because a handler may first ask Kubernetes who
// the sender is, and that can take longer (TestABodySentAtOnceOutlivesASlowCheck).
type timedBody struct {
	io.ReadCloser
	w       http.ResponseWriter
	started bool
}

func (b *timedBody) Read(p []byte) (int, error) {
	if !b.started {
		b.started = true
		if err := http.NewResponseController(b.w).SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
			return 0, err
		}
	}
	return b.ReadCloser.Read(p)
}

// ReadBody reads a request's body. One over limit bytes gets tooBig, and a body that fails to
// arrive gets a StatusError.
func ReadBody(w http.ResponseWriter, r *http.Request, limit int64, tooBig error) ([]byte, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if _, over := errors.AsType[*http.MaxBytesError](err); over {
		return nil, tooBig
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return nil, Error(http.StatusRequestTimeout, "the body took too long to arrive")
	}
	if err != nil {
		return nil, Error(http.StatusBadRequest, "the body didn't arrive in full")
	}
	return body, nil
}

// StatusError is an error the sender is told about, with the status to tell them.
type StatusError struct {
	Status int
	Msg    string
	// Reason, when set, goes out in ReasonHeader, for a caller that has to tell this refusal from others with
	// the same status.
	Reason string
	// callers says that callers alone can cause it.
	callers bool
}

// ReasonHeader is the response header that has a StatusError's Reason.
const ReasonHeader = "Kworkflow-Reason"

func (e *StatusError) Error() string { return e.Msg }

// Error returns a StatusError.
func Error(status int, msg string) *StatusError { return &StatusError{Status: status, Msg: msg} }

// TryLater returns a 503 that callers alone can cause, so it isn't Unavailable.
func TryLater(msg string) *StatusError {
	return &StatusError{Status: http.StatusServiceUnavailable, Msg: msg, callers: true}
}

// ErrUnavailable answers a failure whose cause is in the log.
var ErrUnavailable = Error(http.StatusServiceUnavailable, "temporarily unavailable")

// Unavailable reports whether err is a failure that an operator has to look at.
func Unavailable(err error) bool {
	se, ok := errors.AsType[*StatusError](err)
	return err != nil && (!ok || se.Status >= 500 && !se.callers)
}

// Lines bounds the log lines that anyone who reaches a port can cause. A flood of one reason leaves
// the others their lines (TestAFloodOfOneReasonLeavesTheOthersTheirLines). A nil Lines bounds nothing.
type Lines struct{ reasons sync.Map }

// Do calls log for the first 10 lines of reason and then once a second. It keeps every reason, so
// they must be a fixed set.
func (l *Lines) Do(reason string, log func()) {
	if l == nil {
		log()
		return
	}
	line, _ := l.reasons.LoadOrStore(reason, &rate.Sometimes{First: 10, Interval: time.Second})
	line.(*rate.Sometimes).Do(log)
}

// WriteJSON writes v as the response body.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Handler adapts a handler that returns an error. A StatusError is sent as given. Any
// other error, a panic included, is logged, goes on the request's span and becomes a 503, so
// internals never reach the sender (TestAPanicIsAnErrorOnEverySignal). Every 503 carries
// Retry-After (TestHandler).
func Handler(log *slog.Logger, fn func(w http.ResponseWriter, r *http.Request) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		err := Recover(r.Context(), log, func() error { return fn(w, r) })
		if err == nil {
			return
		}
		se, ok := errors.AsType[*StatusError](err)
		if !ok {
			trace.SpanFromContext(r.Context()).RecordError(err)
			if !errors.Is(err, ErrPanic) { // Recover logged it
				log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			}
			se = ErrUnavailable
		}
		if se.Status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "30")
		}
		if se.Reason != "" {
			w.Header().Set(ReasonHeader, se.Reason)
		}
		WriteJSON(w, se.Status, map[string]string{"error": se.Msg})
	}
}

// ErrPanic is in the error Recover makes of a panic.
var ErrPanic = errors.New("panic")

// Recover calls f and returns a panic in it as an error, once it has logged the stack. It passes on
// http.ErrAbortHandler, which net/http expects.
func Recover(ctx context.Context, log *slog.Logger, f func() error) (err error) {
	defer func() {
		p := recover()
		if p == nil {
			return
		}
		if p == http.ErrAbortHandler {
			panic(p)
		}
		log.ErrorContext(ctx, "panic", "error", p, "stack", string(debug.Stack()))
		err = fmt.Errorf("%w: %v", ErrPanic, p)
	}()
	return f()
}

// IssuerClient returns a client for an OIDC issuer that trusts only caFile, or the system's CAs without
// one. An issuer that doesn't answer fails a fetch after 10 seconds, so that it counts as an outage
// before the callers give up (TestAnIssuerThatHangsIsAnOutage).
func IssuerClient(caFile string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no certificate", caFile)
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool}
	}
	return &http.Client{Transport: transport, Timeout: 10 * time.Second}, nil
}

// IssuerDown reports whether an oidc.IDTokenVerifier refused a token because it couldn't fetch the
// issuer's keys. The verifier formats that error as text
// (TestAnIssuerOutageIsNotABadToken in internal/inbox and internal/authoring).
func IssuerDown(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "failed to verify signature: fetching keys ")
}

// BearerToken returns the token of a Bearer Authorization header, or "" for any other
// header. The scheme is case-insensitive, as RFC 7235 says.
func BearerToken(h http.Header) string {
	scheme, token, _ := strings.Cut(h.Get("Authorization"), " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return token
}

// TokenReview says who a Kubernetes token belongs to, or returns a *StatusError that refuses it.
type TokenReview interface {
	Review(ctx context.Context, token string) (authenticationv1.UserInfo, error)
}

// Admit returns 200 when the token in header is worker's. Otherwise it returns the token's own refusal, 403 for
// anyone else, or 503 when the token can't be checked. An empty worker admits nobody
// (TestABridgeWithoutAWorker in internal/chat).
func Admit(ctx context.Context, logger *slog.Logger, tokens TokenReview, worker string, header http.Header) int {
	user, err := tokens.Review(ctx, BearerToken(header))
	if e, ok := errors.AsType[*StatusError](err); ok && e.Status < http.StatusInternalServerError {
		return e.Status
	}
	if err != nil {
		logger.ErrorContext(ctx, "review a caller's token", "error", err)
		return http.StatusServiceUnavailable
	}
	if worker == "" || user.Username != worker {
		logger.WarnContext(ctx, "refused a caller that isn't the worker", "caller", user.Username)
		return http.StatusForbidden
	}
	return http.StatusOK
}

// Match returns the index of the secret given equals, or -1. It compares against every
// secret, so timing doesn't reveal which one matched. An empty given never matches
// (TestMatch).
func Match(given []byte, secrets [][]byte) int {
	if len(given) == 0 {
		return -1
	}
	found := -1
	for i, s := range secrets {
		if subtle.ConstantTimeCompare(given, s) == 1 {
			found = i
		}
	}
	return found
}
