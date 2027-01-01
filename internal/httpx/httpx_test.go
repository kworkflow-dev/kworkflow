package httpx

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHandler(t *testing.T) {
	run := func(err error) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		Handler(slog.New(slog.DiscardHandler), func(http.ResponseWriter, *http.Request) error { return err })(w, httptest.NewRequest(http.MethodGet, "/", nil))
		return w
	}
	w := run(Error(http.StatusConflict, "taken"))
	if w.Code != http.StatusConflict || strings.TrimSpace(w.Body.String()) != `{"error":"taken"}` || w.Header().Get("Retry-After") != "" {
		t.Errorf("status error: %d %s %v", w.Code, w.Body, w.Header())
	}
	w = httptest.NewRecorder()
	Handler(slog.New(slog.DiscardHandler), func(w http.ResponseWriter, _ *http.Request) error {
		w.WriteHeader(http.StatusCreated)
		return nil
	})(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != http.StatusCreated || w.Body.Len() != 0 {
		t.Errorf("success: %d %s", w.Code, w.Body)
	}
	w = run(Error(http.StatusServiceUnavailable, "draining"))
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Errorf("503 status error: %d %v", w.Code, w.Header())
	}
	w = run(errors.New("connection refused"))
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" || strings.Contains(w.Body.String(), "refused") {
		t.Errorf("internal error: %d %s %v", w.Code, w.Body, w.Header())
	}
}

func TestMatch(t *testing.T) {
	secrets := [][]byte{[]byte("one"), []byte("two")}
	if Match([]byte("two"), secrets) != 1 {
		t.Error("second secret did not match")
	}
	for _, given := range []string{"", "tw", "three"} {
		if Match([]byte(given), secrets) >= 0 {
			t.Errorf("%q matched", given)
		}
	}
	if Match([]byte{}, [][]byte{{}}) >= 0 {
		t.Error("an empty token matched an empty secret")
	}
}

func TestBearerToken(t *testing.T) {
	for header, want := range map[string]string{
		"Bearer abc": "abc",
		"bearer abc": "abc",
		"Basic abc":  "",
		"abc":        "",
		"":           "",
	} {
		h := http.Header{}
		h.Set("Authorization", header)
		if got := BearerToken(h); got != want {
			t.Errorf("BearerToken(%q) = %q, want %q", header, got, want)
		}
	}
}

// TestServeAtMost holds two connections open at a listener that takes two. A third gets no answer until one of them
// is done.
func TestServeAtMost(t *testing.T) {
	logs, logWriter := io.Pipe()
	entered, release := make(chan struct{}, 3), make(chan struct{})
	go func() {
		_ = ServeAtMost(t.Context(), slog.New(slog.NewJSONHandler(logWriter, nil)), "127.0.0.1:0", 2, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			entered <- struct{}{}
			<-release
		}))
	}()
	var listening struct{ Address string }
	if err := json.NewDecoder(logs).Decode(&listening); err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.Copy(io.Discard, logs) }()
	get := func(timeout time.Duration) error {
		resp, err := (&http.Client{Timeout: timeout, Transport: &http.Transport{DisableKeepAlives: true}}).Get("http://" + listening.Address)
		if err == nil {
			resp.Body.Close()
		}
		return err
	}
	held := make(chan error, 2)
	for range 2 {
		go func() { held <- get(time.Minute) }()
		<-entered
	}
	if err := get(200 * time.Millisecond); err == nil {
		t.Fatal("a third connection got an answer")
	}
	close(release)
	for range 2 {
		if err := <-held; err != nil {
			t.Fatal(err)
		}
	}
	if err := get(time.Minute); err != nil {
		t.Fatalf("a connection after the two are done: %v", err)
	}
}

func TestServe(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	if err := Serve(t.Context(), slog.New(slog.DiscardHandler), taken.Addr().String(), http.NotFoundHandler()); err == nil {
		t.Error("an address in use did not fail")
	}

	logs, logWriter := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- Serve(ctx, slog.New(slog.NewJSONHandler(logWriter, nil)), "127.0.0.1:0", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	}()
	var listening struct{ Msg, Address string }
	if err := json.NewDecoder(logs).Decode(&listening); err != nil || listening.Msg != "listening" {
		t.Fatalf("first log line: %+v %v", listening, err)
	}
	resp, err := http.Get("http://" + listening.Address)
	if err != nil || resp.StatusCode != http.StatusTeapot {
		t.Fatalf("serving: %v %v", resp, err)
	}
	resp.Body.Close()
	big, err := http.NewRequest(http.MethodGet, "http://"+listening.Address, nil)
	if err != nil {
		t.Fatal(err)
	}
	big.Header.Set("Authorization", strings.Repeat("a", MaxHeaderBytes+8<<10))
	resp, err = http.DefaultClient.Do(big)
	if err != nil || resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Fatalf("headers over MaxHeaderBytes: %v %v", resp, err)
	}
	resp.Body.Close()
	cancel()
	if err := <-done; err != nil {
		t.Errorf("a shutdown returned %v", err)
	}
}

// pipes is a listener whose connections are in memory, so a synctest bubble's clock runs their
// deadlines.
type pipes chan net.Conn

func (p pipes) Accept() (net.Conn, error) {
	conn, ok := <-p
	if !ok {
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (p pipes) Close() error { close(p); return nil }

func (pipes) Addr() net.Addr { return &net.TCPAddr{} }

// serveOnPipes serves h as Serve does, until the test ends. It returns a func that opens a
// connection.
func serveOnPipes(t *testing.T, h http.Handler) (dial func() net.Conn) {
	l := make(pipes)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, slog.New(slog.DiscardHandler), l, h) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		time.Sleep(2 * time.Second) // a dripping sender sees that its connection is closed
	})
	return func() net.Conn {
		client, server := net.Pipe()
		l <- server
		t.Cleanup(func() { client.Close() })
		return client
	}
}

// readers read a request's body as the handlers do: most call ReadBody, and the MCP SDK behind
// /mcp reads it itself.
var readers = map[string]func(w http.ResponseWriter, r *http.Request) error{
	"ReadBody": func(w http.ResponseWriter, r *http.Request) error {
		_, err := ReadBody(w, r, 64<<10, nil)
		return err
	},
	"r.Body": func(_ http.ResponseWriter, r *http.Request) error {
		if _, err := io.ReadAll(r.Body); err != nil {
			return Error(http.StatusBadRequest, "failed to read body")
		}
		return nil
	},
}

func TestASlowBodyIsCutOff(t *testing.T) {
	refuse := func(http.ResponseWriter, *http.Request) error { return Error(http.StatusUnauthorized, "bad token") }
	for _, tt := range []struct {
		name string
		// busy is how long the handler works before it reads the body or refuses.
		busy   time.Duration
		handle func(http.ResponseWriter, *http.Request) error
		want   string
		after  time.Duration
	}{
		{"read by ReadBody", 0, readers["ReadBody"], "408 Request Timeout", 10 * time.Second},
		{"read by ReadBody after a slow check", 15 * time.Second, readers["ReadBody"], "408 Request Timeout", 25 * time.Second},
		{"read by the handler", 0, readers["r.Body"], "400 Bad Request", 10 * time.Second},
		{"read by the handler after a slow check", 15 * time.Second, readers["r.Body"], "400 Bad Request", 25 * time.Second},
		{"never read", 0, refuse, "401 Unauthorized", 10 * time.Second},
		{"never read after a slow check", 15 * time.Second, refuse, "401 Unauthorized", 15 * time.Second},
	} {
		for _, drip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, drip=%v", tt.name, drip), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					conn := serveOnPipes(t, Handler(slog.New(slog.DiscardHandler), func(w http.ResponseWriter, r *http.Request) error {
						time.Sleep(tt.busy)
						return tt.handle(w, r)
					}))()
					start := time.Now()
					fmt.Fprint(conn, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\n")
					if drip {
						go func() {
							for {
								if _, err := conn.Write([]byte("x")); err != nil {
									return
								}
								time.Sleep(time.Second)
							}
						}()
					}
					resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
					if err != nil {
						t.Fatalf("no answer: %v", err)
					}
					if resp.Status != tt.want || !resp.Close {
						t.Errorf("status = %s, close = %v, want %s and a closed connection", resp.Status, resp.Close, tt.want)
					}
					if took := time.Since(start); took != tt.after {
						t.Errorf("answered after %v, want %v", took, tt.after)
					}
				})
			})
		}
	}
}

// The inbox and /mcp ask Kubernetes or kagent who the sender is before they read the body.
func TestABodySentAtOnceOutlivesASlowCheck(t *testing.T) {
	for name, read := range readers {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := serveOnPipes(t, Handler(slog.New(slog.DiscardHandler), func(w http.ResponseWriter, r *http.Request) error {
					time.Sleep(15 * time.Second)
					return read(w, r)
				}))()
				const size = 32 << 10 // over net/http's 4 KiB read buffer
				go fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s", size, strings.Repeat("x", size))
				resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
				if err != nil || resp.StatusCode != http.StatusOK || resp.Close {
					t.Errorf("answer = %+v, %v, want 200 and an open connection", resp, err)
				}
			})
		})
	}
}

func TestALongResponseOutlivesTheReadTimeout(t *testing.T) {
	for name, body := range map[string]io.Reader{
		"no body":        nil,
		"a sized body":   strings.NewReader("{}"),
		"a chunked body": io.MultiReader(strings.NewReader("{}")),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dial := serveOnPipes(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if _, err := io.ReadAll(r.Body); err != nil {
						t.Error(err)
					}
					for range 5 {
						fmt.Fprint(w, "part ")
						_ = http.NewResponseController(w).Flush()
						select {
						case <-r.Context().Done():
							return
						case <-time.After(readTimeout):
						}
					}
				}))
				client := &http.Client{Transport: &http.Transport{
					DisableKeepAlives: true,
					DialContext:       func(context.Context, string, string) (net.Conn, error) { return dial(), nil },
				}}
				resp, err := client.Post("http://x", "application/json", body)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				got, err := io.ReadAll(resp.Body)
				if err != nil || string(got) != strings.Repeat("part ", 5) {
					t.Errorf("response = %q, %v", got, err)
				}
			})
		})
	}
}

func TestAnIdleConnectionIsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := serveOnPipes(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))()
		start := time.Now()
		fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: x\r\n\r\n")
		if _, err := io.ReadAll(conn); err != nil {
			t.Error(err)
		}
		if took := time.Since(start); took != 2*time.Minute {
			t.Errorf("closed after %v, want 2 minutes", took)
		}
	})
}

func TestServeFinishesOpenRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		l := make(pipes)
		served := make(chan error, 1)
		go func() {
			served <- serve(ctx, slog.New(slog.DiscardHandler), l, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { time.Sleep(5 * time.Second) }))
		}()
		client, server := net.Pipe()
		l <- server
		if _, err := io.WriteString(client, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		answered := make(chan error, 1)
		go func() {
			_, err := http.ReadResponse(bufio.NewReader(client), nil)
			answered <- err
		}()
		synctest.Wait()
		stop()
		if err := <-served; err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case err := <-answered:
			if err != nil {
				t.Error(err)
			}
		default:
			t.Error("the server returned before it answered an open request")
		}
		_ = client.Close()
	})
}

func TestServeLogsTheRequestsItCutsOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		l := make(pipes)
		served := make(chan error, 1)
		held := make(chan struct{})
		defer close(held)
		var logs bytes.Buffer
		go func() {
			served <- serve(ctx, slog.New(slog.NewJSONHandler(&logs, nil)), l, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-held }))
		}()
		for range 2 {
			client, server := net.Pipe()
			defer client.Close()
			l <- server
			if _, err := io.WriteString(client, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		stop()
		if err := <-served; err != nil {
			t.Fatal(err)
		}
		var line struct {
			Level, Msg string
			Requests   int
		}
		if err := json.Unmarshal(logs.Bytes(), &line); err != nil || line.Level != "WARN" || line.Requests != 2 {
			t.Errorf("log = %s, want a warning about 2 requests", logs.String())
		}
	})
}

func TestAPanicIsAnErrorOnEverySignal(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	traced := func(h http.Handler) http.Handler {
		return otelhttp.NewHandler(h, "server", otelhttp.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))))
	}
	var logs bytes.Buffer
	w := httptest.NewRecorder()
	traced(Handler(slog.New(slog.NewJSONHandler(&logs, nil)), func(http.ResponseWriter, *http.Request) error { panic("a nil map") })).
		ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != http.StatusServiceUnavailable || strings.Contains(w.Body.String(), "nil map") {
		t.Errorf("answer = %d %s, want a 503 that doesn't say why", w.Code, w.Body)
	}
	var line struct{ Level, Error, Stack string }
	if err := json.Unmarshal(logs.Bytes(), &line); err != nil || line.Level != "ERROR" || line.Error != "a nil map" || !strings.Contains(line.Stack, "httpx_test.go") {
		t.Errorf("log = %s, want one ERROR with the panic and its stack", logs.String())
	}
	span := rec.Ended()[0]
	if span.Status().Code != codes.Error || len(span.Events()) != 1 || !strings.Contains(fmt.Sprint(span.Events()[0].Attributes), "a nil map") {
		t.Errorf("span status = %v, events = %v, want an error with the panic", span.Status(), span.Events())
	}

	defer func() {
		if recover() != http.ErrAbortHandler {
			t.Error("http.ErrAbortHandler didn't reach net/http")
		}
	}()
	Handler(slog.New(slog.DiscardHandler), func(http.ResponseWriter, *http.Request) error { panic(http.ErrAbortHandler) })(w, httptest.NewRequest(http.MethodGet, "/", nil))
}

// A panic outside Handler reaches net/http, which logs it.
func TestNetHTTPLogsAWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		l := make(pipes)
		served := make(chan error, 1)
		var logs bytes.Buffer
		go func() {
			served <- serve(ctx, slog.New(slog.NewJSONHandler(&logs, nil)), l, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
		}()
		client, server := net.Pipe()
		defer client.Close()
		l <- server
		if _, err := io.WriteString(client, "GET / HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		stop()
		if err := <-served; err != nil {
			t.Fatal(err)
		}
		var line struct{ Level, Msg string }
		if err := json.Unmarshal(logs.Bytes(), &line); err != nil || line.Level != "WARN" || !strings.Contains(line.Msg, "boom") {
			t.Errorf("log = %s, %v, want a warning with the panic", logs.String(), err)
		}
	})
}

func TestAFloodOfOneReasonLeavesTheOthersTheirLines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var lines Lines
		got := map[string]int{}
		log := func(reason string) { lines.Do(reason, func() { got[reason]++ }) }
		for range 500 {
			log("flood")
		}
		log("rare")
		time.Sleep(time.Second)
		log("flood")
		if got["flood"] != 11 || got["rare"] != 1 {
			t.Errorf("lines = %v, want 10 of the flood, one more a second later, and the rare one", got)
		}
	})
}

func TestReadBody(t *testing.T) {
	tooBig := Error(http.StatusRequestEntityTooLarge, "too big")
	read := func(body io.Reader) (string, int) {
		b, err := ReadBody(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", body), 4, tooBig)
		if se, ok := errors.AsType[*StatusError](err); ok {
			return "", se.Status
		}
		return string(b), http.StatusOK
	}
	if b, status := read(strings.NewReader("four")); b != "four" || status != http.StatusOK {
		t.Errorf("a body at the limit: %q %d", b, status)
	}
	if _, status := read(strings.NewReader("fives")); status != http.StatusRequestEntityTooLarge {
		t.Errorf("a body over the limit: %d", status)
	}
	if _, status := read(io.MultiReader(strings.NewReader("x"), iotest.ErrReader(io.ErrUnexpectedEOF))); status != http.StatusBadRequest {
		t.Errorf("an aborted body: %d", status)
	}
}

// A redirect of the mux answers before any handler of ours, so the query has to go in the outermost one.
func TestNoQueryReachesATrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /page/", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(r.URL.RawQuery)) })
	h := Traced(mux, "server", otelhttp.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))))
	for path, body := range map[string]string{"/page/?link=secret": "link=secret", "/page?link=secret": "", "/missing?link=secret": ""} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if body != "" && w.Body.String() != body {
			t.Errorf("%s: the handler saw the query %q", path, w.Body)
		}
	}
	if len(rec.Ended()) != 3 {
		t.Fatalf("%d spans", len(rec.Ended()))
	}
	for _, span := range rec.Ended() {
		if got := fmt.Sprint(span.Attributes()); strings.Contains(got, "secret") {
			t.Error(got)
		}
	}
}
