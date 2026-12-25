package httpx

import (
	"bufio"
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
	"time"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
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

// serveWith serves h with Serve under shortened timeouts and returns its address.
func serveWith(t *testing.T, read, idle time.Duration, h http.Handler) string {
	oldRead, oldIdle := readTimeout, idleTimeout
	readTimeout, idleTimeout = read, idle
	logs, logWriter := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, slog.New(slog.NewJSONHandler(logWriter, nil)), "127.0.0.1:0", h) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		readTimeout, idleTimeout = oldRead, oldIdle
	})
	var listening struct{ Address string }
	if err := json.NewDecoder(logs).Decode(&listening); err != nil {
		t.Fatal(err)
	}
	return listening.Address
}

// dial opens a connection that fails the test's reads long after any timeout under test.
func dial(t *testing.T, addr string) net.Conn {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	_ = conn.SetReadDeadline(time.Now().Add(testutil.Scale(20 * time.Second)))
	return conn
}

func TestASlowBodyIsCutOff(t *testing.T) {
	addr := serveWith(t, 200*time.Millisecond, time.Minute, Handler(slog.New(slog.DiscardHandler), func(w http.ResponseWriter, r *http.Request) error {
		if r.URL.Path == "/refused" {
			return Error(http.StatusUnauthorized, "bad token")
		}
		_, err := ReadBody(w, r, 1000, nil)
		return err
	}))
	for path, want := range map[string]string{"/read": "408 Request Timeout", "/refused": "401 Unauthorized"} {
		for _, drip := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s drip=%v", path, drip), func(t *testing.T) {
				conn := dial(t, addr)
				fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\n", path)
				if drip {
					go func() {
						for {
							if _, err := conn.Write([]byte("x")); err != nil {
								return
							}
							time.Sleep(20 * time.Millisecond)
						}
					}()
				}
				resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
				if err != nil {
					t.Fatalf("no answer: %v", err)
				}
				if resp.Status != want || !resp.Close {
					t.Errorf("status = %s, close = %v, want %s and a closed connection", resp.Status, resp.Close, want)
				}
			})
		}
	}
}

func TestALongResponseOutlivesTheReadTimeout(t *testing.T) {
	const timeout = 50 * time.Millisecond
	addr := serveWith(t, timeout, time.Minute, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.ReadAll(r.Body); err != nil {
			t.Error(err)
		}
		for range 5 {
			fmt.Fprint(w, "part ")
			_ = http.NewResponseController(w).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(timeout):
			}
		}
	}))
	for name, body := range map[string]io.Reader{
		"no body":        nil,
		"a sized body":   strings.NewReader("{}"),
		"a chunked body": io.MultiReader(strings.NewReader("{}")),
	} {
		t.Run(name, func(t *testing.T) {
			resp, err := http.Post("http://"+addr, "application/json", body)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			got, err := io.ReadAll(resp.Body)
			if err != nil || string(got) != strings.Repeat("part ", 5) {
				t.Errorf("response = %q, %v", got, err)
			}
		})
	}
}

func TestAnIdleConnectionIsClosed(t *testing.T) {
	addr := serveWith(t, time.Minute, 50*time.Millisecond, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	conn := dial(t, addr)
	fmt.Fprint(conn, "GET / HTTP/1.1\r\nHost: x\r\n\r\n")
	if _, err := io.ReadAll(conn); err != nil {
		t.Errorf("the connection stayed open: %v", err)
	}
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
