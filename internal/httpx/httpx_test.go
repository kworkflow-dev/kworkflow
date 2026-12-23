package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
