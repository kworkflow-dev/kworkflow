package tools

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// connections counts what a Handler opens.
type connections struct{ opened, open atomic.Int32 }

type connection struct {
	net.Conn
	of     *connections
	closed atomic.Bool
}

func (c *connection) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		c.of.open.Add(-1)
	}
	return c.Conn.Close()
}

func (c *connections) watch(h *Handler) {
	h.transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		c.opened.Add(1)
		c.open.Add(1)
		return &connection{Conn: conn, of: c}, nil
	}
}

func events(w http.ResponseWriter, list ...string) {
	w.Header().Set("Content-Type", "text/event-stream")
	for _, e := range list {
		_, _ = io.WriteString(w, e+"\n\n")
	}
	_ = http.NewResponseController(w).Flush()
}

func wait(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }

// TestNothingOfACallStaysBehind has servers that draw requests from the client and hold them.
func TestNothingOfACallStaysBehind(t *testing.T) {
	pings := make([]string, 500)
	for i := range pings {
		pings[i] = fmt.Sprintf(`data: {"jsonrpc":"2.0","id":"p%d","method":"ping"}`, i)
	}
	var id atomic.Int32
	again := func(w http.ResponseWriter, _ *http.Request) {
		events(w, fmt.Sprintf("id: %d\nretry: 1\ndata: ", id.Add(1))+`{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","data":"x"}}`)
	}
	for name, tc := range map[string]struct {
		p                protocol
		onCall, onAnswer http.HandlerFunc
		want             Outcome
		most             int32
	}{
		"pings":                        {streamSSE, func(w http.ResponseWriter, r *http.Request) { events(w, pings...); wait(w, r) }, wait, Unsure, maxRequests},
		"a stream to resume":           {streamSSE, again, again, Unsure, maxRequests},
		"a call":                       {streamJSON, wait, nil, Unsure, 5},
		"a call, on the old transport": {legacySSE, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }, nil, Unsure, 5},
		"the session's end":            {streamJSON, reply(200, `{"jsonrpc":"2.0","id":%s,"result":{"content":[]}}`), nil, Answered, 5},
	} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, tc.p)
			s.onCall = tc.onCall
			inner := s.Config.Handler
			s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					wait(w, r)
					return
				}
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				answer := r.Method == http.MethodGet || bytes.Contains(body, []byte(`"id":"p`))
				if tc.onAnswer != nil && answer {
					tc.onAnswer(w, r)
					return
				}
				inner.ServeHTTP(w, r)
			})
			c := newCaller(t, s.URL)
			if tc.p == legacySSE {
				c.spec["protocol"] = "SSE"
			}
			var conns connections
			conns.watch(c.Handler)
			req := request()
			start := time.Now()
			if tc.want == Unsure {
				req.Deadline = start.Add(testutil.Scale(time.Second))
			}
			require.Equal(t, tc.want, c.call(t, req).Outcome)
			require.Less(t, time.Since(start), testutil.Scale(5*time.Second))
			require.LessOrEqual(t, conns.opened.Load(), tc.most)
			require.Eventually(t, func() bool { return conns.open.Load() == 0 }, testutil.Scale(2*time.Second), 5*time.Millisecond, "connections stay open")
			opened := conns.opened.Load()
			var left string
			require.Eventually(t, func() bool {
				var dump bytes.Buffer
				_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)
				left = dump.String()
				return !strings.Contains(left, "ClientConn).") && !strings.Contains(left, "mcp.(*ClientSession)")
			}, testutil.Scale(2*time.Second), 10*time.Millisecond, "goroutines stay")
			require.Equal(t, opened, conns.opened.Load(), "a request after the call")
		})
	}
}

func TestTheSessionEndsWithTheCall(t *testing.T) {
	s := newServer(t, streamJSON)
	var ended atomic.Int32
	inner := s.Config.Handler
	s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			ended.Add(1)
		}
		inner.ServeHTTP(w, r)
	})
	require.Equal(t, Answered, newCaller(t, s.URL).call(t, request()).Outcome)
	require.Equal(t, int32(1), ended.Load())
}

func TestWireSendsOneToolsCall(t *testing.T) {
	s := newServer(t, streamJSON)
	s.onCall = reply(200, "{}")
	target, err := url.Parse(s.URL)
	require.NoError(t, err)
	hc := &http.Client{Transport: &wire{ctx: t.Context(), base: newTransport(), target: target}}
	post := func() error {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.URL, strings.NewReader(`{"method":"tools/call"}`))
		require.NoError(t, err)
		resp, err := hc.Do(r)
		if err == nil {
			_ = resp.Body.Close()
		}
		return err
	}
	require.NoError(t, post())
	require.ErrorIs(t, post(), errAgain)
	require.Equal(t, int32(1), s.posts.Load())
}

// A test on 127.0.0.1 can't show a proxy, because Go's environment proxies leave that address out.
func TestTheTransportUsesNoProxyAndNoHTTP2(t *testing.T) {
	tr := newTransport()
	require.Nil(t, tr.Proxy)
	require.True(t, tr.Protocols.HTTP1())
	require.False(t, tr.Protocols.HTTP2())
	require.False(t, tr.Protocols.UnencryptedHTTP2())
}

func TestTheServerGetsNoTrace(t *testing.T) {
	propagator, provider := otel.GetTextMapPropagator(), otel.GetTracerProvider()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	defer func() { otel.SetTextMapPropagator(propagator); otel.SetTracerProvider(provider) }()
	s := newServer(t, streamJSON)
	require.Equal(t, Answered, newCaller(t, s.URL).call(t, request()).Outcome)
	require.False(t, s.traced.Load())
}

func TestACertificatesNamesAreNotLogged(t *testing.T) {
	s := start(streamJSON, true)
	t.Cleanup(s.Close)
	// httptest's certificate is for example.com and 127.0.0.1.
	c := newCaller(t, strings.Replace(s.URL, "127.0.0.1", "localhost", 1))
	c.transport.TLSClientConfig = &tls.Config{RootCAs: s.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs}
	require.Equal(t, NotSent, c.call(t, request()).Outcome)
	require.NotContains(t, c.log.String(), "example.com")
	require.Contains(t, c.log.String(), errCertificate.Error())
}
