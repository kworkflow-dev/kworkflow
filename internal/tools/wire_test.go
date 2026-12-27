package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"runtime/pprof"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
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

func wait(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }

// TestNothingOfACallStaysBehind has servers that hold a request until the client gives up.
func TestNothingOfACallStaysBehind(t *testing.T) {
	for name, tc := range map[string]struct {
		p      protocol
		onCall http.HandlerFunc
		want   Outcome
	}{
		"a call":                       {streamJSON, wait, Unsure},
		"a call, on the old transport": {legacySSE, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }, Unsure},
		"the session's end":            {streamJSON, reply(200, `{"jsonrpc":"2.0","id":%s,"result":{"content":[]}}`), Answered},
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
	hc := &http.Client{Transport: &wire{ctx: t.Context(), base: newTransport()}}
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

// TestAServerThatPingsGetsItsAnswers has a tool that lasts five pings. The server ends a session whose
// client doesn't answer them.
func TestAServerThatPingsGetsItsAnswers(t *testing.T) {
	for _, p := range []protocol{streamJSON, streamSSE, legacySSE} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			ping := testutil.Scale(200 * time.Millisecond)
			s := startWith(p, false, &mcp.ServerOptions{KeepAlive: ping})
			t.Cleanup(func() { s.CloseClientConnections(); s.Close() })
			s.hold = make(chan struct{})
			time.AfterFunc(5*ping, func() { close(s.hold) })
			c := newCaller(t, s.URL)
			if p == legacySSE {
				c.spec["protocol"] = "SSE"
			}
			require.Equal(t, Answered, c.call(t, request()).Outcome)
		})
	}
}

// Progress doesn't count against the limit of the answer.
func TestALongStreamBeforeTheAnswer(t *testing.T) {
	s := newServer(t, streamSSE)
	s.onCall = func(w http.ResponseWriter, r *http.Request) {
		var msg struct{ ID json.RawMessage }
		_ = json.NewDecoder(r.Body).Decode(&msg)
		w.Header().Set("Content-Type", "text/event-stream")
		for range 20 {
			_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progressToken\":1,\"progress\":1,\"message\":%q}}\n\n", strings.Repeat("a", maxAnswer/10))
		}
		_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"content\":[]}}\n\n", msg.ID)
	}
	c := newCaller(t, s.URL)
	require.Equal(t, Answered, c.call(t, request()).Outcome)
	s.answer, s.onCall = strings.Repeat("a", maxAnswer), nil
	require.Equal(t, Unsure, c.call(t, request()).Outcome, "an answer over 1 MiB on a stream")
}

// TestTroubleOnTheServersStreamLeavesTheCallAlone has a proxy between that handles the GET badly.
func TestTroubleOnTheServersStreamLeavesTheCallAlone(t *testing.T) {
	short := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "retry: 1\n\n")
	}
	var gets atomic.Int32
	for name, get := range map[string]http.HandlerFunc{
		"no headers":     wait,
		"cut at once":    func(w http.ResponseWriter, _ *http.Request) { cut(w) },
		"a 502":          reply(http.StatusBadGateway, ""),
		"ends each time": short,
		"a 502 after it ended": func(w http.ResponseWriter, r *http.Request) {
			if gets.Add(1) == 1 {
				short(w, r)
				return
			}
			w.WriteHeader(http.StatusBadGateway)
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, streamJSON)
			inner := s.Config.Handler
			s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					get(w, r)
					return
				}
				inner.ServeHTTP(w, r)
			})
			s.hold = make(chan struct{})
			time.AfterFunc(testutil.Scale(500*time.Millisecond), func() { close(s.hold) })
			c := newCaller(t, s.URL)
			req := request()
			req.Deadline = time.Now().Add(testutil.Scale(5 * time.Second))
			require.Equal(t, Answered, c.call(t, req).Outcome)
			start := time.Now()
			req.Deadline = start.Add(100 * time.Millisecond)
			s.beforeCall = func() { time.Sleep(200 * time.Millisecond) }
			require.Equal(t, NotSent, c.call(t, req).Outcome)
			require.Less(t, time.Since(start), testutil.Scale(2*time.Second), "the deadline holds")
		})
	}
}
