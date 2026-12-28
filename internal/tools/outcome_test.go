package tools

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

type protocol string

const (
	streamJSON protocol = "http-json"
	streamSSE  protocol = "http-sse"
	legacySSE  protocol = "legacy-sse"
)

// server is a real MCP server on 127.0.0.1 behind a handler that injects faults.
type server struct {
	*httptest.Server
	mcp func() http.Handler
	// inner is what mcp made.
	inner atomic.Pointer[http.Handler]
	// ran counts the tool's work, posts the tools/call requests, and requests all of them.
	ran, posts, requests atomic.Int32
	answer               string
	arguments            atomic.Value
	header               atomic.Value
	// traced says that a request had a traceparent.
	traced atomic.Bool
	// hold keeps the tool busy until it is closed.
	hold chan struct{}
	// beforeCall runs when the client has its session and before the server lets it go on.
	beforeCall func()
	// onCall takes the tools/call requests, and onOther all others, in the MCP server's place.
	onCall, onOther http.HandlerFunc
	// endStream ends the stream that the old transport answers on.
	endStream atomic.Value
}

func start(p protocol, https bool) *server { return startWith(p, https, nil) }

func startWith(p protocol, https bool, opts *mcp.ServerOptions) *server {
	s := &server{answer: "did it"}
	if opts == nil {
		opts = &mcp.ServerOptions{}
	}
	if p == legacySSE {
		// Without this, go-sdk v1.9.1 sometimes agrees on a newer version, whose client sends no
		// notifications/initialized. Then beforeCall doesn't run.
		opts.SupportedProtocolVersions = []string{"2024-11-05"}
	}
	m := mcp.NewServer(&mcp.Implementation{Name: "fake", Version: "0"}, opts)
	m.AddTool(&mcp.Tool{Name: "act", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(_ context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if s.hold != nil {
			<-s.hold
		}
		s.arguments.Store(string(r.Params.Arguments))
		s.ran.Add(1)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s.answer}}, StructuredContent: json.RawMessage(`{"id":9007199254740993}`)}, nil
	})
	s.mcp = func() http.Handler {
		if p == legacySSE {
			return mcp.NewSSEHandler(func(*http.Request) *mcp.Server { return m }, nil)
		}
		return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return m }, &mcp.StreamableHTTPOptions{JSONResponse: p == streamJSON})
	}
	s.restart()
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(s.serve))
	if https {
		s.StartTLS()
	} else {
		s.Start()
	}
	return s
}

func newServer(t *testing.T, p protocol) *server {
	t.Helper()
	s := start(p, false)
	t.Cleanup(func() { s.CloseClientConnections(); s.Close() })
	return s
}

// refusing is the server's port on the IPv6 loopback address, where the server doesn't listen. A closed
// listener's port isn't used, because another test's server can get it.
func (s *server) refusing() string {
	return strings.Replace(s.Listener.Addr().String(), "127.0.0.1", "[::1]", 1)
}

// restart forgets every session.
func (s *server) restart() { h := s.mcp(); s.inner.Store(&h) }

func (s *server) serve(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)
	s.header.Store(r.Header.Get("Authorization"))
	if r.Header.Get("Traceparent") != "" {
		s.traced.Store(true)
	}
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	next := *s.inner.Load()
	switch {
	case bytes.Contains(body, []byte(`"tools/call"`)):
		s.posts.Add(1)
		if s.onCall != nil {
			s.onCall(w, r)
			return
		}
	case s.onOther != nil:
		s.onOther(w, r)
		return
	case r.Method == http.MethodGet:
		ctx, end := context.WithCancel(r.Context())
		defer end()
		s.endStream.Store(end)
		r = r.WithContext(ctx)
	case bytes.Contains(body, []byte(`"notifications/initialized"`)) && s.beforeCall != nil:
		defer s.beforeCall()
	}
	next.ServeHTTP(w, r)
}

// reply answers with a status and a body, in which %s is the request's ID.
func reply(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var msg struct{ ID json.RawMessage }
		_ = json.NewDecoder(r.Body).Decode(&msg)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, strings.ReplaceAll(body, "%s", string(msg.ID)))
	}
}

func cut(w http.ResponseWriter) {
	if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
		_ = conn.Close()
	}
}

// run does the tool's work and drops the answer.
func (s *server) run(r *http.Request) { (*s.inner.Load()).ServeHTTP(httptest.NewRecorder(), r) }

// cutter cuts the connection at the first byte of the answer, or after its headers.
type cutter struct {
	http.ResponseWriter
	afterHeaders bool
}

func (c cutter) Write([]byte) (int, error) {
	if c.afterHeaders {
		c.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(c.ResponseWriter).Flush()
	}
	cut(c.ResponseWriter)
	return 0, errors.New("cut")
}

func (c cutter) Flush() {}

type outcomeCase struct {
	name     string
	protocol protocol
	https    bool
	fault    func(*testing.T, *server, *caller)
	deadline time.Duration
	want     Outcome
	kind     string
	ran      int32
}

// outcomeCases are the cases of the probe that decided the rule: a call is notSent only when its request
// wasn't written, or when the server itself said no.
func outcomeCases() []outcomeCase {
	var list []outcomeCase
	for _, p := range []protocol{streamJSON, streamSSE, legacySSE} {
		add := func(name string, want Outcome, kind string, ran int32, fault func(*testing.T, *server, *caller)) *outcomeCase {
			list = append(list, outcomeCase{name: name, protocol: p, want: want, kind: kind, ran: ran, fault: fault})
			return &list[len(list)-1]
		}
		onCall := func(f func(*server, http.ResponseWriter, *http.Request)) func(*testing.T, *server, *caller) {
			return func(_ *testing.T, s *server, _ *caller) {
				s.onCall = func(w http.ResponseWriter, r *http.Request) { f(s, w, r) }
			}
		}
		add("ok", Answered, "", 1, nil)
		add("refused at connect", NotSent, Unreachable, 0, func(t *testing.T, s *server, c *caller) {
			url := "http://" + s.refusing()
			c.spec["url"] = url
			c.list(t, opening(url))
		})
		add("TLS untrusted", NotSent, Unreachable, 0, nil).https = true
		add("TLS trusted", Answered, "", 1, func(_ *testing.T, s *server, c *caller) {
			c.transport.TLSClientConfig = &tls.Config{RootCAs: s.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs}
		}).https = true
		add("refused at the call", NotSent, Unreachable, 0, func(_ *testing.T, s *server, c *caller) {
			var refuse atomic.Bool
			s.beforeCall = func() { refuse.Store(true) }
			c.transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				if refuse.Load() {
					addr = s.refusing()
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			}
		})
		want, ran := Answered, int32(1)
		kind := ""
		if p == legacySSE {
			want, kind, ran = NotSent, Unreachable, 0
		}
		add("idle connections closed", want, kind, ran, func(_ *testing.T, s *server, _ *caller) {
			s.beforeCall = func() {
				if end := s.endStream.Load(); end != nil {
					end.(context.CancelFunc)()
					time.Sleep(testutil.Scale(200 * time.Millisecond))
				}
			}
		})
		for _, status := range []int{400, 401, 403, 404, 429, 500, 502, 503} {
			want, kind := NotSent, Refused
			switch status {
			case 404, 429:
				kind = Unreachable
			case 500, 502, 503:
				want, kind = Unsure, CallUnsure
			}
			add(fmt.Sprintf("%d before the tool", status), want, kind, 0, onCall(func(_ *server, w http.ResponseWriter, r *http.Request) { reply(status, "injected")(w, r) }))
		}
		run := (*server).run
		if p == legacySSE {
			// The tool's answer would come on the stream, before the status or after it.
			run = func(s *server, _ *http.Request) { s.ran.Add(1) }
		}
		add("502 after the tool", Unsure, CallUnsure, 1, onCall(func(s *server, w http.ResponseWriter, r *http.Request) { run(s, r); reply(502, "injected")(w, r) }))
		// The server's word is wrong here. The design believes it.
		add("404 after the tool", NotSent, Unreachable, 1, onCall(func(s *server, w http.ResponseWriter, r *http.Request) { run(s, r); reply(404, "injected")(w, r) }))
		add("cut before the tool", Unsure, CallUnsure, 0, onCall(func(_ *server, w http.ResponseWriter, _ *http.Request) { cut(w) }))
		add("cut after the tool", Unsure, CallUnsure, 1, onCall(func(s *server, w http.ResponseWriter, r *http.Request) { run(s, r); cut(w) }))
		if p == legacySSE {
			add("stream cut after the tool", Unsure, CallUnsure, 1, onCall(func(s *server, w http.ResponseWriter, _ *http.Request) {
				s.ran.Add(1)
				w.WriteHeader(http.StatusAccepted)
				_ = http.NewResponseController(w).Flush()
				s.endStream.Load().(context.CancelFunc)()
			}))
		} else {
			add("cut at the answer", Unsure, CallUnsure, 1, onCall(func(s *server, w http.ResponseWriter, r *http.Request) {
				(*s.inner.Load()).ServeHTTP(cutter{w, false}, r)
			}))
			add("cut in the answer", Unsure, CallUnsure, 1, onCall(func(s *server, w http.ResponseWriter, r *http.Request) {
				(*s.inner.Load()).ServeHTTP(cutter{w, true}, r)
			}))
			add("session forgotten", NotSent, Unreachable, 0, func(_ *testing.T, s *server, _ *caller) { s.beforeCall = s.restart })
		}
		add("slow", Unsure, CallUnsure, 1, func(_ *testing.T, s *server, _ *caller) { s.hold = make(chan struct{}) }).deadline = testutil.Scale(time.Second)
	}
	return append(list, outcomeCase{name: "a server that never answers", protocol: streamJSON, want: NotSent, kind: Unreachable, deadline: testutil.Scale(300 * time.Millisecond),
		fault: func(t *testing.T, s *server, c *caller) {
			var lc net.ListenConfig
			l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = l.Close() })
			url := "http://" + l.Addr().String()
			c.spec["url"] = url
			c.list(t, opening(url))
		}})
}

func TestOutcomeByPhase(t *testing.T) {
	cases := outcomeCases()
	require.Len(t, cases, 65)
	for _, tc := range cases {
		t.Run(string(tc.protocol)+" "+tc.name, func(t *testing.T) {
			t.Parallel()
			s := start(tc.protocol, tc.https)
			t.Cleanup(func() { s.CloseClientConnections(); s.Close() })
			c := newCaller(t, s.URL)
			if tc.protocol == legacySSE {
				c.spec["protocol"] = "SSE"
			}
			if tc.fault != nil {
				tc.fault(t, s, c)
			}
			req := request()
			if tc.deadline > 0 {
				req.Deadline = time.Now().Add(tc.deadline)
			}
			a := c.call(t, req)
			if s.hold != nil {
				close(s.hold)
			}
			require.Equal(t, tc.want, a.Outcome, c.log.String())
			require.Equal(t, tc.kind, a.Type)
			require.Eventually(t, func() bool { return s.ran.Load() == tc.ran }, testutil.Scale(5*time.Second), 5*time.Millisecond)
			require.LessOrEqual(t, s.posts.Load(), int32(1), "one call is one request")
			if tc.want == Answered {
				require.Equal(t, "did it", a.Text)
				require.Equal(t, credential, s.header.Load())
				require.JSONEq(t, `{"secret":"the-argument"}`, s.arguments.Load().(string))
			}
		})
	}
}

// TestWhatElseAServerAnswers has the answers that say nothing about the tool, and those that do.
func TestWhatElseAServerAnswers(t *testing.T) {
	result := func(body string) http.HandlerFunc { return reply(200, `{"jsonrpc":"2.0","id":%s,"result":`+body+`}`) }
	failure := func(status, code int) http.HandlerFunc {
		return reply(status, fmt.Sprintf(`{"jsonrpc":"2.0","id":%%s,"error":{"code":%d,"message":"no"}}`, code))
	}
	for name, tc := range map[string]struct {
		answer http.HandlerFunc
		want   Answer
	}{
		"the tool said no":           {result(`{"isError":true,"content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]}`), Answer{Outcome: Answered, IsError: true, Text: "a\nb"}},
		"invalid arguments":          {failure(200, -32602), Answer{Outcome: NotSent, Type: Refused}},
		"an unknown method":          {failure(200, -32601), Answer{Outcome: NotSent, Type: Refused}},
		"an internal error":          {failure(200, -32603), Answer{Outcome: Unsure, Type: CallUnsure}},
		"invalid arguments in a 409": {failure(409, -32602), Answer{Outcome: Unsure, Type: CallUnsure}},
		"405":                        {reply(405, ""), Answer{Outcome: NotSent, Type: Refused}},
		"409":                        {reply(409, ""), Answer{Outcome: Unsure, Type: CallUnsure}},
		"another request's answer":   {reply(200, `{"jsonrpc":"2.0","id":99,"result":{"content":[]}}`), Answer{Outcome: Unsure, Type: CallUnsure}},
		"over 1 MiB":                 {result(`{"content":[{"type":"text","text":"` + strings.Repeat("a", maxAnswer) + `"}]}`), Answer{Outcome: Unsure, Type: CallUnsure}},
		"a question back": {result(`{"resultType":"input_required","content":[],"inputRequests":{"a":{"method":"elicitation/create","params":{"message":"?","mode":"form"}}}}`),
			Answer{Outcome: Unsure, Type: CallUnsure}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newServer(t, streamJSON)
			s.onCall = tc.answer
			req := request()
			req.Deadline = time.Now().Add(testutil.Scale(2 * time.Second))
			a := newCaller(t, s.URL).call(t, req)
			a.Reason = ""
			require.Equal(t, tc.want, a)
			require.Equal(t, int32(1), s.posts.Load())
		})
	}
}

// A redirect of the session gets no call, and one of the call leaves it unsure.
func TestARedirectIsNotFollowed(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		elsewhere, s := newServer(t, streamJSON), newServer(t, streamJSON)
		redirect := func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, elsewhere.URL, status) }
		s.onCall = redirect
		require.Equal(t, Unsure, newCaller(t, s.URL).call(t, request()).Outcome)
		s.onOther = redirect
		require.Equal(t, NotSent, newCaller(t, s.URL).call(t, request()).Outcome)
		same := newServer(t, streamJSON)
		same.onOther = func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/other" {
				same.ran.Add(1)
			}
			http.Redirect(w, r, "/other", status)
		}
		require.Equal(t, NotSent, newCaller(t, same.URL).call(t, request()).Outcome)
		require.Zero(t, elsewhere.requests.Load()+same.ran.Load())
	}
}

// The numbers in the arguments and in the result keep every digit.
func TestNumbersKeepTheirDigits(t *testing.T) {
	s := newServer(t, streamSSE)
	c := newCaller(t, s.URL)
	req := request()
	req.Arguments = json.RawMessage(`{"id":9007199254740993}`)
	body, err := json.Marshal(req)
	require.NoError(t, err)
	r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, c.url+Path, bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer good")
	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(data), `"result":{"id":9007199254740993}`)
	require.JSONEq(t, `{"id":9007199254740993}`, s.arguments.Load().(string))
	require.Contains(t, s.arguments.Load(), "9007199254740993")
}
