package slackbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/gorilla/websocket"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/util/cache"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// slackMethods are the Web API methods that the package's code can call. It finds each call of a method
// of slack.Client that takes a context in the source, whatever holds the client, and makes it to a
// server that notes the path. The Socket Mode client opens its connection itself.
func slackMethods(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	names := map[string]bool{}
	methods := map[string]bool{"apps.connections.open": true}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		require.NoError(t, err)
		ast.Inspect(parsed, func(n ast.Node) bool {
			if call, ok := n.(*ast.SelectorExpr); ok {
				if strings.HasPrefix(call.Sel.Name, "PostWebhook") {
					methods["response_url"] = true
				} else if strings.HasSuffix(call.Sel.Name, "Context") {
					names[call.Sel.Name] = true
				}
			}
			return true
		})
	}
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = strings.TrimPrefix(r.URL.Path, "/")
		writeJSON(w, map[string]any{"ok": true})
	}))
	defer srv.Close()
	client := reflect.ValueOf(slack.New("xoxb-test", slack.OptionAPIURL(srv.URL+"/")))
	for name := range names {
		f := client.MethodByName(name)
		if !f.IsValid() {
			continue // Such as logger.WarnContext.
		}
		args := []reflect.Value{reflect.ValueOf(t.Context())}
		for i := 1; i < f.Type().NumIn() && (!f.Type().IsVariadic() || i < f.Type().NumIn()-1); i++ {
			if in := f.Type().In(i); in.Kind() == reflect.Pointer {
				// Some methods refuse an empty ID before they call Slack.
				arg := reflect.New(in.Elem())
				for _, field := range arg.Elem().Fields() {
					if field.Kind() == reflect.String && field.CanSet() {
						field.SetString("x")
					}
				}
				args = append(args, arg)
			} else {
				args = append(args, reflect.Zero(in))
			}
		}
		path = ""
		f.Call(args)
		require.NotEmpty(t, path, "%s calls Slack", name)
		methods[path] = true
	}
	return slices.Sorted(maps.Keys(methods))
}

// journey makes the bridge call each method of Slack. Each call of the worker has a trace, as in the binary.
func (e *traced) journey() {
	c := e.Chat()
	place := chat.Place{Service: service, Workspace: "T1", Channel: "C1"}
	place.Thread = e.slack.Add(fakeslack.Post{Channel: "C1", User: "UALICE", Text: "hunter2", Bot: fakeslack.Human})
	serve := func(call func(ctx context.Context)) {
		ctx, span := start(e.Context(), "chat serve")
		defer span.End()
		call(ctx)
	}
	message := place.Thread
	serve(func(ctx context.Context) {
		c.MessageAgent(ctx, chat.AgentMessageCall{Place: place, Person: "UALICE", Message: place.Thread, Text: "hunter2"})
	})
	serve(func(ctx context.Context) {
		answer := chat.Post{Key: "turn/1", Kind: engine.KindAgent, Answers: []string{place.Thread}, Parts: []chat.Part{lineOf("hunter3")}}
		if out := c.Post(ctx, chat.PostCall{Place: place, Post: answer}, nil); len(out.Messages) > 0 {
			message = out.Messages[0]
		}
	})
	serve(func(ctx context.Context) {
		c.Change(ctx, chat.ChangeCall{Place: place, Message: message, Post: card()})
	})
	serve(func(ctx context.Context) { c.Tell(ctx, chat.TellCall{Place: place, Person: "UALICE", Post: card()}) })
	serve(func(ctx context.Context) { c.Status(ctx, chat.StatusCall{Place: place, Text: "hunter"}) })
	serve(func(ctx context.Context) { c.Mark(ctx, chat.MarkCall{Place: place, Message: place.Thread, On: true}) })
	serve(func(ctx context.Context) { c.Mark(ctx, chat.MarkCall{Place: place, Message: place.Thread}) })
	serve(func(ctx context.Context) {
		c.ReadThread(ctx, chat.ReadCall{Place: chat.Place{Service: service, Workspace: "T1", Channel: "C1"}})
	})
	e.slack.Mu.Lock()
	e.slack.Scopes = append(slices.Clone(e.slack.Scopes), "code_channels:manage", "channels:read")
	e.slack.Mu.Unlock()
	serve(func(ctx context.Context) { c.OpenChannel(ctx, chat.OpenCall{Home: place, Run: "r1", Title: "hunter2"}) })
	whole := chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "C1"}
	serve(func(ctx context.Context) {
		c.ShowTab(ctx, chat.TabCall{Place: whole, Key: "plan", Name: "hunter2", Post: card()})
	})
	serve(func(ctx context.Context) {
		c.SetBar(ctx, chat.BarCall{Place: whole, Links: []chat.BarLink{{Label: "hunter2", URL: "https://example.com"}}})
	})
	e.command("runs", "UALICE")

	ctx, cancel := context.WithCancel(e.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.Bridge.Run(ctx, e.slack.client()) }()
	require.Eventually(e, func() bool { return e.has(connectSpan, "error") || e.has("slack missed messages") }, testutil.Scale(10*time.Second), time.Millisecond)
	cancel()
	<-done
	e.config.Connect = true
	e.slack.SetUser("UALICE", member("alice@example.com"))
	serve(func(ctx context.Context) {
		c.Tell(ctx, chat.TellCall{Place: place, Person: "UALICE", Post: card(), Unmapped: true})
	})
}

// has says whether a span has each of facts.
func (e *traced) has(facts ...string) bool {
	return slices.ContainsFunc(e.facts(), func(span []string) bool {
		return !slices.ContainsFunc(facts, func(fact string) bool { return !slices.Contains(span, fact) })
	})
}

// requireLogged wants a warning or an error in the trace of each failed span that is picks.
func (e *traced) requireLogged(is func(sdktrace.ReadOnlySpan) bool) {
	e.Helper()
	logged := map[string]bool{}
	for line := range strings.Lines(e.logs.String()) {
		var l struct{ Level, TraceID string }
		require.NoError(e, json.Unmarshal([]byte(line), &l), line)
		logged[l.TraceID] = logged[l.TraceID] || l.Level == "WARN" || l.Level == "ERROR"
	}
	failures := 0
	for _, span := range e.rec.Ended() {
		if span.Status().Code == codes.Error && is(span) {
			failures++
			require.True(e, logged[span.SpanContext().TraceID().String()], "no log line leads to the failed %s in %s", span.Name(), e.logs)
		}
	}
	require.Positive(e, failures)
}

func spanNamed(name string) func(sdktrace.ReadOnlySpan) bool {
	return func(span sdktrace.ReadOnlySpan) bool { return span.Name() == name }
}

func series(t *testing.T, name string, labels ...string) float64 {
	t.Helper()
	want := map[string]string{}
	for i := 0; i < len(labels); i += 2 {
		want[labels[i]] = labels[i+1]
	}
	return metricstest.Value(t, name, want)
}

// TestEverySlackCallShowsItsFailure breaks each method of Slack that the code can call, in each way that
// a call can fail, and wants a span with a cause and a count for it. A new call that journey doesn't
// make fails the test.
func TestEverySlackCallShowsItsFailure(t *testing.T) {
	well := newTraced(t)
	well.journey()
	methods := slackMethods(t)
	require.Equal(t, methods, slices.Sorted(maps.Keys(well.slack.Methods)), "the journey makes each call that the code has")

	says := func(status int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "/elsewhere/12345")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}
	for name, tc := range map[string]struct {
		answer         http.HandlerFunc
		outcome, error string
	}{
		"refused":            {says(200, `{"ok":false,"error":"not_in_channel"}`), "denied", "not_in_channel"},
		"an unknown refusal": {says(200, `{"ok":false,"error":"code 12345"}`), "refused", "other"},
		"rate limited":       {func(w http.ResponseWriter, _ *http.Request) { fakeslack.TooMany(w) }, "limited", "ratelimited"},
		"unavailable":        {says(503, "<html>"), "failed", "slack_503"},
		"an unknown status":  {says(799, ""), "failed", "other"},
		"redirected":         {says(302, ""), "failed", "slack_302"},
		"a web page":         {says(200, "<html>"), "failed", "bad_answer"},
		"an empty answer":    {says(200, ""), "failed", "bad_answer"},
		"no answer":          {func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, "failed", "connection"},
		"half an answer": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, `{"ok":tr`)
		}, "failed", "connection"},
		"a late answer": {func(_ http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}, "failed", "timeout"},
	} {
		for _, method := range methods {
			t.Run(name+"/"+method, func(t *testing.T) {
				e := newTraced(t)
				if tc.error == "timeout" {
					client, whole := e.slack.patience, webhook.Timeout
					e.slack.patience, webhook.Timeout = testutil.Scale(200*time.Millisecond), testutil.Scale(200*time.Millisecond)
					t.Cleanup(func() { e.slack.patience, webhook.Timeout = client, whole })
					e.Bridge.slack = e.slack.web()
				}
				e.slack.Broken = func(called string, w http.ResponseWriter, r *http.Request) bool {
					if called == method {
						tc.answer(w, r)
					}
					return called == method
				}
				want := []string{"method", method, "outcome", tc.outcome, "error", tc.error}
				// The end of the journey can cut a call off.
				rest := func() float64 {
					return series(t, "kw_slack_calls_total", "method", method) - series(t, "kw_slack_calls_total", "method", method, "error", "canceled")
				}
				counted, all := series(t, "kw_slack_calls_total", want...), rest()
				e.journey()
				counted = series(t, "kw_slack_calls_total", want...) - counted
				require.Positive(t, counted, "%q", want)
				require.InDelta(t, rest()-all, counted, 0, "%s counts nothing else", method)

				require.Zero(t, series(t, "kw_slack_calls_total", "method", "12345"), "a redirect's path is no method")
				switch method {
				case "apps.connections.open":
					// The client asks for a connection in a trace of its own.
					e.requireLogged(spanNamed(connectSpan))
				case "response_url":
					e.requireLogged(spanNamed("slack command reply"))
				default:
					e.requireLogged(func(span sdktrace.ReadOnlySpan) bool {
						return slices.Contains(span.Attributes(), attribute.String("url.full", e.slack.URL+"/api/"+method))
					})
				}
				span := []string{"POST", "error", "url.full=" + e.slack.URL + "/api/" + method}
				if method == "response_url" {
					span = []string{"slack command reply", "error"}
				}
				i := slices.IndexFunc(e.facts(), func(facts []string) bool {
					return !slices.ContainsFunc(span, func(fact string) bool { return !slices.Contains(facts, fact) })
				})
				require.GreaterOrEqual(t, i, 0, "no span %q in %q", span, e.facts())
				require.True(t, slices.ContainsFunc(e.facts()[i], func(fact string) bool {
					return strings.HasPrefix(fact, "error.type=") && fact != "error.type="
				}), "%q has no cause", e.facts()[i])
			})
		}
	}
}

// TestAnswersThatAreNotSlacks reads answers in pieces, as they come. The reader gets each whole, and
// whatever it says, the labels are ones that the bridge knows.
func TestAnswersThatAreNotSlacks(t *testing.T) {
	for name, tc := range map[string]struct {
		body, cause, outcome, error string
	}{
		"refused":           {`{"ok":false,"error":"channel_not_found"}`, "channel_not_found", "denied", "channel_not_found"},
		"refused, reversed": {`{"error":"missing_scope","needed":"chat:write","ok":false}`, "missing_scope", "denied", "missing_scope"},
		"an unknown code":   {`{"ok":false,"error":"zz_9"}`, "zz_9", "refused", "other"},
		"taken":             {`{"ok":true,"error":""}`, "", "ok", ""},
		"taken, and more":   {`{"ok":true} {`, "", "ok", ""},
		"other JSON":        {`{"message":"sign in"}`, "bad_answer", "failed", "bad_answer"},
		"no object":         {`[{"ok":true}]`, "bad_answer", "failed", "bad_answer"},
		"no JSON":           {"ok", "bad_answer", "failed", "bad_answer"},
		"a long page":       {strings.Repeat("<p>", maxRefusal), "bad_answer", "failed", "bad_answer"},
		"long":              {`{"ok":true,"messages":["` + strings.Repeat("x", 4*maxRefusal) + `"]}`, "", "ok", ""},
		"long, cut off":     {`{"ok":true,"messages":["` + strings.Repeat("x", 4*maxRefusal), "bad_answer", "failed", "bad_answer"},
		"a long refusal":    {`{"ok":false,"error":"invalid_blocks","needed":"` + strings.Repeat("x", 4*maxRefusal) + `"}`, "invalid_blocks", "refused", "invalid_blocks"},
	} {
		t.Run(name, func(t *testing.T) {
			var ends []error
			body := &answerBody{ReadCloser: io.NopCloser(iotest.HalfReader(strings.NewReader(tc.body))), end: func(err error) { ends = append(ends, err) }}
			got, err := io.ReadAll(body)
			require.NoError(t, err)
			require.Equal(t, tc.body, string(got))
			require.NoError(t, body.Close())
			require.Len(t, ends, 1)
			outcome, code := labelsOf(ends[0])
			require.Equal(t, []string{tc.outcome, tc.error}, []string{outcome, code})
			if ends[0] != nil {
				require.Equal(t, tc.cause, causeOf(ends[0]))
			}
		})
	}
	var end error
	unread := &answerBody{ReadCloser: io.NopCloser(strings.NewReader("")), end: func(err error) { end = err }}
	require.NoError(t, unread.Close())
	require.ErrorIs(t, end, errBadAnswer)
}

// TestTheInboxsCallsAreNotSlacks counts the calls to the inbox on their own, with why they failed.
func TestTheInboxsCallsAreNotSlacks(t *testing.T) {
	for name, tc := range map[string]struct {
		breaks         func(e *traced)
		outcome, error string
	}{
		"well":        {func(*traced) {}, "ok", ""},
		"unavailable": {func(e *traced) { e.status = func(*http.Request) int { return 503 } }, "failed", "inbox_503"},
		"no sign-in":  {func(e *traced) { e.status = func(*http.Request) int { return 401 } }, "refused", "inbox_401"},
		"no token":    {func(e *traced) { e.inbox.TokenFile += "-gone" }, "failed", "token_file"},
		"unreachable": {func(e *traced) { e.inbox.URL = "http://127.0.0.1:1" }, "failed", "connection"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTraced(t)
			tc.breaks(e)
			want := []string{"acting_for", "reader", "outcome", tc.outcome, "error", tc.error}
			_, err := e.Chat().self(t.Context())
			require.NoError(t, err)
			slacks := series(t, "kw_slack_calls_total")
			before := series(t, "kw_slack_inbox_calls_total", want...)
			e.runs.open(running("review"))
			e.Chat().ReadRun(t.Context(), chat.RunCall{Run: stubRun})
			require.InDelta(t, before+1, series(t, "kw_slack_inbox_calls_total", want...), 0)
			require.InDelta(t, slacks, series(t, "kw_slack_calls_total"), 0)
		})
	}
}

// TestARefusalOfAPersonIsNotTheReaders lets the inbox refuse what one person does, which says nothing about
// the bridge's own access.
func TestARefusalOfAPersonIsNotTheReaders(t *testing.T) {
	e, c, place := chatting(t)
	e.status = func(*http.Request) int { return http.StatusForbidden }
	refusals := func(actingFor string) float64 {
		return series(t, "kw_slack_inbox_calls_total", "acting_for", actingFor, "error", "inbox_403")
	}
	person, reader := refusals("person"), refusals("reader")
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: approve("One?")}, nil).Outcome)
	require.NoError(t, c.TakeClick(t.Context(), pressed(t, e.posted()[0], "UALICE", "Approve"), c))
	require.InDelta(t, person+2, refusals("person"), 0, "who she is, and the click")
	c.MessageAgent(t.Context(), chat.AgentMessageCall{Place: place, Person: "UALICE", Message: place.Thread, Text: "hi"})
	require.InDelta(t, person+3, refusals("person"), 0, "who wrote in the thread, so nothing sends the message")
	require.InDelta(t, reader, refusals("reader"), 0)
}

// TestTheSocketShowsItsFailures breaks the Socket Mode connection in each way, and wants a span with a
// cause, and a metric that says so.
func TestTheSocketShowsItsFailures(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	opens := func(url string) func(e *traced) {
		return func(e *traced) {
			e.slack.Broken = func(method string, w http.ResponseWriter, _ *http.Request) bool {
				if method == "apps.connections.open" {
					writeJSON(w, map[string]any{"ok": true, "url": url})
				}
				return method == "apps.connections.open"
			}
		}
	}
	for name, tc := range map[string]struct {
		breaks func(e *traced)
		cause  string
	}{
		"the token is refused":     {func(e *traced) { e.slack.OpenError = "invalid_auth" }, "error=invalid_auth"},
		"Slack fails":              {func(e *traced) { e.slack.OpenError = "internal_error" }, "error=internal_error"},
		"the socket is refused":    {opens("ws" + strings.TrimPrefix(gone.URL, "http")), ""},
		"something else answers":   {func(e *traced) { opens("ws" + strings.TrimPrefix(e.slack.URL, "http") + "/api/auth.test")(e) }, "error=bad_handshake"},
		"the answer has no socket": {opens(""), ""},
		"the socket's URL is bad":  {opens("wss://127.0.0.1:1/%zz?ticket=hunter"), "error=url.EscapeError"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTraced(t)
			tc.breaks(e)
			connected.Record(t.Context(), 1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- e.Bridge.Run(ctx, e.slack.client()) }()
			require.Eventually(t, func() bool { return e.has(connectSpan, "error") }, testutil.Scale(10*time.Second), time.Millisecond)
			require.InDelta(t, 0, series(t, "kw_slack_connected"), 0)
			require.False(t, e.has(connectSpan, "error="), "the span has a cause")
			require.True(t, tc.cause == "" || e.has(connectSpan, tc.cause), "%q", e.facts())
			cancel()
			require.Error(t, <-done)
			e.requireLogged(spanNamed(connectSpan))
			require.NotContains(t, e.logs.String()+fmt.Sprint(e.facts()), "hunter")
		})
	}

	t.Run("a connection", func(t *testing.T) {
		e := newTraced(t)
		is := func(want float64) {
			t.Helper()
			require.Eventually(t, func() bool { return series(t, "kw_slack_connected") == want }, testutil.Scale(10*time.Second), time.Millisecond)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- e.Bridge.Run(ctx, e.slack.client()) }()
		is(1)
		for _, garbage := range []string{`{"type":"hologram","payload":{"text":"hunter2"}}`, "hunter2"} {
			lost, spans := series(t, "kw_slack_gave_up_total", "kind", lostEvent), len(e.spans(envelopeSpan))
			e.slack.Mu.Lock()
			err := e.slack.Conn.WriteMessage(websocket.TextMessage, []byte(garbage))
			e.slack.Mu.Unlock()
			require.NoError(t, err)
			require.Eventually(t, func() bool { return len(e.spans(envelopeSpan)) == spans+1 && len(e.spans(giveUpSpan)) == spans+1 }, testutil.Scale(10*time.Second), time.Millisecond, garbage)
			require.InDelta(t, lost+1, series(t, "kw_slack_gave_up_total", "kind", lostEvent), 0)
		}
		require.InDelta(t, 1, series(t, "kw_slack_connected"), 0, "the connection goes on")

		opened := e.slack.Connects()
		e.slack.Send("disconnect", nil)
		require.Eventually(t, func() bool { return e.slack.Connects() == opened+1 }, testutil.Scale(10*time.Second), time.Millisecond)
		is(1)
		e.slack.Mu.Lock()
		e.slack.OpenError = "internal_error"
		e.slack.Mu.Unlock()
		e.slack.Send("disconnect", nil)
		is(0)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.NotContains(t, e.logs.String(), "hunter")
		e.requireLogged(spanNamed(envelopeSpan))
		require.True(t, e.has(disconnectSpan, "slack.reason=requested"), "%q", e.facts())
		require.False(t, e.has(disconnectSpan, "error"), "Slack asked for a new connection")
	})

	for reason, lose := range map[string]func(e *traced){
		"closed": func(e *traced) {
			_ = e.slack.Conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, ""), time.Now().Add(time.Second))
		},
		"connection": func(e *traced) {
			// A frame that no server may send.
			_, _ = e.slack.Conn.NetConn().Write([]byte{0xff, 0xff})
		},
		"ping_timeout": nil,
	} {
		t.Run("lost: "+reason, func(t *testing.T) {
			e := newTraced(t)
			sm := e.slack.client()
			if lose == nil {
				socketmode.OptionPingInterval(testutil.Scale(200 * time.Millisecond))(sm)
			}
			labels := []string{"method", "socket", "outcome", "failed", "error", reason}
			before := series(t, "kw_slack_calls_total", labels...)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- e.Bridge.Run(ctx, sm) }()
			require.Eventually(t, func() bool { return e.has(connectSpan) }, testutil.Scale(10*time.Second), time.Millisecond)
			if lose != nil {
				e.slack.Mu.Lock()
				lose(e)
				e.slack.Mu.Unlock()
			}
			require.Eventually(t, func() bool { return series(t, "kw_slack_calls_total", labels...) > before }, testutil.Scale(10*time.Second), time.Millisecond)
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			require.True(t, e.has(disconnectSpan, "error", "error="+reason, "slack.reason="+reason), "%q", e.facts())
			e.requireLogged(spanNamed(disconnectSpan))
		})
	}

	t.Run("an acknowledgement", func(t *testing.T) {
		e := newTraced(t)
		before := series(t, "kw_slack_calls_total", "method", "socket.ack", "outcome", "failed", "error", "connection")
		conn := connection{logger: e.logger}
		conn.trace(t.Context(), socketmode.Event{Type: socketmode.EventTypeErrorWriteFailed, Data: &socketmode.ErrorWriteFailed{Cause: io.ErrUnexpectedEOF}})
		require.True(t, e.has(envelopeSpan, "error", "slack.reason=write_error"), "%q", e.facts())
		e.requireLogged(spanNamed(envelopeSpan))
		require.InDelta(t, before+1, series(t, "kw_slack_calls_total", "method", "socket.ack", "outcome", "failed", "error", "connection"), 0)
	})
}

func (e *traced) spans(name string) [][]string {
	return slices.DeleteFunc(e.facts(), func(f []string) bool { return f[0] != name })
}

// TestWhatNobodySawIsCounted loses something in each way that no other try makes up for.
func TestWhatNobodySawIsCounted(t *testing.T) {
	for name, tc := range map[string]struct {
		do   func(e *traced)
		kind string
	}{
		"a message that the server refuses": {func(e *traced) {
			e.status = func(*http.Request) int { return http.StatusForbidden }
			ctx, cancel := context.WithCancel(e.Context())
			done := make(chan error, 1)
			go func() { done <- e.Bridge.Run(ctx, e.slack.client()) }()
			require.Eventually(e, e.slack.Connected, testutil.Scale(10*time.Second), time.Millisecond)
			e.slack.Send("events_api", map[string]any{"type": "event_callback", "team_id": "T1", "event": map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": "hunter2", "ts": "1700000000.000001"}})
			require.Eventually(e, func() bool { return strings.Contains(e.logs.String(), "gave up") }, testutil.Scale(10*time.Second), time.Millisecond)
			cancel()
			<-done
		}, lostEvent},
		"a private note": {func(e *traced) {
			e.refuse("chat.postEphemeral")
			e.Chat().tell(e.Context(), "C1", "", "UALICE", "hunter2")
		}, lostPrivate},
		"an answer to a command": {func(e *traced) {
			e.slack.Broken = func(_ string, w http.ResponseWriter, _ *http.Request) bool {
				w.WriteHeader(http.StatusNotFound)
				return true
			}
			e.command("runs", "UALICE")
		}, lostPrivate},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTraced(t)
			before := series(t, "kw_slack_gave_up_total", "kind", tc.kind)
			tc.do(e)
			require.InDelta(t, before+1, series(t, "kw_slack_gave_up_total", "kind", tc.kind), 0)
			require.True(t, e.has(giveUpSpan, "error", "slack.gave_up="+tc.kind), "%q", e.facts())
			require.Contains(t, e.logs.String(), `"slack.gave_up":"`+tc.kind+`"`)
			e.requireLogged(spanNamed(giveUpSpan))
			require.NotContains(t, e.logs.String(), "hunter")
		})
	}
}

// TestAPanicIsInTheTrace panics in a handler of a bridge whose spans wait for a batch. The span, and a log
// line with the stack that leads to it, get out before the panic ends the process.
func TestAPanicIsInTheTrace(t *testing.T) {
	e := newTraced(t)
	spans := tracetest.NewInMemoryExporter()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(e.rec), sdktrace.WithBatcher(spans)))
	require.PanicsWithValue(t, "a bug", func() {
		defer e.crashed(t.Context())
		panic("a bug")
	})
	require.Len(t, spans.GetSpans(), 1)
	require.Equal(t, "slack panic", spans.GetSpans()[0].Name)
	e.requireLogged(spanNamed("slack panic"))
	require.Contains(t, e.logs.String(), "TestAPanicIsInTheTrace")
}

// TestAPanicOfAnyGoroutineIsLogged panics in goroutines of the bridge, which ends the process, so each
// runs in a process of its own.
func TestAPanicOfAnyGoroutineIsLogged(t *testing.T) {
	const where = "KWORKFLOW_TEST_PANIC"
	switch os.Getenv(where) {
	case "handler":
		_, b, _, _ := newStub(t)
		b.logger = slog.New(slog.NewTextHandler(os.Stdout, nil))
		b.inbox = nil
		b.dispatch(t.Context(), delivery{data: slack.SlashCommand{TeamID: "T1", UserID: "UALICE", Text: "runs"}, reply: func(bool) {}})
		select {}
	case "connect":
		_, b, fs, _ := newStub(t)
		b.logger = slog.New(slog.NewTextHandler(os.Stdout, nil))
		b.config.Connect = true
		b.tried = cache.NewLRUExpireCache(1)
		b.inbox = nil
		fs.SetUser("UALICE", member("alice@example.com"))
		b.connect(t.Context(), "T1", "UALICE")
		select {}
	case "loop":
		_, b, fs, _ := newStub(t)
		b.logger = slog.New(slog.NewTextHandler(os.Stdout, nil))
		b.inbox = nil
		_ = b.Run(t.Context(), fs.client())
	}
	for _, place := range []string{"handler", "connect", "loop"} {
		t.Run(place, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()[:strings.Index(t.Name(), "/")]+"$", "-test.timeout=1m")
			cmd.Env = append(os.Environ(), where+"="+place)
			out, err := cmd.CombinedOutput()
			require.Error(t, err)
			require.Contains(t, string(out), "level=ERROR msg=panic")
		})
	}
}

// TestABridgeSaysThatItWorks finds the series that the alerts watch, from the start.
func TestABridgeSaysThatItWorks(t *testing.T) {
	e := newTraced(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.Bridge.Run(ctx, e.slack.client()) }()
	require.Eventually(t, func() bool { return series(t, "kw_slack_connected") == 1 }, testutil.Scale(10*time.Second), time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	var kinds []string
	for _, f := range families {
		if f.GetName() == "kw_slack_gave_up_total" {
			for _, m := range f.GetMetric() {
				kinds = append(kinds, m.GetLabel()[0].GetValue())
			}
		}
	}
	require.ElementsMatch(t, []string{lostEvent, lostPrivate}, kinds)
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestARefusalIsLoggedWithoutItsText(t *testing.T) {
	e, c, place := chatting(t)
	refuse := true
	e.Bridge.slack = slack.New("xoxb-test", slack.OptionAPIURL(e.slack.URL+"/api/"), slack.OptionHTTPClient(&http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/api/chat.postMessage" && refuse {
			refuse = false
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"ok":false,"error":"invalid_blocks","errors":["unsupported type: hunter2 [json-pointer:/0/type]"],
				"response_metadata":{"messages":["[ERROR] unsupported type: hunter2 [json-pointer:/0/type]","[ERROR] must be more than 0 characters [json-pointer:/1/elements/0/text/text]"]}}`))}, nil
		}
		return http.DefaultTransport.RoundTrip(r)
	})}))
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: chat.Post{Key: "news/1", Run: stubRun, Parts: []chat.Part{lineOf("hunter2")}}}, nil).Outcome)
	require.Len(t, e.posted(), 1)
	require.Contains(t, e.logs.String(), `"run":"`+stubRun)
	require.Contains(t, e.logs.String(), "invalid_blocks at /0/type, /1/elements/0/text/text")
	require.NotContains(t, e.logs.String(), "hunter2")
}
