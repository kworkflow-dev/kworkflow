package slackbridge

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestAClickIsOneTrace wires tracing as the binary does, with spans kept in memory, and
// follows one click from the bridge's span through its inbox call into the inbox's server
// span.
func TestAClickIsOneTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(tp); otel.SetTextMapPropagator(prop) })

	s, b, fs, _ := newStub(t)
	target, err := url.Parse(b.inbox.URL)
	require.NoError(t, err)
	srv := httptest.NewServer(otelhttp.NewHandler(httputil.NewSingleHostReverseProxy(target), "server"))
	t.Cleanup(srv.Close)
	b.inbox.URL, b.inbox.HTTP = srv.URL, &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)}
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: "2020-01-01 00:00:00Z"}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	b.pollOnce(t.Context())
	clickApprove(t, b, fs, "One?")

	// The inbox's handler ends its span after the bridge has the answer.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		spans := rec.Ended()
		byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}
		for _, span := range spans {
			byID[span.SpanContext().SpanID()] = span
		}
		var chains [][]string
		for _, span := range spans {
			if span.SpanKind() != trace.SpanKindServer {
				continue
			}
			var chain []string
			for at, ok := span, true; ok; at, ok = byID[at.Parent().SpanID()] {
				chain = append([]string{at.Name() + "/" + at.SpanKind().String()}, chain...)
			}
			chains = append(chains, chain)
		}
		has := func(chain ...string) bool {
			return slices.ContainsFunc(chains, func(c []string) bool { return slices.Equal(c, chain) })
		}
		assert.True(c, has("slack interaction/internal", "POST/client", "POST/server"), "the click's trace: %q", chains)
		assert.True(c, has("slack poll/internal", "GET/client", "GET/server"), "the poll's trace: %q", chains)
	}, testutil.Scale(5*time.Second), 10*time.Millisecond)
}

// TestCommandSpansHideTheResponseURL wires tracing and the clients as the binary does, and
// answers /kw. No span holds the response URL, which is a credential.
func TestCommandSpansHideTheResponseURL(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })

	_, b, fs, _ := newStub(t)
	b.slack = slack.New("xoxb-test", slack.OptionAPIURL(fs.server.URL+"/api/"), slack.OptionHTTPClient(HTTPClient(time.Minute)))
	b.inbox.HTTP = HTTPClient(time.Minute)
	var cmd slack.SlashCommand
	cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command = "T1", "UALICE", "runs", "/kw"
	cmd.ResponseURL = fs.server.URL + "/response?secret=hook-secret"
	b.HandleCommand(t.Context(), cmd)
	require.Len(t, fs.commandReplies(), 1)

	spans := rec.Ended()
	require.NotEmpty(t, spans)
	for _, span := range spans {
		attrs := fmt.Sprint(span.Attributes())
		require.NotContains(t, attrs, "hook-secret", "span %s", span.Name())
	}
}

// TestARestartShowsInTheTrace restarts the bridge while a run waits on a task. The new
// bridge's first poll has a scan span that found the thread, and a span that reused it.
func TestARestartShowsInTheTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(tp) })

	s, old, fs, _ := newStub(t)
	s.update(func() {
		s.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		s.details[stubRun] = running("review", approval("task/1", "One?"))
	})
	old.pollOnce(t.Context())
	thread := bridgeThreads(fs)[0].ts
	restart(old).pollOnce(t.Context())

	spans := map[string]sdktrace.ReadOnlySpan{}
	var poll trace.SpanID
	for _, span := range rec.Ended() {
		spans[span.Name()] = span
		if span.Name() == "slack poll" {
			poll = span.SpanContext().SpanID()
		}
	}
	for name, want := range map[string][]attribute.KeyValue{
		"slack scan": {attribute.String("slack.channel", "C1"), attribute.Int("slack.threads_found", 1)},
		"slack reuse thread": {attribute.String("kworkflow.run", stubRun), attribute.String("slack.channel", "C1"),
			attribute.String("slack.thread", thread), attribute.Int("slack.posts", 3)},
	} {
		span, ok := spans[name]
		require.True(t, ok, "no %s span", name)
		require.Equal(t, poll, span.Parent().SpanID(), "%s is under the last poll", name)
		require.Subset(t, span.Attributes(), want, name)
	}
}

// traced is a bridge whose clients trace as the binary's do, with the spans kept in memory.
type traced struct {
	*testing.T
	*Bridge
	rec   *tracetest.SpanRecorder
	runs  *stubInbox
	talks *stubTalks
	slack *fakeSlack
	logs  *bytes.Buffer
	// status answers an inbox call in place of the stubs, unless it returns 0.
	status func(r *http.Request) int
}

const oldStartedRun = "run/team-a/w/9"

func newTraced(t *testing.T) *traced {
	rec := tracetest.NewSpanRecorder()
	tp, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(tp); otel.SetTextMapPropagator(prop) })
	talks, runs, b, fs, logs := newTalkStub(t)
	e := &traced{T: t, Bridge: b, rec: rec, runs: runs, talks: talks, slack: fs, logs: logs, status: func(*http.Request) int { return 0 }}
	wrapInbox(t, b, func(r *http.Request) int { return e.status(r) })
	b.inbox.HTTP = HTTPClient(time.Minute)
	b.slack = slack.New("xoxb-hunter", slack.OptionAPIURL(fs.server.URL+"/api/"), slack.OptionHTTPClient(HTTPClient(time.Minute)))
	b.statuses.slack = b.slack
	b.relisted = nil
	return e
}

// refuse makes Slack answer each call to method with ok:false.
func (e *traced) refuse(methods ...string) {
	e.slack.mu.Lock()
	defer e.slack.mu.Unlock()
	e.slack.fail = func(p post) bool { return slices.Contains(methods, p.method) }
}

// waiting opens the thread of a run that waits on an approval, and returns the thread's
// timestamp.
func (e *traced) waiting() string {
	task := approval("task/1", "hunter title")
	task.Tools = []kagent.Tool{{Name: "shell", Args: map[string]any{"command": "hunter argument"}}}
	e.runs.update(func() {
		e.runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
		e.runs.details[stubRun] = running("review", task)
	})
	e.pollOnce(e.Context())
	return bridgeThreads(e.slack)[0].ts
}

func (e *traced) command(text, user string) {
	var cmd slack.SlashCommand
	cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command, cmd.ChannelID = "T1", user, text, "/kw", "C1"
	cmd.ResponseURL = e.slack.server.URL + "/response?secret=hunter"
	e.HandleCommand(e.Context(), cmd)
}

// facts are a span's name, status and attributes, and its parent's name.
func (e *traced) facts() [][]string {
	spans := e.rec.Ended()
	names := map[trace.SpanID]string{}
	for _, span := range spans {
		names[span.SpanContext().SpanID()] = span.Name()
	}
	var all [][]string
	for _, span := range spans {
		facts := []string{span.Name(), "in " + names[span.Parent().SpanID()]}
		if span.Status().Code == codes.Error {
			facts = append(facts, "error", "error="+span.Status().Description)
		}
		for _, a := range span.Attributes() {
			facts = append(facts, string(a.Key)+"="+a.Value.String())
		}
		all = append(all, facts)
	}
	return all
}

// TestEveryPathIsTracedWithoutItsText takes each path through the bridge that acts, refuses,
// drops or gives up, and wants a span that says so. After each path, no span or log holds a message,
// a title, an argument, a token or a response URL, no span holds a person, each Web API call is a span
// under one of the bridge's own, and each event, click and command says how it ended.
func TestEveryPathIsTracedWithoutItsText(t *testing.T) {
	inboxSays := func(status int) func(*http.Request) int {
		return func(r *http.Request) int {
			if r.Method == http.MethodPost || r.URL.Path == "/v1/runs" {
				return status
			}
			return 0
		}
	}
	click := func(e *traced) { clickApprove(e.T, e.Bridge, e.slack, "hunter title") }
	socket := func(e *traced, f func(sm *socketmode.Client)) error {
		ctx, cancel := context.WithCancel(e.Context())
		sm := socketmode.New(slack.New("xoxb-hunter", slack.OptionAppLevelToken("xapp-hunter"), slack.OptionAPIURL(e.slack.server.URL+"/api/"), slack.OptionHTTPClient(HTTPClient(time.Minute))))
		done := make(chan error, 1)
		go func() { done <- e.Bridge.Run(ctx, sm) }()
		if f == nil {
			defer cancel()
			return <-done
		}
		require.Eventually(e, e.slack.connected, testutil.Scale(10*time.Second), time.Millisecond)
		f(sm)
		cancel()
		return <-done
	}
	ended := func(e *traced, name string, n int) {
		require.Eventually(e, func() bool {
			return len(slices.DeleteFunc(e.facts(), func(f []string) bool { return f[0] != name })) >= n
		}, testutil.Scale(10*time.Second), time.Millisecond, name)
	}

	for name, tc := range map[string]struct {
		do func(e *traced)
		// want holds the facts of spans the path makes.
		want [][]string
	}{
		"a run's thread and task": {
			do: func(e *traced) { e.waiting() },
			want: [][]string{
				{"slack scan", "in slack poll", "slack.channel=C1"},
				{"slack post", "in slack poll", "kworkflow.run=" + stubRun, "slack.channel=C1", "slack.post=open"},
				{"slack post", "in slack poll", "kworkflow.run=" + stubRun, "kworkflow.task=task/1", "slack.post=task/task/1"},
			},
		},
		"Slack refuses a thread": {
			do: func(e *traced) {
				e.refuse("chat.postMessage")
				e.runs.update(func() {
					e.runs.list = []inbox.RunItem{{ID: stubRun, Status: engine.ExecutionRunning, Start: oldStart}}
					e.runs.details[stubRun] = running("review")
				})
				e.pollOnce(e.Context())
			},
			want: [][]string{
				{"slack post", "in slack poll", "error=internal_error", "kworkflow.run=" + stubRun, "slack.post=open"},
				{"POST", "in slack post", "error=internal_error", "error.type=internal_error"},
			},
		},
		"Slack refuses a run's end until the bridge gives up": {
			do: func(e *traced) {
				e.waiting()
				e.refuse("chat.postMessage")
				e.runs.update(func() { e.runs.details[stubRun] = closedAt(time.Now()) })
				for range maxCloseTries {
					e.pollOnce(e.Context())
				}
			},
			want: append(slices.Repeat([][]string{{"slack post", "error", "slack.post=closed"}}, maxCloseTries),
				[]string{"slack give up", "in slack poll", "error=internal_error", "kworkflow.run=" + stubRun, "slack.post=closed"}),
		},
		"the bridge drops a note on a task": {
			do: func(e *traced) {
				e.waiting()
				e.refuse("chat.update", "chat.postMessage")
				click(e)
				e.runs.update(func() { e.runs.list, e.runs.details = nil, nil })
				for range maxMisses {
					e.pollOnce(e.Context())
				}
			},
			want: [][]string{
				{"slack update", "in slack interaction", "error=internal_error", "kworkflow.task=task/1", "slack.post=answer/task/1"},
				{"slack post", "in slack poll", "error=internal_error", "kworkflow.task=task/1", "slack.post=answer/task/1"},
				{"slack poll", "error=inbox_404"},
				{"slack give up", "in slack poll", "error=inbox_404", "kworkflow.run=" + stubRun},
				{"slack give up", "in slack poll", "error=note_not_posted", "kworkflow.run=" + stubRun, "kworkflow.task=task/1"},
			},
		},
		"the inbox lists no runs": {
			do:   func(e *traced) { e.status = inboxSays(503); e.pollOnce(e.Context()) },
			want: [][]string{{"slack poll", "error=inbox_503"}, {"GET", "in slack poll", "error"}},
		},
		"Slack refuses the history": {
			do: func(e *traced) {
				e.refuse("conversations.history")
				e.runs.list = []inbox.RunItem{{ID: stubRun}}
				e.pollOnce(e.Context())
			},
			want: [][]string{{"slack scan", "error=internal_error", "slack.channel=C1"}},
		},
		"a reply to a run": {
			do: func(e *traced) {
				root := e.waiting()
				e.status = func(r *http.Request) int {
					if r.Method == http.MethodPost {
						return 200
					}
					return 0
				}
				write(e.T, e.Bridge, e.slack, "C1", root, "UALICE", "hunter2")
			},
			want: [][]string{{"slack event", "kworkflow.run=" + stubRun, "slack.outcome=accepted", "slack.channel=C1"}},
		},
		"the run refuses a reply": {
			do: func(e *traced) {
				root := e.waiting()
				e.status = inboxSays(403)
				write(e.T, e.Bridge, e.slack, "C1", root, "UALICE", "hunter2")
			},
			want: [][]string{{"slack event", "kworkflow.run=" + stubRun, "slack.outcome=refused", "slack.reason=inbox_403"}},
		},
		"the inbox fails on a reply": {
			do: func(e *traced) {
				root := e.waiting()
				e.status = inboxSays(503)
				write(e.T, e.Bridge, e.slack, "C1", root, "UALICE", "hunter2")
			},
			want: [][]string{{"slack event", "error=inbox_503", "slack.outcome=unconfirmed", "slack.reason=inbox_503"}},
		},
		"Slack refuses to tell a stranger": {
			do: func(e *traced) {
				root := e.waiting()
				e.refuse("chat.postEphemeral")
				write(e.T, e.Bridge, e.slack, "C1", root, "UEVE", "hunter2")
			},
			want: [][]string{
				{"slack event", "error=internal_error", "slack.outcome=unmapped"},
				{"POST", "in slack event", "error=internal_error"},
			},
		},
		"the bridge's words": {
			do: func(e *traced) {
				root := e.waiting()
				write(e.T, e.Bridge, e.slack, "C1", root, "UALICE", "stop")
				write(e.T, e.Bridge, e.slack, "C1", root, "UALICE", "status")
				e.runs.update(func() { e.runs.details = nil })
				write(e.T, e.Bridge, e.slack, "C1", root, "UALICE", "status")
			},
			want: [][]string{
				{"slack event", "kworkflow.run=" + stubRun, "slack.outcome=accepted", "slack.reason=asked_to_confirm"},
				{"slack event", "kworkflow.run=" + stubRun, "slack.outcome=accepted"},
				{"slack event", "error=inbox_404", "slack.outcome=failed", "slack.reason=inbox_404"},
			},
		},
		"a click on Stop": {
			do: func(e *traced) { e.waiting(); clickStop(e.T, e.Bridge, bridgeThreads(e.slack)[0], "UALICE") },
			want: [][]string{
				{"slack interaction", "kworkflow.run=" + stubRun, "slack.outcome=accepted"},
				{"POST", "in slack interaction"},
			},
		},
		"a reply that no bridge got": {
			do: func(e *traced) {
				root := e.waiting()
				e.slack.add(post{channel: "C1", thread: root, user: "UALICE", text: "hunter2", bot: human})
				again := restart(e.Bridge)
				again.pollOnce(e.Context())
				again.pollOnce(e.Context())
			},
			want: [][]string{{"slack missed reply", "in slack poll", "kworkflow.run=" + stubRun, "slack.outcome=accepted"}},
		},
		"Slack refuses an answer after the run's end": {
			do: func(e *traced) {
				root := e.waiting()
				e.runs.update(func() { e.runs.details[stubRun] = closedAt(time.Now()) })
				e.pollOnce(e.Context())
				write(e.T, e.Bridge, e.slack, "C1", root, "UALICE", "hunter2")
				e.refuse("chat.postMessage")
				for range maxCloseTries {
					e.pollOnce(e.Context())
				}
			},
			want: [][]string{
				{"slack event", "slack.outcome=refused", "slack.reason=inbox_409"},
				{"slack give up", "in slack poll", "error=internal_error", "kworkflow.run=" + stubRun},
			},
		},
		"a reply from a stranger": {
			do:   func(e *traced) { write(e.T, e.Bridge, e.slack, "C1", e.waiting(), "UEVE", "hunter2") },
			want: [][]string{{"slack event", "kworkflow.run=" + stubRun, "slack.outcome=unmapped"}},
		},
		"a file with no text": {
			do:   func(e *traced) { write(e.T, e.Bridge, e.slack, "C1", e.waiting(), "UALICE", "") },
			want: [][]string{{"slack event", "slack.outcome=refused", "slack.reason=no_text"}},
		},
		"events for nobody": {
			do: func(e *traced) {
				e.HandleEvent(e.Context(), event(e.T, map[string]any{"type": "message", "channel": "C1", "bot_id": "B1", "text": "hunter2", "ts": "1.1"}))
				e.HandleEvent(e.Context(), event(e.T, map[string]any{"type": "app_mention", "channel": "C1", "user": "UALICE", "text": "hunter2", "ts": "1.1"}))
				write(e.T, e.Bridge, e.slack, "C1", "", "UALICE", "hunter2")
				write(e.T, e.Bridge, e.slack, "C9", "", "UALICE", "hunter2")
			},
			want: [][]string{
				{"slack event", "slack.outcome=ignored", "slack.reason=not_a_persons_message", "slack.message=1.1"},
				{"slack event", "slack.outcome=ignored", "slack.reason=not_a_message"},
				{"slack event", "slack.outcome=ignored", "slack.reason=not_mentioned"},
				{"slack event", "slack.outcome=ignored", "slack.reason=no_agent"},
			},
		},
		"replies that don't mention the bot": {
			do: func(e *traced) {
				root := write(e.T, e.Bridge, e.slack, "C1", "", "UALICE", mention+"hunter2")
				write(e.T, e.Bridge, e.slack, "C1", root, "UBOB", "hunter3")
				write(e.T, e.Bridge, e.slack, "C1", root, "UBOB", "<@UALICE> hunter3")
				write(e.T, e.Bridge, e.slack, "C1", root, "UEVE", "hunter3")
				lunch := write(e.T, e.Bridge, e.slack, "C1", "", "UALICE", "hunter2")
				gone := write(e.T, e.Bridge, e.slack, "C1", "", "UALICE", "hunter2")
				unread := write(e.T, e.Bridge, e.slack, "C1", "", "UALICE", "hunter2")
				write(e.T, e.Bridge, e.slack, "C1", lunch, "UBOB", "hunter3")
				e.slack.add(post{channel: "C1", thread: gone, user: "UBOB", text: "hunter3", bot: human})
				e.slack.remove(gone)
				write(e.T, e.Bridge, e.slack, "C1", gone, "UBOB", "hunter3")
				e.refuse("conversations.replies")
				write(e.T, e.Bridge, e.slack, "C1", unread, "UBOB", "hunter3")
				e.slack.limited = func(p post) bool { return p.method == "conversations.replies" }
				write(e.T, e.Bridge, e.slack, "C1", unread, "UBOB", "hunter3")
				write(e.T, e.Bridge, e.slack, "C1", unread, "UBOB", "hunter3")
			},
			want: [][]string{
				{"slack event", "slack.outcome=accepted", "kworkflow.turn=2"},
				{"slack event", "slack.outcome=ignored", "slack.reason=mentions_others"},
				{"slack event", "slack.outcome=ignored", "slack.reason=unmapped_sender"},
				{"slack event", "slack.outcome=ignored", "slack.reason=not_mentioned"},
				{"slack event", "slack.outcome=ignored", "slack.reason=not_mentioned"},
				{"slack event", "slack.outcome=ignored", "slack.reason=not_mentioned"},
				{"slack event", "slack.outcome=ignored", "slack.reason=not_mentioned"},
				{"slack event", "slack.outcome=ignored", "slack.reason=no_first_message"},
				{"slack event", "error=internal_error", "slack.outcome=failed", "slack.reason=internal_error"},
				{"slack event", "error=ratelimited", "slack.outcome=failed", "slack.reason=ratelimited"},
				{"slack event", "error=ratelimited", "slack.outcome=failed", "slack.reason=ratelimited"},
			},
		},
		"Slack doesn't name the bot": {
			do: func(e *traced) {
				down := httptest.NewServer(http.NotFoundHandler())
				e.Cleanup(down.Close)
				e.Bridge.slack = slack.New("xoxb-hunter", slack.OptionAPIURL(down.URL+"/api/"), slack.OptionHTTPClient(HTTPClient(time.Minute)))
				write(e.T, e.Bridge, e.slack, "D1", "", "UALICE", "hunter2")
			},
			want: [][]string{{"slack event", "error=slack_404", "slack.outcome=failed"}},
		},
		"a message to an agent and its reply": {
			do: func(e *traced) {
				write(e.T, e.Bridge, e.slack, "D1", "", "UALICE", "hunter2")
				e.talks.end(says("hunter3"))
				settle(e.T, e.Bridge)
			},
			want: [][]string{
				{"slack event", "slack.outcome=accepted", "kworkflow.turn=1", "kworkflow.agent.name=helper"},
				{"slack reply", "in slack event", "slack.outcome=replied"},
				{"slack post", "in slack reply", "slack.channel=D1"},
			},
		},
		"a failed turn": {
			do: func(e *traced) {
				write(e.T, e.Bridge, e.slack, "D1", "", "UALICE", "hunter2")
				e.talks.end(func(turn *engine.Turn) {
					turn.State, turn.ErrorType, turn.Error = engine.TurnFailed, engine.ErrAgentFailed, "hunter3"
				})
				settle(e.T, e.Bridge)
			},
			want: [][]string{{"slack reply", "slack.outcome=failed_turn", "slack.reason=" + engine.ErrAgentFailed}},
		},
		"the inbox refuses a message to an agent": {
			do: func(e *traced) {
				e.status = inboxSays(403)
				write(e.T, e.Bridge, e.slack, "D1", "", "UALICE", "hunter2")
			},
			want: [][]string{{"slack event", "slack.outcome=refused", "slack.reason=inbox_403", "kworkflow.agent.name=helper"}},
		},
		"a message to an agent in several tries": {
			do: func(e *traced) {
				e.status = inboxSays(503)
				write(e.T, e.Bridge, e.slack, "D1", "", "UALICE", "hunter2")
			},
			want: append(slices.Repeat([][]string{{"POST", "in slack event", "error", "http.response.status_code=503"}}, sendTries),
				[]string{"slack event", "error=inbox_503", "slack.outcome=unconfirmed"}),
		},
		"a message to an agent from a stranger or in a run's thread": {
			do: func(e *traced) {
				root := e.waiting()
				write(e.T, e.Bridge, e.slack, "D1", "", "UEVE", "hunter2")
				next := restart(e.Bridge)
				write(e.T, next, e.slack, "C1", root, "UALICE", mention+"hunter2")
			},
			want: [][]string{
				{"slack event", "slack.outcome=unmapped", "slack.channel=D1"},
				{"slack event", "slack.outcome=refused", "slack.reason=thread_of_a_run"},
			},
		},
		"Slack refuses a reply until the bridge gives up": {
			do: func(e *traced) {
				write(e.T, e.Bridge, e.slack, "D1", "", "UALICE", "hunter2")
				e.talks.end(says("hunter3"))
				e.refuse("chat.postMessage")
				for _, talk := range e.Bridge.talks {
					talk.fails = maxTalkFails - 2
				}
				settle(e.T, e.Bridge)
			},
			want: [][]string{
				{"slack reply", "in slack event", "error=internal_error"},
				{"slack retry", "in slack conversations", "error=internal_error", "slack.channel=D1", "slack.try=63"},
				{"slack give up", "in slack conversations", "error=internal_error", "slack.try=64"},
				{"slack give up", "in slack event", "error=internal_error", "slack.try=64"},
			},
		},
		"a restart finds a conversation nobody may read": {
			do: func(e *traced) {
				write(e.T, e.Bridge, e.slack, "D1", "", "UBOB", "hunter2")
				delete(e.config.People, "slack:T1/UBOB")
				restart(e.Bridge).followOnce(e.Context())
			},
			want: [][]string{{"slack give up", "in slack conversations", "error=unmapped_sender", "slack.channel=D1", "kworkflow.agent.name=helper"}},
		},
		"nobody may list conversations": {
			do: func(e *traced) {
				e.status = func(*http.Request) int { return 403 }
				restart(e.Bridge).followOnce(e.Context())
			},
			want: [][]string{{"slack conversations", "error=inbox_403"}},
		},
		"a message waits for the one before it": {
			do: func(e *traced) {
				in := func(ts string) func() {
					return e.takeEvent(e.Context(), event(e.T, map[string]any{"type": "message", "channel": "C9", "user": "UALICE", "text": "hunter2", "thread_ts": "1.0", "ts": ts}))
				}
				first, second := in("1.1"), in("1.2")
				var wg sync.WaitGroup
				wg.Go(second)
				first()
				wg.Wait()
			},
			want: [][]string{{"slack wait", "in slack event"}, {"slack event", "slack.message=1.2", "slack.thread=1.0"}},
		},
		"a click, and a second one": {
			do: func(e *traced) { e.waiting(); click(e); click(e) },
			want: [][]string{
				{"slack interaction", "slack.outcome=accepted", "kworkflow.run=" + stubRun, "kworkflow.task=task/1", "slack.channel=C1"},
				{"slack update", "in slack interaction", "slack.post=answer/task/1", "kworkflow.task=task/1", "kworkflow.run=" + stubRun, "slack.channel=C1"},
				{"slack interaction", "slack.outcome=ignored", "slack.reason=already_decided"},
			},
		},
		"the inbox refuses a click": {
			do:   func(e *traced) { e.waiting(); e.status = inboxSays(409); click(e) },
			want: [][]string{{"slack interaction", "slack.outcome=refused", "slack.reason=inbox_409", "kworkflow.task=task/1"}},
		},
		"the inbox fails on a click": {
			do:   func(e *traced) { e.waiting(); e.status = inboxSays(500); click(e) },
			want: [][]string{{"slack interaction", "error=inbox_500", "slack.outcome=unconfirmed", "kworkflow.task=task/1"}},
		},
		"clicks that answer nothing": {
			do: func(e *traced) {
				var cb slack.InteractionCallback
				e.HandleInteraction(e.Context(), cb)
				cb.Type, cb.Container.ChannelID = slack.InteractionTypeBlockActions, "C1"
				cb.ActionCallback.BlockActions = []*slack.BlockAction{{Value: "hunter"}}
				e.HandleInteraction(e.Context(), cb)
				cb.Team.ID, cb.User.ID = "T1", "UALICE"
				e.HandleInteraction(e.Context(), cb)
			},
			want: [][]string{
				{"slack interaction", "slack.outcome=ignored", "slack.reason=not_a_button"},
				{"slack interaction", "slack.outcome=unmapped"},
				{"slack interaction", "slack.outcome=ignored", "slack.reason=no_answer_in_button"},
			},
		},
		"commands": {
			do: func(e *traced) {
				e.command("runs", "UALICE")
				e.command("runs", "UEVE")
				e.command("hunter", "UALICE")
				e.command("start hunter", "UALICE")
				e.command("start team-a/w {hunter", "UALICE")
				e.status = inboxSays(403)
				e.command(`start team-a/w {"issue": "hunter"}`, "UALICE")
				e.status = inboxSays(503)
				e.command("runs", "UALICE")
			},
			want: append(slices.Repeat([][]string{{"slack command reply", "in slack command"}}, 7),
				[]string{"slack command", "slack.outcome=accepted", "slack.command=runs", "slack.channel=C1"},
				[]string{"slack command", "slack.outcome=unmapped"},
				[]string{"slack command", "slack.outcome=refused", "slack.reason=usage"},
				[]string{"slack command", "slack.outcome=refused", "slack.reason=usage", "slack.command=start"},
				[]string{"slack command", "slack.outcome=refused", "slack.reason=invalid_input"},
				[]string{"slack command", "slack.outcome=refused", "slack.reason=inbox_403"},
				[]string{"slack command", "error=inbox_503", "slack.outcome=unconfirmed", "slack.command=runs"}),
		},
		"a command starts a run": {
			do: func(e *traced) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					writeJSON(w, map[string]string{"id": oldStartedRun})
				}))
				e.Cleanup(srv.Close)
				e.inbox.URL = srv.URL
				e.command(`start team-a/w {"issue": "hunter"}`, "UALICE")
			},
			want: [][]string{{"slack command", "slack.outcome=accepted", "kworkflow.run=" + oldStartedRun, "slack.command=start"}},
		},
		"Slack takes no answer to a command": {
			do: func(e *traced) {
				var cmd slack.SlashCommand
				cmd.ResponseURL = "http://127.0.0.1:0/hunter"
				e.HandleCommand(e.Context(), cmd)
				cmd.ResponseURL = e.slack.server.URL + "/hunter"
				e.HandleCommand(e.Context(), cmd)
			},
			want: [][]string{
				{"slack command reply", "in slack command", "error"},
				{"slack command reply", "in slack command", "error=slack_404"},
				{"slack command", "error=slack_404"},
			},
		},
		"Slack refuses the app token": {
			do: func(e *traced) {
				e.slack.openError = "invalid_auth"
				require.ErrorContains(e, socket(e, nil), "invalid_auth")
			},
			want: [][]string{{"slack connect", "error=invalid_auth"}, {"POST", "error=invalid_auth"}},
		},
		"Socket Mode connects, gets an unknown envelope, and connects again": {
			do: func(e *traced) {
				require.ErrorIs(e, socket(e, func(*socketmode.Client) {
					ended(e, "slack connect", 1)
					e.slack.send("hologram", map[string]string{"text": "hunter2"})
					ended(e, "slack envelope", 1)
					e.slack.send("disconnect", nil)
					ended(e, "slack connect", 2)
				}), context.Canceled)
			},
			want: [][]string{{"slack connect"}, {"slack connect"}, {"slack disconnect"},
				{"slack envelope", "error", "slack.reason=error_bad_message", "slack.envelope=hologram"}},
		},
		"a try to connect fails": {
			do: func(e *traced) {
				e.slack.openError = "internal_error"
				ctx, cancel := context.WithCancel(e.Context())
				go func() {
					defer cancel()
					assert.Eventually(e, func() bool {
						return slices.ContainsFunc(e.facts(), func(f []string) bool { return f[0] == "slack connect" })
					},
						testutil.Scale(10*time.Second), time.Millisecond)
				}()
				sm := socketmode.New(slack.New("xoxb-hunter", slack.OptionAppLevelToken("xapp-hunter"), slack.OptionAPIURL(e.slack.server.URL+"/api/")))
				require.ErrorIs(e, e.Bridge.Run(ctx, sm), context.Canceled)
			},
			want: [][]string{{"slack connect", "error=internal_error"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newTraced(t)
			tc.do(e)

			left := e.facts()
			for _, want := range tc.want {
				i := slices.IndexFunc(left, func(facts []string) bool {
					return !slices.ContainsFunc(want, func(fact string) bool { return !slices.Contains(facts, fact) })
				})
				if !assert.GreaterOrEqual(t, i, 0, "no span %q in %q", want, left) {
					continue
				}
				left = slices.Delete(left, i, i+1)
			}

			ends := []string{"slack event", "slack interaction", "slack command"}
			byID := map[string]sdktrace.ReadOnlySpan{}
			for _, span := range e.rec.Ended() {
				byID[span.SpanContext().SpanID().String()] = span
				text := fmt.Sprint(span.Name(), span.Attributes(), span.Events(), span.Links(), span.Status())
				for _, secret := range []string{"hunter", "xoxb", "xapp", "bridge-token", "/response", "UALICE", "UBOB", "UEVE", "alice", "bob", "watcher", "raw words", "overridden"} {
					assert.NotContains(t, text, secret)
				}
				if slices.Contains(ends, span.Name()) {
					assert.Contains(t, text, "slack.outcome", "a %s that doesn't say how it ended", span.Name())
				}
			}
			assert.NotContains(t, e.logs.String(), "hunter")
			for _, call := range e.slack.traceparents {
				path, header, _ := strings.Cut(call, " ")
				id := strings.Split(header+"---", "-")[2]
				if span := byID[id]; assert.NotNil(t, span, "%s has no span", path) {
					assert.True(t, span.Parent().IsValid(), "%s isn't under a span of the bridge", path)
				}
			}
			replies := slices.DeleteFunc(e.facts(), func(f []string) bool { return f[0] != "slack command reply" })
			assert.GreaterOrEqual(t, len(replies), len(e.slack.commandReplies()), "each command's answer has a span")
		})
	}
}

// TestAnIdlePollIsOneSpanAndItsReads bounds what the bridge exports while nothing happens.
func TestAnIdlePollIsOneSpanAndItsReads(t *testing.T) {
	e := newTraced(t)
	e.waiting()
	before := len(e.rec.Ended())
	e.pollOnce(t.Context())
	e.followOnce(t.Context())
	var names []string
	for _, facts := range e.facts()[before:] {
		names = append(names, facts[0])
	}
	require.Equal(t, []string{"GET", "GET", "slack poll"}, names, "one list for the channel and one read for its run")
}

// TestARefusalIsFoundInAnyAnswer reads answers in pieces, as they come, and gets each whole.
func TestARefusalIsFoundInAnyAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		body, want string
	}{
		"refused":           {`{"ok":false,"error":"channel_not_found"}`, "channel_not_found"},
		"refused, reversed": {`{"error":"missing_scope","needed":"chat:write","ok":false}`, "missing_scope"},
		"taken":             {`{"ok":true,"error":""}`, ""},
		"the inbox":         {`{"runs":[]}`, ""},
		"not JSON":          {"ok", ""},
		"large":             {`{"ok":true,"messages":["` + strings.Repeat("x", 4*maxRefusal) + `"]}`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			rec := tracetest.NewSpanRecorder()
			_, span := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)).Tracer("").Start(t.Context(), "POST")
			body := &refusalBody{ReadCloser: io.NopCloser(iotest.HalfReader(strings.NewReader(tc.body))), span: span}
			got, err := io.ReadAll(body)
			require.NoError(t, err)
			require.Equal(t, tc.body, string(got))
			require.LessOrEqual(t, len(body.head), maxRefusal)
			span.End()
			require.Equal(t, tc.want, rec.Ended()[0].Status().Description)
		})
	}
}

// TestAClickReachesItsTask follows a click through the real inbox and engine. The task takes
// the answer in the click's trace. The task's own span is in its run's trace, and carries the
// click's kworkflow.task as its workflow ID.
func TestAClickReachesItsTask(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(tp); otel.SetTextMapPropagator(prop) })

	b, fs, _ := onInbox(t, &engine.Activities{})
	b.inbox.HTTP = HTTPClient(time.Minute)
	require.Eventually(t, func() bool {
		b.pollOnce(t.Context())
		return len(fs.sent(func(p post) bool { return p.text == "One?" })) == 1
	}, testutil.Scale(30*time.Second), 50*time.Millisecond)
	clickApprove(t, b, fs, "One?")

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		spans := map[string]sdktrace.ReadOnlySpan{}
		for _, span := range rec.Ended() {
			spans[span.Name()] = span
		}
		click, took, task := spans["slack interaction"], spans["HandleUpdate:"+engine.RespondUpdate], spans["RunWorkflow:"+engine.HumanTaskWorkflowName]
		if !assert.NotNil(c, click) || !assert.NotNil(c, took) || !assert.NotNil(c, task) {
			return
		}
		assert.Equal(c, click.SpanContext().TraceID(), took.SpanContext().TraceID())
		assert.NotEqual(c, click.SpanContext().TraceID(), task.SpanContext().TraceID())
		var id string
		for _, a := range click.Attributes() {
			if a.Key == "kworkflow.task" {
				id = a.Value.AsString()
			}
		}
		assert.Contains(c, task.Attributes(), attribute.String("temporalWorkflowID", id))
	}, testutil.Scale(30*time.Second), 50*time.Millisecond)
}
