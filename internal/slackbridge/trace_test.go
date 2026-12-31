package slackbridge

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/internal/tracing"
)

// TestAClickIsOneTrace follows one click from the bridge's span through its inbox call into the inbox's server
// span.
func TestAClickIsOneTrace(t *testing.T) {
	e, c, place := chatting(t)
	target, err := url.Parse(e.inbox.URL)
	require.NoError(t, err)
	srv := httptest.NewServer(otelhttp.NewHandler(httputil.NewSingleHostReverseProxy(target), "server"))
	t.Cleanup(srv.Close)
	e.inbox.URL = srv.URL
	require.Equal(t, chat.Done, c.Post(t.Context(), chat.PostCall{Place: place, Post: approve("One?")}, nil).Outcome)
	require.NoError(t, c.TakeClick(t.Context(), pressed(t, e.posted()[0], "UALICE", "Approve"), c))

	// The inbox's handler ends its span after the bridge has the answer.
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		byID := map[trace.SpanID]sdktrace.ReadOnlySpan{}
		for _, span := range e.rec.Ended() {
			byID[span.SpanContext().SpanID()] = span
		}
		chains := 0
		for _, span := range byID {
			call := byID[span.Parent().SpanID()]
			if span.SpanKind() == trace.SpanKindServer && call != nil && byID[call.Parent().SpanID()] != nil && byID[call.Parent().SpanID()].Name() == "slack interaction" {
				chains++
			}
		}
		assert.Equal(collect, 3, chains, "who she is, the answer to the task, and the event for the thread")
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
	b.slack = slack.New("xoxb-test", slack.OptionAPIURL(fs.URL+"/api/"), slack.OptionHTTPClient(SlackClient(time.Minute)))
	b.inbox.HTTP = HTTPClient(time.Minute)
	var cmd slack.SlashCommand
	cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command = "T1", "UALICE", "runs", "/kw"
	cmd.ResponseURL = fs.URL + "/response?secret=hook-secret"
	b.HandleCommand(t.Context(), cmd)
	require.Len(t, fs.CommandReplies(), 1)

	spans := rec.Ended()
	require.NotEmpty(t, spans)
	for _, span := range spans {
		attrs := fmt.Sprint(span.Attributes())
		require.NotContains(t, attrs, "hook-secret", "span %s", span.Name())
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
	logs  *lockedBuffer
	// status answers an inbox call in place of the stubs, unless it returns 0.
	status func(r *http.Request) int
}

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
	b.slack = fs.web()
	b.logger = slog.New(tracing.LogHandler(b.logger.Handler()))
	return e
}

// refuse makes Slack answer each call to method with ok:false.
func (e *traced) refuse(methods ...string) {
	e.slack.Mu.Lock()
	defer e.slack.Mu.Unlock()
	e.slack.Fail = func(p fakeslack.Post) bool { return slices.Contains(methods, p.Method) }
}

func (e *traced) command(text, user string) {
	var cmd slack.SlashCommand
	cmd.TeamID, cmd.UserID, cmd.Text, cmd.Command, cmd.ChannelID = "T1", user, text, "/kw", "C1"
	cmd.ResponseURL = e.slack.URL + "/response?secret=hunter"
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

// TestEveryPathIsTracedWithoutItsText takes each path through the bridge that acts, refuses or drops, and wants a
// span that says so. After each path, no span or log holds a message, a title, a token or a response URL, no span
// holds a person, each Web API call is a span under one of the bridge's own, and each event, click and command says
// how it ended. TestCallsShowNoText does the same for the worker's calls.
func TestEveryPathIsTracedWithoutItsText(t *testing.T) {
	inboxSays := func(status int) func(*http.Request) int { return func(*http.Request) int { return status } }
	socket := func(e *traced, f func()) error {
		ctx, cancel := context.WithCancel(e.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- e.Bridge.Run(ctx, e.slack.client()) }()
		if f != nil {
			require.Eventually(e, e.slack.Connected, testutil.Scale(10*time.Second), time.Millisecond)
			f()
			cancel()
		}
		return <-done
	}
	ended := func(e *traced, name string, n int) {
		require.Eventually(e, func() bool { return len(e.spans(name)) >= n }, testutil.Scale(10*time.Second), time.Millisecond, name)
	}
	hears := func(e *traced, fields map[string]any) {
		_ = e.Chat().TakeEvent(e.Context(), event(e.T, fields), e.Chat())
	}
	writes := func(e *traced) {
		hears(e, map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": "hunter2", "ts": "1700000000.000001"})
	}
	click := func(e *traced, who, label string) {
		ctx, span := start(e.Context(), "chat serve")
		defer span.End()
		if len(e.posted()) == 0 {
			p := approve("hunter title")
			p.Buttons = append(p.Buttons, chat.Button{Action: chat.Stop, Label: "Stop", Value: stubRun})
			require.Equal(e, chat.Done, e.Chat().Post(ctx, chat.PostCall{Place: chat.Place{Service: service, Workspace: "T1", Channel: "C1", Thread: "1.1"}, Post: p}, nil).Outcome)
		}
		_ = e.Chat().TakeClick(e.Context(), pressed(e.T, e.posted()[0], who, label), e.Chat())
	}

	for name, tc := range map[string]struct {
		do func(e *traced)
		// want holds the facts of spans the path makes.
		want [][]string
	}{
		"a message": {writes, [][]string{
			{"slack event", "slack.outcome=accepted", "slack.channel=C1", "slack.message=1700000000.000001"},
			{"POST", "in slack event"},
		}},
		"a message that the server refuses": {func(e *traced) { e.status = inboxSays(403); writes(e) },
			[][]string{{"slack event", "error=inbox_403", "slack.outcome=failed", "slack.reason=inbox_403"}}},
		"events for nobody": {
			do: func(e *traced) {
				hears(e, map[string]any{"type": "message", "channel": "C1", "bot_id": "B1", "text": "hunter2", "ts": "1.1"})
				hears(e, map[string]any{"type": "app_mention", "channel": "C1", "user": "UALICE", "text": "hunter2", "ts": "1.1"})
				hears(e, map[string]any{"type": "message", "channel": "C9", "user": "UALICE", "text": "hunter2", "ts": "1.1"})
			},
			want: [][]string{
				{"slack event", "slack.outcome=ignored", "slack.reason=not_a_persons_message", "slack.message=1.1"},
				{"slack event", "slack.outcome=ignored", "slack.reason=not_a_message"},
				{"slack event", "slack.outcome=accepted", "slack.channel=C9"},
			},
		},
		"Slack doesn't name the bot": {
			do: func(e *traced) {
				down := httptest.NewServer(http.NotFoundHandler())
				e.Cleanup(down.Close)
				e.Bridge.slack = slack.New("xoxb-hunter", slack.OptionAPIURL(down.URL+"/api/"), slack.OptionHTTPClient(SlackClient(time.Minute)))
				writes(e)
			},
			want: [][]string{{"slack event", "error=slack_404", "slack.outcome=failed"}},
		},
		"clicks": {
			do: func(e *traced) {
				e.runs.open(running("review"))
				click(e, "UALICE", "Approve")
				click(e, "UALICE", "Stop")
				click(e, "UEVE", "Approve")
			},
			want: [][]string{
				{"slack interaction", "slack.outcome=accepted", "kworkflow.task=1", "slack.channel=C1"},
				{"slack interaction", "slack.outcome=accepted", "kworkflow.run=" + stubRun},
				{"slack interaction", "slack.outcome=unmapped"},
			},
		},
		"the inbox refuses a click": {func(e *traced) { e.status = inboxSays(409); click(e, "UALICE", "Approve") },
			[][]string{{"slack interaction", "slack.outcome=refused", "slack.reason=inbox_409", "kworkflow.task=1"}}},
		"the inbox fails on a click": {func(e *traced) { e.status = inboxSays(500); click(e, "UALICE", "Approve") },
			[][]string{{"slack interaction", "error=inbox_500", "slack.outcome=unconfirmed", "kworkflow.task=1"}}},
		"Slack refuses to tell a stranger": {func(e *traced) { e.refuse("chat.postEphemeral"); click(e, "UEVE", "Approve") },
			[][]string{
				{"slack interaction", "error=internal_error", "slack.outcome=unmapped"},
				{"POST", "in slack interaction", "error=internal_error"},
				{"slack give up", "in slack interaction", "slack.gave_up=private_note"},
			}},
		"clicks that answer nothing": {
			do: func(e *traced) {
				var cb slack.InteractionCallback
				require.NoError(e, e.Chat().TakeClick(e.Context(), cb, e.Chat()))
				cb.Type, cb.Container.ChannelID = slack.InteractionTypeBlockActions, "C1"
				cb.ActionCallback.BlockActions = []*slack.BlockAction{{Value: "hunter"}}
				require.NoError(e, e.Chat().TakeClick(e.Context(), cb, e.Chat()))
			},
			want: [][]string{
				{"slack interaction", "slack.outcome=ignored", "slack.reason=not_a_button"},
				{"slack interaction", "slack.outcome=ignored", "slack.reason=no_action_in_button"},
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
				e.runs.requests = map[string][]inbox.RequestItem{"alice": {{Workflow: "w"}}}
				e.command(`start team-a/w {"issue": "hunter"}`, "UALICE")
			},
			want: [][]string{{"slack command", "slack.outcome=accepted", "slack.command=start"}},
		},
		"Slack takes no answer to a command": {
			do: func(e *traced) {
				var cmd slack.SlashCommand
				cmd.ResponseURL = "http://127.0.0.1:0/hunter"
				e.HandleCommand(e.Context(), cmd)
				cmd.ResponseURL = e.slack.URL + "/hunter"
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
				e.slack.OpenError = "invalid_auth"
				require.ErrorContains(e, socket(e, nil), "invalid_auth")
			},
			want: [][]string{{"slack connect", "error=invalid_auth"}, {"POST", "error=invalid_auth"}},
		},
		"Socket Mode connects, gets an unknown envelope, and connects again": {
			do: func(e *traced) {
				require.ErrorIs(e, socket(e, func() {
					ended(e, "slack connect", 1)
					e.slack.Send("hologram", map[string]string{"text": "hunter2"})
					ended(e, "slack envelope", 1)
					e.slack.Send("disconnect", nil)
					ended(e, "slack connect", 2)
				}), context.Canceled)
			},
			want: [][]string{{"slack connect"}, {"slack connect"}, {"slack disconnect"},
				{"slack envelope", "error", "slack.reason=error_bad_message", "slack.envelope=hologram"}},
		},
		"a try to connect fails": {
			do: func(e *traced) {
				e.slack.OpenError = "internal_error"
				ctx, cancel := context.WithCancel(e.Context())
				go func() {
					defer cancel()
					assert.Eventually(e, func() bool {
						return slices.ContainsFunc(e.facts(), func(f []string) bool { return f[0] == "slack connect" })
					},
						testutil.Scale(10*time.Second), time.Millisecond)
				}()
				require.ErrorIs(e, e.Bridge.Run(ctx, e.slack.client()), context.Canceled)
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
			secrets := []string{"hunter", "xoxb", "xapp", "bridge-token", "/response", "UALICE", "UBOB", "UEVE", "alice", "bob", "watcher", "overridden"}
			families, err := metrics.Registry.Gather()
			require.NoError(t, err)
			for _, secret := range secrets {
				assert.NotContains(t, fmt.Sprint(families), secret)
			}
			byID := map[string]sdktrace.ReadOnlySpan{}
			for _, span := range e.rec.Ended() {
				byID[span.SpanContext().SpanID().String()] = span
				text := fmt.Sprint(span.Name(), span.Attributes(), span.Events(), span.Links(), span.Status())
				for _, secret := range secrets {
					assert.NotContains(t, text, secret)
				}
				if slices.Contains(ends, span.Name()) {
					assert.Contains(t, text, "slack.outcome", "a %s that doesn't say how it ended", span.Name())
				}
			}
			assert.NotContains(t, e.logs.String(), "hunter")
			for _, call := range e.slack.Traceparents {
				path, header, _ := strings.Cut(call, " ")
				id := strings.Split(header+"---", "-")[2]
				if span := byID[id]; assert.NotNil(t, span, "%s has no span", path) {
					assert.True(t, span.Parent().IsValid(), "%s isn't under a span of the bridge", path)
				}
			}
			replies := slices.DeleteFunc(e.facts(), func(f []string) bool { return f[0] != "slack command reply" })
			assert.GreaterOrEqual(t, len(replies), len(e.slack.CommandReplies()), "each command's answer has a span")
		})
	}
}
