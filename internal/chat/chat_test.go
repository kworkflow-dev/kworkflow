package chat_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/metrics"
	"github.com/kworkflow-dev/kworkflow/internal/tracing"
)

type clock struct {
	mu sync.Mutex
	at time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *clock) pass(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = c.at.Add(d)
}

var (
	channel = chat.Place{Service: "test", Workspace: "W1", Channel: "C1"}
	alice   = chat.Person{ID: "U1", User: "alice@example.com"}
)

const sendFor = 10 * time.Second

type thread struct {
	*testing.T
	*clock
	fake   *chattest.Fake
	client *chat.Client
	place  chat.Place
	asked  chat.Event
}

func newThread(t *testing.T) *thread {
	c := &clock{at: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	fake := chattest.New(c.now)
	asked := fake.Say(channel, alice, "review 7")
	return &thread{T: t, clock: c, fake: fake, client: fake.Serve(t), place: asked.Place, asked: asked}
}

func says(text string) chat.Post {
	return chat.Post{Key: "news/1", Parts: []chat.Part{{Line: []chat.Piece{{Text: text}}}}}
}

// try posts p, after a try that ended with unsure as its SendBy.
func (th *thread) try(c *chat.Client, p chat.Post, unsure time.Time) (chat.Posted, time.Time) {
	sendBy := th.now().Add(sendFor)
	return c.Post(th.Context(), chat.PostCall{SendBy: sendBy, Unsure: unsure, Place: th.place, Post: p}), sendBy
}

func (th *thread) shown() []string {
	var out []string
	for _, m := range th.fake.Posts() {
		for _, part := range m.Post.Parts {
			out = append(out, part.Line[0].Text)
		}
	}
	return out
}

func TestALostAnswerPostsOnce(t *testing.T) {
	th := newThread(t)
	th.fake.Fail("Post", chattest.Fault{Lost: true})
	first, unsure := th.try(th.client, says("a"), time.Time{})
	require.Equal(t, chat.Uncertain, first.Outcome)
	require.Equal(t, sendFor+chattest.Settles, first.Wait, "the wait comes from the bridge")

	early, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unsettled, Wait: first.Wait}, early.Result)

	th.pass(first.Wait)
	again, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chat.Done, again.Outcome)
	require.Equal(t, th.fake.Posts()[0].ID, again.Messages[0])
	require.Equal(t, []string{"a"}, th.shown())
}

func TestALostAnswerBeginsOneThread(t *testing.T) {
	th := newThread(t)
	th.place = channel
	th.fake.Fail("Post", chattest.Fault{Lost: true})
	first, unsure := th.try(th.client, says("a"), time.Time{})
	th.pass(first.Wait)
	again, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chat.Done, again.Outcome)
	require.Equal(t, []string{"a"}, th.shown())
}

func TestARepeatWaitsForTheTryBefore(t *testing.T) {
	for name, fault := range map[string]chattest.Fault{
		"stored late": {Late: sendFor + chattest.Settles - time.Second},
		"shown late":  {Lost: true},
		"never sent":  {Result: chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}},
	} {
		t.Run(name, func(t *testing.T) {
			th := newThread(t)
			if name == "shown late" {
				th.fake.Lag(sendFor + chattest.Settles)
			}
			th.fake.Fail("Post", fault)
			first, unsure := th.try(th.client, says("a"), time.Time{})
			th.pass(first.Wait - time.Second)
			early, _ := th.try(th.client, says("a"), unsure)
			require.Equal(t, chat.Unsettled, early.Reason)
			th.pass(early.Wait)
			again, _ := th.try(th.client, says("a"), unsure)
			require.Equal(t, chat.Done, again.Outcome)
			require.Equal(t, []string{"a"}, th.shown())
		})
	}
}

// The bridge holds a try until its time is over, and then sends nothing.
func TestASlowAttemptIsNotSent(t *testing.T) {
	th := newThread(t)
	hold := make(chan struct{})
	th.fake.Fail("Post", chattest.Fault{Hold: hold})
	time.AfterFunc(100*time.Millisecond, func() { close(hold) })
	out := th.client.Post(t.Context(), chat.PostCall{SendBy: th.now().Add(10 * time.Millisecond), Place: th.place, Post: says("a")})
	require.Equal(t, chat.Expired, out.Reason)
	require.Empty(t, th.shown())

	late := th.client.Post(t.Context(), chat.PostCall{SendBy: th.now(), Place: th.place, Post: says("a")})
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Expired}, late.Result)
	require.Equal(t, 1, th.fake.Calls("Post"))
}

func TestTwoBridgesGetOneKey(t *testing.T) {
	th := newThread(t)
	other := th.fake.Serve(t)
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	t.Cleanup(release)
	th.fake.Fail("Post", chattest.Fault{Hold: hold})
	first, unsure := make(chan chat.Posted, 1), th.now().Add(sendFor)
	go func() {
		first <- th.client.Post(t.Context(), chat.PostCall{SendBy: unsure, Place: th.place, Post: says("a")})
	}()
	require.Eventually(t, func() bool { return th.fake.Calls("Post") == 1 }, 10*time.Second, time.Millisecond)

	early, _ := th.try(other, says("a"), unsure)
	require.Equal(t, chat.Unsettled, early.Reason, "the first bridge may still send it")
	release()
	require.Equal(t, chat.Done, (<-first).Outcome)
	th.pass(early.Wait)
	again, _ := th.try(other, says("a"), unsure)
	require.Equal(t, chat.Done, again.Outcome)
	require.Equal(t, []string{"a"}, th.shown())
}

func TestAnUnreadableThreadWaits(t *testing.T) {
	th := newThread(t)
	th.fake.Fail("Post", chattest.Fault{Lost: true})
	first, unsure := th.try(th.client, says("a"), time.Time{})
	th.pass(first.Wait)
	th.fake.Always("ReadThread", chattest.Unreadable)
	blind, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unreadable}, blind.Result)
	th.fake.Always("ReadThread", chattest.Refused)
	refused, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chattest.Refused.Result, refused.Result)
	require.Equal(t, 1, th.fake.Calls("Post"))
	th.fake.Always("ReadThread", chattest.Fault{})
	again, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chat.Done, again.Outcome)
	require.Equal(t, []string{"a"}, th.shown())
}

func TestARefusalPostsNothing(t *testing.T) {
	th := newThread(t)
	th.fake.Fail("Post", chattest.Limited(time.Minute), chattest.Refused)
	limited, _ := th.try(th.client, says("a"), time.Time{})
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: time.Minute}, limited.Result)
	refused, _ := th.try(th.client, says("a"), time.Time{})
	require.Equal(t, chat.Result{Outcome: chat.Refused, Reason: chat.Access}, refused.Result)
	require.Empty(t, th.shown())
}

func TestALongPostGoesOn(t *testing.T) {
	th := newThread(t)
	th.fake.Split(1)
	long := chat.Post{Key: "reply/1", Parts: append(append(says("a").Parts, says("b").Parts...), says("c").Parts...)}
	th.fake.Fail("Post", chattest.Fault{}, chattest.Limited(10*time.Minute))
	first, unsure := th.try(th.client, long, time.Time{})
	require.Equal(t, chat.Result{Outcome: chat.Uncertain, Reason: chat.Limited, Wait: 10 * time.Minute}, first.Result)
	th.pass(first.Wait)
	again, _ := th.try(th.client, long, unsure)
	require.Equal(t, chat.Done, again.Outcome)
	require.Len(t, again.Messages, 3)
	require.Equal(t, []string{"a", "b", "c"}, th.shown())
}

func TestALongPostThatIsRefused(t *testing.T) {
	th := newThread(t)
	th.fake.Split(1)
	long := chat.Post{Key: "reply/1", Parts: append(says("a").Parts, says("b").Parts...)}
	th.fake.Fail("Post", chattest.Fault{}, chattest.Refused, chattest.Refused)
	first, unsure := th.try(th.client, long, time.Time{})
	require.Equal(t, chat.Uncertain, first.Outcome, "the next try has to look")
	th.pass(first.Wait)
	second, _ := th.try(th.client, long, unsure)
	require.Equal(t, chattest.Refused.Result, second.Result)
	require.Len(t, second.Messages, 1)
	again, _ := th.try(th.client, long, unsure)
	require.Equal(t, chat.Done, again.Outcome)
	require.Equal(t, []string{"a", "b"}, th.shown())
}

func TestADeletedPartStaysDeleted(t *testing.T) {
	for name, tt := range map[string]struct {
		deleted int
		want    []string
	}{"the first": {0, []string{"b", "c"}}, "the last": {1, []string{"a", "b", "c"}}} {
		t.Run(name, func(t *testing.T) {
			th := newThread(t)
			th.fake.Split(1)
			long := chat.Post{Key: "reply/1", Parts: append(append(says("a").Parts, says("b").Parts...), says("c").Parts...)}
			th.fake.Fail("Post", chattest.Fault{}, chattest.Fault{}, chattest.Refused)
			first, unsure := th.try(th.client, long, time.Time{})
			th.pass(first.Wait)
			th.fake.Delete(th.place, first.Messages[tt.deleted])
			again, _ := th.try(th.client, long, unsure)
			require.Equal(t, chat.Done, again.Outcome)
			require.Equal(t, tt.want, th.shown())
			require.Len(t, again.Messages, len(tt.want), "Done names what is there")
		})
	}
}

// TestAMessageWithoutMarks has one from before the post, which can't be it, and one that can.
func TestAMessageWithoutMarks(t *testing.T) {
	th := newThread(t)
	old, _ := th.try(th.client, chat.Post{Key: "news/0", Parts: says("old").Parts}, time.Time{})
	th.fake.Unmark(old.Messages[0])
	th.pass(time.Hour)
	th.fake.Fail("Post", chattest.Fault{Lost: true})
	first, unsure := th.try(th.client, says("a"), time.Time{})
	show := th.fake.Unmark(th.fake.Posts()[1].ID)
	th.pass(first.Wait)
	held, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unreadable, Wait: 5 * time.Minute}, held.Result)
	require.Equal(t, []string{"old", "a"}, th.shown())
	show()
	again, _ := th.try(th.client, says("a"), unsure)
	require.Equal(t, chat.Done, again.Outcome)
	require.Equal(t, []string{"old", "a"}, th.shown())

	th.fake.Fail("Post", chattest.Fault{Result: chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}})
	second := chat.Post{Key: "news/2", Parts: says("b").Parts}
	th.pass(time.Hour)
	first, unsure = th.try(th.client, second, time.Time{})
	th.pass(first.Wait)
	again, _ = th.try(th.client, second, unsure)
	require.Equal(t, chat.Done, again.Outcome, "an old message holds up nothing")
	require.Equal(t, []string{"old", "a", "b"}, th.shown())
}

func TestAnOlderChangeDoesNotWin(t *testing.T) {
	th := newThread(t)
	posted, _ := th.try(th.client, says("running"), time.Time{})
	change := func(text string, unsure time.Time) chat.Result {
		return th.client.Change(t.Context(), chat.ChangeCall{SendBy: th.now().Add(sendFor), Unsure: unsure, Place: th.place, Message: posted.Messages[0], Post: says(text)})
	}
	th.fake.Fail("Change", chattest.Fault{Late: sendFor + chattest.Settles - time.Second})
	unsure := th.now().Add(sendFor)
	first := change("half done", time.Time{})
	require.Equal(t, sendFor+chattest.Settles, first.Wait)
	require.Equal(t, chat.Unsettled, change("done", unsure).Reason)
	th.pass(first.Wait)
	require.Equal(t, chat.Done, change("done", unsure).Outcome)
	th.pass(time.Hour)
	require.Equal(t, []string{"done"}, th.shown())
}

// read follows the pages of place.
func (th *thread) read(place chat.Place) (out []chat.Message) {
	call := chat.ReadCall{Place: place}
	for {
		page := th.client.ReadThread(th.Context(), call)
		require.Equal(th, chat.Done, page.Outcome)
		if out = append(out, page.Messages...); page.Next == "" {
			return out
		}
		call.Cursor = page.Next
	}
}

func TestAReadHasWhatAThreadNeeds(t *testing.T) {
	th := newThread(t)
	post := says("a")
	post.Run, post.Answers = "run/ns/w/1", []string{th.asked.Message.ID}
	_, _ = th.try(th.client, post, time.Time{})
	second := th.fake.Say(th.place, alice, "go on")
	th.pass(time.Second)
	second = th.fake.Edit(second, "go on, please")
	last := th.fake.Say(th.place, chat.Person{ID: "U2"}, "me too")
	th.fake.Say(channel, alice, "another thread")

	got := th.read(th.place)
	require.Len(t, got, 4)
	require.Equal(t, th.asked.Message, got[0])
	require.Equal(t, []any{post.Key, post.Run, post.Answers}, []any{got[1].Key, got[1].Run, got[1].Answers})
	require.Equal(t, second.Message, got[2], "an event and a read give a message one identity")
	require.Equal(t, last.Message, got[3])
	require.Len(t, th.read(channel), 2, "a channel has the messages that begin a thread")

	th.fake.Delete(th.place, th.asked.Message.ID)
	require.NotEqual(t, th.place.Thread, th.read(th.place)[0].ID)
	require.Equal(t, chat.Gone, th.client.ReadThread(t.Context(), chat.ReadCall{Place: chat.Place{Channel: "C1", Thread: "none"}}).Reason)
}

// A repeat of a call for a person has the effect of one, also when its answer got lost.
func TestCallsForAPerson(t *testing.T) {
	th := newThread(t)
	ctx, message := t.Context(), th.asked.Message.ID
	th.fake.Offer(chat.Request{Namespace: "ns", Workflow: "review", Text: "review {n}"})
	offered := th.client.Requests(ctx, chat.RequestsCall{Place: th.place, Person: alice.ID})
	require.Equal(t, "review", offered.Requests[0].Workflow)

	th.fake.Fail("StartRun", chattest.Fault{Lost: true})
	start := chat.StartCall{Place: th.place, Person: alice.ID, Message: message, Namespace: "ns", Workflow: "review"}
	require.Equal(t, chat.Uncertain, th.client.StartRun(ctx, start).Outcome)
	started := th.client.StartRun(ctx, start)
	require.Equal(t, "run/ns/review/C1-1", started.Run.ID)

	read := th.client.ReadRun(ctx, chat.RunCall{Run: started.Run.ID})
	require.Equal(t, "review", read.Run.Workflow)
	read.Run.Agent = "helper"
	th.fake.SetRun(read.Run)
	require.Equal(t, chat.Gone, th.client.ReadRun(ctx, chat.RunCall{Run: "run/ns/other/1"}).Reason)

	th.fake.Fail("MessageRun", chattest.Fault{Lost: true})
	say := chat.RunMessageCall{Place: th.place, Person: alice.ID, Message: "m9", Text: "faster", Run: started.Run.ID, Answer: true}
	require.Equal(t, chat.Uncertain, th.client.MessageRun(ctx, say).Outcome)
	sent := th.client.MessageRun(ctx, say).Sent
	require.Equal(t, []int{1, 1}, []int{sent.Number, sent.Turn})

	ask := chat.AgentMessageCall{Place: th.place, Person: alice.ID, Message: message, Text: "hello"}
	require.Equal(t, 1, th.client.MessageAgent(ctx, ask).Turn)
	require.Equal(t, 1, th.client.MessageAgent(ctx, ask).Turn)
	th.fake.Reply(th.place, "", 1, "hi")
	turns := th.client.ReadTurns(ctx, chat.TurnsCall{Place: th.place, Person: alice.ID}).Conversation.Turns
	require.Len(t, turns, 1)
	require.Equal(t, "hi", turns[0].Reply)
	require.Len(t, th.client.ReadTurns(ctx, chat.TurnsCall{Place: th.place, Person: alice.ID, Run: started.Run.ID}).Conversation.Turns, 1)

	require.Equal(t, chat.Done, th.client.Tell(ctx, chat.TellCall{Place: th.place, Person: alice.ID, Post: says("psst")}).Outcome)
	require.Equal(t, alice.ID, th.fake.Posts()[0].To)
	require.Len(t, th.read(th.place), 1, "a private note leaves no trace")
}

func TestAClick(t *testing.T) {
	th := newThread(t)
	started := th.client.StartRun(t.Context(), chat.StartCall{Place: th.place, Person: alice.ID, Message: "m1", Namespace: "ns", Workflow: "review"})
	post := says("a")
	post.Buttons = []chat.Button{{Action: chat.Stop, Label: "Stop", Value: started.Run.ID}}
	_, _ = th.try(th.client, post, time.Time{})
	e := th.fake.Click(th.fake.Posts()[0], alice, "Stop")
	require.Equal(t, chat.Event{Kind: chat.Clicked, Place: th.place, Message: th.fake.Posts()[0].Message,
		Click: &chat.Click{Person: alice, At: th.now(), Action: chat.Stop, Value: started.Run.ID}}, e)
	require.True(t, th.fake.Run(started.Run.ID).Stopping, "the inbox has it before the thread")
}

func clientOf(t *testing.T, url string) *chat.Client {
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("secret\n"), 0o600))
	return chat.NewClient(url, token, 10*time.Second, slog.New(slog.DiscardHandler))
}

func TestAnAnswerIsBounded(t *testing.T) {
	var got string
	elsewhere := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r.Header.Get("Authorization") }))
	defer elsewhere.Close()
	uncertain, later := chat.Result{Outcome: chat.Uncertain, Reason: chat.NoAnswer}, chat.Result{Outcome: chat.Later, Reason: chat.NoAnswer}
	for name, c := range map[string]struct {
		answer     http.HandlerFunc
		post, read chat.Result
	}{
		"a proxy's 502": {func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "bad gateway", http.StatusBadGateway) }, uncertain, later},
		"a proxy's JSON": {func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"no upstream"}`))
		}, uncertain, later},
		"a lost connection": {func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, uncertain, later},
		"a redirect": {func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, elsewhere.URL, http.StatusTemporaryRedirect)
		}, uncertain, later},
		"an unknown outcome": {func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"outcome":"maybe"}`)) }, uncertain, uncertain},
		"a wait of a year": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"outcome":"later","reason":"limited","wait":31536000000000000}`))
		}, chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: 15 * time.Minute}, chat.Result{Outcome: chat.Later, Reason: chat.Limited, Wait: 15 * time.Minute}},
		"an unknown reason": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"outcome":"refused","reason":"hunter2","wait":-1}`))
		}, chat.Result{Outcome: chat.Refused, Reason: chat.Other}, chat.Result{Outcome: chat.Refused, Reason: chat.Other}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(c.answer)
			defer srv.Close()
			client := clientOf(t, srv.URL)
			require.Equal(t, c.post, client.Post(t.Context(), chat.PostCall{}).Result)
			require.Equal(t, c.read, client.ReadThread(t.Context(), chat.ReadCall{}).Result)
		})
	}
	require.Empty(t, got, "a redirect got the token")

	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	require.Equal(t, chat.Result{Outcome: chat.Later, Reason: chat.Unavailable}, clientOf(t, gone.URL).Post(t.Context(), chat.PostCall{}).Result, "nothing was sent")
}

// TestWhyNoAnswerCame is what an operator needs, and has no token in it.
func TestWhyNoAnswerCame(t *testing.T) {
	spans := tracetest.NewInMemoryExporter()
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	t.Cleanup(func() { otel.SetTracerProvider(old) })
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) }))
	defer proxy.Close()
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	token := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(token, []byte("secret"), 0o600))
	for _, c := range []struct{ url, token, cause string }{
		{proxy.URL, token + "-gone", "no such file"}, {proxy.URL, token, "status 502"}, {gone.URL, token, "connection refused"},
	} {
		spans.Reset()
		var log bytes.Buffer
		chat.NewClient(c.url, c.token, 10*time.Second, slog.New(tracing.LogHandler(slog.NewJSONHandler(&log, nil)))).Tell(t.Context(), chat.TellCall{})
		all := spans.GetSpans()
		span := all[len(all)-1]
		require.Equal(t, "chat tell", span.Name)
		require.Equal(t, codes.Error, span.Status.Code)
		require.Contains(t, fmt.Sprint(span.Events), c.cause)
		require.Contains(t, log.String(), c.cause)
		require.Contains(t, log.String(), `"TraceID":"`+span.SpanContext.TraceID().String())
		require.NotContains(t, log.String()+fmt.Sprint(all), "secret")
	}
}

func TestACallHasOneTraceAndBoundedLabels(t *testing.T) {
	spans := tracetest.NewInMemoryExporter()
	oldTracer, oldPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(oldTracer); otel.SetTextMapPropagator(oldPropagator) })

	th := newThread(t)
	th.fake.Fail("Post", chattest.Refused)
	_, _ = th.try(th.client, says("hunter2"), time.Time{})
	th.client.MessageRun(t.Context(), chat.RunMessageCall{Place: th.place, Person: alice.ID, Message: "m9", Text: "hunter2", Run: "run/ns/w/1"})

	var worker, bridge tracetest.SpanStub
	require.Eventually(t, func() bool {
		for _, s := range spans.GetSpans() {
			switch s.Name {
			case "chat post":
				worker = s
			case "chat serve post":
				bridge = s
			}
		}
		return worker.Name != "" && bridge.Name != ""
	}, 10*time.Second, time.Millisecond)
	require.Equal(t, worker.SpanContext.TraceID(), bridge.SpanContext.TraceID())
	require.Equal(t, "access", worker.Status.Description)
	require.Equal(t, "access", bridge.Status.Description)
	for _, s := range spans.GetSpans() {
		for _, a := range s.Attributes {
			require.NotContains(t, a.Value.String(), "hunter2")
			require.NotContains(t, a.Value.String(), alice.ID)
		}
	}

	families, err := metrics.Registry.Gather()
	require.NoError(t, err)
	seen := map[string]bool{}
	for _, f := range families {
		if !strings.HasPrefix(f.GetName(), "kw_chat_") {
			continue
		}
		for _, m := range f.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName())
				if l.GetName() == "reason" && l.GetValue() == "access" {
					seen[f.GetName()] = true
				}
			}
			require.Equal(t, []string{"call", "outcome", "reason"}, labels)
		}
	}
	require.Equal(t, map[string]bool{"kw_chat_calls_total": true, "kw_chat_served_total": true}, seen)
}
