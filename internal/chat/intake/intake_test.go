package intake

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/kworkflow-dev/kworkflow/internal/chat"
	"github.com/kworkflow-dev/kworkflow/internal/chat/chattest"
	"github.com/kworkflow-dev/kworkflow/internal/chat/thread"
	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/httpx"
	"github.com/kworkflow-dev/kworkflow/internal/inbox"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

const (
	bridge = "system:serviceaccount:kworkflow:kworkflow-fake"
	secret = "the text of a message"
)

var (
	alice    = chat.Person{ID: "U1", User: "alice"}
	stranger = chat.Person{ID: "U9"}
)

// room is the server, the records of alice and bob, and a bridge's rights: the channels that it serves and the
// chats for whose accounts it may act.
type room struct {
	http.Handler
	t      *testing.T
	rights []string
	// suspended are the people whose records refuse them.
	suspended []string
	// unlisted says that the records aren't listed yet. unknown is an account whose lookup alone fails.
	unlisted bool
	unknown  string
	// records are the names of the people whose records list an account. looked are the accounts that
	// the server looked up.
	records map[string]string
	looked  []string
	place   chat.Place
	log     bytes.Buffer
}

func newRoom(t *testing.T, threads thread.Threads) *room {
	r := &room{t: t, place: chat.Place{Service: "fake", Workspace: "T1", Channel: testutil.Queue(t), Thread: "100.0"}}
	r.rights = []string{"fake/" + r.place.Channel, "chataccounts/fake"}
	r.records = map[string]string{"fake:T1/U1": "alice", "fake:T1/U2": "bob"}
	h := &Handler{Callers: r, Grants: r, Threads: threads, Logger: slog.New(slog.NewJSONHandler(&r.log, nil))}
	mux := http.NewServeMux()
	h.Routes(mux)
	r.Handler = mux
	return r
}

func (r *room) ServiceAccount(req *http.Request) (inbox.Identity, error) {
	switch httpx.BearerToken(req.Header) {
	case "good":
		return inbox.Identity{User: bridge}, nil
	case "another":
		return inbox.Identity{User: "system:serviceaccount:team-a:default"}, nil
	}
	return inbox.Identity{}, httpx.Error(http.StatusUnauthorized, "unauthenticated")
}

func (r *room) MayReport(_ context.Context, b inbox.Identity, channel string) (bool, error) {
	return b.User == bridge && slices.Contains(r.rights, channel), nil
}

func (r *room) MayActForAccounts(_ context.Context, b inbox.Identity, system string) (bool, error) {
	return b.User == bridge && slices.Contains(r.rights, "chataccounts/"+system), nil
}

func (r *room) Account(_ context.Context, system, id string) (inbox.Identity, bool, error) {
	r.looked = append(r.looked, system+":"+id)
	user, found := r.records[system+":"+id]
	switch {
	case r.unlisted, system+":"+id == r.unknown:
		return inbox.Identity{}, false, httpx.ErrUnavailable
	case slices.Contains(r.suspended, user):
		return inbox.Identity{}, false, httpx.Error(http.StatusForbidden, "this person may not use kworkflow")
	}
	return inbox.Identity{User: user}, found, nil
}

func (r *room) post(token, path, body string) (int, Outcome) {
	r.t.Helper()
	req := httptest.NewRequestWithContext(r.t.Context(), http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	var out Outcome
	_ = json.NewDecoder(w.Body).Decode(&out)
	return w.Code, out
}

func (r *room) send(path string, v any) (int, Outcome) {
	r.t.Helper()
	body, err := json.Marshal(v)
	require.NoError(r.t, err)
	return r.post("good", path, string(body))
}

// written is a message of person at the thread's root, or a reply.
func (r *room) written(person chat.Person, id string, mention bool) chat.Event {
	at := time.Now().UTC()
	return chat.Event{Kind: chat.Written, Place: r.place, Message: chat.Message{ID: id, At: at, Person: &person, Text: secret, Mention: mention}}
}

func (r *room) clicked(action chat.Action) chat.Event {
	return chat.Event{Kind: chat.Clicked, Place: r.place, Message: chat.Message{ID: "100.0"}, Click: &chat.Click{Person: alice, At: time.Now().UTC(), Action: action}}
}

// temporalOnly answers DescribeWorkflow with a thread that has events in its history, or with err. Any other call of
// it panics.
type temporalOnly struct {
	client.Client
	events int64
	err    error
	// signals are the arguments of the signals that it got, and fails has it take none.
	signals *[]any
	fails   *bool
}

func (c temporalOnly) SignalWithStartWorkflow(_ context.Context, _, _ string, arg any, _ client.StartWorkflowOptions, _ any, _ ...any) (client.WorkflowRun, error) {
	if *c.fails {
		return nil, errors.New("no connection")
	}
	*c.signals = append(*c.signals, arg)
	return nil, nil
}

func (c temporalOnly) DescribeWorkflow(ctx context.Context, _, _ string) (*client.WorkflowExecutionDescription, error) {
	if err := cmp.Or(ctx.Err(), c.err); err != nil {
		return nil, err
	}
	info := &workflowpb.WorkflowExecutionInfo{HistoryLength: c.events}
	return &client.WorkflowExecutionDescription{Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		RawResponse: &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: info}}, nil
}

func change(e chat.Event, f func(*chat.Event)) chat.Event {
	f(&e)
	return e
}

// serve is a room with a worker and a chat service.
func serve(t *testing.T) (*room, *chattest.Fake, thread.Threads) {
	c := testutil.Temporal(t, client.Options{Namespace: "kworkflow-test-intake", Identity: "test"})
	threads := thread.Threads{Client: c, Queue: testutil.Queue(t)}
	fake := chattest.New(time.Now)
	w := testutil.Worker(c, threads.Queue, worker.Options{WorkerStopTimeout: time.Second})
	thread.Register(w, &thread.Activities{Bridges: map[string]*chat.Client{"fake": fake.Serve(t)}, Threads: threads, Retention: 24 * time.Hour})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) error { return workflow.Sleep(ctx, time.Hour) }, workflow.RegisterOptions{Name: engine.RunWorkflowName})
	w.RegisterWorkflowWithOptions(func(workflow.Context) error { return nil }, workflow.RegisterOptions{Name: "Other"})
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return newRoom(t, threads), fake, threads
}

// signals counts the signals of the workflow with id.
func signals(t *testing.T, c client.Client, id string) (n int) {
	t.Helper()
	events := c.GetWorkflowHistory(t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		e, err := events.Next()
		require.NoError(t, err)
		if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
			n++
		}
	}
	return n
}

func has(t *testing.T, c client.Client, id string) bool {
	t.Helper()
	_, err := c.DescribeWorkflow(t.Context(), id, "")
	if _, none := errors.AsType[*serviceerror.NotFound](err); none {
		return false
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.TerminateWorkflow(context.Background(), id, "", "the test is over") })
	return true
}

// TestWhichEventsStartAThread sends each kind of event to a thread that has no workflow.
func TestWhichEventsStartAThread(t *testing.T) {
	r, _, threads := serve(t)
	r.rights = append(r.rights, "fake/direct")
	for i, c := range []struct {
		name   string
		event  chat.Event
		reason string
	}{
		{"a mention", r.written(alice, "100.0", true), ""},
		{"a mention in a reply", r.written(alice, "101.0", true), ""},
		{"a mention by someone whom nobody mapped", r.written(stranger, "100.0", true), ""},
		{"a direct message", change(r.written(alice, "100.0", false), func(e *chat.Event) { e.Direct, e.Place.Channel = true, "D1"+r.place.Channel }), ""},
		{"a mention that an edit adds", change(r.written(alice, "100.0", true), func(e *chat.Event) { e.Kind, e.Message.Edited = chat.Edited, time.Now().UTC() }), ""},
		{"a click that starts a run", r.clicked(chat.Start), ""},
		{"a click that cancels a start", r.clicked(chat.Cancel), ""},
		{"a click that interrupts the agent", r.clicked(chat.Interrupt), ""},
		{"a click that interrupts an agent", r.clicked(chat.Interrupt), ""},
		{"a message at the top of a channel", r.written(alice, "100.0", false), "not_for_the_bot"},
		{"a reply", r.written(alice, "101.0", false), "not_our_thread"},
		{"an edit", change(r.written(alice, "100.0", false), func(e *chat.Event) { e.Kind, e.Message.Edited = chat.Edited, time.Now().UTC() }), "not_our_thread"},
		{"a deletion", chat.Event{Kind: chat.Deleted, Place: r.place, Message: chat.Message{ID: "100.0"}}, "not_our_thread"},
		{"an archive, which nobody wrote", chat.Event{Kind: chat.Closed, Place: r.place, Message: chat.Message{ID: "100.0"}}, "not_our_thread"},
		{"an answer that the inbox has", r.clicked(chat.Answer), "not_our_thread"},
		{"a stop that the inbox has", r.clicked(chat.Stop), "not_our_thread"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := c.event
			root := e.Message.ID == e.Place.Thread
			e.Place.Thread = strings.Repeat("1", i+1)
			if root {
				e.Message.ID = e.Place.Thread
			}
			code, out := r.send(EventsPath, e)
			require.Equal(t, http.StatusOK, code)
			require.Equal(t, Outcome{Stored: c.reason == "", Reason: c.reason}, out)
			require.Equal(t, out.Stored, has(t, threads.Client, e.Place.ThreadID()))
		})
	}
}

// TestWhereARunShows tells a bridge the threads of the channels that it serves, and of no others.
func TestWhereARunShows(t *testing.T) {
	r, _, threads := serve(t)
	run := "run/team-a/fix/" + r.place.Channel
	shows := func(run string, at chat.Place) {
		opener, err := threads.Client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: engine.OpenerID(run), TaskQueue: threads.Queue, Memo: map[string]any{"thread": at}}, "Other")
		require.NoError(t, err)
		require.NoError(t, opener.Get(t.Context(), nil))
	}
	shows(run, r.place)
	elsewhere := r.place
	elsewhere.Channel, elsewhere.Thread = "D1", "100."+r.place.Channel
	shows(run+"-direct", elsewhere)
	begins := func(at chat.Place, direct bool) {
		run, err := threads.Client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: at.ThreadID(), TaskQueue: threads.Queue}, thread.WorkflowName,
			thread.Input{Place: at, Carried: &thread.State{Direct: direct, Latest: time.Now()}})
		require.NoError(t, err)
		require.NoError(t, run.Get(t.Context(), nil))
	}
	begins(r.place, false)
	begins(elsewhere, true)
	ask := func(token, run string) (int, chat.Place) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, ThreadPath+"?run="+url.QueryEscape(run), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		var out chat.Place
		require.NoError(t, json.NewDecoder(w.Body).Decode(&out))
		return w.Code, out
	}
	for _, c := range []struct {
		name, token, run string
		code             int
		at               chat.Place
	}{
		{"its channel's", "good", run, http.StatusOK, r.place},
		{"a direct message's", "good", run + "-direct", http.StatusOK, chat.Place{}},
		{"none", "good", run + "-none", http.StatusOK, chat.Place{}},
		{"no run", "good", "chat/fake", http.StatusBadRequest, chat.Place{}},
		{"another ServiceAccount", "another", run, http.StatusOK, chat.Place{}},
		{"nobody", "", run, http.StatusUnauthorized, chat.Place{}},
	} {
		code, at := ask(c.token, c.run)
		require.Equal(t, c.code, code, c.name)
		require.Equal(t, c.at, at, c.name)
	}
	r.rights = append(r.rights, "fake/direct")
	_, at := ask("good", run+"-direct")
	require.Equal(t, elsewhere, at)
	r.rights = []string{"fake/direct"}
	_, at = ask("good", run)
	require.Empty(t, at, "a bridge for direct messages only")

	homed := r.place
	homed.Channel, homed.Thread, homed.Home = "H"+r.place.Channel, "H"+r.place.Channel, chat.Home{Channel: r.place.Channel, Message: "100.0"}
	shows(run+"-homed", homed)
	r.rights = []string{"fake/" + r.place.Channel}
	_, at = ask("good", run+"-homed")
	require.Equal(t, homed, at, "the grant for the home serves the channel's thread")
	r.rights = []string{"fake/direct"}
	_, at = ask("good", run+"-homed")
	require.Empty(t, at, "a bridge without the grant for the home")
}

// TestAThreadGetsWhatHappensInIt sends the events that start nothing to a thread that has a workflow, and to
// one whose workflow ended.
func TestAThreadGetsWhatHappensInIt(t *testing.T) {
	r, _, threads := serve(t)
	code, out := r.send(EventsPath, r.written(alice, "100.0", true))
	require.Equal(t, http.StatusOK, code)
	require.True(t, out.Stored)
	id := r.place.ThreadID()
	require.True(t, has(t, threads.Client, id))
	more := func() {
		for _, e := range []chat.Event{
			r.written(alice, time.Now().Format(time.RFC3339Nano), false),
			r.written(stranger, time.Now().Format(time.RFC3339Nano)+"s", false),
			r.clicked(chat.Answer),
			change(r.written(alice, "100.0", false), func(e *chat.Event) { e.Kind, e.Message.Edited = chat.Edited, time.Now().UTC() }),
			{Kind: chat.Deleted, Place: r.place, Message: chat.Message{ID: "100.0"}},
		} {
			code, out := r.send(EventsPath, e)
			require.Equal(t, http.StatusOK, code, e.Kind)
			require.Equal(t, Outcome{Stored: true}, out, e.Kind)
		}
	}
	more()
	require.NoError(t, threads.Client.TerminateWorkflow(t.Context(), id, "", "the thread is over"))
	more()
}

// TestAConversationGoesOnWithoutAMention has the thread's workflow end after the agent's first answer, as it
// does whenever nobody waits.
func TestAConversationGoesOnWithoutAMention(t *testing.T) {
	r, fake, threads := serve(t)
	fake.AgentAnswers()
	asked := func(n int) {
		t.Helper()
		require.Eventually(t, func() bool { return len(fake.Asked()) == n }, testutil.Scale(30*time.Second), 20*time.Millisecond)
	}
	say := func(place chat.Place, text string) (chat.Event, Outcome) {
		e := fake.Say(place, alice, text)
		_, out := r.send(EventsPath, e)
		return e, out
	}
	top := r.place
	top.Thread = ""
	first, out := say(top, chattest.Bot+" hi")
	require.True(t, out.Stored)
	asked(1)
	id := first.Place.ThreadID()
	require.True(t, has(t, threads.Client, id))
	fake.Reply(first.Place, "", 1, "Hello.")
	require.NoError(t, threads.Client.SignalWorkflow(t.Context(), id, "", engine.TurnChangedSignal, nil))
	require.NoError(t, threads.Client.GetWorkflow(t.Context(), id, "").Get(t.Context(), nil))

	_, out = say(first.Place, "and then?")
	require.True(t, out.Stored)
	asked(2)
	_, out = say(top, "lunch?")
	require.Equal(t, "not_for_the_bot", out.Reason)
	require.Len(t, fake.Asked(), 2)
}

// TestOtherPeoplesMessagesWriteNothing gives the server a Temporal that takes no write.
func TestOtherPeoplesMessagesWriteNothing(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{err: serviceerror.NewNotFound("none")}})
	code, out := r.send(EventsPath, r.written(stranger, "101.0", false))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "not_our_thread", out.Reason)

	r = newRoom(t, thread.Threads{})
	code, out = r.send(EventsPath, r.written(stranger, "100.0", false))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "not_for_the_bot", out.Reason)
}

// TestWhatABridgeMayNotSay has no Temporal behind the server, so a request that gets past the checks panics.
func TestWhatABridgeMayNotSay(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{}})
	r.rights = append(r.rights, "other/C1")
	mention := r.written(alice, "100.0", true)
	marshal := func(v any) string {
		b, err := json.Marshal(v)
		require.NoError(t, err)
		return string(b)
	}
	event := func(f func(*chat.Event)) string { return marshal(change(mention, f)) }
	elsewhere := r.place
	elsewhere.Channel = "C2"
	for _, c := range []struct {
		name, token, path, body string
		code                    int
	}{
		{"no token", "", EventsPath, marshal(mention), http.StatusUnauthorized},
		{"another channel", "good", EventsPath, event(func(e *chat.Event) { e.Place = elsewhere }), http.StatusOK},
		{"another service", "good", EventsPath, event(func(e *chat.Event) { e.Place.Service = "other" }), http.StatusOK},
		{"a direct message to a bridge that takes none", "good", EventsPath, event(func(e *chat.Event) { e.Place, e.Direct = elsewhere, true }), http.StatusForbidden},
		{"another chat's accounts", "good", EventsPath, event(func(e *chat.Event) { e.Place.Service, e.Place.Channel = "other", "C1" }), http.StatusForbidden},
		{"a message ID that floods the log", "good", EventsPath, event(func(e *chat.Event) { e.Message.ID = strings.Repeat("flood", 1000) }), http.StatusBadRequest},
		{"no JSON", "good", EventsPath, "{", http.StatusBadRequest},
		{"no kind", "good", EventsPath, event(func(e *chat.Event) { e.Kind = "" }), http.StatusBadRequest},
		{"no thread", "good", EventsPath, event(func(e *chat.Event) { e.Place.Thread = "" }), http.StatusBadRequest},
		{"no person", "good", EventsPath, event(func(e *chat.Event) { e.Message.Person = nil }), http.StatusBadRequest},
		{"no click", "good", EventsPath, event(func(e *chat.Event) { e.Kind = chat.Clicked }), http.StatusBadRequest},
		{"an ID that Temporal won't take", "good", EventsPath, event(func(e *chat.Event) { e.Place.Thread = strings.Repeat("%", 400) }), http.StatusBadRequest},
		{"too much", "good", EventsPath, event(func(e *chat.Event) { e.Message.Text = strings.Repeat("x", thread.MaxEvent) }), http.StatusRequestEntityTooLarge},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, _ := r.post(c.token, c.path, c.body)
			require.Equal(t, c.code, code)
		})
	}
	require.NotContains(t, r.log.String(), "floodflood")
}

// Alice's record is suspended. What she writes to the bot and clicks is
// taken and not stored, so the bridge needn't send it again. What she writes to others is not for the
// bot, as for anyone. A click of another person on a message she wrote before is stored. While the
// records aren't listed, the bridge hears 503 and sends her message again.
func TestASuspendedPersonsEventsAreNotStored(t *testing.T) {
	var signals []any
	fails := false
	r := newRoom(t, thread.Threads{Client: temporalOnly{signals: &signals, fails: &fails}})
	r.suspended = []string{"alice"}
	for _, e := range []chat.Event{r.written(alice, "100.0", true), r.written(alice, "100.1", false), r.clicked(chat.Start)} {
		code, out := r.send(EventsPath, e)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, Outcome{Reason: inbox.PersonRefused}, out)
	}
	require.Len(t, signals, 2, "the thread hears of each message and of no click")
	for _, s := range signals {
		d := s.(thread.Delivered)
		require.True(t, d.Refused)
		require.Equal(t, chat.Message{ID: d.Event.Message.ID, At: d.Event.Message.At}, d.Event.Message, "neither the text nor the person")
	}
	code, out := r.send(EventsPath, r.written(alice, "100.0", false))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, Outcome{Reason: "not_for_the_bot"}, out)
	fails = true
	code, _ = r.send(EventsPath, change(r.clicked(chat.Start), func(e *chat.Event) {
		e.Click.Person, e.Message.Person = chat.Person{ID: "U2"}, &alice
	}))
	require.NotEqual(t, http.StatusOK, code, "an event that passed the check is stored, which fails here")
	code, _ = r.send(EventsPath, r.written(alice, "100.1", false))
	require.Equal(t, http.StatusServiceUnavailable, code, "the bridge sends it again, because the thread doesn't know of it")
	require.Len(t, signals, 2)

	r.suspended, r.unlisted = nil, true
	code, _ = r.send(EventsPath, r.written(alice, "100.0", true))
	require.Equal(t, http.StatusServiceUnavailable, code)
}

// accounts is a room whose bridge may act for the accounts of its chat, with what Temporal got.
func accounts(t *testing.T, records map[string]string) (r *room, signals *[]any, temporal *temporalOnly) {
	signals, temporal = new([]any), &temporalOnly{fails: new(bool)}
	temporal.signals = signals
	r = newRoom(t, thread.Threads{Client: temporal})
	r.records = records
	return r, signals, temporal
}

// stored is the event of the last signal.
func stored(t *testing.T, signals *[]any) thread.Delivered {
	t.Helper()
	require.NotEmpty(t, *signals)
	return (*signals)[len(*signals)-1].(thread.Delivered)
}

// The server names who did something from the record that lists their account, whatever name the bridge
// sent. A person of another workspace has an account in that one. With no record of the account, they are
// a stranger to the thread.
func TestTheServerNamesWhoDidIt(t *testing.T) {
	r, signals, _ := accounts(t, map[string]string{"fake:T1/U1": "alice", "fake:T2/U7": "a-guest", "fake:T1/U2": "bob"})
	for _, c := range []struct {
		name, account, user, source string
		person                      chat.Person
	}{
		{"the record's name from the bridge", "fake:T1/U1", "alice", inbox.SourceRecord, alice},
		{"no name from the bridge", "fake:T1/U1", "alice", inbox.SourceRecord, chat.Person{ID: "U1"}},
		{"another name from the bridge", "fake:T1/U2", "bob", inbox.SourceRecord, chat.Person{ID: "U2", User: "alice"}},
		{"a person of another workspace", "fake:T2/U7", "a-guest", inbox.SourceRecord, chat.Person{ID: "T2/U7"}},
		{"a name from the bridge and no record", "fake:T1/U5", "", "", chat.Person{ID: "U5", User: "alice"}},
		{"nobody", "fake:T1/U9", "", "", stranger},
	} {
		r.looked = nil
		r.log.Reset()
		code, out := r.send(EventsPath, r.written(c.person, "100.0", true))
		require.Equal(t, http.StatusOK, code, c.name)
		require.Equal(t, Outcome{Stored: true}, out, c.name)
		require.Equal(t, []string{c.account}, r.looked, c.name)
		require.Equal(t, c.user, stored(t, signals).Event.Message.Person.User, c.name)
		require.Contains(t, r.log.String(), `"source":"`+c.source+`"`, c.name)
	}

	for author, want := range map[chat.Person]string{{ID: "U1", User: "bob"}: "alice", {ID: "U5", User: "bob"}: "", {User: "bob"}: ""} {
		code, out := r.send(EventsPath, change(r.clicked(chat.Start), func(e *chat.Event) {
			e.Click.Person, e.Message.Person = chat.Person{ID: "U2", User: "alice"}, &author
		}))
		require.Equal(t, http.StatusOK, code)
		require.True(t, out.Stored)
		click := stored(t, signals).Event
		require.Equal(t, "bob", click.Click.Person.User)
		require.Equal(t, want, click.Message.Person.User, author)
	}

	code, out := r.send(EventsPath, chat.Event{Kind: chat.Deleted, Place: r.place, Message: chat.Message{ID: "100.0", Person: &chat.Person{User: "bob"}}})
	require.Equal(t, http.StatusOK, code)
	require.True(t, out.Stored)
	require.Empty(t, stored(t, signals).Event.Message.Person.User, "a name with no account")
}

// An account whose record refuses the person is refused, whatever name the bridge sent beside it. A click of
// someone else on a message of such a person is stored, and names nobody as its writer.
func TestARefusedAccountNeverFallsBackToTheBridgesName(t *testing.T) {
	r, signals, _ := accounts(t, map[string]string{"fake:T1/U1": "alice", "fake:T1/U2": "bob"})
	r.suspended = []string{"alice"}
	for _, e := range []chat.Event{r.written(chat.Person{ID: "U1", User: "bob"}, "100.0", true), r.written(chat.Person{ID: "U1"}, "100.1", true), r.clicked(chat.Start)} {
		code, out := r.send(EventsPath, e)
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, Outcome{Reason: inbox.PersonRefused}, out)
	}
	require.Len(t, *signals, 2, "the thread hears of each message and of no click")
	for _, s := range *signals {
		require.True(t, s.(thread.Delivered).Refused)
	}

	code, out := r.send(EventsPath, change(r.clicked(chat.Start), func(e *chat.Event) {
		e.Click.Person, e.Message.Person = chat.Person{ID: "U2"}, &alice
	}))
	require.Equal(t, http.StatusOK, code)
	require.True(t, out.Stored)
	require.Empty(t, stored(t, signals).Event.Message.Person.User)
}

// While the records aren't listed, nobody is a stranger: the bridge hears 503 and sends the event again. That holds for
// whoever did something and for the writer of the message that they clicked on.
func TestAnOutageMakesNobodyAStranger(t *testing.T) {
	r, signals, _ := accounts(t, map[string]string{"fake:T1/U1": "alice"})
	r.unlisted = true
	for _, e := range []chat.Event{r.written(alice, "100.0", true), r.written(stranger, "100.0", true), r.clicked(chat.Start)} {
		code, _ := r.send(EventsPath, e)
		require.Equal(t, http.StatusServiceUnavailable, code)
	}
	require.Empty(t, *signals)

	r.unlisted, r.unknown = false, "fake:T1/U2"
	code, _ := r.send(EventsPath, change(r.clicked(chat.Start), func(e *chat.Event) { e.Message.Person = &chat.Person{ID: "U2", User: "bob"} }))
	require.Equal(t, http.StatusServiceUnavailable, code, "the server knows alice, who clicked, and not who wrote the message")
	require.Equal(t, "fake:T1/U2", r.looked[len(r.looked)-1])
	require.Empty(t, *signals)
}

// A bridge without the grant for the accounts of its chat gets 403 for what is for the bot, and the server looks
// nobody up. Its names let nobody in.
func TestABridgeWithoutTheGrantForAccountsIsRefused(t *testing.T) {
	r, signals, _ := accounts(t, map[string]string{"fake:T1/U1": "alice"})
	r.rights = slices.DeleteFunc(r.rights, func(name string) bool { return name == "chataccounts/fake" })
	for _, e := range []chat.Event{r.written(alice, "100.0", true), r.written(stranger, "100.0", true), r.clicked(chat.Start)} {
		code, _ := r.send(EventsPath, e)
		require.Equal(t, http.StatusForbidden, code)
	}
	require.Empty(t, r.looked)
	require.Empty(t, *signals)
}

// What isn't for the bot costs no lookup: a message at the top of a channel that doesn't mention
// it, and a reply in a thread that has no workflow.
func TestAnEventThatIsNotForTheBotLooksNobodyUp(t *testing.T) {
	r, signals, temporal := accounts(t, map[string]string{"fake:T1/U1": "alice"})
	_, out := r.send(EventsPath, r.written(alice, "100.0", false))
	require.Equal(t, Outcome{Reason: "not_for_the_bot"}, out)
	temporal.err = serviceerror.NewNotFound("no thread")
	_, out = r.send(EventsPath, r.written(alice, "100.1", false))
	require.Equal(t, Outcome{Reason: "not_our_thread"}, out)
	require.Empty(t, r.looked)
	require.Empty(t, *signals)
}

// TestARefusedFirstMessageIsNoRequestLater has alice mention the bot at the top of a channel while her record
// refuses her. The thread's workflow starts to note that. Afterwards bob's reply there isn't for the bot, and her
// next mention is the only turn.
func TestARefusedFirstMessageIsNoRequestLater(t *testing.T) {
	r, fake, threads := serve(t)
	fake.AgentAnswers()
	bob := chat.Person{ID: "U2", User: "bob"}
	say := func(place chat.Place, who chat.Person, text string) (chat.Event, Outcome) {
		e := fake.Say(place, who, text)
		_, out := r.send(EventsPath, e)
		return e, out
	}
	ends := func(place chat.Place) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), testutil.Scale(30*time.Second))
		defer cancel()
		require.NoError(t, threads.Client.GetWorkflow(ctx, place.ThreadID(), "").Get(ctx, nil))
	}
	top := r.place
	top.Thread = ""
	r.suspended = []string{"alice"}
	first, out := say(top, alice, chattest.Bot+" ship 7")
	require.Equal(t, Outcome{Reason: inbox.PersonRefused}, out)
	require.True(t, has(t, threads.Client, first.Place.ThreadID()))
	ends(first.Place)

	r.suspended = nil
	_, out = say(first.Place, bob, "what is 7?")
	require.True(t, out.Stored)
	ends(first.Place)
	require.Empty(t, fake.Asked())
	_, out = say(first.Place, alice, chattest.Bot+" hello")
	require.True(t, out.Stored)
	require.Eventually(t, func() bool { return len(fake.Asked()) == 1 }, testutil.Scale(30*time.Second), 20*time.Millisecond)
	fake.Reply(first.Place, "", 1, "Hello.")
	_ = threads.Client.SignalWorkflow(t.Context(), first.Place.ThreadID(), "", engine.TurnChangedSignal, nil)
	ends(first.Place)
	asked := fake.Asked()
	require.Len(t, asked, 1)
	require.Equal(t, "hello", asked[0].Text)
	require.Empty(t, append(fake.Notes(alice.ID), fake.Notes(bob.ID)...))
}

// TestARefusedMessageNeverReachesTheAgent has alice write in her conversation with an agent while her record
// refuses her. The thread's workflow ended after the agent's answer, and her next message has it read the chat.
func TestARefusedMessageNeverReachesTheAgent(t *testing.T) {
	r, fake, threads := serve(t)
	fake.AgentAnswers()
	turn := 0
	say := func(place chat.Place, text string) (chat.Event, Outcome) {
		e := fake.Say(place, alice, text)
		_, out := r.send(EventsPath, e)
		return e, out
	}
	// ends waits for the thread's workflow to end, which it does when no turn is open.
	ends := func(place chat.Place) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), testutil.Scale(30*time.Second))
		defer cancel()
		require.NoError(t, threads.Client.GetWorkflow(ctx, place.ThreadID(), "").Get(ctx, nil))
	}
	answered := func(place chat.Place) {
		t.Helper()
		turn++
		require.Eventually(t, func() bool { return len(fake.Asked()) == turn }, testutil.Scale(30*time.Second), 20*time.Millisecond)
		fake.Reply(place, "", turn, "Hello.")
		_ = threads.Client.SignalWorkflow(t.Context(), place.ThreadID(), "", engine.TurnChangedSignal, nil)
		ends(place)
	}
	top := r.place
	top.Thread = ""
	first, out := say(top, chattest.Bot+" hi")
	require.True(t, out.Stored)
	require.True(t, has(t, threads.Client, first.Place.ThreadID()))
	answered(first.Place)

	r.suspended = []string{"alice"}
	_, out = say(first.Place, "ship 7")
	require.Equal(t, Outcome{Reason: inbox.PersonRefused}, out)
	ends(first.Place)
	r.suspended = nil
	_, out = say(first.Place, "thanks")
	require.True(t, out.Stored)
	answered(first.Place)
	var got []string
	for _, a := range fake.Asked() {
		got = append(got, a.Text)
	}
	require.Equal(t, []string{"hi", "thanks"}, got)
	require.Empty(t, fake.Notes(alice.ID))
}

// TestAGrantForDirectMessagesIsForThose has a bridge that serves no channel.
func TestAGrantForDirectMessagesIsForThose(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{}})
	r.rights = []string{"fake/direct", "chataccounts/fake"}
	code, out := r.send(EventsPath, r.written(alice, "100.0", true))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, Outcome{Reason: "not_our_channel"}, out)
}

func TestABridgeThatCallsTooOften(t *testing.T) {
	r := newRoom(t, thread.Threads{})
	var codes []int
	for range callBurst * 3 {
		code, _ := r.send(EventsPath, r.written(alice, "100.0", false))
		codes = append(codes, code)
	}
	require.Contains(t, codes[callBurst:], http.StatusTooManyRequests)
	require.NotContains(t, codes[:callBurst], http.StatusTooManyRequests)
}

// TestStrangersStartAFewThreads has people whom the bridge acts for nobody as mention the bot over and over.
func TestStrangersStartAFewThreads(t *testing.T) {
	r, fake, threads := serve(t)
	fake.Always("Requests", chattest.Limited(time.Hour))
	busy := r.place
	_, out := r.send(EventsPath, r.written(alice, "100.0", true))
	require.True(t, out.Stored)
	require.True(t, has(t, threads.Client, busy.ThreadID()))
	started := 0
	for i := range strangerBurst + 5 {
		r.place.Thread = strings.Repeat("2", i+1)
		_, out = r.send(EventsPath, r.written(stranger, r.place.Thread, true))
		if has(t, threads.Client, r.place.ThreadID()) {
			started++
		}
	}
	require.Equal(t, "too_many_strangers", out.Reason)
	require.Less(t, started, strangerBurst+5)
	require.GreaterOrEqual(t, started, strangerBurst)

	r.place = busy
	_, out = r.send(EventsPath, r.written(stranger, "101.0", false))
	require.True(t, out.Stored, "a thread that runs takes strangers")
	r.place.Thread = "4"
	_, out = r.send(EventsPath, r.written(alice, "4", true))
	require.True(t, out.Stored, "a mapped person starts threads")
	require.True(t, has(t, threads.Client, r.place.ThreadID()))
}

// TestAnEventThatTemporalLacksIsNotStored has the server say so, because the bridge acknowledges the rest.
func TestAnEventThatTemporalLacksIsNotStored(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{err: serviceerror.NewUnavailable("temporal is down: " + secret)}})
	labels := map[string]string{"kind": "message", "outcome": "failed", "reason": "unavailable"}
	before := metricstest.Value(t, "kw_chat_events_total", labels)
	for _, e := range []chat.Event{r.written(alice, "100.0", true), r.written(alice, "101.0", false)} {
		code, _ := r.send(EventsPath, e)
		require.Equal(t, http.StatusServiceUnavailable, code)
	}
	require.InDelta(t, before+2, metricstest.Value(t, "kw_chat_events_total", labels), 0)
}

// TestAnEventThatGrowsPastTheLimit is a body of 60 KB that Temporal would get as 360 KB, because JSON
// escapes each character.
func TestAnEventThatGrowsPastTheLimit(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{}})
	body, err := json.Marshal(change(r.written(alice, "100.0", true), func(e *chat.Event) { e.Message.Text = "TEXT" }))
	require.NoError(t, err)
	code, _ := r.post("good", EventsPath, strings.Replace(string(body), "TEXT", strings.Repeat("<", 60_000), 1))
	require.Equal(t, http.StatusRequestEntityTooLarge, code, "the bridge gives up, where it would send again after a 503")
}

// TestOnlyWhoWritesToTheBotHearsThatItIsTooMuch has the bridge tell nobody about what they write to others.
func TestOnlyWhoWritesToTheBotHearsThatItIsTooMuch(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{err: serviceerror.NewNotFound("none")}})
	long := func(e *chat.Event) { e.Message.Text = strings.Repeat("x", thread.MaxEvent) }
	code, out := r.send(EventsPath, change(r.written(alice, "100.0", false), long))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "not_for_the_bot", out.Reason)
	code, _ = r.send(EventsPath, change(r.written(alice, "100.0", true), long))
	require.Equal(t, http.StatusRequestEntityTooLarge, code)

	r = newRoom(t, thread.Threads{Client: temporalOnly{}})
	for _, mention := range []bool{false, true} {
		reply := change(r.written(alice, "101.0", mention), func(e *chat.Event) { long(e); e.Place.Thread = "100.0" })
		code, out = r.send(EventsPath, reply)
		if mention {
			require.Equal(t, http.StatusRequestEntityTooLarge, code)
			continue
		}
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, Outcome{Reason: "too_large"}, out)
	}
}

// lines are the lines of the log about chat events.
func (r *room) lines() (out []struct{ Level, Bridge, Outcome, Reason, Channel string }) {
	r.t.Helper()
	for line := range bytes.Lines(r.log.Bytes()) {
		var l struct{ Msg, Level, Bridge, Outcome, Reason, Channel string }
		require.NoError(r.t, json.Unmarshal(line, &l))
		if l.Msg == "chat event" {
			out = append(out, struct{ Level, Bridge, Outcome, Reason, Channel string }{l.Level, l.Bridge, l.Outcome, l.Reason, l.Channel})
		}
	}
	return out
}

// TestAFloodOfRefusedEventsHidesNothing of what the bridge does, whatever a ServiceAccount without grants sends.
func TestAFloodOfRefusedEventsHidesNothing(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{}})
	body, err := json.Marshal(change(r.written(alice, "100.0", true), func(e *chat.Event) { e.Place.Channel = strings.Repeat("C", 900) }))
	require.NoError(t, err)
	for range 500 {
		r.post("another", EventsPath, string(body))
		r.post("another", EventsPath, "{")
		r.post("no", EventsPath, "{")
	}
	before := len(r.lines())
	require.Less(t, before, 60)
	for _, l := range r.lines() {
		require.Equal(t, "INFO", l.Level)
		require.LessOrEqual(t, len(l.Channel), 100)
	}
	r.rights = nil
	r.send(EventsPath, r.written(alice, "100.0", true))
	require.Len(t, r.lines(), before+1)
	require.Equal(t, bridge, r.lines()[before].Bridge)
}

// TestAThreadThatIsFull is no fault of the server, and the bridge can send the event again later.
func TestAThreadThatIsFull(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{events: 100_000}})
	labels := map[string]string{"kind": "message", "outcome": "failed", "reason": "full"}
	before := metricstest.Value(t, "kw_chat_events_total", labels)
	for range 50 {
		code, _ := r.send(EventsPath, r.written(alice, "100.0", true))
		require.Equal(t, http.StatusTooManyRequests, code)
	}
	require.InDelta(t, before+50, metricstest.Value(t, "kw_chat_events_total", labels), 0)
	require.Less(t, len(r.lines()), 20)
	r.suspended = []string{"alice"}
	code, _ := r.send(EventsPath, r.written(alice, "100.0", true))
	require.Equal(t, http.StatusTooManyRequests, code, "a refusal that the thread can't note yet")
	require.NotContains(t, r.log.String(), `"ERROR"`)
}

// TestABridgeThatHangsUp isn't a failure of the server.
func TestABridgeThatHangsUp(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{}})
	labels := map[string]string{"kind": "message", "outcome": "canceled", "reason": ""}
	before := metricstest.Value(t, "kw_chat_events_total", labels)
	body, err := json.Marshal(r.written(alice, "100.0", true))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, EventsPath, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer good")
	r.ServeHTTP(httptest.NewRecorder(), req)
	require.InDelta(t, before+1, metricstest.Value(t, "kw_chat_events_total", labels), 0)
	require.NotContains(t, r.log.String(), `"ERROR"`)
}

func TestNoMessageTextInTheLog(t *testing.T) {
	r, _, _ := serve(t)
	_, out := r.send(EventsPath, r.written(alice, "100.0", true))
	require.True(t, out.Stored)
	r.rights = nil
	code, out := r.send(EventsPath, r.written(alice, "100.0", true))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, "not_our_channel", out.Reason)
	log := r.log.String()
	require.Equal(t, 2, strings.Count(log, `"msg":"chat event"`), log)
	require.NotContains(t, log, secret)
}

// TestWhoMayHaveThreadsLook asks for the threads of a channel and of a direct message, as bridges with and without a
// grant for each.
func TestWhoMayHaveThreadsLook(t *testing.T) {
	r, fake, threads := serve(t)
	r.place.Workspace = "T" + r.place.Channel
	private := r.place
	private.Channel = "D1"
	for at, direct := range map[*chat.Place]bool{&r.place: false, &private: true} {
		at.Thread = fake.Say(chat.Place{Service: "fake", Workspace: at.Workspace, Channel: at.Channel}, alice, "hi").Place.Thread
		run, err := threads.Client.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: at.ThreadID(), TaskQueue: threads.Queue}, thread.WorkflowName,
			thread.Input{Place: *at, Carried: &thread.State{Direct: direct, Latest: time.Now()}})
		require.NoError(t, err)
		require.NoError(t, run.Get(t.Context(), nil))
	}
	look := func(token, body string) int {
		r.log.Reset()
		code, _ := r.post(token, MissedPath, body)
		return code
	}
	asks := func(channels string) string {
		return `{"service":"fake","workspace":"` + r.place.Workspace + `","channels":[` + channels + `]}`
	}
	both := asks(`"` + r.place.Channel + `","direct","other"`)
	require.Equal(t, http.StatusUnauthorized, look("", both))
	require.Equal(t, http.StatusBadRequest, look("good", `{"service":"fake","channels":["direct"]}`))
	require.Equal(t, http.StatusBadRequest, look("good", asks("")))
	require.Equal(t, http.StatusForbidden, look("good", asks(`"direct","other"`)))
	require.Equal(t, http.StatusForbidden, look("another", both))
	for _, tt := range []struct {
		rights []string
		asked  string
	}{
		{[]string{"fake/" + r.place.Channel, "fake/direct"}, `"threads":2`},
		{[]string{"fake/" + r.place.Channel}, `"threads":1`},
		{[]string{"fake/direct"}, `"threads":1`},
	} {
		r.rights = tt.rights
		require.Eventually(t, func() bool {
			require.Equal(t, http.StatusOK, look("good", both))
			return strings.Contains(r.log.String(), tt.asked)
		}, testutil.Scale(30*time.Second), 100*time.Millisecond, "Temporal lists a thread late")
	}
	require.Eventually(t, func() bool { return fake.Calls("ReadThread") > 0 }, testutil.Scale(30*time.Second), 20*time.Millisecond)
}

// TestNobodyScansWithoutAGrant has a server without a Temporal, which a refused call doesn't miss.
func TestNobodyScansWithoutAGrant(t *testing.T) {
	r := newRoom(t, thread.Threads{})
	r.rights = nil
	code, _ := r.post("good", MissedPath, `{"service":"fake","workspace":"T1","channels":["C1"]}`)
	require.Equal(t, http.StatusForbidden, code)
}

// own is a channel that the bridge has no grant for, with the whole channel's thread running under the home of home.
func (r *room) own(t *testing.T, threads thread.Threads, name string, home chat.Home) chat.Place {
	t.Helper()
	whole := chat.Place{Service: "fake", Workspace: r.place.Workspace, Channel: name + r.place.Channel}
	whole.Thread, whole.Home = whole.Channel, home
	e := chat.Event{Kind: chat.Written, Place: whole, Message: chat.Message{ID: "1.0", At: time.Now().UTC(), Person: &alice, Text: "hi"}}
	require.NoError(t, threads.Deliver(t.Context(), e))
	require.True(t, has(t, threads.Client, whole.ThreadID()))
	at := whole
	at.Thread, at.Home = "200.0", chat.Home{}
	return at
}

// TestAChannelOfAHomeIsServedByTheGrantForItsHome has the server read a channel that no grant names from the home
// in the memo of its whole thread: whoever may report for the home may for the channel. An event in a thread of that
// channel goes to the whole channel's thread, which keeps its home.
func TestAChannelOfAHomeIsServedByTheGrantForItsHome(t *testing.T) {
	r, _, threads := serve(t)
	home := chat.Home{Channel: r.place.Channel, Message: "100.0"}
	at := r.own(t, threads, "A", home)
	whole := at.WholeChannel()
	mention := change(r.written(alice, "200.0", true), func(e *chat.Event) { e.Place = at })

	code, out := r.send(EventsPath, mention)
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, Outcome{Stored: true}, out)
	require.False(t, has(t, threads.Client, at.ThreadID()))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, 2, signals(t, threads.Client, whole.ThreadID()), "the event of own and this one")
	}, testutil.Scale(10*time.Second), 20*time.Millisecond, "a signal that comes during a workflow task is in the history only after it")
	d, err := threads.Client.DescribeWorkflow(t.Context(), whole.ThreadID(), "")
	require.NoError(t, err)
	var memo chat.Place
	require.NoError(t, d.GetMemoValue("thread", &memo))
	require.Equal(t, home, memo.Home)

	r.rights = []string{"chataccounts/fake"}
	other := r.own(t, threads, "B", home)
	code, out = r.send(EventsPath, change(mention, func(e *chat.Event) { e.Place, e.Message.ID = other, "201.0" }))
	require.Equal(t, http.StatusOK, code, "a bridge without the grant for the home has the rights of a bridge that doesn't know the channel")
	require.Equal(t, Outcome{Reason: "not_our_channel"}, out)
	other.Thread = "201.0"
	require.False(t, has(t, threads.Client, other.ThreadID()))
}

// TestABridgeCantNameAHome sends events to channels with a Home that the bridge made up, to a channel with no
// workflow and to another bridge's channel. The first is nobody's, the second belongs to a home that the bridge may not
// report for. Neither starts a thread.
func TestABridgeCantNameAHome(t *testing.T) {
	r, _, threads := serve(t)
	mine := chat.Home{Channel: r.place.Channel, Message: "100.0"}
	theirs := r.own(t, threads, "T", chat.Home{Channel: "Z" + r.place.Channel, Message: "100.0"})
	nobodys := theirs
	nobodys.Channel, nobodys.Thread = "N"+r.place.Channel, "300.0"
	for name, at := range map[string]chat.Place{"another bridge's channel": theirs, "a channel with no thread": nobodys} {
		t.Run(name, func(t *testing.T) {
			at.Home = mine
			e := change(r.written(alice, at.Thread, true), func(e *chat.Event) { e.Place = at })
			code, out := r.send(EventsPath, e)
			require.Equal(t, http.StatusOK, code)
			require.Equal(t, Outcome{Reason: "not_our_channel"}, out)
			at.Home = chat.Home{}
			require.False(t, has(t, threads.Client, at.ThreadID()))
		})
	}
	code, _ := r.send(EventsPath, change(r.written(alice, "100.0", true), func(e *chat.Event) { e.Place, e.Direct = theirs, true }))
	require.Equal(t, http.StatusForbidden, code, "a direct message has no home")
}

// TestAChannelHearsAfterItsThreadStartedAgain has an event start the whole channel's thread anew after the old one
// ended. No bridge says the home, and the new thread has it from the old one's memo.
func TestAChannelHearsAfterItsThreadStartedAgain(t *testing.T) {
	r, _, threads := serve(t)
	home := chat.Home{Channel: r.place.Channel, Message: "100.0"}
	at := r.own(t, threads, "A", home)
	whole := at.WholeChannel()
	require.NoError(t, threads.Client.TerminateWorkflow(t.Context(), whole.ThreadID(), "", "the test ends it"))

	code, out := r.send(EventsPath, change(r.written(alice, "200.0", true), func(e *chat.Event) { e.Place = whole }))
	require.Equal(t, http.StatusOK, code)
	require.Equal(t, Outcome{Stored: true}, out)
	got, err := threads.Home(t.Context(), whole)
	require.NoError(t, err)
	require.Equal(t, home, got, "the new execution has the memo of the old one")
}

// TestMissedMessagesOfAChannelOfAHome has the threads of a channel that the bridge doesn't name look, because the
// bridge serves its home, and no others.
func TestMissedMessagesOfAChannelOfAHome(t *testing.T) {
	r, _, threads := serve(t)
	r.place.Workspace = "T" + r.place.Channel
	r.rights = []string{"fake/" + r.place.Channel, "chataccounts/fake"}
	r.own(t, threads, "A", chat.Home{Channel: r.place.Channel, Message: "100.0"})
	r.own(t, threads, "B", chat.Home{Channel: "Z" + r.place.Channel, Message: "100.0"})
	body := `{"service":"fake","workspace":"` + r.place.Workspace + `","channels":["` + r.place.Channel + `"]}`
	in := strings.TrimSuffix(chat.Place{Service: "fake", Workspace: r.place.Workspace}.ThreadID(), "/")
	require.Eventually(t, func() bool {
		found, err := engine.Executions(t.Context(), threads.Client, "WorkflowId STARTS_WITH "+engine.Quote(in))
		return err == nil && len(found) == 2
	}, testutil.Scale(30*time.Second), 100*time.Millisecond, "Temporal lists a thread late")
	code, _ := r.post("good", MissedPath, body)
	require.Equal(t, http.StatusOK, code)
	require.Contains(t, r.log.String(), `"threads":1`)
}

// TestATemporalErrorIsNoVerdict has the server answer 503 for an event of a channel that no grant names while Temporal
// fails, so that the bridge sends the event again. It never says that the channel isn't the bridge's then.
func TestATemporalErrorIsNoVerdict(t *testing.T) {
	r := newRoom(t, thread.Threads{Client: temporalOnly{err: errors.New("temporal is down")}})
	for _, mention := range []bool{true, false} {
		code, _ := r.send(EventsPath, change(r.written(alice, "100.0", mention), func(e *chat.Event) { e.Place.Channel = "CUNLISTED" }))
		require.Equal(t, http.StatusServiceUnavailable, code)
	}
}

// TestAHomeIsOnTheSpan has the span of an event in a channel of a home name the home, and the span of one in a channel
// with its own grant name none.
func TestAHomeIsOnTheSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	r, _, threads := serve(t)
	home := chat.Home{Channel: r.place.Channel, Message: "100.0"}
	at := r.own(t, threads, "A", home)
	_, out := r.send(EventsPath, change(r.written(alice, "200.0", true), func(e *chat.Event) { e.Place = at }))
	require.True(t, out.Stored)
	_, out = r.send(EventsPath, r.written(alice, "100.0", true))
	require.True(t, out.Stored)
	var homes []string
	for _, s := range rec.Ended() {
		if s.Name() != "chat event" {
			continue
		}
		h := ""
		for _, a := range s.Attributes() {
			if a.Key == "chat.home" {
				h = a.Value.AsString()
			}
		}
		homes = append(homes, h)
	}
	require.Equal(t, []string{home.Channel, ""}, homes)
}
