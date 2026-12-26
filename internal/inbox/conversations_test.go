package inbox

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

const (
	bridgeSA = "system:serviceaccount:kw:slack-bridge"
	otherSA  = "system:serviceaccount:kw:other"
)

func agent(ns, name string) *unstructured.Unstructured {
	a := &unstructured.Unstructured{}
	a.SetGroupVersionKind(schema.GroupVersionKind{Group: "api.kagent.dev", Version: "v1alpha3", Kind: "Agent"})
	a.SetNamespace(ns)
	a.SetName(name)
	return a
}

// talks maps a person to what they may do, as "<verb> <namespace>/<agent>".
type talks map[string][]string

func (m talks) mayConverse(_ context.Context, person Identity, verb, ns, agent string) (bool, error) {
	return slices.Contains(m[person.User], verb+" "+ns+"/"+agent), nil
}

type accessBroken struct{}

func (accessBroken) mayConverse(context.Context, Identity, string, string, string) (bool, error) {
	return true, errors.New("the API server is down")
}

// fakeConversation accepts every message as turn 1 and answers every read with one turn.
type fakeConversation struct {
	*fakeTemporal
	sendErr error
	readErr error
	sends   int
	sentTo  string
	reads   int
}

type turnHandle struct{ client.WorkflowUpdateHandle }

func (turnHandle) Get(_ context.Context, out any) error { *out.(*int) = 1; return nil }

func (f *fakeConversation) NewWithStartWorkflowOperation(client.StartWorkflowOptions, any, ...any) client.WithStartWorkflowOperation {
	return nil
}

func (f *fakeConversation) UpdateWithStartWorkflow(_ context.Context, o client.UpdateWithStartWorkflowOptions) (client.WorkflowUpdateHandle, error) {
	f.sends++
	f.sentTo = o.UpdateOptions.WorkflowID
	return turnHandle{}, f.sendErr
}

func (f *fakeConversation) QueryWorkflow(context.Context, string, string, string, ...any) (converter.EncodedValue, error) {
	f.reads++
	if f.readErr != nil {
		return nil, f.readErr
	}
	p, err := converter.GetDefaultDataConverter().ToPayloads([]engine.Turn{{N: 1, From: "alice", State: engine.TurnWaiting}})
	return client.NewValue(p), err
}

func newFakeConversation() (*fakeConversation, *Inbox) {
	f := &fakeConversation{fakeTemporal: &fakeTemporal{}}
	return f, &Inbox{
		Temporal: f,
		Tokens: Tokens{
			"alice": {User: "alice"}, "sender": {User: "sender"}, "reader": {User: "reader"}, "eve": {User: "eve"},
			"bridge": {User: bridgeSA}, "other": {User: otherSA},
		},
		Impersonation: impersonates{bridgeSA: {"user:alice", "user:eve", "group:eng"}},
		Conversations: &Conversations{
			Temporal: f,
			Agents:   fake.NewClientBuilder().WithObjects(agent("team-a", "coder"), agent("team-a", "secret"), agent("team-b", "coder"), agent("team-b", "helper")).Build(),
			Access: talks{
				"alice":  {"create team-a/coder", "get team-a/coder", "create team-a/gone", "create team-a/helper", "create team-b/helper"},
				"sender": {"create team-a/coder"},
				"reader": {"get team-a/coder"},
				bridgeSA: {"create team-a/coder", "get team-a/coder"},
			},
		},
		Logger: slog.New(slog.DiscardHandler),
	}
}

func routes(b *Inbox) http.Handler {
	mux := http.NewServeMux()
	b.Routes(mux)
	return mux
}

// callAs is call with Impersonate-User and Impersonate-Group headers.
func callAs(h http.Handler, method, path, token, body string, as ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	for i, name := range as {
		if i == 0 {
			r.Header.Set("Impersonate-User", name)
		} else {
			r.Header.Add("Impersonate-Group", name)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// TestWhoMayTalkToAnAgent covers each check with tenancy off and on. A refused request
// starts, sends and reads nothing.
func TestWhoMayTalkToAnAgent(t *testing.T) {
	readable := readableBy{"alice": {"team-a"}, "eve": {"team-a"}}
	noTenants := readableBy{}
	for _, tt := range []struct {
		name       string
		tenancy    namespaceAccess
		path       string
		token      string
		as         []string
		send, read int
	}{
		{"a person with both verbs", nil, "team-a/coder/k", "alice", nil, 202, 200},
		{"a person who may only send", nil, "team-a/coder/k", "sender", nil, 202, 403},
		{"a person who may only read", nil, "team-a/coder/k", "reader", nil, 403, 200},
		{"a person with no grant", nil, "team-a/coder/k", "eve", nil, 403, 403},
		{"another agent", nil, "team-a/secret/k", "alice", nil, 403, 403},
		{"the same agent name in another namespace", nil, "team-b/coder/k", "alice", nil, 403, 403},
		{"a bridge for a person with the grant", nil, "team-a/coder/k", "bridge", []string{"alice", "eng"}, 202, 200},
		{"a bridge for a person without it, though the bridge has it", nil, "team-a/coder/k", "bridge", []string{"eve"}, 403, 403},
		{"a bridge for a person it may not impersonate", nil, "team-a/coder/k", "bridge", []string{"reader"}, 403, 403},
		{"a bridge for a group it may not impersonate", nil, "team-a/coder/k", "bridge", []string{"alice", "admins"}, 403, 403},
		{"a ServiceAccount as itself, though it has the grant", nil, "team-a/coder/k", "bridge", nil, 403, 403},
		{"a caller without the impersonation grant", nil, "team-a/coder/k", "other", []string{"alice"}, 403, 403},
		{"an unknown agent, to a person who may not talk to it", nil, "team-a/nobody/k", "alice", nil, 403, 403},
		{"a namespace with an escaped slash", nil, "team-a%2Fcoder/coder/k", "alice", nil, 404, 404},
		{"an agent with an escaped slash", nil, "team-a/coder%2Fx/k", "alice", nil, 404, 404},
		{"a key at the limit", nil, "team-a/coder/" + strings.Repeat("k", maxConversationKey), "alice", nil, 202, 200},
		{"a key over the limit", nil, "team-a/coder/" + strings.Repeat("k", maxConversationKey+1), "alice", nil, 400, 400},
		{"a key that isn't UTF-8", nil, "team-a/coder/%FF", "alice", nil, 400, 400},
		{"tenancy on, a namespace the person may read", readable, "team-a/coder/k", "alice", nil, 202, 200},
		{"tenancy on, a namespace the person may not read", noTenants, "team-a/coder/k", "alice", nil, 404, 404},
		{"tenancy on, a readable namespace without the grant", readable, "team-a/coder/k", "eve", nil, 403, 403},
		{"tenancy on, a bridge for a person who may read", readable, "team-a/coder/k", "bridge", []string{"alice"}, 202, 200},
		{"tenancy on, a bridge for a person who may not", noTenants, "team-a/coder/k", "bridge", []string{"alice"}, 404, 404},
		{"tenancy on, when the check fails", accessDown{}, "team-a/coder/k", "alice", nil, 503, 503},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f, b := newFakeConversation()
			b.Access = tt.tenancy
			mux := routes(b)
			w := callAs(mux, http.MethodPost, "/v1/conversations/"+tt.path+"/messages", tt.token, `{"text": "hi"}`, tt.as...)
			assert.Equal(t, tt.send, w.Code, w.Body.String())
			assert.Equal(t, tt.send == http.StatusAccepted, f.sends == 1, "sent %d messages", f.sends)
			w = callAs(mux, http.MethodGet, "/v1/conversations/"+tt.path, tt.token, "", tt.as...)
			assert.Equal(t, tt.read, w.Code, w.Body.String())
			assert.Equal(t, tt.read == http.StatusOK, f.reads == 1, "read %d times", f.reads)
		})
	}
}

func TestConversationsAreRefusedWithoutAChecker(t *testing.T) {
	for name, tt := range map[string]struct {
		set  func(*Inbox)
		want int
	}{
		"no conversations":         {func(b *Inbox) { b.Conversations = nil }, http.StatusForbidden},
		"the authorizer is broken": {func(b *Inbox) { b.Conversations.Access = accessBroken{} }, http.StatusServiceUnavailable},
	} {
		f, b := newFakeConversation()
		tt.set(b)
		mux := routes(b)
		w := call(mux, http.MethodPost, "/v1/conversations/team-a/coder/k/messages", "alice", `{"text": "hi"}`)
		require.Equal(t, tt.want, w.Code, "%s: %s", name, w.Body.String())
		w = call(mux, http.MethodGet, "/v1/conversations/team-a/coder/k", "alice", "")
		require.Equal(t, tt.want, w.Code, "%s: %s", name, w.Body.String())
		require.Zero(t, f.sends+f.reads, name)
	}
}

// TestARefusedMessageStartsNoConversation sends what the conversation would refuse only
// after it had started.
func TestARefusedMessageStartsNoConversation(t *testing.T) {
	f, b := newFakeConversation()
	send := func(agent, body string) int {
		return call(routes(b), http.MethodPost, "/v1/conversations/team-a/"+agent+"/k/messages", "alice", body).Code
	}
	for name, tt := range map[string]struct {
		body string
		want int
	}{
		"no JSON":            {"hi", http.StatusBadRequest},
		"a second object":    {`{"text": "hi"}{}`, http.StatusBadRequest},
		"no text":            {`{"id": "m1"}`, http.StatusUnprocessableEntity},
		"a blank message":    {`{"text": " \n"}`, http.StatusUnprocessableEntity},
		"over 4 KiB":         {fmt.Sprintf(`{"text": %q}`, strings.Repeat("x", engine.MaxMessageSize)), http.StatusRequestEntityTooLarge},
		"a body over 64 KiB": {fmt.Sprintf(`{"text": %q}`, strings.Repeat("x", 64<<10)), http.StatusRequestEntityTooLarge},
	} {
		require.Equal(t, tt.want, send("coder", tt.body), name)
	}
	withContext := func(as, more string) int {
		body := `{"text": "hi", "context": {"at": "2026-12-23T10:00:00Z"` + more + `}}`
		if as == "" {
			return send("coder", body)
		}
		return callAs(routes(b), http.MethodPost, "/v1/conversations/team-a/coder/k/messages", "bridge", body, as).Code
	}
	require.Equal(t, http.StatusForbidden, withContext("", ""), "context from a person")
	require.Equal(t, http.StatusUnprocessableEntity, withContext("alice", `, "messages": [{"kind": "admin"}]`), "context from an unknown kind of author")
	require.Equal(t, http.StatusUnprocessableEntity, withContext("alice", fmt.Sprintf(`, "files": [%q]`, strings.Repeat("x", engine.MaxContextSize))), "context over 32 KiB")
	require.Equal(t, http.StatusAccepted, withContext("alice", ""))
	require.Equal(t, 1, f.sends)
	inThread := `{"text": "hi", "place": {"service": "slack", "workspace": "T1", "channel": "C1", "thread": %q}}`
	bridged := func(thread string) int {
		return callAs(routes(b), http.MethodPost, "/v1/conversations/team-a/coder/k/messages", "bridge", fmt.Sprintf(inThread, thread), "alice").Code
	}
	require.Equal(t, http.StatusForbidden, send("coder", fmt.Sprintf(inThread, "17.1")), "a place from a person")
	require.Equal(t, http.StatusUnprocessableEntity, bridged(""), "a place without a thread")
	require.Equal(t, http.StatusUnprocessableEntity, bridged(strings.Repeat("%", 400)), "a place that Temporal has no ID for")
	require.Equal(t, http.StatusAccepted, bridged("17.1"))
	require.Equal(t, 2, f.sends)
	f.sends = 0
	require.Equal(t, http.StatusNotFound, send("gone", `{"text": "hi"}`), "an agent that doesn't exist")
	require.Equal(t, http.StatusNotFound, send("helper", `{"text": "hi"}`), "an agent that exists only in another namespace")
	w := call(routes(b), http.MethodPost, "/v1/conversations/team-b/helper/k/messages", "alice", `{"text": "hi"}`)
	require.Equal(t, http.StatusAccepted, w.Code, "the same agent in its own namespace")
	f.sends = 0

	kubeSays := func(err error) {
		b.Conversations.Agents = fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
				return err
			},
		}).Build()
	}
	kubeSays(apierrors.NewForbidden(schema.GroupResource{Group: "api.kagent.dev", Resource: "agents"}, "coder", errors.New("no Role")))
	require.Equal(t, http.StatusNotFound, send("coder", `{"text": "hi"}`), "a namespace the server doesn't serve")
	kubeSays(errors.New("down"))
	require.Equal(t, http.StatusServiceUnavailable, send("coder", `{"text": "hi"}`), "the API server is down")
	require.Zero(t, f.sends)
}

func TestConversationFailuresHaveStatuses(t *testing.T) {
	f, b := newFakeConversation()
	mux := routes(b)
	for _, tt := range []struct {
		err  error
		want int
	}{
		{temporal.NewApplicationError("the conversation has 200 messages waiting", engine.ErrNoMoreMessages), http.StatusTooManyRequests},
		{temporal.NewApplicationError("no", engine.ErrIneligible), http.StatusForbidden},
		{temporal.NewApplicationError("no", engine.ErrInvalidResponse), http.StatusUnprocessableEntity},
		{serviceerror.NewNotFound("closed as the message arrived"), http.StatusServiceUnavailable},
		{serviceerror.NewResourceExhausted(0, "too many updates at once"), http.StatusServiceUnavailable},
		{context.DeadlineExceeded, http.StatusServiceUnavailable},
	} {
		f.sendErr = tt.err
		w := call(mux, http.MethodPost, "/v1/conversations/team-a/coder/k/messages", "alice", `{"text": "hi"}`)
		require.Equal(t, tt.want, w.Code, "%v: %s", tt.err, w.Body.String())
	}
	read := func(query string) int {
		return call(mux, http.MethodGet, "/v1/conversations/team-a/coder/k"+query, "alice", "").Code
	}
	require.Equal(t, http.StatusBadRequest, read("?after=x"))
	require.Equal(t, http.StatusBadRequest, read("?after=-1"))
	f.readErr = serviceerror.NewNotFound("no such workflow")
	require.Equal(t, http.StatusNotFound, read(""))
	f.readErr = context.DeadlineExceeded
	require.Equal(t, http.StatusServiceUnavailable, read(""))
}

// conversationInbox is an inbox on the Temporal dev server whose worker calls a fake kagent.
// The key it returns is unique to the test, because Temporal keeps conversations.
func conversationInbox(t *testing.T, plan func(int) []fakea2a.Stage) (h http.Handler, a2a *fakea2a.Server, key string) {
	t.Helper()
	b, a2a, key := inboxOnTemporal(t, plan)
	return routes(b), a2a, key
}

func inboxOnTemporal(t *testing.T, plan func(int) []fakea2a.Stage) (*Inbox, *fakea2a.Server, string) {
	t.Helper()
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	a2a := fakea2a.New(plan)
	t.Cleanup(a2a.Close)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Temporal: tc, Kagent: &kagent.Client{BaseURL: a2a.URL}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	both := []string{"create team-a/coder", "get team-a/coder"}
	return &Inbox{
		Temporal: tc,
		Tokens: Tokens{
			"alice": {User: "alice"}, "bob": {User: "bob"},
			"bridge": {User: bridgeSA}, "other": {User: otherSA},
		},
		Access:        readableBy{"alice": {"team-a"}, "bob": {"team-a"}},
		Impersonation: impersonates{bridgeSA: {"user:alice", "user:bob"}, otherSA: {"user:alice"}},
		Conversations: &Conversations{
			Temporal: onQueue{tc, queue},
			Agents:   fake.NewClientBuilder().WithObjects(agent("team-a", "coder")).Build(),
			Access:   talks{"alice": both, "bob": both},
		},
		SigningKey: inboxkey.Key,
		Logger:     slog.New(slog.DiscardHandler),
	}, a2a, queue
}

func said(t *testing.T, w *httptest.ResponseRecorder) int {
	t.Helper()
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	var out struct{ Turn int }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	return out.Turn
}

func readTurns(t *testing.T, w *httptest.ResponseRecorder) ConversationDetail {
	t.Helper()
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var out ConversationDetail
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	return out
}

// Two people talk to an agent in one thread through a bridge, and one of them approves a
// tool, all over HTTP.
func TestAConversationOverHTTP(t *testing.T) {
	mux, a2a, key := conversationInbox(t, func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{
				{State: string(kagent.StateInputRequired), Request: fakea2a.ToolApproval("call-1", "delete_file")},
				{State: string(kagent.StateCompleted), Text: "deleted"},
			}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: fmt.Sprint("reply ", i)}}
	})
	path := "/v1/conversations/team-a/coder/" + key
	send := func(as, body string) int {
		t.Helper()
		return said(t, callAs(mux, http.MethodPost, path+"/messages", "bridge", body, as))
	}
	read := func(as string, after int) ConversationDetail {
		t.Helper()
		return readTurns(t, callAs(mux, http.MethodGet, fmt.Sprintf("%s?after=%d", path, after), "bridge", "", as))
	}

	w := callAs(mux, http.MethodGet, path, "bridge", "", "alice")
	require.Equal(t, http.StatusNotFound, w.Code, "before the first message: %s", w.Body.String())
	require.Equal(t, 1, send("alice", `{"id": "m1", "text": "clean up"}`))
	require.Equal(t, 1, send("alice", `{"id": "m1", "text": "clean up"}`), "a retry with the same id")
	around := `"context": {"at": "2026-12-23T10:00:05Z", "messages": [{"author": "UEVE", "kind": "unmapped", "at": "2026-12-23T10:00:01Z", "text": "hunter2"}]}`
	require.Equal(t, 2, send("bob", `{"id": "m1", "text": "then tidy up", `+around+`}`), "bob's message with the same id is his own")
	require.NotContains(t, callAs(mux, http.MethodGet, path, "bridge", "", "bob").Body.String(), "ontext", "a waiting turn's context")

	var task string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		if d := read("alice", 0); assert.Len(c, d.Tasks, 1) {
			task = d.Tasks[0].ID
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	require.Empty(t, read("bob", 0).Tasks, "only the turn's sender is asked")
	require.Equal(t, engine.TurnWorking, read("bob", 0).Turns[0].State)
	answer := fmt.Sprintf(`{"id": %q, "approved": true}`, task)
	require.Equal(t, http.StatusForbidden, callAs(mux, http.MethodPost, "/v1/tasks/respond", "bridge", answer, "bob").Code)
	require.Equal(t, http.StatusOK, callAs(mux, http.MethodPost, "/v1/tasks/respond", "bridge", answer, "alice").Code)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		d := read("bob", 0)
		if assert.Len(c, d.Turns, 2) {
			assert.Equal(c, engine.TurnDone, d.Turns[1].State)
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	var got [][5]string
	for _, turn := range read("alice", 0).Turns {
		got = append(got, [5]string{turn.From, turn.Via, turn.Text, string(turn.State), turn.Reply})
	}
	require.Equal(t, [][5]string{
		{"alice", bridgeSA, "clean up", "done", "deleted"},
		{"bob", bridgeSA, "then tidy up", "done", "reply 1"},
	}, got)
	later := read("alice", 1).Turns
	require.Len(t, later, 1)
	require.Equal(t, 2, later[0].N)
	require.Empty(t, read("alice", 2).Turns)

	opens := a2a.Opens()
	require.Len(t, opens, 2, "the agent gets each message once")
	require.Contains(t, opens[1]["parts"].([]map[string]any)[0]["text"], fmt.Sprintf("\n{%q:%q,%q:%q,%q:%q,", "from", "bob", "via", bridgeSA, "text", "then tidy up")+
		`"context":{"omitted":0,"messages":[{"author":"UEVE","kind":"unmapped","at":"2026-12-23T10:00:01Z","text":"hunter2"}]}}`)
	require.Equal(t, "ctx-0", opens[1]["contextId"], "bob's turn continues alice's session")

	require.Equal(t, 3, send("alice", `{"text": "again"}`))
	require.Equal(t, 4, send("alice", `{"text": "again"}`), "without an id each send is a new message")
}

// TestNobodyReachesAConversationByItsKey uses one key as each caller. Every person here may
// talk to the agent, so only the key's scope keeps them apart.
func TestNobodyReachesAConversationByItsKey(t *testing.T) {
	mux, _, key := conversationInbox(t, func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "ok"}}
	})
	path := "/v1/conversations/team-a/coder/" + key
	callers := []struct {
		name, token string
		as          []string
	}{
		{"alice herself", "alice", nil},
		{"bob himself", "bob", nil},
		{"alice through the bridge", "bridge", []string{"alice"}},
		{"alice through another bridge", "other", []string{"alice"}},
	}
	for _, c := range callers {
		w := callAs(mux, http.MethodGet, path, c.token, "", c.as...)
		require.Equal(t, http.StatusNotFound, w.Code, "%s reads a conversation someone else started: %s", c.name, w.Body.String())
		body := fmt.Sprintf(`{"text": "from %s"}`, c.name)
		require.Equal(t, 1, said(t, callAs(mux, http.MethodPost, path+"/messages", c.token, body, c.as...)), c.name)
	}
	for _, c := range callers {
		turns := readTurns(t, callAs(mux, http.MethodGet, path, c.token, "", c.as...)).Turns
		require.Len(t, turns, 1, c.name)
		require.Equal(t, "from "+c.name, turns[0].Text)
	}
	shared := readTurns(t, callAs(mux, http.MethodGet, path, "bridge", "", "bob")).Turns
	require.Len(t, shared, 1)
	require.Equal(t, "from alice through the bridge", shared[0].Text, "bob is in the bridge's thread too")
}

func listed(t *testing.T, w *httptest.ResponseRecorder) []ConversationItem {
	t.Helper()
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var out struct{ Conversations []ConversationItem }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	return out.Conversations
}

// TestListConversationsShowsOnlyTheCallers has two bridges and two people each start a
// conversation under one key, and one bridge a second one. Each caller lists their own, with
// who spoke last, until it ends.
func TestListConversationsShowsOnlyTheCallers(t *testing.T) {
	mux, _, key := conversationInbox(t, func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "ok"}}
	})
	send := func(key, token string, as ...string) {
		said(t, callAs(mux, http.MethodPost, "/v1/conversations/team-a/coder/"+key+"/messages", token, `{"text": "hi"}`, as...))
	}
	send(key, "alice")
	send(key, "bob")
	send(key, "bridge", "alice")
	send(key, "bridge", "bob")
	send("C1:"+key, "bridge", "bob")
	send(key+"-other", "other", "alice")
	// Temporal keeps conversations, so other runs of this test are in the lists too.
	list := func(token string, as ...string) []ConversationItem {
		return slices.DeleteFunc(listed(t, callAs(mux, http.MethodGet, "/v1/conversations/team-a/coder", token, "", as...)),
			func(c ConversationItem) bool { return !strings.Contains(c.Key, key) })
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, []ConversationItem{{key, "alice"}}, list("alice"))
		assert.Equal(c, []ConversationItem{{key, "bob"}}, list("bob"))
		assert.ElementsMatch(c, []ConversationItem{{key, "bob"}, {"C1:" + key, "bob"}}, list("bridge", "alice"))
		assert.ElementsMatch(c, []ConversationItem{{key, "bob"}, {"C1:" + key, "bob"}}, list("bridge", "bob"), "everyone a bridge acts for shares its conversations")
		assert.Equal(c, []ConversationItem{{key + "-other", "alice"}}, list("other", "alice"))
	}, testutil.Scale(30*time.Second), 200*time.Millisecond)

	tc := testutil.Temporal(t, client.Options{})
	id := engine.ConversationKey{Namespace: "team-a", Agent: "coder", Key: conversationKey(Identity{User: "alice"}, "", key)}.ID()
	require.NoError(t, tc.TerminateWorkflow(t.Context(), id, "", "over"))
	require.EventuallyWithT(t, func(c *assert.CollectT) { assert.Empty(c, list("alice")) }, testutil.Scale(30*time.Second), 200*time.Millisecond)
}

func TestWhoMayListConversations(t *testing.T) {
	for _, tt := range []struct {
		name, agent, token string
		as                 []string
		tenancy            namespaceAccess
		want               int
	}{
		{"a person who may read", "team-a/coder", "reader", nil, nil, 200},
		{"a person who may only send", "team-a/coder", "sender", nil, nil, 403},
		{"a person with no grant", "team-a/coder", "eve", nil, nil, 403},
		{"another agent", "team-a/secret", "alice", nil, nil, 403},
		{"a bridge for a person who may read", "team-a/coder", "bridge", []string{"alice"}, nil, 200},
		{"a bridge for a person who may not", "team-a/coder", "bridge", []string{"eve"}, nil, 403},
		{"a bridge as itself, though it has the grant", "team-a/coder", "bridge", nil, nil, 403},
		{"an agent with a quote", "team-a/coder'", "alice", nil, nil, 404},
		{"tenancy on, a namespace the person may not read", "team-a/coder", "alice", nil, readableBy{}, 404},
	} {
		f, b := newFakeConversation()
		b.Access = tt.tenancy
		w := callAs(routes(b), http.MethodGet, "/v1/conversations/"+tt.agent, tt.token, "", tt.as...)
		require.Equal(t, tt.want, w.Code, "%s: %s", tt.name, w.Body.String())
		require.Equal(t, tt.want == http.StatusOK, len(f.queries) > 0, tt.name)
	}
	f, b := newFakeConversation()
	f.listErr = errors.New("down")
	require.Equal(t, http.StatusServiceUnavailable, call(routes(b), http.MethodGet, "/v1/conversations/team-a/coder", "alice", "").Code)
}

type everyoneTalks struct{}

func (everyoneTalks) mayConverse(context.Context, Identity, string, string, string) (bool, error) {
	return true, nil
}

// Callers and keys that look alike, or that join to the same string, name different
// conversations.
func TestLookalikeKeysNameDifferentConversations(t *testing.T) {
	f, b := newFakeConversation()
	b.Conversations.Access, b.Impersonation = everyoneTalks{}, anyone{}
	names := map[string]string{}
	for _, tt := range []struct{ caller, as, key string }{
		{"a/b", "", "c"}, {"a", "", "b%2Fc"},
		{`a", "b`, "", "c"}, {"a", "", "b%22,%20%22c"},
		{"alice", "", "k"}, {"Alice", "", "k"}, {"alice", "", "K"},
		{"alice", "", "k%20"}, {"alice", "", "%20k"}, {"alice", "", "k%0A"},
		{"alice", "bob", "k"}, {"bob", "", "k"},
	} {
		name := fmt.Sprintf("%q for %q with key %q", tt.caller, tt.as, tt.key)
		b.Tokens = Tokens{"t": {User: tt.caller}}
		var as []string
		if tt.as != "" {
			as = []string{tt.as}
		}
		w := callAs(routes(b), http.MethodPost, "/v1/conversations/team-a/coder/"+tt.key+"/messages", "t", `{"text": "hi"}`, as...)
		require.Equal(t, http.StatusAccepted, w.Code, "%s: %s", name, w.Body.String())
		require.Empty(t, names[f.sentTo], "%s reaches the same conversation", name)
		names[f.sentTo] = name
	}
}

// The server's log never holds what a person wrote, whether the message is taken or fails.
func TestTheLogHoldsNoMessageText(t *testing.T) {
	f, b := newFakeConversation()
	var log bytes.Buffer
	b.Logger = slog.New(slog.NewJSONHandler(&log, nil))
	send := func(token string) {
		call(routes(b), http.MethodPost, "/v1/conversations/team-a/coder/k/messages", token, `{"text": "hunter2"}`)
	}
	send("alice")
	require.Contains(t, log.String(), "conversation message")
	send("eve")
	f.sendErr = errors.New("down")
	send("alice")
	require.Contains(t, log.String(), "send conversation message")
	b.Conversations.Access = accessBroken{}
	send("alice")
	require.Contains(t, log.String(), "check conversation access")
	require.NotContains(t, log.String(), "hunter2")
}

// The bridge gives up on a call after 30 seconds. One deadline covers a request's
// impersonation reviews too, so a slow API server can't outlast it.
func TestAConversationRequestEndsBeforeTheBridgeGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, b := newFakeConversation()
		slow := &Impersonators{Kube: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
			Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
				time.Sleep(9 * time.Second)
				obj.(*authorizationv1.SubjectAccessReview).Status.Allowed = true
				return nil
			},
		}).Build()}
		b.Impersonation, b.Conversations.Access = slow, slow
		for _, method := range []string{http.MethodPost, http.MethodGet} {
			path := "/v1/conversations/team-a/coder/k"
			if method == http.MethodPost {
				path += "/messages"
			}
			start := time.Now()
			w := callAs(routes(b), method, path, "bridge", `{"text": "hi"}`, method, "g1", "g2", "g3")
			require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
			require.Equal(t, 20*time.Second, time.Since(start))
		}
		time.Sleep(time.Minute)
	})
}

// A person can't tell an open conversation or run from an ID that names nothing.
func TestRespondRevealsNoOtherWorkflow(t *testing.T) {
	mux, _, key := conversationInbox(t, func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "ok"}}
	})
	require.Equal(t, 1, said(t, call(mux, http.MethodPost, "/v1/conversations/team-a/coder/"+key+"/messages", "alice", `{"text": "hi"}`)))
	id := func(key string) string {
		return engine.ConversationKey{Namespace: "team-a", Agent: "coder", Key: conversationKey(Identity{User: "alice"}, "", key)}.ID()
	}
	for _, target := range []struct{ method, path, body string }{
		{http.MethodPost, "/v1/tasks/respond", `{"id": %q, "approved": true}`},
		{http.MethodGet, "/v1/tasks/", ""},
	} {
		ask := func(id string) (int, string) {
			path, body := target.path+id, ""
			if target.body != "" {
				path, body = target.path, fmt.Sprintf(target.body, id)
			}
			w := call(mux, target.method, path, "bob", body)
			return w.Code, w.Body.String()
		}
		openCode, openBody := ask(id(key))
		noCode, noBody := ask(id(key + "x"))
		require.Equal(t, noCode, openCode, target.path)
		require.Equal(t, noBody, openBody, target.path)
		require.Less(t, openCode, 500, target.path)
	}
}

// One kept answer never stands in for another verb, namespace, agent, person or group.
func TestConversationAnswersAreKeptPerQuestion(t *testing.T) {
	asked := 0
	i := &Impersonators{Kube: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			asked++
			review := obj.(*authorizationv1.SubjectAccessReview)
			a := review.Spec.ResourceAttributes
			review.Status.Allowed = review.Spec.User == "alice" && len(review.Spec.Groups) == 1 && a.Verb == "create" && a.Namespace == "team-a" && a.Name == "coder"
			return nil
		},
	}).Build()}
	alice := Identity{User: "alice", Groups: []string{"eng"}}
	for range 2 {
		for _, tt := range []struct {
			person          Identity
			verb, ns, agent string
			want            bool
		}{
			{alice, "create", "team-a", "coder", true},
			{alice, "get", "team-a", "coder", false},
			{alice, "create", "team-b", "coder", false},
			{alice, "create", "team-a", "secret", false},
			{Identity{User: "bob", Groups: []string{"eng"}}, "create", "team-a", "coder", false},
			{Identity{User: "alice"}, "create", "team-a", "coder", false},
		} {
			may, err := i.mayConverse(t.Context(), tt.person, tt.verb, tt.ns, tt.agent)
			require.NoError(t, err)
			require.Equal(t, tt.want, may, "%+v", tt)
		}
	}
	require.Equal(t, 6, asked, "the second round is answered from what the first kept")
}

// A grant to act for a person is not one to act for the group of that name.
func TestAKeptAnswerForAPersonIsNotOneForAGroup(t *testing.T) {
	i := &Impersonators{Kube: fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ ctrlclient.WithWatch, obj ctrlclient.Object, _ ...ctrlclient.CreateOption) error {
			review := obj.(*authorizationv1.SubjectAccessReview)
			review.Status.Allowed = review.Spec.ResourceAttributes.Resource == "people"
			return nil
		},
	}).Build()}
	may, err := i.mayImpersonate(t.Context(), Identity{User: "bridge"}, "admins", nil)
	require.NoError(t, err)
	require.True(t, may)
	may, err = i.mayImpersonate(t.Context(), Identity{User: "bridge"}, "admins", []string{"admins"})
	require.NoError(t, err)
	require.False(t, may)
}

// The API server's RBAC decides who may talk to an agent, by the agent's name, as
// docs/auth.md tells an operator to grant it. No rule an install had before grants it.
func TestConversationsAskTheAuthorizerByName(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("needs a kube-apiserver: KUBEBUILDER_ASSETS=$(setup-envtest use -p path), as CI sets it")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../test/crds"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })
	kube, err := ctrlclient.New(cfg, ctrlclient.Options{})
	require.NoError(t, err)
	ctx := t.Context()
	const group = "rbac.authorization.k8s.io"
	for _, ns := range []string{"team-a", "team-b"} {
		require.NoError(t, kube.Create(ctx, &corev1.Namespace{Name: ns}))
	}
	grant := func(ns, name string, subject rbacv1.Subject, rules ...rbacv1.PolicyRule) {
		require.NoError(t, kube.Create(ctx, &rbacv1.Role{Namespace: ns, Name: name, Rules: rules}))
		require.NoError(t, kube.Create(ctx, &rbacv1.RoleBinding{Namespace: ns, Name: name,
			RoleRef: rbacv1.RoleRef{APIGroup: group, Kind: "Role", Name: name}, Subjects: []rbacv1.Subject{subject}}))
	}
	user := func(name string) rbacv1.Subject { return rbacv1.Subject{Kind: "User", APIGroup: group, Name: name} }
	reads := rbacv1.PolicyRule{APIGroups: []string{"kworkflow.dev"}, Resources: []string{"workflows"}, Verbs: []string{"get"}}
	talk := rbacv1.PolicyRule{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"conversations"}, ResourceNames: []string{"coder"}, Verbs: []string{"create", "get"}}
	grant("team-a", "coder-users", rbacv1.Subject{Kind: "Group", APIGroup: group, Name: "oidc:eng"}, talk, reads)
	grant("team-a", "authors", user("author"), rbacv1.PolicyRule{APIGroups: []string{"kworkflow.dev", "api.kagent.dev"}, Resources: []string{"*"}, Verbs: []string{"*"}})
	grant("team-a", "talkers", user("talker"), talk)
	require.NoError(t, kube.Create(ctx, &rbacv1.RoleBinding{Namespace: "team-a", Name: "admins",
		RoleRef: rbacv1.RoleRef{APIGroup: group, Kind: "ClusterRole", Name: "admin"}, Subjects: []rbacv1.Subject{user("admin")}}))
	require.NoError(t, kube.Create(ctx, &rbacv1.ClusterRole{Name: "bridge", Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"people"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"alice", "bob"}},
		{APIGroups: []string{"inbox.kworkflow.dev"}, Resources: []string{"peoplegroups"}, Verbs: []string{"impersonate"}, ResourceNames: []string{"oidc:eng"}},
	}}))
	require.NoError(t, kube.Create(ctx, &rbacv1.ClusterRoleBinding{Name: "bridge",
		RoleRef: rbacv1.RoleRef{APIGroup: group, Kind: "ClusterRole", Name: "bridge"}, Subjects: []rbacv1.Subject{user(bridgeSA)}}))

	// Each try asks through a new inbox, because a kept refusal may predate the binding.
	send := func(tenancy bool, path, token string, as ...string) (int, int) {
		f, b := newFakeConversation()
		b.Tokens = Tokens{"alice": {User: "alice", Groups: []string{"oidc:eng"}}, "bob": {User: "bob"}, "author": {User: "author"}, "admin": {User: "admin"}, "talker": {User: "talker"}, "bridge": {User: bridgeSA}}
		grants := &Impersonators{Kube: kube}
		b.Impersonation, b.Conversations.Access = grants, grants
		if tenancy {
			b.Access = &Access{Kube: kube, Namespaces: []string{"team-a", "team-b"}}
		}
		mux := routes(b)
		post := callAs(mux, http.MethodPost, "/v1/conversations/"+path+"/messages", token, `{"text": "hi"}`, as...).Code
		get := callAs(mux, http.MethodGet, "/v1/conversations/"+path, token, "", as...).Code
		if post != http.StatusAccepted && f.sends > 0 {
			t.Errorf("a refused message was sent")
		}
		return post, get
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, tt := range []struct {
			name, path, token string
			as                []string
			off, on           int
		}{
			{"a member of the granted group", "team-a/coder/k", "alice", nil, 202, 202},
			{"another agent there", "team-a/secret/k", "alice", nil, 403, 403},
			{"the agent of that name in another namespace", "team-b/coder/k", "alice", nil, 403, 404},
			{"no grant", "team-a/coder/k", "bob", nil, 403, 404},
			{"a rule on all of kworkflow.dev and api.kagent.dev", "team-a/coder/k", "author", nil, 403, 403},
			{"the built-in admin role", "team-a/coder/k", "admin", nil, 403, 404},
			{"the grant without read of the namespace", "team-a/coder/k", "talker", nil, 202, 404},
			{"a bridge for the group", "team-a/coder/k", "bridge", []string{"bob", "oidc:eng"}, 202, 202},
			{"a bridge for a person outside the group", "team-a/coder/k", "bridge", []string{"alice"}, 403, 404},
			{"a bridge for a person it may not impersonate", "team-a/coder/k", "bridge", []string{"talker"}, 403, 403},
		} {
			for tenancy, want := range map[bool]int{false: tt.off, true: tt.on} {
				post, get := send(tenancy, tt.path, tt.token, tt.as...)
				assert.Equal(c, want, post, "%s, tenancy %v, send", tt.name, tenancy)
				if want == http.StatusAccepted {
					want = http.StatusOK
				}
				assert.Equal(c, want, get, "%s, tenancy %v, read", tt.name, tenancy)
			}
		}
	}, 20*time.Second, 200*time.Millisecond)
	real := agent("team-a", "coder")
	require.NoError(t, unstructured.SetNestedField(real.Object, map[string]any{
		"harnessRef": map[string]any{"name": "runner"}, "template": map[string]any{"inline": map[string]any{}},
	}, "spec"))
	require.NoError(t, kube.Create(ctx, real))
	for name, want := range map[string]bool{"coder": true, "gone": false} {
		exists, err := kagent.AgentExists(ctx, kube, "team-a", name)
		require.NoError(t, err)
		require.Equal(t, want, exists, name)
	}
}
