package inbox

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
)

// answeredRun is an open run whose stage implement works until done, and whose approval ok is
// discussed with implement. lead answers in it.
type answeredRun struct {
	t      *testing.T
	inbox  *Inbox
	mux    http.Handler
	kagent *fakea2a.Server
	id     string
	done   atomic.Bool
}

func openAnsweredRun(t *testing.T, lead string) *answeredRun {
	t.Helper()
	b, fake, queue := inboxOnTemporal(t, nil)
	tokens := b.Tokens.(Tokens)
	tokens["eve"], tokens["carol"] = Identity{User: "eve"}, Identity{User: "carol"}
	b.Access = readableBy{"alice": {"team-a"}, "eve": {"team-a"}}
	b.Impersonation = impersonates{bridgeSA: {"user:alice", "user:eve"}}
	r := &answeredRun{t: t, inbox: b, mux: routes(b), kagent: fake, id: engine.RunID("team-a", strings.ToLower(queue), "1")}
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Work.") {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: r.done.Load}, {State: string(kagent.StateCompleted), Text: "built"}}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "I'm on it."}}
	}
	gate := approve("ok")
	gate.MaxVisits, gate.Approval.DiscussWith, gate.Next = 3, "implement", []ir.Transition{{To: ir.End}}
	work := ir.Stage{Name: "implement", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 3,
		Agent: &ir.AgentStep{Agent: "builder", Message: "Work.", ContinueFrom: "implement"}, Next: []ir.Transition{{To: "ok"}}}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Agent: lead, Start: "implement", Stages: []ir.Stage{work, gate}}
	_, err := b.Temporal.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: r.id, TaskQueue: queue}, engine.RunWorkflowName, engine.RunInput{Definition: def})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(fake.Opens()) == 1 }, testutil.Scale(30*time.Second), 50*time.Millisecond)
	return r
}

func (r *answeredRun) path() string { return "/v1/runs/" + strings.TrimPrefix(r.id, "run/") }

func (r *answeredRun) send(token, body string, as ...string) *httptest.ResponseRecorder {
	return callAs(r.mux, http.MethodPost, r.path()+"/messages", token, body, as...)
}

func (r *answeredRun) taken(w *httptest.ResponseRecorder) (m AskedMessage) {
	r.t.Helper()
	require.Equal(r.t, http.StatusAccepted, w.Code, w.Body.String())
	require.NoError(r.t, json.Unmarshal(w.Body.Bytes(), &m))
	return m
}

// at waits until the run is on visit n of step.
func (r *answeredRun) at(step string, n int) {
	r.t.Helper()
	require.EventuallyWithT(r.t, func(c *assert.CollectT) {
		var d RunDetail
		assert.NoError(c, json.Unmarshal(callAs(r.mux, http.MethodGet, r.path(), "alice", "").Body.Bytes(), &d))
		if now := d.Current(); assert.NotNil(c, now) {
			assert.Equal(c, fmt.Sprint(step, n), fmt.Sprint(now.Name, now.Times))
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
}

// answer waits for turn n and returns what the agent was sent for it.
func (r *answeredRun) answer(n int) string {
	r.t.Helper()
	require.EventuallyWithT(r.t, func(c *assert.CollectT) {
		w := callAs(r.mux, http.MethodGet, fmt.Sprint(r.path(), "/messages?after=", n-1), "bridge", "", "alice")
		var d ConversationDetail
		if assert.Equal(c, http.StatusOK, w.Code, w.Body.String()) && assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &d)) && assert.Len(c, d.Turns, 1) {
			assert.Equal(c, engine.TurnDone, d.Turns[0].State)
			assert.Equal(c, "I'm on it.", d.Turns[0].Reply)
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	opens := r.kagent.Opens()
	return opens[len(opens)-1]["parts"].([]map[string]any)[0]["text"].(string)
}

// events counts the events in the run's history that a message adds.
func (r *answeredRun) events() (n int) {
	r.t.Helper()
	iter := r.inbox.Temporal.GetWorkflowHistory(r.t.Context(), r.id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		e, err := iter.Next()
		require.NoError(r.t, err)
		if e.EventType == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED {
			n++
		}
	}
	return n
}

func TestARunsAgentAnswersAMessage(t *testing.T) {
	r := openAnsweredRun(t, "coder")
	const body = `{"id": "m1", "text": "status?", "answer": true, "context": {"at": "2026-12-23T10:00:05Z", "messages": [{"author": "UEVE", "kind": "unmapped", "at": "2026-12-23T10:00:01Z", "text": "hunter2"}]}}`
	first := r.send("bridge", body, "alice")
	require.JSONEq(t, first.Body.String(), r.send("bridge", body, "alice").Body.String(), "a retry is the same message and the same turn")
	m := r.taken(first)
	require.Equal(t, []any{1, "", 1}, []any{m.Number, m.Held, m.Turn})
	sent := r.answer(1)
	for _, want := range []string{`"text":"status?","delivery":"The agent that works now gets this message when it finishes`, `"now":{"step":"implement","state":"an agent works on it, started `, `"text":"hunter2"`} {
		require.Contains(t, sent, want)
	}

	// The agent takes the first message when its turn ends, so the approval waits for a decision.
	r.done.Store(true)
	r.at("ok", 1)
	m = r.taken(r.send("bridge", `{"id": "m2", "text": "is it safe?", "answer": true}`, "alice"))
	require.Equal(t, []any{0, "ok/1", 2}, []any{m.Number, m.Held, m.Turn}, "the approval stays open")
	require.Contains(t, r.answer(2), `"delivery":"No agent of a step got this message`)
	r.at("ok", 1)
	require.Equal(t, 1, r.events(), "a held message leaves no trace in the run's history")

	// The bridge asks whether the run has m2. That sends nothing, and asks no agent.
	const has = `{"id": %q, "text": " ", "answer": true, "approval": "ok/1"}`
	m = r.taken(r.send("bridge", fmt.Sprintf(has, "m2"), "alice"))
	require.Equal(t, []any{0, "ok/1", 0}, []any{m.Number, m.Held, m.Turn}, "the approval is still open")

	const sendOn = `{"id": %q, "text": "is it safe? Add a test.", "approval": %q}`
	require.Equal(t, http.StatusPreconditionFailed, r.send("bridge", fmt.Sprintf(sendOn, "m2", "ok/9"), "alice").Code, "that approval isn't open")
	r.at("ok", 1)
	for range 2 {
		m = r.taken(r.send("bridge", fmt.Sprintf(sendOn, "m2", "ok/1"), "alice"))
		require.Equal(t, []any{2, "", 0}, []any{m.Number, m.Held, m.Turn}, "the run gets the message once")
	}
	r.at("ok", 2)
	require.Equal(t, http.StatusPreconditionFailed, r.send("bridge", fmt.Sprintf(sendOn, "m3", "ok/1"), "alice").Code)
	m = r.taken(r.send("bridge", fmt.Sprintf(has, "m2"), "alice"))
	require.Equal(t, []any{2, "", 0}, []any{m.Number, m.Held, m.Turn}, "the run has it, though the next approval is open")
	m = r.taken(r.send("bridge", fmt.Sprintf(has, "m3"), "alice"))
	require.Equal(t, []any{0, "ok/2"}, []any{m.Number, m.Held}, "the run never got it")
	r.at("ok", 2)
	require.Equal(t, 2, r.events())
	require.Contains(t, fmt.Sprint(r.kagent.Opens()), "is it safe? Add a test.")

	require.Equal(t, http.StatusAccepted, callAs(r.mux, http.MethodPost, r.path()+"/cancel", "alice", "").Code)
	require.Eventually(t, func() bool {
		return callAs(r.mux, http.MethodGet, r.path()+"/messages", "alice", "").Code == http.StatusConflict
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	require.Equal(t, http.StatusConflict, r.send("alice", `{"text": "hello?", "answer": true}`).Code)
}

func TestWhoMayTalkToARunsAgent(t *testing.T) {
	r := openAnsweredRun(t, "coder")
	const ask = `{"text": "hi", "answer": true}`
	for _, tt := range []struct {
		name, token string
		as          []string
		want        int
	}{
		{"a reader who may not send", "eve", nil, http.StatusForbidden},
		{"a bridge for a reader who may not send", "bridge", []string{"eve"}, http.StatusForbidden},
		{"a caller who can't read the namespace", "carol", nil, http.StatusNotFound},
		{"another bridge", "other", []string{"alice"}, http.StatusForbidden},
	} {
		require.Equal(t, tt.want, r.send(tt.token, ask, tt.as...).Code, tt.name)
		require.Equal(t, tt.want, callAs(r.mux, http.MethodGet, r.path()+"/messages", tt.token, "", tt.as...).Code, tt.name+", reading")
	}
	context := `{"text": "hi", "answer": true, "context": {"at": "2026-12-23T10:00:05Z"}}`
	require.Equal(t, http.StatusForbidden, r.send("alice", context).Code, "only a bridge says what else was said")
	require.Equal(t, http.StatusForbidden, r.send("alice", `{"text": "hi", "answer": true, "place": {"service": "slack", "workspace": "T1", "channel": "C1", "thread": "17.1"}}`).Code, "only a bridge says where")
	require.Equal(t, http.StatusRequestEntityTooLarge, r.send("alice", fmt.Sprintf(`{"answer": true, "text": %q}`, strings.Repeat("x", engine.MaxMessageSize))).Code)
	require.Zero(t, r.events())
	require.Len(t, r.kagent.Opens(), 1, "the agent heard none of them")

	// Alice may send, and needs no grant to converse with the agent.
	r.inbox.Conversations.Access = talks{}
	require.Equal(t, 1, r.taken(r.send("alice", ask)).Turn)
	r.answer(1)
}

// Alice and the bridge may both talk to the agent. The run's conversation holds what others said.
func TestARunsConversationIsReachedOnlyThroughTheRun(t *testing.T) {
	r := openAnsweredRun(t, "coder")
	r.taken(r.send("alice", `{"text": "hi", "answer": true}`))
	r.answer(1)
	key := engine.RunConversationKey("team-a", "coder", r.id).Key
	r.inbox.Conversations.Access = everyoneTalks{}
	for token, as := range map[string][]string{"alice": nil, "bridge": {"alice"}} {
		for _, k := range []string{key, r.id, strings.Trim(key, "[]")} {
			w := callAs(r.mux, http.MethodGet, "/v1/conversations/team-a/coder/"+url.PathEscape(k), token, "", as...)
			require.Equal(t, http.StatusNotFound, w.Code, "%s reads %s: %s", token, k, w.Body.String())
		}
		list := callAs(r.mux, http.MethodGet, "/v1/conversations/team-a/coder", token, "", as...)
		require.Equal(t, http.StatusOK, list.Code)
		require.NotContains(t, list.Body.String(), r.id)
	}
}

func TestARunWithoutAnAnsweringAgent(t *testing.T) {
	for lead, held := range map[string]string{"": "", "gone": "ok/1"} {
		t.Run("agent "+lead, func(t *testing.T) {
			r := openAnsweredRun(t, lead)
			m := r.taken(r.send("alice", `{"id": "m1", "text": "status?", "answer": true}`))
			require.Equal(t, []any{1, "", 0}, []any{m.Number, m.Held, m.Turn}, "the run has the message all the same")
			r.done.Store(true)
			r.at("ok", 1)
			m = r.taken(r.send("alice", `{"id": "m2", "text": "is it safe?", "answer": true}`))
			require.Equal(t, []any{held, 0}, []any{m.Held, m.Turn})
		})
	}
}
