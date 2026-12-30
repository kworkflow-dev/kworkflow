package inbox

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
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

func openAnsweredRun(t *testing.T, lead string, change ...func(*ir.Definition)) *answeredRun {
	t.Helper()
	b, fake, queue := inboxOnTemporal(t, nil)
	tokens := b.Tokens.(Tokens)
	tokens["eve"], tokens["carol"] = Identity{User: "eve"}, Identity{User: "carol"}
	b.Access = readableBy{"alice": {"team-a"}, "eve": {"team-a"}}
	b.Impersonation, b.People = impersonates{bridgeSA: {"user:alice", "user:eve"}}, named("alice", "eve")
	r := &answeredRun{t: t, inbox: b, mux: routes(b), kagent: fake, id: engine.RunID("team-a", strings.ToLower(queue), "1")}
	fake.PlanText = func(text string) []fakea2a.Stage {
		if strings.HasPrefix(text, "Work.") {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", Until: r.done.Load}, {State: string(kagent.StateCompleted), Text: "built"}}
		}
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "I'm on it."}}
	}
	gate := approve("ok")
	gate.MaxVisits, gate.Next = 3, []ir.Transition{{To: ir.End}}
	work := ir.Stage{Name: "implement", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 3,
		Agent: &ir.AgentStep{Agent: "builder", Message: "Work.", ContinueFrom: "implement"}, Next: []ir.Transition{{To: "ok"}}}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Agent: lead, MessagesTo: []string{"implement"}, Start: "implement", Stages: []ir.Stage{work, gate}}
	for _, f := range change {
		f(&def)
	}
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
	require.Equal(t, []any{1, false, 1}, []any{m.Number, m.Discussed, m.Turn})
	sent := r.answer(1)
	for _, want := range []string{`"text":"status?","run":{"now":{"step":"implement","state":"under way, started `, `"text":"hunter2"`} {
		require.Contains(t, sent, want)
	}

	// The agent takes the first message when its turn ends, so the approval waits for a decision.
	r.done.Store(true)
	r.at("ok", 1)
	const second = `{"id": "m2", "text": "is it safe?", "answer": true}`
	m = r.taken(r.send("bridge", second, "alice"))
	require.Equal(t, []any{2, true, 0}, []any{m.Number, m.Discussed, m.Turn}, "only the agent of messagesTo answers")
	r.at("ok", 2)
	require.Contains(t, fmt.Sprint(r.kagent.Opens()[len(r.kagent.Opens())-1]), "is it safe?")
	require.Equal(t, m, r.taken(r.send("bridge", second, "alice")), "a retry closes no other approval")
	r.at("ok", 2)
	require.Equal(t, 2, r.events())
	turns := callAs(r.mux, http.MethodGet, r.path()+"/messages", "bridge", "", "alice")
	require.NotContains(t, turns.Body.String(), "is it safe?")

	require.Equal(t, http.StatusAccepted, callAs(r.mux, http.MethodPost, r.path()+"/cancel", "alice", "").Code)
	require.Eventually(t, func() bool {
		return callAs(r.mux, http.MethodGet, r.path()+"/messages", "alice", "").Code == http.StatusConflict
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)
	require.Equal(t, http.StatusConflict, r.send("alice", `{"text": "hello?", "answer": true}`).Code)
}

// A reply stands in for a report that fails, but not for one of a step that conversation.checklist leaves out.
func TestTheAPIShowsNoReplyOfAnUnlistedStep(t *testing.T) {
	for listed, want := range map[string]string{"implement": "built", "ok": ""} {
		t.Run(listed, func(t *testing.T) {
			r := openAnsweredRun(t, "", func(def *ir.Definition) {
				def.Stages[0].Report, def.Checklist = "${{ steps.implement.output.data.summary }}", []string{listed}
			})
			r.done.Store(true)
			r.at("ok", 1)
			r.taken(r.send("alice", `{"text": "is it safe?"}`))
			r.at("ok", 2)
			var d RunDetail
			body := callAs(r.mux, http.MethodGet, r.path(), "alice", "").Body.Bytes()
			require.NoError(t, json.Unmarshal(body, &d))
			i := slices.IndexFunc(d.Steps, func(s engine.StepState) bool { return s.Name == "implement" })
			require.Equal(t, 2, d.Steps[i].Times)
			require.Equal(t, want, d.Steps[i].Report)
			require.Equal(t, want != "", strings.Contains(string(body), "built"))
		})
	}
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
	for _, lead := range []string{"", "gone"} {
		t.Run("agent "+lead, func(t *testing.T) {
			r := openAnsweredRun(t, lead)
			m := r.taken(r.send("alice", `{"id": "m1", "text": "status?", "answer": true}`))
			require.Equal(t, []any{1, false, 0}, []any{m.Number, m.Discussed, m.Turn}, "the run has the message all the same")
			r.done.Store(true)
			r.at("ok", 1)
			m = r.taken(r.send("alice", `{"id": "m2", "text": "is it safe?", "answer": true}`))
			require.Equal(t, []any{2, true, 0}, []any{m.Number, m.Discussed, m.Turn})
		})
	}
}
