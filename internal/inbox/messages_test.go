package inbox

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/ir"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
	"github.com/kworkflow-dev/kworkflow/test/fakea2a"
	"github.com/kworkflow-dev/kworkflow/test/inboxkey"
)

// impersonates maps a caller to the users and groups they may impersonate, as user:<name>
// and group:<name>.
type impersonates map[string][]string

func (m impersonates) mayImpersonate(_ context.Context, caller Identity, user string, groups []string) (bool, error) {
	for _, g := range groups {
		if !slices.Contains(m[caller.User], "group:"+g) {
			return false, nil
		}
	}
	return slices.Contains(m[caller.User], "user:"+user), nil
}

// openingData is the data an agent step's opening carried.
func openingData(t *testing.T, opening map[string]any) map[string]any {
	t.Helper()
	text := opening["parts"].([]map[string]any)[0]["text"].(string)
	_, body, ok := strings.Cut(text, "```json\n")
	require.True(t, ok, "the opening has no data: %s", text)
	body, _, _ = strings.Cut(body, "\n```")
	var data map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &data))
	return data
}

// TestSendMessage sends messages to a run waiting on an approval, on the Temporal dev
// server, and reads what the agent step after it received.
func TestSendMessage(t *testing.T) {
	tc := testutil.Temporal(t, client.Options{DataConverter: engine.DataConverter()})
	require.NoError(t, engine.RegisterSearchAttributes(t.Context(), tc.OperatorService(), cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "kworkflow")))
	queue := testutil.Queue(t)
	fake := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: string(kagent.StateCompleted), Text: "done"}}
	})
	t.Cleanup(fake.Close)
	w := worker.New(tc, queue, worker.Options{})
	engine.Register(w, &engine.Activities{Kagent: &kagent.Client{BaseURL: fake.URL}}, inboxkey.Keys)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	const bridge = "system:serviceaccount:kw:slack-bridge"
	mux := http.NewServeMux()
	(&Inbox{
		Temporal: tc,
		Tokens: Tokens{
			"alice-token":   {User: "alice"},
			"dave-token":    {User: "dave", Accounts: map[string]string{engine.SystemKubernetes: "dave"}},
			"eve-token":     {User: "eve"},
			"carol-token":   {User: "carol"},
			"bridge-token":  {User: bridge},
			"bridge2-token": {User: "system:serviceaccount:kw:other"},
		},
		Access:        readableBy{"alice": {"team-a"}, "dave": {"team-a"}, "eve": {"team-a"}},
		Impersonation: impersonates{bridge: {"user:alice", "user:eve", "group:eng"}},
		SigningKey:    inboxkey.Key,
		Logger:        slog.New(slog.DiscardHandler),
	}).Routes(mux)

	first := approve("first")
	first.Next = []ir.Transition{{To: "work"}}
	work := ir.Stage{Name: "work", Kind: ir.KindAgent, MaxAttempts: 1, Timeout: time.Hour, MaxVisits: 1,
		Agent: &ir.AgentStep{Agent: "coder", Message: "Work."}, Next: []ir.Transition{{To: ir.End}}}
	def := ir.Definition{Version: ir.GraphVersion, Namespace: "team-a", Name: "wf", Digest: "sha256:test", Start: "first", Stages: []ir.Stage{first, work}}
	trigger := strings.ToLower(queue)
	id := engine.RunID("team-a", trigger, "1")
	run, err := tc.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, engine.RunWorkflowName,
		engine.RunInput{Definition: def, Initiator: "dave", InitiatorSystem: engine.SystemKubernetes})
	require.NoError(t, err)
	path := "/v1/runs/team-a/" + trigger + "/1/messages"
	send := func(token, body string, impersonate ...string) (int, string) {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		for i, name := range impersonate {
			if i == 0 {
				r.Header.Set("Impersonate-User", name)
			} else {
				r.Header.Add("Impersonate-Group", name)
			}
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}

	var task string
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		w := call(mux, http.MethodGet, "/v1/runs/team-a/"+trigger+"/1", "alice-token", "")
		var v RunDetail
		assert.NoError(c, json.Unmarshal(w.Body.Bytes(), &v))
		if assert.Len(c, v.Tasks, 1) {
			task = v.Tasks[0].ID
		}
	}, testutil.Scale(30*time.Second), 100*time.Millisecond)

	for _, tt := range []struct {
		name, token, body string
		impersonate       []string
		want              int
	}{
		{"a policy's user", "alice-token", `{"id": "m1", "text": "use the helper in pkg/foo"}`, nil, http.StatusAccepted},
		{"the same ID again, which is delivered once", "alice-token", `{"id": "m1", "text": "a retry with other text"}`, nil, http.StatusAccepted},
		{"the starter", "dave-token", `{"text": "skip the docs"}`, nil, http.StatusAccepted},
		{"the same text again without an ID, which is delivered once", "dave-token", `{"text": "skip the docs"}`, nil, http.StatusAccepted},
		{"a bridge for a policy's user", "bridge-token", `{"id": "s1", "text": "from slack"}`, []string{"alice", "eng"}, http.StatusAccepted},
		{"a reader not in the list", "eve-token", `{"text": "hi"}`, nil, http.StatusForbidden},
		{"a caller who can't read the namespace", "carol-token", `{"text": "hi"}`, nil, http.StatusNotFound},
		{"text over 4 KiB", "alice-token", fmt.Sprintf(`{"text": %q}`, strings.Repeat("x", engine.MaxMessageText+1)), nil, http.StatusRequestEntityTooLarge},
		{"a bridge for a reader not in the list", "bridge-token", `{"text": "hi"}`, []string{"eve"}, http.StatusForbidden},
		{"a bridge for a group it may not impersonate", "bridge-token", `{"text": "hi"}`, []string{"alice", "admins"}, http.StatusForbidden},
		{"a caller without the grant", "bridge2-token", `{"text": "hi"}`, []string{"alice"}, http.StatusForbidden},
	} {
		code, body := send(tt.token, tt.body, tt.impersonate...)
		require.Equal(t, tt.want, code, "%s: %s", tt.name, body)
	}
	unknown := strings.Replace(path, "/1/", "/unknown/", 1)
	r := call(mux, http.MethodPost, unknown, "alice-token", `{"text": "hi"}`)
	require.Equal(t, http.StatusNotFound, r.Code, r.Body.String())

	w2 := call(mux, http.MethodPost, "/v1/tasks/respond", "alice-token", fmt.Sprintf(`{"id": %q, "approved": true}`, task))
	require.Equal(t, http.StatusOK, w2.Code, w2.Body.String())
	require.NoError(t, run.Get(t.Context(), nil))

	opens := fake.Opens()
	require.Len(t, opens, 1)
	var got [][3]string
	for _, m := range openingData(t, opens[0])["messages"].([]any) {
		m := m.(map[string]any)
		via, _ := m["via"].(string)
		got = append(got, [3]string{m["from"].(string), via, m["text"].(string)})
	}
	require.Equal(t, [][3]string{
		{"alice", "", "use the helper in pkg/foo"},
		{"dave", "", "skip the docs"},
		{"alice", bridge, "from slack"},
	}, got)

	code, body := send("alice-token", `{"text": "too late"}`)
	require.Equal(t, http.StatusConflict, code, body)
}

func TestImpersonationIsRefusedWithoutAChecker(t *testing.T) {
	mux := http.NewServeMux()
	(&Inbox{Tokens: Tokens{"bridge-token": {User: "bridge"}}, Logger: slog.New(slog.DiscardHandler)}).Routes(mux)
	r := httptest.NewRequest(http.MethodPost, "/v1/runs/team-a/t/1/messages", strings.NewReader(`{"text": "hi"}`))
	r.Header.Set("Authorization", "Bearer bridge-token")
	r.Header.Set("Impersonate-User", "alice")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
}
