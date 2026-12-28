package inbox

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestInterruptRun has two people press for one message, while the agent works until somebody ends its turn.
func TestInterruptRun(t *testing.T) {
	agent := fakea2a.New(func(i int) []fakea2a.Stage {
		if i == 0 {
			return []fakea2a.Stage{{State: "TASK_STATE_WORKING", For: time.Hour}}
		}
		return []fakea2a.Stage{{State: "TASK_STATE_COMPLETED", Text: "with the helper"}}
	})
	t.Cleanup(agent.Close)
	var up atomic.Bool
	kagents := agent.Config.Handler
	agent.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if !up.Load() && bytes.Contains(body, []byte(`"CancelTask"`)) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		kagents.ServeHTTP(w, r)
	})
	r := newCallRig(t, &engine.Activities{Kagent: &kagent.Client{BaseURL: agent.URL}}, parsed(t, "team-a", "fix", `
allowedStarters: {users: [alice]}
conversation: {allowedSenders: {starter: true, users: [eve]}}
steps: [{name: work, agent: {agentRef: {name: coder}, message: Fix the bug.}}]
output: {text: "${{ steps.work.output.text }}"}
`))
	var log bytes.Buffer
	r.ib.Logger = slog.New(slog.NewJSONHandler(&log, nil))
	run := r.start(t, "team-a", "fix", `{}`)
	post := func(action, token, body string) int {
		w := call(r.mux, http.MethodPost, "/v1/runs/"+strings.TrimPrefix(run, "run/")+action, token, body)
		if action == "/interrupt" && w.Code == http.StatusAccepted {
			require.JSONEq(t, `{"id": "`+run+`"}`, w.Body.String())
		}
		return w.Code
	}
	require.Eventually(t, func() bool { return len(agent.Opens()) == 1 }, testutil.Scale(30*time.Second), 50*time.Millisecond)
	require.Equal(t, http.StatusConflict, post("/interrupt", "alice-token", `{"message": 1}`), "nobody has written yet")
	require.Equal(t, http.StatusAccepted, post("/messages", "alice-token", `{"text": "use the helper"}`))
	for _, body := range []string{``, `{}`, `{"message": 0}`, `{"message": "1"}`} {
		require.Equal(t, http.StatusBadRequest, post("/interrupt", "alice-token", body), body)
	}
	require.Equal(t, http.StatusForbidden, post("/interrupt", "bob-token", `{"message": 1}`), "bob may not send the run a message either")
	require.Equal(t, http.StatusNotFound, post("/interrupt", "carol-token", `{"message": 1}`), "carol can't read team-a")
	require.Empty(t, agent.Cancels())

	require.Equal(t, http.StatusAccepted, post("/interrupt", "eve-token", `{"message": 1}`), "whoever may write may interrupt for another's message")
	require.Equal(t, http.StatusAccepted, post("/interrupt", "alice-token", `{"message": 1}`), "the agent is being interrupted already")
	up.Store(true)
	require.Eventually(t, func() bool { return len(agent.Opens()) == 2 }, testutil.Scale(30*time.Second), 50*time.Millisecond)
	require.Equal(t, http.StatusConflict, post("/interrupt", "alice-token", `{"message": 1}`), "the agent has the message")
	var res engine.RunResult
	require.NoError(t, r.result(run, &res))
	require.Equal(t, "with the helper", res.Output["text"])
	require.Len(t, agent.Cancels(), 1)

	var said []string
	for line := range strings.Lines(log.String()) {
		var l struct {
			Msg, Person, Run string
			Audit            bool
		}
		require.NoError(t, json.Unmarshal([]byte(line), &l))
		if l.Run == run && l.Audit && strings.HasPrefix(l.Msg, "agent ") {
			said = append(said, l.Person+": "+l.Msg)
		}
	}
	require.Equal(t, []string{"alice: agent not interrupted", "bob: agent not interrupted", "carol: agent not interrupted", "eve: agent interrupted", "alice: agent interrupted", "alice: agent not interrupted"}, said)
}
