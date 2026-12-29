package inbox

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kworkflow-dev/kworkflow/internal/engine"
	"github.com/kworkflow-dev/kworkflow/internal/fakea2a"
	"github.com/kworkflow-dev/kworkflow/internal/kagent"
	"github.com/kworkflow-dev/kworkflow/internal/metrics/metricstest"
	"github.com/kworkflow-dev/kworkflow/internal/testutil"
)

// TestCancelRun cancels a run that another run called, while its agent works. kagent holds the
// cancel of the agent's task, so the run stays open in between.
func TestCancelRun(t *testing.T) {
	agent := fakea2a.New(func(int) []fakea2a.Stage {
		return []fakea2a.Stage{{State: "TASK_STATE_WORKING", For: time.Hour}}
	})
	t.Cleanup(agent.Close)
	target, err := url.Parse(agent.URL)
	require.NoError(t, err)
	released := make(chan struct{})
	proxy := httputil.NewSingleHostReverseProxy(target)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		if bytes.Contains(body, []byte("CancelTask")) {
			<-released
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)

	r := newCallRig(t, &engine.Activities{Kagent: &kagent.Client{BaseURL: front.URL}},
		parsed(t, "team-a", "outer", `
allowedStarters: {users: [alice]}
steps: [{name: call, workflow: {workflowRef: {name: inner}, onFailure: continue}}]
output:
  status: ${{ steps.call.status }}
  type: ${{ steps.call.output.failure.type }}
`), parsed(t, "team-a", "inner", `
allowedStarters: {workflows: [outer]}
conversation: {allowedSenders: {starter: true, users: [eve]}}
steps: [{name: work, agent: {agentRef: {name: coder}, message: Work.}}]
`))
	var log bytes.Buffer
	r.ib.Logger = slog.New(slog.NewJSONHandler(&log, nil))
	outer := r.start(t, "team-a", "outer", `{}`)
	inner := r.called(t, outer)
	path := func(run, action string) string { return "/v1/runs/" + strings.TrimPrefix(run, "run/") + action }
	cancel := func(run, token string) int {
		return call(r.mux, http.MethodPost, path(run, "/cancel"), token, "").Code
	}
	read := func() (v RunDetail) {
		w := call(r.mux, http.MethodGet, path(inner, ""), "alice-token", "")
		require.Equal(t, http.StatusOK, w.Code, w.Body)
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
		return v
	}
	require.Eventually(t, func() bool { return len(agent.Opens()) == 1 }, testutil.Scale(30*time.Second), 50*time.Millisecond)
	w := call(r.mux, http.MethodPost, path(inner, "/messages"), "alice-token", `{"text": "use the helper"}`)
	require.Equal(t, http.StatusAccepted, w.Code, w.Body)

	count := func(outcome string) float64 {
		return metricstest.Value(t, "kw_inbox_requests_total", map[string]string{"route": "cancel", "outcome": outcome})
	}
	requested, forbidden, missing, conflict := count("ok"), count("forbidden"), count("not_found"), count("conflict")
	require.Equal(t, http.StatusForbidden, cancel(inner, "bob-token"), "bob didn't start the run, so he may not send it messages either")
	require.Equal(t, http.StatusNotFound, cancel(inner, "carol-token"), "carol can't read team-a")
	require.Equal(t, http.StatusNotFound, cancel(strings.Replace(inner, "team-a", "team-b", 1), "alice-token"))
	require.Equal(t, http.StatusNotFound, cancel(inner+"/s/work", "alice-token"), "a step isn't a run")
	require.Equal(t, forbidden+1, count("forbidden"))
	require.Equal(t, missing+3, count("not_found"))
	v := read()
	require.False(t, v.Stopping)
	require.Equal(t, [2]int{1, 1}, [2]int{v.Messages, len(v.Waiting)})

	require.Equal(t, http.StatusAccepted, cancel(inner, "alice-token"))
	require.EventuallyWithT(t, func(c *assert.CollectT) { assert.True(c, read().Stopping) }, testutil.Scale(30*time.Second), 50*time.Millisecond)
	require.Equal(t, http.StatusAccepted, cancel(inner, "alice-token"), "a run that is stopping")
	w = call(r.mux, http.MethodPost, path(inner, "/cancel"), "eve-token", "")
	require.Equal(t, http.StatusAccepted, w.Code)
	require.JSONEq(t, `{"id": "`+inner+`", "alreadyStopping": true}`, w.Body.String())
	w = call(r.mux, http.MethodPost, path(inner, "/messages"), "alice-token", `{"text": "wait"}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body)
	close(released)

	var res struct{ Output struct{ Status, Type string } }
	require.NoError(t, r.result(outer, &res), "only the called run stops")
	require.Equal(t, "failed", res.Output.Status)
	require.Equal(t, "Canceled", res.Output.Type)
	v = read()
	require.Equal(t, "Canceled", v.Status)
	require.Equal(t, []int{1}, v.Waiting)
	w = call(r.mux, http.MethodPost, path(inner, "/cancel"), "alice-token", "")
	require.Equal(t, http.StatusAccepted, w.Code, "the run stopped because she asked")
	require.JSONEq(t, `{"id": "`+inner+`"}`, w.Body.String())
	require.Equal(t, http.StatusConflict, cancel(inner, "eve-token"))
	require.Equal(t, http.StatusConflict, cancel(outer, "alice-token"), "nobody stopped this one")
	require.Equal(t, requested+4, count("ok"))
	require.Equal(t, conflict+2, count("conflict"))

	var said []string
	for line := range strings.Lines(log.String()) {
		var l struct {
			Msg, Person, Run string
			ID               string `json:"workflow_run_id"`
		}
		require.NoError(t, json.Unmarshal([]byte(line), &l))
		if l.Run != inner || !strings.HasPrefix(l.Msg, "run ") || l.Person == "carol" {
			continue
		}
		require.NotEmpty(t, l.ID, line)
		said = append(said, l.Person+": "+l.Msg)
	}
	require.Equal(t, []string{"bob: run not cancelled", "alice: run cancel requested", "alice: run was stopping already", "eve: run was stopping already",
		"alice: run was over already", "eve: run not cancelled"}, said)
}
