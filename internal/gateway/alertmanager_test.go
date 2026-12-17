package gateway

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/jayaras/kagent-workflows/api/v1alpha1"
	"github.com/jayaras/kagent-workflows/internal/engine"
)

const groupKey = `{}/{severity="critical"}:{alertname="NodeDown"}`

// notification is an Alertmanager webhook body for groupKey with the given alerts, each a
// fingerprint and a startsAt, all in the group's status.
func notification(status string, alerts ...[2]string) string {
	var parts []string
	for _, a := range alerts {
		parts = append(parts, alert(status, a))
	}
	return group(status, parts...)
}

// group is an Alertmanager webhook body for groupKey with the given alerts, as JSON.
func group(status string, alerts ...string) string {
	return `{"version":"4","groupKey":` + quote(groupKey) + `,"status":"` + status + `","receiver":"kw",` +
		`"externalURL":"http://alertmanager.monitoring:9093","commonLabels":{"severity":"critical"},"alerts":[` + strings.Join(alerts, ",") + `]}`
}

// alert is one alert of a body. A resolved alert carries the time it ended.
func alert(status string, a [2]string) string {
	endsAt := "0001-01-01T00:00:00Z"
	if status == "resolved" {
		endsAt = "2026-11-28T10:20:00Z"
	}
	return `{"status":"` + status + `","labels":{"alertname":"NodeDown","node":"` + a[0] + `"},"fingerprint":"` + a[0] +
		`","startsAt":"` + a[1] + `","endsAt":"` + endsAt + `"}`
}

func quote(s string) string { return `"` + strings.ReplaceAll(s, `"`, `\"`) + `"` }

var (
	alertA = [2]string{"a1", "2026-11-28T10:00:00Z"}
	alertB = [2]string{"b2", "2026-11-28T10:05:00Z"}
)

func alertmanagerSource(ref *v1alpha1.SecretRef) *v1alpha1.EventSource {
	return &v1alpha1.EventSource{Namespace: ns, Name: "alertmanager", Spec: v1alpha1.EventSourceSpec{
		Webhook: &v1alpha1.WebhookSource{Profile: v1alpha1.ProfileAlertmanager, SecretRef: ref, MaxBodyBytes: 4096},
	}}
}

func alertmanagerServer(t *testing.T, starter *fakeStarter, ref *v1alpha1.SecretRef, callers callerCheck) http.Handler {
	t.Helper()
	mux := http.NewServeMux()
	(&Gateway{
		Kube:     newKube(t, alertmanagerSource(ref), trigger("on-alert", "alertmanager", "review")),
		Temporal: starter,
		Callers:  callers,
		Logger:   slog.New(slog.DiscardHandler),
	}).Routes(mux)
	return mux
}

func notify(h http.Handler, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/hooks/"+ns+"/alertmanager", strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

var sharedToken = &v1alpha1.SecretRef{Name: "hook", Keys: []string{"current", "previous"}}

func TestAlertmanagerNotificationIsAnEvent(t *testing.T) {
	starter := &fakeStarter{}
	h := alertmanagerServer(t, starter, sharedToken, nil)
	w := notify(h, "new-key", notification("firing", alertA))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	run := starter.starts[0].input.Target(0).Run
	require.Equal(t, "alertmanager.firing", run.Event["type"])
	require.Equal(t, ns+"/alertmanager", run.Event["source"], "the source is the EventSource, not the externalURL")
	require.Equal(t, groupKey, run.Event["subject"])
	require.Equal(t, "critical", run.Event["data"].(map[string]any)["commonLabels"].(map[string]any)["severity"])
	require.Empty(t, run.Initiator, "an alert names no initiator")
}

// Alertmanager repeats an unchanged group every repeat_interval. The repeat must map to
// the same run, and any change to the group must start a new one.
func TestAlertmanagerEventIDs(t *testing.T) {
	starter := &fakeStarter{}
	h := alertmanagerServer(t, starter, sharedToken, nil)
	id := func(body string) string {
		t.Helper()
		w := notify(h, "new-key", body)
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		return starter.starts[len(starter.starts)-1].options.ID
	}
	first := id(notification("firing", alertA, alertB))
	require.Equal(t, first, id(notification("firing", alertA, alertB)), "an unchanged repeat")
	require.Equal(t, first, id(notification("firing", alertB, alertA)), "the same alerts in another order")
	require.NotEqual(t, first, id(notification("firing", alertA)), "an alert left the group")
	require.NotEqual(t, first, id(notification("firing", alertA, alertB, [2]string{"c3", "2026-11-28T10:09:00Z"})), "an alert joined the group")
	require.NotEqual(t, first, id(notification("resolved", alertA, alertB)), "the group resolved")
	require.NotEqual(t, first, id(notification("firing", alertA, [2]string{"b2", "2026-11-28T11:00:00Z"})), "an alert fired again")
}

// With send_resolved, Alertmanager keeps an alert that has resolved in the next
// notification of a group that still fires, with the alert's own status resolved, and drops
// it from the repeats after that.
func TestAlertmanagerSendResolvedIDs(t *testing.T) {
	starter := &fakeStarter{}
	h := alertmanagerServer(t, starter, sharedToken, nil)
	id := func(body string) string {
		t.Helper()
		w := notify(h, "new-key", body)
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		return starter.starts[len(starter.starts)-1].options.ID
	}
	both := id(group("firing", alert("firing", alertA), alert("firing", alertB)))
	left := id(group("firing", alert("firing", alertA), alert("resolved", alertB)))
	require.NotEqual(t, both, left, "an alert that resolved left the group")
	require.Equal(t, left, id(group("firing", alert("firing", alertA))), "the repeat that drops the resolved alert")
	require.NotEqual(t, left, id(group("resolved", alert("resolved", alertA), alert("resolved", alertB))), "the group resolved")
}

func TestAlertmanagerAuth(t *testing.T) {
	body := notification("firing", alertA)
	t.Run("shared tokens", func(t *testing.T) {
		for _, tt := range []struct {
			name, token string
			want        int
		}{
			{"current token", "new-key", http.StatusAccepted},
			{"previous token during rotation", "old-key", http.StatusAccepted},
			{"wrong token", "attacker", http.StatusUnauthorized},
			{"no token", "", http.StatusUnauthorized},
		} {
			t.Run(tt.name, func(t *testing.T) {
				starter := &fakeStarter{}
				rejected := counted(t, "alertmanager", "rejected")
				w := notify(alertmanagerServer(t, starter, sharedToken, nil), tt.token, body)
				require.Equal(t, tt.want, w.Code, w.Body.String())
				if tt.want != http.StatusAccepted {
					require.Empty(t, starter.starts)
					require.Equal(t, 1.0, rejected())
				}
			})
		}
	})
	t.Run("Kubernetes identities", func(t *testing.T) {
		starter := &fakeStarter{}
		callers := callersAllow{"sa-token": "system:serviceaccount:monitoring:alertmanager"}
		h := alertmanagerServer(t, starter, nil, callers)
		require.Equal(t, http.StatusAccepted, notify(h, "sa-token", body).Code)
		require.Empty(t, starter.starts[0].input.Target(0).Run.Initiator, "the sender is not an initiator")
		require.Equal(t, http.StatusForbidden, notify(h, "someone-else", body).Code)
		require.Equal(t, http.StatusAccepted, notify(alertmanagerServer(t, &fakeStarter{}, sharedToken, callers), "new-key", body).Code,
			"a shared token works where identities may also send")
	})
	t.Run("no secret and no caller check", func(t *testing.T) {
		require.Equal(t, http.StatusUnauthorized, notify(alertmanagerServer(t, &fakeStarter{}, nil, nil), "sa-token", body).Code)
	})
	t.Run("a bad token is refused before the body is parsed", func(t *testing.T) {
		require.Equal(t, http.StatusUnauthorized, notify(alertmanagerServer(t, &fakeStarter{}, sharedToken, nil), "attacker", "not json").Code)
	})
}

func TestAlertmanagerRejections(t *testing.T) {
	for _, tt := range []struct {
		name, body string
		want       int
	}{
		{"not JSON", "nope", http.StatusBadRequest},
		{"a CloudEvent", `{"specversion":"1.0","id":"e1","source":"ci","type":"build.done"}`, http.StatusBadRequest},
		{"unknown status", strings.Replace(notification("firing", alertA), `"status":"firing","receiver"`, `"status":"pending","receiver"`, 1), http.StatusBadRequest},
		{"no groupKey", strings.Replace(notification("firing", alertA), `"groupKey"`, `"group"`, 1), http.StatusBadRequest},
		{"wrong field type", `{"groupKey":"g","status":"firing","alerts":"many"}`, http.StatusBadRequest},
		{"over maxBodyBytes", notification("firing", alertA) + strings.Repeat(" ", 5000), http.StatusRequestEntityTooLarge},
	} {
		t.Run(tt.name, func(t *testing.T) {
			starter := &fakeStarter{}
			w := notify(alertmanagerServer(t, starter, sharedToken, nil), "new-key", tt.body)
			require.Equal(t, tt.want, w.Code, w.Body.String())
			require.Empty(t, starter.starts)
		})
	}
}

// The ops-triage example's trigger starts a run from a critical group, with the group key
// as input, and the group's resolved notification reaches the run's mailbox.
func TestOpsTriageExample(t *testing.T) {
	raw, err := os.ReadFile("../../examples/ops-triage/workflow.yaml")
	require.NoError(t, err)
	var objects []ctrlclient.Object
	for doc := range strings.SplitSeq(string(raw), "\n---\n") {
		var obj ctrlclient.Object
		switch {
		case strings.Contains(doc, "kind: EventSource"):
			obj = &v1alpha1.EventSource{}
		case strings.Contains(doc, "kind: WorkflowTrigger"):
			obj = &v1alpha1.WorkflowTrigger{}
		default:
			obj = &v1alpha1.Workflow{}
		}
		require.NoError(t, yaml.UnmarshalStrict([]byte(doc), obj))
		obj.SetNamespace(ns)
		objects = append(objects, obj)
	}
	starter := &fakeStarter{}
	mux := http.NewServeMux()
	(&Gateway{
		Kube:     newKube(t, objects...),
		Temporal: starter,
		Callers:  callersAllow{"sa-token": "system:serviceaccount:monitoring:alertmanager"},
		Logger:   slog.New(slog.DiscardHandler),
	}).Routes(mux)

	require.Equal(t, http.StatusAccepted, notify(mux, "sa-token", notification("firing", alertA)).Code)
	in := starter.starts[0].input
	require.Len(t, in.Targets, 1)
	require.Equal(t, groupKey, in.Target(0).Run.Input["group"])
	require.Equal(t, []string{groupKey}, mailboxValues(in.Mailboxes))

	w := notify(mux, "sa-token", notification("resolved", alertA))
	require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
	in = starter.starts[1].input
	require.Empty(t, in.Targets, "a resolved group starts no triage")
	require.Equal(t, []string{groupKey}, mailboxValues(in.Mailboxes))
}

func mailboxValues(keys []engine.MailboxKey) []string {
	var out []string
	for _, k := range keys {
		out = append(out, k.Value)
	}
	return out
}
