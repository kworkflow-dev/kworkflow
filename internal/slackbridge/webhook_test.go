package slackbridge

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/kworkflow-dev/kworkflow/internal/chat/intake"
	"github.com/kworkflow-dev/kworkflow/internal/fakeslack"
)

// signed is a request with body that Slack signed with secret at the time at.
func signed(secret string, at time.Time, body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, RequestsPath, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	fakeslack.Sign(r.Header, secret, at, []byte(body))
	return r
}

func stubWithSecret(t *testing.T) (*Bridge, string) {
	_, b, _, logs := newStub(t)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	return b, filepath.Join(t.TempDir(), "secret")
}

const challenge = `{"type":"url_verification","challenge":"c0ffee","token":"old"}`

// TestARequestThatSlackDidNotSign gets no answer that tells it anything, reaches no code behind the check, and
// leaves neither its body nor the secret in the log.
func TestARequestThatSlackDidNotSign(t *testing.T) {
	_, b, _, logs := newStub(t)
	secretFile := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(secretFile, []byte(webhookSecret), 0o600))
	h := b.Requests(secretFile)
	now := time.Now()
	changed := httptest.NewRequest(http.MethodPost, RequestsPath, strings.NewReader(strings.Replace(challenge, "c0ffee", "decaf0", 1)))
	changed.Header = signed(webhookSecret, now, challenge).Header
	unsigned := httptest.NewRequest(http.MethodPost, RequestsPath, strings.NewReader(challenge))
	garbled := signed(webhookSecret, now, challenge)
	garbled.Header.Set("X-Slack-Signature", "v0=zz")
	get := signed(webhookSecret, now, challenge)
	get.Method = http.MethodGet
	for name, c := range map[string]struct {
		r      *http.Request
		status int
		reason string
	}{
		"another secret":   {signed("another", now, challenge), http.StatusUnauthorized, "bad_signature"},
		"a changed body":   {changed, http.StatusUnauthorized, "bad_signature"},
		"no signature":     {unsigned, http.StatusUnauthorized, "bad_signature"},
		"no hex":           {garbled, http.StatusUnauthorized, "bad_signature"},
		"six minutes old":  {signed(webhookSecret, now.Add(-6*time.Minute), challenge), http.StatusUnauthorized, "stale"},
		"six minutes soon": {signed(webhookSecret, now.Add(6*time.Minute), challenge), http.StatusUnauthorized, "stale"},
		"too large":        {signed(webhookSecret, now, strings.Repeat("x", maxRequest+1)), http.StatusRequestEntityTooLarge, "too_large"},
		"a GET":            {get, http.StatusMethodNotAllowed, "method"},
		"no JSON":          {signed(webhookSecret, now, "{"), http.StatusBadRequest, "malformed"},
	} {
		t.Run(name, func(t *testing.T) {
			before := series(t, "kw_slack_requests_total", "outcome", refused, "reason", c.reason)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, c.r)
			require.Equal(t, c.status, w.Code)
			require.Equal(t, c.reason == "malformed", w.Header().Get("X-Slack-No-Retry") == "1")
			require.Empty(t, w.Body.String())
			require.InDelta(t, before+1, series(t, "kw_slack_requests_total", "outcome", refused, "reason", c.reason), 0)
		})
	}
	require.NotContains(t, logs.String(), webhookSecret)
	require.NotContains(t, logs.String(), "c0ffee")
	require.Contains(t, logs.String(), "reason=bad_signature")
}

// TestSlackChecksTheURL with a challenge, which the bridge answers once the signature is right.
func TestSlackChecksTheURL(t *testing.T) {
	b, secretFile := stubWithSecret(t)
	require.NoError(t, os.WriteFile(secretFile, []byte(webhookSecret+"\n"), 0o600))
	w := httptest.NewRecorder()
	b.Requests(secretFile).ServeHTTP(w, signed(webhookSecret, time.Now(), challenge))
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "c0ffee", w.Body.String())
}

// TestASigningSecretThatChanges on disk works for the next request. A file that is empty or gone takes nobody's
// signature, not even one made with an empty secret.
func TestASigningSecretThatChanges(t *testing.T) {
	b, secretFile := stubWithSecret(t)
	h := b.Requests(secretFile)
	status := func(secret string) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, signed(secret, time.Now(), challenge))
		return w.Code
	}
	require.Equal(t, http.StatusServiceUnavailable, status(""), "no file")
	require.NoError(t, os.WriteFile(secretFile, []byte(" \n"), 0o600))
	require.Equal(t, http.StatusServiceUnavailable, status(""), "an empty file")
	require.NoError(t, os.WriteFile(secretFile, []byte("first"), 0o600))
	require.Equal(t, http.StatusOK, status("first"))
	require.NoError(t, os.WriteFile(secretFile, []byte("second"), 0o600))
	require.Equal(t, http.StatusOK, status("second"))
	require.Equal(t, http.StatusUnauthorized, status("first"))
}

// TestARequestWhileNoBridgeRuns gets a 503 inside Slack's three seconds, so Slack sends the event again.
func TestARequestWhileNoBridgeRuns(t *testing.T) {
	b, secretFile := stubWithSecret(t)
	require.NoError(t, os.WriteFile(secretFile, []byte(webhookSecret), 0o600))
	r, err := fakeslack.Request(t.Context(), RequestsPath, webhookSecret, "events_api", map[string]any{"type": "event_callback", "team_id": "T1",
		"event": map[string]any{"type": "message", "channel": "C1", "user": "UALICE", "text": "hello", "ts": "1700000000.000001"}}, 0)
	require.NoError(t, err)
	began := time.Now()
	w := httptest.NewRecorder()
	b.Requests(secretFile).ServeHTTP(w, r)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Less(t, time.Since(began), 3*time.Second)
	require.InDelta(t, 1, series(t, "kw_slack_requests_total", "kind", eventKind, "outcome", failed, "reason", "not_running"), 0)
}

// TestTheSameRequestAtTwoBridges has one effect, whether Slack sends it twice or someone replays it inside the five
// minutes: one run for a mention, one answer for a click and one run for a command.
func TestTheSameRequestAtTwoBridges(t *testing.T) {
	p := newWebhookPath(t)
	defer p.serve()()
	bridge, stopFirst := p.connect()
	defer stopFirst()
	first := p.reach()
	_, stopSecond := p.connect()
	defer stopSecond()
	second := p.reach()
	require.NotEqual(t, first, second)
	defer p.work(bridge)()
	// toBoth sends one signed request, byte for byte, to each bridge.
	toBoth := func(kind string, payload any) {
		t.Helper()
		r, err := fakeslack.Request(t.Context(), first.url, webhookSecret, kind, payload, 0)
		require.NoError(t, err)
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		for _, to := range []reach{first, second} {
			again, err := http.NewRequestWithContext(t.Context(), http.MethodPost, to.url, bytes.NewReader(raw))
			require.NoError(t, err)
			again.Header = r.Header.Clone()
			resp, err := http.DefaultClient.Do(again)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, http.StatusOK, resp.StatusCode, "%s at %s", kind, to.url)
		}
	}
	p.issue++
	ts := p.fs.Add(fakeslack.Post{Channel: "CREVIEW", User: "UALICE", Text: fmt.Sprintf("<@%s> ship %d", fakeslack.BotUser, p.issue), Bot: fakeslack.Human})
	msg := fakeslack.Message(p.fs.Sent(func(q fakeslack.Post) bool { return q.TS == ts })[0], false)
	msg["channel"] = "CREVIEW"
	toBoth("events_api", map[string]any{"type": "event_callback", "team_id": "T1", "event": msg})
	m := humanSaid{ts: ts}
	card := p.shown(m)
	p.handled(m, 2, "the message from both bridges")

	toBoth("interactive", pressed(t, card, "UALICE", "Approve"))
	p.eventually("the end of the run", func() bool { return len(p.in(ts, "I'm done.")) > 0 })
	require.Len(t, p.in(ts, "I'm done."), 1)

	toBoth("slash_commands", map[string]any{"command": "/kw", "text": `start team-a/` + p.workflow + ` {"issue": 7}`, "team_id": "T1",
		"user_id": "UALICE", "trigger_id": "one-trigger", "response_url": p.fs.URL + "/response"})
	p.eventually("two answers to the command", func() bool { return len(p.fs.CommandReplies()) == 2 })
	replies := p.fs.CommandReplies()
	require.Contains(t, replies[0], "Started run `")
	require.Equal(t, replies[0], replies[1], "both name the same run")
}

// TestALastRetryStartsALook for missed messages, since Slack then failed to deliver for a minute or more. The next
// one starts none, because the first look is minutes away at most.
func TestALastRetryStartsALook(t *testing.T) {
	p := newWebhookPath(t)
	defer p.serve()()
	_, stop := p.connect()
	defer stop()
	looks := func() (n int) {
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, path := range p.asked {
			if path == intake.MissedPath {
				n++
			}
		}
		return n
	}
	p.eventually("the look at the start", func() bool { return looks() == 1 })
	for _, id := range []string{"a-last-try", "another"} {
		m := p.ask()
		p.untilAcked(m)
		p.again(m, id, lastRetry)
		p.eventually("an answer to "+id, func() bool { return p.fs.Acked(id) })
	}
	p.eventually("the look after the retry", func() bool { return looks() == 2 })
	time.Sleep(2 * lookEvery)
	require.Equal(t, 2, looks())
}

// TestBothManifestsAskForTheSame scopes, events and command, so an app works the same in either mode.
func TestBothManifestsAskForTheSame(t *testing.T) {
	read := func(name string) (m map[string]any) {
		data, err := os.ReadFile("../../docs/" + name)
		require.NoError(t, err)
		require.NoError(t, yaml.Unmarshal(data, &m))
		return m
	}
	socket, webhook := read("slack-app-manifest.yaml"), read("slack-app-manifest-webhook.yaml")
	require.Equal(t, true, socket["settings"].(map[string]any)["socket_mode_enabled"])
	settings := webhook["settings"].(map[string]any)
	require.Equal(t, false, settings["socket_mode_enabled"])
	const url = "https://slack.example.com" + RequestsPath
	require.Equal(t, url, settings["event_subscriptions"].(map[string]any)["request_url"])
	require.Equal(t, url, settings["interactivity"].(map[string]any)["request_url"])
	command := webhook["features"].(map[string]any)["slash_commands"].([]any)[0].(map[string]any)
	require.Equal(t, url, command["url"])
	// Without what only one mode has, the two are the same.
	delete(settings["event_subscriptions"].(map[string]any), "request_url")
	delete(settings["interactivity"].(map[string]any), "request_url")
	delete(command, "url")
	settings["socket_mode_enabled"] = true
	require.Equal(t, socket, webhook)
}
